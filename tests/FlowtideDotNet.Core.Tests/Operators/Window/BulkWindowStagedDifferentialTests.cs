// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar.Functions.WindowFunctions.Bulk;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Operators.Window.Bulk;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Immutable;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators.Window
{
    public class BulkWindowStagedDifferentialTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-win-staged-diff", Guid.NewGuid().ToString("N"));
        private readonly FunctionsRegister _functionsRegister;
        private readonly List<BulkWindowOperator> _operators = new();
        private readonly List<StateManagerSync<StreamState>> _stateManagers = new();
        private readonly List<Meter> _meters = new();
        private readonly List<StreamMemoryManager> _memoryManagers = new();
        private readonly List<ReservoirPersistentStorage> _storages = new();

        public BulkWindowStagedDifferentialTests()
        {
            _functionsRegister = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(_functionsRegister);
        }

        public Task InitializeAsync() => Task.CompletedTask;

        public async Task DisposeAsync()
        {
            foreach (var op in _operators)
            {
                await op.DisposeAsync();
            }
            _operators.Clear();

            foreach (var sm in _stateManagers)
            {
                sm.Dispose();
            }
            _stateManagers.Clear();

            foreach (var storage in _storages)
            {
                storage.Dispose();
            }
            _storages.Clear();

            foreach (var mem in _memoryManagers)
            {
                mem.Dispose();
            }
            _memoryManagers.Clear();

            foreach (var meter in _meters)
            {
                meter.Dispose();
            }
            _meters.Clear();

            try
            {
                if (Directory.Exists(_directory))
                {
                    Directory.Delete(_directory, true);
                }
            }
            catch
            {
            }
        }

        private static DirectFieldReference Field(int field) => new DirectFieldReference()
        {
            ReferenceSegment = new StructReferenceSegment() { Field = field }
        };

        private static SortField SortBy(int col, SortDirection direction) => new SortField()
        {
            Expression = Field(col),
            SortDirection = direction
        };

        private static ReadRelation Read(string name, int cols) => new ReadRelation()
        {
            NamedTable = new NamedTable() { Names = new List<string>() { name } },
            BaseSchema = new NamedStruct() { Names = Enumerable.Range(0, cols).Select(i => $"c{i}").ToList() }
        };

        private static WindowFunction RowNumberFunc(int? maxRowNumber = null, bool emitOnlyWithinMax = false)
        {
            SortedList<string, string>? options = null;
            if (maxRowNumber.HasValue)
            {
                options = new SortedList<string, string>
                {
                    [BulkWindowFunctionOptions.MaxRowNumber] = maxRowNumber.Value.ToString()
                };
                if (emitOnlyWithinMax)
                {
                    options[BulkWindowFunctionOptions.EmitOnlyWithinMaxRowNumber] = "true";
                }
            }
            return new WindowFunction()
            {
                ExtensionUrn = FunctionsArithmetic.Urn,
                ExtensionName = FunctionsArithmetic.RowNumber,
                Arguments = new List<Expression>(),
                Options = options
            };
        }

        private static WindowFunction SumFunc(int col) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.Urn,
            ExtensionName = FunctionsArithmetic.Sum,
            Arguments = new List<Expression>() { Field(col) },
            LowerBound = new UnboundedWindowBound(),
            UpperBound = new CurrentRowWindowBound()
        };

        private static WindowFunction AvgFunc(int col) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.FlowtideUrn,
            ExtensionName = FunctionsArithmetic.Average,
            Arguments = new List<Expression>() { Field(col) },
            LowerBound = new PreceedingRowWindowBound() { Offset = 2 },
            UpperBound = new FollowingRowWindowBound() { Offset = 1 }
        };

        private static WindowFunction MinByFunc(int valCol, int cmpCol) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.FlowtideUrn,
            ExtensionName = FunctionsArithmetic.MinBy,
            Arguments = new List<Expression>() { Field(valCol), Field(cmpCol) },
            LowerBound = new PreceedingRowWindowBound() { Offset = 3 },
            UpperBound = new CurrentRowWindowBound()
        };

        private static WindowFunction MaxByFunc(int valCol, int cmpCol) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.FlowtideUrn,
            ExtensionName = FunctionsArithmetic.MaxBy,
            Arguments = new List<Expression>() { Field(valCol), Field(cmpCol) },
            LowerBound = new PreceedingRowWindowBound() { Offset = 3 },
            UpperBound = new CurrentRowWindowBound()
        };

        private static WindowFunction LagFunc(int col) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.Urn,
            ExtensionName = FunctionsArithmetic.Lag,
            Arguments = new List<Expression>() { Field(col), new NumericLiteral() { Value = 1 } }
        };

        private static WindowFunction LeadFunc(int col) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.Urn,
            ExtensionName = FunctionsArithmetic.Lead,
            Arguments = new List<Expression>() { Field(col), new NumericLiteral() { Value = 1 } }
        };

        private static WindowFunction LastValueFunc(int col) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.Urn,
            ExtensionName = FunctionsArithmetic.LastValue,
            Arguments = new List<Expression>() { Field(col) },
            LowerBound = new UnboundedWindowBound(),
            UpperBound = new CurrentRowWindowBound()
        };

        private static WindowFunction SurrogateKeyInt64Func() => new WindowFunction()
        {
            ExtensionUrn = FunctionsAggregateGeneric.FlowtideUrn,
            ExtensionName = FunctionsAggregateGeneric.SurrogateKeyInt64,
            Arguments = new List<Expression>()
        };

        private static WindowFunction SessionWindowFunc(long gapSeconds) => new WindowFunction()
        {
            ExtensionUrn = FunctionsDatetime.Urn,
            ExtensionName = FunctionsDatetime.SessionWindow,
            Arguments = new List<Expression>() { new NumericLiteral() { Value = gapSeconds }, new StringLiteral() { Value = "SECOND" } }
        };

        private async Task<(BulkWindowOperator op, BufferBlock<IStreamEvent> output, StateManagerSync<StreamState> sm, List<Exception> failures)> Start(
            ConsistentPartitionWindowRelation relation,
            bool staged,
            bool deferEveryBatch = false)
        {
            var blockOptions = new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 256,
                MaxDegreeOfParallelism = 1
            };
            Assert.True(BulkWindowOperator.TryCreate(relation, _functionsRegister, blockOptions, out var op));
            op!.StagedTreeBufferingOverride = staged;
            op.StageEveryBatchForTests = staged;
            op.DeferEveryBatchForTests = deferEveryBatch;
            op.StagedTreeMinSwapBytesOverride = 512;
            op.StagedTreeDrainPagesOverride = 1;
            _operators.Add(op);

            string stateDir = Path.Combine(_directory, "p_" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(stateDir);
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = new LocalDiskProvider(stateDir)
            });
            _storages.Add(storage);

            var opts = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "t_" + Guid.NewGuid().ToString("N")) },
                DefaultBPlusTreePageSizeBytes = 1024
            };
            var smMeter = new Meter("win-diff-sm-" + Guid.NewGuid().ToString("N"));
            var opMeter = new Meter("win-diff-op-" + Guid.NewGuid().ToString("N"));
            var streamMemory = new StreamMemoryManager("win_diff_stream");
            _meters.Add(smMeter);
            _meters.Add(opMeter);
            _memoryManagers.Add(streamMemory);

            var sm = new StateManagerSync<StreamState>(opts, NullLoggerFactory.Instance, smMeter, "win_diff_stream", GlobalMemoryManager.Instance);
            _stateManagers.Add(sm);
            await sm.InitializeAsync();

            var output = new BufferBlock<IStreamEvent>();
            op.LinkTo(output, new DataflowLinkOptions());
            op.Setup("win_diff_stream", "win1");
            op.CreateBlock();
            op.Link();

            var metrics = new StreamMetrics("win_diff_stream");
            var failures = new List<Exception>();
            var vh = new VertexHandler(
                "win_diff_stream",
                "win1",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                metrics.GetOrCreateVertexMeter("win1", () => ""),
                sm.GetOrCreateClient("win1"),
                NullLoggerFactory.Instance,
                new OperatorMemoryManager("win_diff_stream", "win1", opMeter, streamMemory),
                (ex, _) =>
                {
                    if (ex != null)
                    {
                        lock (failures) { failures.Add(ex); }
                    }
                    return Task.CompletedTask;
                });
            await op.Initialize("win1", 0, 0, vh, null);
            return (op, output, sm, failures);
        }

        private static StreamMessage<StreamEventBatch> CreateMessage(IReadOnlyList<(object?[] row, int weight)> rows, int columnCount)
        {
            var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance);
            var cols = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                cols[c] = Column.Create(GlobalMemoryManager.Instance);
            }
            for (int r = 0; r < rows.Count; r++)
            {
                weights.Add(rows[r].weight);
                iterations.Add(0);
                for (int c = 0; c < columnCount; c++)
                {
                    var val = rows[r].row[c];
                    if (val == null) cols[c].Add(NullValue.Instance);
                    else if (val is long l) cols[c].Add(new Int64Value(l));
                    else if (val is double d) cols[c].Add(new DoubleValue(d));
                    else if (val is string s) cols[c].Add(new StringValue(s));
                    else if (val is TimestampTzValue ts) cols[c].Add(ts);
                    else throw new NotSupportedException($"Unsupported type {val.GetType()}");
                }
            }
            var weighted = new EventBatchWeighted(weights, iterations, new EventBatchData(cols));
            weighted.Rent(1);
            return new StreamMessage<StreamEventBatch>(new StreamEventBatch(weighted), 0);
        }

        private static string FormatRow(EventBatchData data, int rowIndex, DataValueContainer container)
        {
            var parts = new string[data.Columns.Count];
            for (int c = 0; c < data.Columns.Count; c++)
            {
                data.Columns[c].GetValueAt(rowIndex, container, default);
                if (container.IsNull)
                {
                    parts[c] = "N";
                }
                else
                {
                    parts[c] = container.Type switch
                    {
                        ArrowTypeId.Int64 => "I:" + container.AsLong.ToString(CultureInfo.InvariantCulture),
                        ArrowTypeId.Double => "D:" + FormatExactDouble(container.AsDouble),
                        ArrowTypeId.String => FormatLengthPrefixed("S", container.AsString.ToString()),
                        ArrowTypeId.Timestamp => $"T:{container.AsTimestamp.ticks}:{container.AsTimestamp.offset}",
                        _ => FormatLengthPrefixed("O:" + (int)container.Type, container.ToString() ?? string.Empty)
                    };
                }
            }
            return string.Join(";", parts);
        }

        private static string FormatLengthPrefixed(string prefix, string value)
            => $"{prefix}:{value.Length}:{value}";

        [Fact]
        public void ExactMultisetKeysDistinguishNullStringsAndFieldBoundaries()
        {
            var message = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { null, "x" }, 1),
                (new object?[] { "null", "x" }, 1),
                (new object?[] { "a|b", "c" }, 1),
                (new object?[] { "a", "b|c" }, 1),
                (new object?[] { 1L, "x" }, 1),
                (new object?[] { 1.0, "x" }, 1),
                (new object?[] { "1", "x" }, 1)
            }, 2);
            try
            {
                var container = new DataValueContainer();
                var data = message.Data.Data.EventBatchData;
                var keys = Enumerable.Range(0, 7).Select(row => FormatRow(data, row, container)).ToArray();
                Assert.Equal(7, keys.Distinct().Count());
            }
            finally { message.Data.Data.Return(); }
        }

        private static string FormatExactDouble(double d)
        {
            if (double.IsNaN(d))
            {
                return "NaN";
            }
            double normalized = d == 0.0 ? 0.0 : d;
            return normalized.ToString("G17", CultureInfo.InvariantCulture);
        }

        private static void Accumulate(StreamEventBatch batch, Dictionary<string, long> multiset)
        {
            var data = batch.Data.EventBatchData;
            var container = new DataValueContainer();
            for (int r = 0; r < batch.Data.Count; r++)
            {
                string key = FormatRow(data, r, container);
                int w = batch.Data.Weights[r];
                multiset.TryGetValue(key, out long cur);
                long next = cur + w;
                if (next == 0) multiset.Remove(key);
                else multiset[key] = next;
            }
        }

        private static async Task DrainUntil<TStop>(BufferBlock<IStreamEvent> output, Dictionary<string, long> multiset)
            where TStop : IStreamEvent
        {
            while (true)
            {
                var ev = await output.ReceiveAsync(TimeSpan.FromSeconds(30));
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    try
                    {
                        Accumulate(msg.Data, multiset);
                    }
                    finally
                    {
                        msg.Data.Data.Return();
                    }
                }
                else if (ev is TStop)
                {
                    break;
                }
            }
        }

        private static void AssertSameMultiset(Dictionary<string, long> expected, Dictionary<string, long> actual, string context)
        {
            var allKeys = new HashSet<string>(expected.Keys);
            allKeys.UnionWith(actual.Keys);
            foreach (var key in allKeys)
            {
                expected.TryGetValue(key, out long ew);
                actual.TryGetValue(key, out long aw);
                Assert.True(ew == aw, $"{context}: mismatch for key '{key}' expected={(ew == 0 ? "<missing>" : ew.ToString())} actual={(aw == 0 ? "<missing>" : aw.ToString())}");
            }
        }

        private async Task RunDifferential(
            ConsistentPartitionWindowRelation relation,
            int seed,
            int waves,
            int batchesPerWave,
            int rowsPerBatch,
            int partSpace,
            int orderSpace,
            bool useFloatingPointValues = false,
            bool useTimestampOrder = false)
        {
            var (directOp, directOut, directSm, directFailures) = await Start(relation, staged: false, deferEveryBatch: false);
            var (tier2Op, tier2Out, tier2Sm, tier2Failures) = await Start(relation, staged: false, deferEveryBatch: true);
            var (stagedOp, stagedOut, stagedSm, stagedFailures) = await Start(relation, staged: true, deferEveryBatch: false);

            var directState = new Dictionary<string, long>();
            var tier2State = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();

            var rng = new Random(seed);
            var liveRows = new List<object?[]>();
            long cpId = 1;
            var baseTime = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

            for (int wave = 1; wave <= waves; wave++)
            {
                for (int b = 0; b < batchesPerWave; b++)
                {
                    var batch = new List<(object?[] row, int weight)>(rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        double roll = rng.NextDouble();
                        if (roll < 0.35 && liveRows.Count > 0)
                        {
                            int idx = rng.Next(liveRows.Count);
                            var row = liveRows[idx];
                            liveRows.RemoveAt(idx);
                            batch.Add((row, -1));
                        }
                        else if (roll < 0.50 && liveRows.Count > 0)
                        {
                            // Exact duplicate insert
                            var row = liveRows[rng.Next(liveRows.Count)];
                            liveRows.Add(row);
                            batch.Add((row, 1));
                        }
                        else
                        {
                            int p0 = rng.Next(partSpace);
                            object? k0 = p0 == 0 ? null : (long)p0;
                            int p1 = rng.Next(3);
                            object? k1 = p1 == 0 ? null : $"g{p1}";
                            int ord = rng.Next(orderSpace);
                            object? o0 = ord == 0
                                ? null
                                : useTimestampOrder
                                    ? new TimestampTzValue(baseTime.AddSeconds(ord * 15))
                                    : (long)ord;
                            object val = useFloatingPointValues
                                ? (rng.Next(-200, 400) / 8.0) + (rng.Next(0, 1000) * 1e-9)
                                : (long)rng.Next(-20, 40);
                            string label = $"v_{rng.Next(0, 12)}";
                            var row = new object?[] { k0, k1, o0, val, label };
                            liveRows.Add(row);
                            batch.Add((row, 1));
                        }
                    }

                    await directOp.SendAsync(CreateMessage(batch, 5));
                    await tier2Op.SendAsync(CreateMessage(batch, 5));
                    await stagedOp.SendAsync(CreateMessage(batch, 5));
                }

                var wm = new Watermark(ImmutableDictionary<string, AbstractWatermarkValue>.Empty.Add("src", LongWatermarkValue.Create(wave)));
                await directOp.SendAsync(wm);
                await tier2Op.SendAsync(wm);
                await stagedOp.SendAsync(wm);

                await DrainUntil<Watermark>(directOut, directState);
                await DrainUntil<Watermark>(tier2Out, tier2State);
                await DrainUntil<Watermark>(stagedOut, stagedState);

                AssertSameMultiset(directState, tier2State, $"seed={seed} wave={wave} tier2");
                AssertSameMultiset(directState, stagedState, $"seed={seed} wave={wave} staged");

                if (wave % 2 == 0)
                {
                    var cp = new Checkpoint(cpId - 1, cpId, cpId);
                    cpId++;
                    await directOp.SendAsync(cp);
                    await tier2Op.SendAsync(cp);
                    await stagedOp.SendAsync(cp);

                    await DrainUntil<Checkpoint>(directOut, directState);
                    await DrainUntil<Checkpoint>(tier2Out, tier2State);
                    await DrainUntil<Checkpoint>(stagedOut, stagedState);

                    await directSm.CheckpointAsync();
                    await tier2Sm.CheckpointAsync();
                    await stagedSm.CheckpointAsync();

                    Assert.Empty(directFailures);
                    Assert.Empty(tier2Failures);
                    Assert.Empty(stagedFailures);

                    AssertSameMultiset(directState, tier2State, $"seed={seed} cp={cpId - 1} tier2");
                    AssertSameMultiset(directState, stagedState, $"seed={seed} cp={cpId - 1} staged");
                }
            }

            Assert.True(rowsPerBatch < 64, "Direct reference batches must remain below DeferredInsertBuffer.MinRowsForSignal so Tier-2 never latches.");
            Assert.Equal(0L, directOp.StagedSwapsCount);
            Assert.Equal(0L, tier2Op.StagedSwapsCount);
            Assert.True(stagedOp.StagedSwapsCount >= 1, "Expected staged operator to perform staged swaps during differential run.");
            if (stagedOp.StagedMatchesTreeOrderForTests)
            {
                Assert.True(stagedOp.PreSortedSkipCountForTests > 0, "Expected ASC staged operator to execute the pre-sorted identity-skip branch.");
            }
            else
            {
                Assert.Equal(0L, stagedOp.PreSortedSkipCountForTests);
            }
        }

        [Theory]
        [InlineData(101)]
        [InlineData(202)]
        [InlineData(303)]
        public async Task MultiKeyAscRowNumberSumAvgLagLeadDifferentialMatchesDirect(int seed)
        {
            var relation = new ConsistentPartitionWindowRelation()
            {
                Input = Read("src", 5),
                PartitionBy = new List<Expression>() { Field(0), Field(1) },
                OrderBy = new List<SortField>() { SortBy(2, SortDirection.SortDirectionAscNullsFirst) },
                WindowFunctions = new List<WindowFunction>()
                {
                    RowNumberFunc(),
                    SumFunc(3),
                    AvgFunc(3),
                    LagFunc(3),
                    LeadFunc(3)
                }
            };

            await RunDifferential(relation, seed, waves: 5, batchesPerWave: 5, rowsPerBatch: 35, partSpace: 12, orderSpace: 25, useFloatingPointValues: seed == 202);
        }

        [Theory]
        [InlineData(404)]
        [InlineData(505)]
        [InlineData(606)]
        public async Task DescNullsLastMinByMaxByDifferentialMatchesDirect(int seed)
        {
            var relation = new ConsistentPartitionWindowRelation()
            {
                Input = Read("src", 5),
                PartitionBy = new List<Expression>() { Field(0) },
                OrderBy = new List<SortField>() { SortBy(2, SortDirection.SortDirectionDescNullsLast) },
                WindowFunctions = new List<WindowFunction>()
                {
                    RowNumberFunc(),
                    MinByFunc(4, 3),
                    MaxByFunc(4, 3)
                }
            };

            await RunDifferential(relation, seed, waves: 5, batchesPerWave: 5, rowsPerBatch: 35, partSpace: 15, orderSpace: 25);
        }

        [Theory]
        [InlineData(707)]
        [InlineData(808)]
        public async Task EmitOnlyWithinMaxRowNumberTopOneDifferentialMatchesDirect(int seed)
        {
            var relation = new ConsistentPartitionWindowRelation()
            {
                Input = Read("src", 5),
                PartitionBy = new List<Expression>() { Field(0) },
                OrderBy = new List<SortField>() { SortBy(2, SortDirection.SortDirectionDescNullsLast) },
                WindowFunctions = new List<WindowFunction>()
                {
                    RowNumberFunc(maxRowNumber: 1, emitOnlyWithinMax: true)
                },
                Emit = new List<int>() { 0, 2, 3, 4 }
            };

            await RunDifferential(relation, seed, waves: 6, batchesPerWave: 5, rowsPerBatch: 40, partSpace: 20, orderSpace: 30);
        }

        [Theory]
        [InlineData(909)]
        public async Task LastValueSurrogateKeyAndSessionWindowDifferentialMatchesDirect(int seed)
        {
            var relation = new ConsistentPartitionWindowRelation()
            {
                Input = Read("src", 5),
                PartitionBy = new List<Expression>() { Field(0) },
                OrderBy = new List<SortField>() { SortBy(2, SortDirection.SortDirectionAscNullsFirst) },
                WindowFunctions = new List<WindowFunction>()
                {
                    LastValueFunc(4),
                    SurrogateKeyInt64Func(),
                    SessionWindowFunc(gapSeconds: 30)
                }
            };

            await RunDifferential(relation, seed, waves: 5, batchesPerWave: 5, rowsPerBatch: 35, partSpace: 12, orderSpace: 20, useTimestampOrder: true);
        }
    }
}
