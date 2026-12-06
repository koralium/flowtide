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
using FlowtideDotNet.Core.Operators.Aggregate.Bulk;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Immutable;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Aggregate
{
    public class BulkAggregateStagedDifferentialTests : OperatorTestBase, IDisposable, IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-agg-staged-diff", Guid.NewGuid().ToString("N"));
        private readonly List<BulkAggregateOperator> _operators = new List<BulkAggregateOperator>();
        private readonly List<StateManagerSync<StreamState>> _stateManagers = new List<StateManagerSync<StreamState>>();
        private readonly List<Meter> _meters = new List<Meter>();
        private readonly List<StreamMemoryManager> _memoryManagers = new List<StreamMemoryManager>();
        private readonly List<FileCachePersistentStorage> _storages = new List<FileCachePersistentStorage>();

        private StateManagerOptions CreateIsolatedStateManagerOptions()
        {
            var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/persistent_{Guid.NewGuid():N}" });
            _storages.Add(storage);
            return new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/tmp_{Guid.NewGuid():N}" },
                DefaultBPlusTreePageSizeBytes = 1024
            };
        }

        public Task InitializeAsync() => Task.CompletedTask;

        public async Task DisposeAsync()
        {
            foreach (var op in _operators)
            {
                await op.DisposeAsync();
            }
        }

        void IDisposable.Dispose()
        {
            foreach (var sm in _stateManagers)
            {
                sm.Dispose();
            }
            _stateManagers.Clear();
            foreach (var mm in _memoryManagers)
            {
                mm.Dispose();
            }
            _memoryManagers.Clear();
            foreach (var meter in _meters)
            {
                meter.Dispose();
            }
            _meters.Clear();
            Dispose();
            foreach (var storage in _storages)
            {
                storage.Dispose();
            }
            try
            {
                if (Directory.Exists(_directory))
                {
                    Directory.Delete(_directory, true);
                }
            }
            catch (IOException)
            {
            }
        }

        private static ReadRelation Read(string name, int columns)
        {
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = new List<string>() { name } },
                BaseSchema = new NamedStruct()
                {
                    Names = Enumerable.Range(0, columns).Select(x => "c" + x).ToList(),
                    Struct = new Struct() { Types = Enumerable.Range(0, columns).Select(_ => (SubstraitBaseType)new AnyType()).ToList() }
                }
            };
        }

        private static DirectFieldReference Field(int index)
        {
            return new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = index } };
        }

        private async Task<(BulkAggregateOperator op, BufferBlock<IStreamEvent> output)> Start(
            AggregateRelation relation,
            bool staged,
            bool deferEveryBatch = false)
        {
            var op = new BulkAggregateOperator(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            })
            {
                StagedTreeBufferingOverride = staged,
                StageEveryBatchForTests = staged,
                DeferEveryBatchForTests = deferEveryBatch,
                StagedTreeMinSwapBytesOverride = 512,
                StagedTreeDrainPagesOverride = 1
            };
            _operators.Add(op);
            var output = new BufferBlock<IStreamEvent>();
            op.LinkTo(output, new DataflowLinkOptions());

            string streamName = $"diff_{_stateManagers.Count}";
            op.Setup(streamName, "1");
            op.CreateBlock();
            op.Link();

            var smMeter = new Meter($"sm_{streamName}");
            _meters.Add(smMeter);
            var sm = new StateManagerSync<StreamState>(CreateIsolatedStateManagerOptions(), NullLoggerFactory.Instance, smMeter, streamName, GlobalMemoryManager.Instance);
            _stateManagers.Add(sm);
            await sm.InitializeAsync();

            var memMgr = new StreamMemoryManager(streamName);
            _memoryManagers.Add(memMgr);
            var streamMetrics = new StreamMetrics(streamName);
            var vh = new VertexHandler(
                streamName,
                "1",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                streamMetrics.GetOrCreateVertexMeter("1", () => ""),
                sm.GetOrCreateClient("1"),
                NullLoggerFactory.Instance,
                memMgr.CreateOperatorMemoryManager("1"),
                (_, _) => Task.CompletedTask);
            await op.Initialize("1", 0, 0, vh, null);
            return (op, output);
        }

        private static StreamMessage<StreamEventBatch> CreateMessage(IReadOnlyList<(object?[] row, int weight)> rows, int columnCount)
        {
            var allocator = GlobalMemoryManager.Instance;
            var cols = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                cols[c] = Column.Create(allocator);
            }
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                weights.Add(rows[i].weight);
                iterations.Add(0);
                for (int c = 0; c < columnCount; c++)
                {
                    object? val = rows[i].row[c];
                    if (val == null)
                    {
                        cols[c].Add(NullValue.Instance);
                    }
                    else if (val is long l)
                    {
                        cols[c].Add(new Int64Value(l));
                    }
                    else if (val is double d)
                    {
                        cols[c].Add(new DoubleValue(d));
                    }
                    else if (val is string s)
                    {
                        cols[c].Add(new StringValue(s));
                    }
                    else
                    {
                        throw new NotSupportedException($"Unsupported value type: {val.GetType()}");
                    }
                }
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols)));
            batch.Data.Rent(1);
            return new StreamMessage<StreamEventBatch>(batch, 1);
        }

        private static string FormatValue(IDataValue value)
        {
            if (value.IsNull)
            {
                return "null";
            }
            if (value.Type == ArrowTypeId.List)
            {
                var list = value.AsList;
                var items = new string[list.Count];
                for (int i = 0; i < list.Count; i++)
                {
                    items[i] = FormatValue(list.GetAt(i));
                }
                return "[" + string.Join(",", items) + "]";
            }
            return value.Type switch
            {
                ArrowTypeId.Int64 => value.AsLong.ToString(),
                ArrowTypeId.Double => value.AsDouble.ToString("G12"),
                ArrowTypeId.Decimal128 => value.AsDecimal.ToString(),
                ArrowTypeId.String => value.AsString.ToString(),
                _ => value.ToString() ?? string.Empty
            };
        }

        private static void Accumulate(StreamEventBatch batch, Dictionary<string, long> actual)
        {
            var data = batch.Data.EventBatchData;
            var container = new DataValueContainer();
            for (int r = 0; r < batch.Data.Count; r++)
            {
                var parts = new string[data.Columns.Count];
                for (int c = 0; c < data.Columns.Count; c++)
                {
                    data.Columns[c].GetValueAt(r, container, default);
                    parts[c] = FormatValue(container);
                }
                string key = string.Join("|", parts);
                int w = batch.Data.Weights[r];
                actual.TryGetValue(key, out long prev);
                long next = prev + w;
                if (next == 0)
                {
                    actual.Remove(key);
                }
                else
                {
                    actual[key] = next;
                }
            }
        }

        private static async Task DrainUntil<TStop>(BufferBlock<IStreamEvent> output, Dictionary<string, long> actual)
            where TStop : IStreamEvent
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            while (true)
            {
                var ev = await output.ReceiveAsync(cts.Token);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    try
                    {
                        Accumulate(msg.Data, actual);
                    }
                    finally
                    {
                        msg.Data.Data.Return();
                    }
                }
                else if (ev is TStop)
                {
                    return;
                }
            }
        }

        private static void AssertSameMultiset(Dictionary<string, long> expected, Dictionary<string, long> actual, string context)
        {
            Assert.True(expected.Count == actual.Count,
                $"{context}: count mismatch expected={expected.Count} actual={actual.Count}");
            foreach (var kvp in expected)
            {
                Assert.True(actual.TryGetValue(kvp.Key, out long got) && got == kvp.Value,
                    $"{context}: mismatch for key '{kvp.Key}' expected={kvp.Value} actual={(actual.TryGetValue(kvp.Key, out long a) ? a.ToString() : "<missing>")}");
            }
        }

        private static List<List<(object?[] row, int weight)>> GenerateWorkload(int seed, int waves, int batchesPerWave, int rowsPerBatch, int keySpace)
        {
            var rng = new Random(seed);
            var activeRows = new List<object?[]>();
            var allBatches = new List<List<(object?[] row, int weight)>>();

            for (int w = 0; w < waves; w++)
            {
                for (int b = 0; b < batchesPerWave; b++)
                {
                    var batch = new List<(object?[] row, int weight)>(rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        int opKind = rng.Next(100);
                        if (opKind < 30 && activeRows.Count > 0)
                        {
                            // Retract an existing row
                            int idx = rng.Next(activeRows.Count);
                            var row = activeRows[idx];
                            activeRows[idx] = activeRows[^1];
                            activeRows.RemoveAt(activeRows.Count - 1);
                            batch.Add((row, -1));
                        }
                        else if (opKind < 40 && activeRows.Count > 0)
                        {
                            // Duplicate an existing row (tests +1/+1 merging)
                            var row = activeRows[rng.Next(activeRows.Count)];
                            activeRows.Add(row);
                            batch.Add((row, 1));
                        }
                        else
                        {
                            // Fresh insert with occasional NULL keys and NULL values
                            object? k1 = rng.Next(12) == 0 ? null : (long)rng.Next(0, keySpace);
                            object? k2 = rng.Next(10) == 0 ? null : "g" + rng.Next(0, 6);
                            object? val = rng.Next(8) == 0 ? null : (long)rng.Next(-50, 100);
                            object? label = rng.Next(8) == 0 ? null : "s" + rng.Next(0, 12);
                            var row = new object?[] { k1, k2, val, label };
                            activeRows.Add(row);
                            batch.Add((row, 1));
                        }
                    }
                    allBatches.Add(batch);
                }
            }
            return allBatches;
        }

        private async Task RunDifferential(AggregateRelation relation, int seed, int waves, int batchesPerWave, int rowsPerBatch, int keySpace)
        {
            var (directOp, directOut) = await Start(relation, staged: false, deferEveryBatch: false);
            var (stagedOp, stagedOut) = await Start(relation, staged: true, deferEveryBatch: false);
            var (deferOp, deferOut) = await Start(relation, staged: false, deferEveryBatch: true);

            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();
            var deferState = new Dictionary<string, long>();

            var workload = GenerateWorkload(seed, waves, batchesPerWave, rowsPerBatch, keySpace);
            int idx = 0;
            for (int w = 0; w < waves; w++)
            {
                for (int b = 0; b < batchesPerWave; b++)
                {
                    var batch = workload[idx++];
                    await directOp.SendAsync(CreateMessage(batch, 4));
                    await stagedOp.SendAsync(CreateMessage(batch, 4));
                    await deferOp.SendAsync(CreateMessage(batch, 4));

                    // Interleave a checkpoint mid-wave
                    if (b == batchesPerWave / 2)
                    {
                        var cp = new Checkpoint(w * 10 + 1, w * 10 + 2, 1);
                        await directOp.SendAsync(cp);
                        await stagedOp.SendAsync(cp);
                        await deferOp.SendAsync(cp);
                        await DrainUntil<Checkpoint>(directOut, directState);
                        await DrainUntil<Checkpoint>(stagedOut, stagedState);
                        await DrainUntil<Checkpoint>(deferOut, deferState);
                    }
                }

                var wm = new Watermark(ImmutableDictionary<string, AbstractWatermarkValue>.Empty.Add("src", LongWatermarkValue.Create(w + 1)));
                await directOp.SendAsync(wm);
                await stagedOp.SendAsync(wm);
                await deferOp.SendAsync(wm);
                await DrainUntil<Watermark>(directOut, directState);
                await DrainUntil<Watermark>(stagedOut, stagedState);
                await DrainUntil<Watermark>(deferOut, deferState);

                AssertSameMultiset(directState, stagedState, $"seed={seed} wave={w} staged");
                AssertSameMultiset(directState, deferState, $"seed={seed} wave={w} defer");
            }

            Assert.True(stagedOp.StagedSwapsCount > 0, $"seed={seed}: expected staged swaps to run");
        }

        [Theory]
        [InlineData(101)]
        [InlineData(202)]
        [InlineData(303)]
        public async Task StatelessMeasuresMultiKeyDifferentialMatchesDirect(int seed)
        {
            var filterPositive = new ScalarFunction()
            {
                ExtensionUrn = FunctionsComparison.Urn,
                ExtensionName = FunctionsComparison.GreaterThan,
                Arguments = new List<Expression>() { Field(2), new NumericLiteral() { Value = 0 } }
            };
            var relation = new AggregateRelation()
            {
                Input = Read("src", 4),
                Groupings = new List<AggregateGrouping>()
                {
                    new AggregateGrouping() { GroupingExpressions = new List<Expression>() { Field(0), Field(1) } }
                },
                Measures = new List<AggregateMeasure>()
                {
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsAggregateGeneric.Urn, ExtensionName = FunctionsAggregateGeneric.Count, Arguments = new List<Expression>() } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsAggregateGeneric.Urn, ExtensionName = FunctionsAggregateGeneric.Count, Arguments = new List<Expression>() { Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = new List<Expression>() { Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum0, Arguments = new List<Expression>() { Field(2) }, OutputType = new Int64Type() } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.FlowtideUrn, ExtensionName = FunctionsArithmetic.Average, Arguments = new List<Expression>() { Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = new List<Expression>() { Field(2) } }, Filter = filterPositive }
                }
            };

            await RunDifferential(relation, seed, waves: 5, batchesPerWave: 6, rowsPerBatch: 35, keySpace: 25);
        }

        [Theory]
        [InlineData(404)]
        [InlineData(505)]
        public async Task StatefulMeasuresWithSharedAndPrivateTreesDifferentialMatchesDirect(int seed)
        {
            var filterPositive = new ScalarFunction()
            {
                ExtensionUrn = FunctionsComparison.Urn,
                ExtensionName = FunctionsComparison.GreaterThan,
                Arguments = new List<Expression>() { Field(2), new NumericLiteral() { Value = 0 } }
            };
            var relation = new AggregateRelation()
            {
                Input = Read("src", 4),
                Groupings = new List<AggregateGrouping>()
                {
                    new AggregateGrouping() { GroupingExpressions = new List<Expression>() { Field(0), Field(1) } }
                },
                Measures = new List<AggregateMeasure>()
                {
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.FlowtideUrn, ExtensionName = FunctionsArithmetic.Min, Arguments = new List<Expression>() { Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.FlowtideUrn, ExtensionName = FunctionsArithmetic.Max, Arguments = new List<Expression>() { Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsAggregateGeneric.FlowtideUrn, ExtensionName = FunctionsAggregateGeneric.CountDistinct, Arguments = new List<Expression>() { Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsList.Urn, ExtensionName = FunctionsList.ListAgg, Arguments = new List<Expression>() { Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsString.Urn, ExtensionName = FunctionsString.StringAgg, Arguments = new List<Expression>() { Field(3), new StringLiteral() { Value = "," } } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.FlowtideUrn, ExtensionName = FunctionsArithmetic.MinBy, Arguments = new List<Expression>() { Field(3), Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.FlowtideUrn, ExtensionName = FunctionsArithmetic.MaxBy, Arguments = new List<Expression>() { Field(3), Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.FlowtideUrn, ExtensionName = FunctionsArithmetic.Max, Arguments = new List<Expression>() { Field(2) } }, Filter = filterPositive }
                }
            };

            await RunDifferential(relation, seed, waves: 4, batchesPerWave: 6, rowsPerBatch: 30, keySpace: 20);
        }

        [Theory]
        [InlineData(606)]
        public async Task ZeroMeasureDistinctDifferentialMatchesDirect(int seed)
        {
            var relation = new AggregateRelation()
            {
                Input = Read("src", 4),
                Groupings = new List<AggregateGrouping>()
                {
                    new AggregateGrouping() { GroupingExpressions = new List<Expression>() { Field(0), Field(1) } }
                },
                Measures = new List<AggregateMeasure>()
            };

            await RunDifferential(relation, seed, waves: 5, batchesPerWave: 6, rowsPerBatch: 35, keySpace: 25);
        }

        [Fact]
        public async Task StagedSortPreservesCountDistinctAcrossSignedValueUpdates()
        {
            var relation = new AggregateRelation()
            {
                Input = Read("src", 3),
                Groupings = new List<AggregateGrouping>()
                {
                    new AggregateGrouping() { GroupingExpressions = new List<Expression>() { Field(0) } }
                },
                Measures = new List<AggregateMeasure>()
                {
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsAggregateGeneric.Urn, ExtensionName = FunctionsAggregateGeneric.Count, Arguments = new List<Expression>() } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsAggregateGeneric.FlowtideUrn, ExtensionName = FunctionsAggregateGeneric.CountDistinct, Arguments = new List<Expression>() { Field(1) } } }
                }
            };
            var (directOp, directOut) = await Start(relation, staged: false);
            var (stagedOp, stagedOut) = await Start(relation, staged: true);
            stagedOp.StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024;
            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();

            async Task ApplyWave(IReadOnlyList<(object?[] row, int weight)> rows, long version)
            {
                await directOp.SendAsync(CreateMessage(rows, 3));
                await stagedOp.SendAsync(CreateMessage(rows, 3));
                var watermark = new Watermark(ImmutableDictionary<string, AbstractWatermarkValue>.Empty.Add("src", LongWatermarkValue.Create(version)));
                await directOp.SendAsync(watermark);
                await stagedOp.SendAsync(watermark);
                await DrainUntil<Watermark>(directOut, directState);
                await DrainUntil<Watermark>(stagedOut, stagedState);
            }

            await ApplyWave(new (object?[] row, int weight)[] { (new object?[] { "h", 0L, "seed" }, 1) }, 1);
            AssertSameMultiset(directState, stagedState, "signed_distinct_seed");

            // Three equal projected keys retain input order in both direct sorting passes.
            // Staging sorts the raw payload first, moving the +3 behind the two retractions.
            var wave = new (object?[] row, int weight)[]
            {
                (new object?[] { "h", 5L, "z" }, 3),
                (new object?[] { "h", 5L, "a" }, -1),
                (new object?[] { "h", 5L, "b" }, -1)
            };
            await ApplyWave(wave, 2);
            Assert.Equal(1L, directState["h|2|2"]);
            Assert.True(stagedOp.StagedSwapsCount >= 2);
            AssertSameMultiset(directState, stagedState, "signed_distinct_raw_sort");
        }

        [Fact]
        public async Task SurrogateKeyAndRetractionFirstLiveUpdatesMatchDirectAcrossChunkBoundaries()
        {
            var relation = new AggregateRelation()
            {
                Input = Read("src", 4),
                Groupings = new List<AggregateGrouping>()
                {
                    new AggregateGrouping() { GroupingExpressions = new List<Expression>() { Field(0) } }
                },
                Measures = new List<AggregateMeasure>()
                {
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsAggregateGeneric.Urn, ExtensionName = FunctionsAggregateGeneric.Count, Arguments = new List<Expression>() } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = new List<Expression>() { Field(2) } } },
                    new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsAggregateGeneric.FlowtideUrn, ExtensionName = FunctionsAggregateGeneric.SurrogateKeyInt64, Arguments = new List<Expression>() } }
                }
            };

            var (directOp, directOut) = await Start(relation, staged: false, deferEveryBatch: false);
            var (stagedOp, stagedOut) = await Start(relation, staged: true, deferEveryBatch: false);
            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();

            string padA = "a" + new string('x', 80);
            string padB = "b" + new string('y', 80);

            // Wave 1: seed 80 groups plus retraction-first negative group 999
            var wave1 = new List<(object?[] row, int weight)>();
            for (long k = 0; k < 80; k++)
            {
                wave1.Add((new object?[] { k, padA, 10L, "s1" }, 1));
            }
            wave1.Add((new object?[] { 999L, padA, 50L, "s1" }, -1));

            await directOp.SendAsync(CreateMessage(wave1, 4));
            await stagedOp.SendAsync(CreateMessage(wave1, 4));
            var wm1 = new Watermark(ImmutableDictionary<string, AbstractWatermarkValue>.Empty.Add("src", LongWatermarkValue.Create(1)));
            await directOp.SendAsync(wm1);
            await stagedOp.SendAsync(wm1);
            await DrainUntil<Watermark>(directOut, directState);
            await DrainUntil<Watermark>(stagedOut, stagedState);
            AssertSameMultiset(directState, stagedState, "surrogate_wave1");

            // Wave 2: update every live group in one batch and resolve retraction-first group 999 with +30 and +50
            var wave2 = new List<(object?[] row, int weight)>();
            for (long k = 0; k < 80; k++)
            {
                wave2.Add((new object?[] { k, padA, 10L, "s1" }, -1));
                wave2.Add((new object?[] { k, padB, 25L, "s2" }, 1));
            }
            wave2.Add((new object?[] { 999L, padA, 30L, "s1" }, 1));
            wave2.Add((new object?[] { 999L, padB, 50L, "s2" }, 1));

            await directOp.SendAsync(CreateMessage(wave2, 4));
            await stagedOp.SendAsync(CreateMessage(wave2, 4));
            var wm2 = new Watermark(ImmutableDictionary<string, AbstractWatermarkValue>.Empty.Add("src", LongWatermarkValue.Create(2)));
            await directOp.SendAsync(wm2);
            await stagedOp.SendAsync(wm2);
            await DrainUntil<Watermark>(directOut, directState);
            await DrainUntil<Watermark>(stagedOut, stagedState);
            AssertSameMultiset(directState, stagedState, "surrogate_wave2");
            Assert.True(stagedOp.StagedSwapsCount > 0);
        }
    }
}
