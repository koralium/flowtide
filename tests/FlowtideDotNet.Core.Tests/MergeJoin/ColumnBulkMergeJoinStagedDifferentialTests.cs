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
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.MergeJoin
{
    public class ColumnBulkMergeJoinStagedDifferentialTests : OperatorTestBase, IDisposable, IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-mergejoin-staged-diff", Guid.NewGuid().ToString("N"));
        private readonly List<ColumnBulkMergeJoin> _operators = new List<ColumnBulkMergeJoin>();
        private readonly List<FileCachePersistentStorage> _storages = new List<FileCachePersistentStorage>();

        protected override StateManagerOptions CreateStateManagerOptions()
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

        private static FieldReference Field(int index)
        {
            return new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = index } };
        }

        // Three columns per side, keys on the first two
        private static MergeJoinRelation Join(JoinType type, List<JoinComparisonType>? comparisonTypes = null, Expression? postJoinFilter = null)
        {
            return new MergeJoinRelation()
            {
                Type = type,
                Left = Read("left", 3),
                Right = Read("right", 3),
                LeftKeys = new List<FieldReference>() { Field(0), Field(1) },
                RightKeys = new List<FieldReference>() { Field(3), Field(4) },
                ComparisonTypes = comparisonTypes,
                PostJoinFilter = postJoinFilter
            };
        }

        private async Task<(ColumnBulkMergeJoin op, BufferBlock<IStreamEvent> output)> Start(
            MergeJoinRelation relation,
            bool staged,
            bool deferEveryBatch = false)
        {
            var op = ColumnBulkMergeJoin.Create(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            });
            op.StagedTreeBufferingOverride = staged;
            op.StageEveryBatchForTests = staged;
            op.DeferEveryBatchForTests = deferEveryBatch;
            op.StagedTreeMinSwapBytesOverride = 512;
            op.StagedTreeDrainPagesOverride = 1;
            _operators.Add(op);
            var output = new BufferBlock<IStreamEvent>();
            op.LinkTo(output, new DataflowLinkOptions());
            await InitializeOperator(op);
            return (op, output);
        }

        private static StreamMessage<StreamEventBatch> CreateMessage(IReadOnlyList<(object?[] row, int weight)> rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            var cols = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                cols[c] = Column.Create(allocator);
            }
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                weights.Add(rows[i].weight);
                iterations.Add(0);
                for (int c = 0; c < 3; c++)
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
                    else
                    {
                        cols[c].Add(new StringValue((string)val));
                    }
                }
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols)));
            batch.Data.Rent(1);
            return new StreamMessage<StreamEventBatch>(batch, 1);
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
                    parts[c] = container.IsNull ? "null" : container.Type switch
                    {
                        ArrowTypeId.Int64 => container.AsLong.ToString(),
                        ArrowTypeId.Boolean => container.AsBool ? "true" : "false",
                        _ => container.AsString.ToString()
                    };
                }
                string key = string.Join("|", parts);
                long next = (actual.TryGetValue(key, out long cur) ? cur : 0) + batch.Data.Weights[r];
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

        private static async Task DrainUntilCheckpoint(ColumnBulkMergeJoin op, BufferBlock<IStreamEvent> output, Dictionary<string, long> actual, long checkpointId)
        {
            var cp = new Checkpoint(checkpointId - 1, checkpointId, checkpointId);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }
            while (true)
            {
                var receive = output.ReceiveAsync(TimeSpan.FromSeconds(30));
                if (await Task.WhenAny(receive, op.Completion) != receive)
                {
                    await op.Completion;
                    throw new InvalidOperationException("Operator completed before checkpoint.");
                }
                var ev = await receive;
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
                else if (ev is Checkpoint)
                {
                    break;
                }
            }
        }

        private Task<List<Dictionary<string, long>>> Run(MergeJoinRelation relation, int seed, bool staged, bool nullSecondKey = true, bool nullFirstKey = true)
            => RunRounds(relation, BuildRounds(seed, nullSecondKey, nullFirstKey), staged);

        private async Task<List<Dictionary<string, long>>> RunRounds(
            MergeJoinRelation relation,
            List<(List<(object?[] row, int weight)> left, List<(object?[] row, int weight)> right)> rounds,
            bool staged)
        {
            var (op, output) = await Start(relation, staged);
            var snapshots = new List<Dictionary<string, long>>();
            var actual = new Dictionary<string, long>();
            long cp = 1;
            for (int r = 0; r < rounds.Count; r++)
            {
                await op.Targets[0].SendAsync(CreateMessage(rounds[r].left));
                await op.Targets[1].SendAsync(CreateMessage(rounds[r].right));
                if (r % 3 == 2)
                {
                    await DrainUntilCheckpoint(op, output, actual, cp++);
                    snapshots.Add(new Dictionary<string, long>(actual));
                }
            }
            if (staged)
            {
                Assert.True(op.StagedSwapsCount >= 2, $"Staged run never drained a staged tree ({op.StagedSwapsCount} swaps)");
            }
            else
            {
                Assert.Equal(0, op.StagedSwapsCount);
            }
            Assert.False(op.HasDeferredRows);
            return snapshots;
        }

        // Same seed gives the same rounds with nulls, duplicates, and retractions of present rows
        private static List<(List<(object?[] row, int weight)> left, List<(object?[] row, int weight)> right)> BuildRounds(int seed, bool nullSecondKey, bool nullFirstKey = true)
        {
            var rng = new Random(seed);
            var present = new[] { new Dictionary<string, (object?[] row, int weight)>(), new Dictionary<string, (object?[] row, int weight)>() };
            var rounds = new List<(List<(object?[] row, int weight)>, List<(object?[] row, int weight)>)>();
            for (int round = 0; round < 12; round++)
            {
                var sides = new[] { new List<(object?[] row, int weight)>(), new List<(object?[] row, int weight)>() };
                for (int side = 0; side < 2; side++)
                {
                    for (int i = 0; i < 60; i++)
                    {
                        var live = present[side];
                        if (round >= 3 && live.Count > 0 && rng.Next(0, 4) == 0)
                        {
                            var victim = live.ElementAt(rng.Next(0, live.Count));
                            sides[side].Add((victim.Value.row, -1));
                            int left = victim.Value.weight - 1;
                            if (left == 0) live.Remove(victim.Key); else live[victim.Key] = (victim.Value.row, left);
                            continue;
                        }
                        object? k1 = nullFirstKey && rng.Next(0, 10) == 0 ? null : (object)(long)rng.Next(0, 6);
                        object? k2 = nullSecondKey && rng.Next(0, 10) == 0 ? null : (object)(long)rng.Next(0, 4);
                        string v = $"{(side == 0 ? "l" : "r")}_{rng.Next(0, 5)}_" + new string(side == 0 ? 'a' : 'b', 40);
                        var row = new object?[] { k1, k2, v };
                        string id = $"{k1}|{k2}|{v}";
                        sides[side].Add((row, 1));
                        live[id] = (row, (live.TryGetValue(id, out var cur) ? cur.weight : 0) + 1);
                    }
                }
                rounds.Add((sides[0], sides[1]));
            }
            return rounds;
        }

        [Theory]
        [InlineData(JoinType.Inner, 11)]
        [InlineData(JoinType.Left, 12)]
        [InlineData(JoinType.Right, 13)]
        [InlineData(JoinType.Outer, 14)]
        [InlineData(JoinType.LeftMark, 15)]
        public async Task StagedMatchesUnstagedWithNullsDuplicatesAndTwoColumnKeys(JoinType joinType, int seed)
        {
            var oracle = await Run(Join(joinType), seed, staged: false);
            var staged = await Run(Join(joinType), seed, staged: true);
            AssertSameSnapshots(oracle, staged);
        }

        [Theory]
        [InlineData(JoinType.Inner, 21)]
        [InlineData(JoinType.Left, 22)]
        [InlineData(JoinType.Right, 23)]
        [InlineData(JoinType.Outer, 24)]
        [InlineData(JoinType.LeftMark, 25)]
        public async Task StagedRangeJoinMatchesUnstagedAcrossJoinTypesAndRetractions(JoinType joinType, int seed)
        {
            var types = new List<JoinComparisonType>() { JoinComparisonType.Equal, JoinComparisonType.LessThanOrEqual };
            var oracle = await Run(Join(joinType, types), seed, staged: false, nullSecondKey: false);
            var staged = await Run(Join(joinType, types), seed, staged: true, nullSecondKey: false);
            AssertSameSnapshots(oracle, staged);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task MixedStagedLeftAndDirectOrDeferredRightMatchesUnstaged(bool deferRight)
        {
            var relation = Join(JoinType.Outer);
            var rounds = BuildRounds(31, nullSecondKey: true);
            if (deferRight)
            {
                // Pad round 0's right batch past DeferredInsertBuffer's InitialRowCap (1,000) so Tier-2 flushes while left drain holds _l1Lock
                var paddedRight = new List<(object?[] row, int weight)>(rounds[0].right);
                for (int i = 0; i < 1_024; i++)
                {
                    object? k1 = (i % 10 == 0) ? null : (object)(long)(i % 6);
                    object? k2 = (i % 8 == 0) ? null : (object)(long)(i % 4);
                    paddedRight.Add((new object?[] { k1, k2, $"r_pad_{i}" }, 1));
                }
                rounds[0] = (rounds[0].left, paddedRight);
            }
            var oracle = await RunRounds(relation, rounds, staged: false);

            var (op, output) = await Start(relation, staged: false);
            // No idle drain beside the test's own calls
            op.CoordinatorForTests.NullableIdleFlushMsOverride = 600_000;
            op.StagedTreeBufferingOverride = true;
            op.StagedTreeMinSwapBytesOverride = 512;
            op.StagedTreeDrainPagesOverride = 1;

            using var releaseLeftDrain = new ManualResetEventSlim(false);
            int leftDrainCalls = 0;
            bool leftDrainReleased = false;
            var leftDrainParked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            op.StagedDrainChunkHookForTests = side =>
            {
                if (side == 0 && Interlocked.Increment(ref leftDrainCalls) == 1)
                {
                    leftDrainParked.TrySetResult();
                    leftDrainReleased = releaseLeftDrain.Wait(TimeSpan.FromSeconds(10));
                }
            };
            op.L1LockContendedHookForTests = () => releaseLeftDrain.Set();

            var snapshots = new List<Dictionary<string, long>>();
            var actual = new Dictionary<string, long>();
            long cp = 1;
            try
            {
                for (int r = 0; r < rounds.Count; r++)
                {
                    // Stage left (do NOT checkpoint before right so right overlaps the live left drain via ProcessWithL1Lock!)
                    op.StageEveryBatchForTests = true;
                    op.DeferEveryBatchForTests = false;
                    await StageDirect(op, 0, rounds[r].left, actual);
                    if (r == 0)
                    {
                        await leftDrainParked.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        Assert.True(op.IsStagedDrainingForTests(0));
                    }

                    // Send right directly or via Tier-2 while left drain is active
                    op.StageEveryBatchForTests = false;
                    op.DeferEveryBatchForTests = deferRight;
                    await StageDirect(op, 1, rounds[r].right, actual);

                    if (r % 3 == 2)
                    {
                        releaseLeftDrain.Set();
                        await DrainUntilCheckpoint(op, output, actual, cp++);
                        snapshots.Add(new Dictionary<string, long>(actual));
                    }
                }
            }
            finally
            {
                releaseLeftDrain.Set();
            }
            Assert.True(leftDrainReleased, "Left drain gate timed out instead of being released by right contention");
            Assert.True(op.L1LockContentionsForTests >= 1, "Expected right direct/deferred input to contend on _l1Lock during active left drain");
            Assert.True(op.StagedSwapsCount >= 2);
            Assert.False(op.HasDeferredRows);
            AssertSameSnapshots(oracle, snapshots);
        }

        private static async Task StageDirect(ColumnBulkMergeJoin op, int targetId, IReadOnlyList<(object?[] row, int weight)> rows, Dictionary<string, long> actual)
        {
            var msg = CreateMessage(rows);
            try
            {
                await Task.Run(async () =>
                {
                    await foreach (var part in op.OnRecieve(targetId, msg.Data, 0))
                    {
                        part.Rent(1);
                        try
                        {
                            Accumulate(part, actual);
                        }
                        finally
                        {
                            part.Return();
                        }
                    }
                }).WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                msg.Data.Data.Return();
            }
        }

        [Fact]
        public async Task PostJoinFilterStagedMatchesUnstaged()
        {
            // Compare key column 0 (values 0..5) against right key column 1 (values 0..3) so ~1/6 of key-matched rows (k1 == k2) are rejected
            var postFilter = new ScalarFunction()
            {
                ExtensionUrn = FlowtideDotNet.Substrait.FunctionExtensions.FunctionsComparison.Urn,
                ExtensionName = FlowtideDotNet.Substrait.FunctionExtensions.FunctionsComparison.NotEqual,
                Arguments = new List<Expression>() { Field(0), Field(4) }
            };
            var relation = Join(JoinType.Outer, postJoinFilter: postFilter);
            var unfiltered = await Run(Join(JoinType.Outer), seed: 41, staged: false);
            var oracle = await Run(relation, seed: 41, staged: false);
            var staged = await Run(relation, seed: 41, staged: true);
            Assert.NotEqual(unfiltered[^1], oracle[^1]);
            AssertSameSnapshots(oracle, staged);
        }

        [Fact]
        public async Task RangeFirstLessThanStagedMatchesUnstaged()
        {
            var relation = new MergeJoinRelation()
            {
                Type = JoinType.Outer,
                Left = Read("left", 3),
                Right = Read("right", 3),
                LeftKeys = new List<FieldReference>() { Field(0) },
                RightKeys = new List<FieldReference>() { Field(3) },
                ComparisonTypes = new List<JoinComparisonType>() { JoinComparisonType.LessThan }
            };
            var oracle = await Run(relation, seed: 51, staged: false, nullSecondKey: false, nullFirstKey: false);
            var staged = await Run(relation, seed: 51, staged: true, nullSecondKey: false, nullFirstKey: false);
            AssertSameSnapshots(oracle, staged);
        }

        private static void AssertSameSnapshots(List<Dictionary<string, long>> oracle, List<Dictionary<string, long>> staged)
        {
            Assert.Equal(oracle.Count, staged.Count);
            for (int s = 0; s < oracle.Count; s++)
            {
                var missing = oracle[s].Where(kv => !staged[s].TryGetValue(kv.Key, out var w) || w != kv.Value).Select(kv => $"{kv.Key}={kv.Value}").Take(5).ToList();
                var extra = staged[s].Where(kv => !oracle[s].ContainsKey(kv.Key)).Select(kv => $"{kv.Key}={kv.Value}").Take(5).ToList();
                Assert.True(missing.Count == 0 && extra.Count == 0,
                    $"Checkpoint {s + 1}: staged output differs from unstaged. Missing/different: [{string.Join(", ", missing)}] Extra: [{string.Join(", ", extra)}]");
            }
        }
    }
}
