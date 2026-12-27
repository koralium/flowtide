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
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.MultiJoin
{
    [Collection(nameof(MultiJoinAllocationCollection))]
    public class MultiJoinSecondaryBEpsilonStagingTests : OperatorTestBase, IDisposable, IAsyncLifetime
    {
        private readonly BufferBlock<IStreamEvent> _outputBlock = new BufferBlock<IStreamEvent>();
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-mj-sec-beps-tests", Guid.NewGuid().ToString("N"));
        private readonly List<MultiJoinOperator> _operators = new List<MultiJoinOperator>();
        private IPersistentStorage? _storage;
        private bool _useReservoirStorage;
        private int? _cachePageCount;
        private int? _pageSizeBytes;
        // Set by tests that need one tree shape
        private FlowtideDotNet.Storage.Tree.SeparatorMode? _separatorMode;
        // False where a test needs the many leaves of splits in half
        private bool _inOrderLeafSplits = true;
        private Func<IFileCacheFactory, IFileCacheFactory>? _wrapFileCacheFactory;

        private sealed class CountingAllocator : IMemoryAllocator
        {
            private long _outstandingBytes;
            private long _totalAllocatedBytes;
            private long _allocationCount;
            private int _remainingBeforeFail = -1;

            public long OutstandingBytes => Volatile.Read(ref _outstandingBytes);
            public long TotalAllocatedBytes => Volatile.Read(ref _totalAllocatedBytes);
            public long AllocationCount => Volatile.Read(ref _allocationCount);

            public void FailAfterAllocations(int allowedCount)
            {
                Volatile.Write(ref _remainingBeforeFail, allowedCount);
            }

            private void CheckFail()
            {
                Interlocked.Increment(ref _allocationCount);
                while (true)
                {
                    int cur = Volatile.Read(ref _remainingBeforeFail);
                    if (cur < 0)
                    {
                        return;
                    }
                    if (cur == 0)
                    {
                        throw new InvalidOperationException("Injected native allocation failure");
                    }
                    if (Interlocked.CompareExchange(ref _remainingBeforeFail, cur - 1, cur) == cur)
                    {
                        return;
                    }
                }
            }

            private sealed class TrackedOwner : IMemoryOwner<byte>
            {
                private readonly CountingAllocator _owner;
                public IMemoryOwner<byte> Inner;
                public int TrackedSize;
                private int _disposed;

                public TrackedOwner(CountingAllocator owner, IMemoryOwner<byte> inner, int size)
                {
                    _owner = owner;
                    Inner = inner;
                    TrackedSize = size;
                }

                public Memory<byte> Memory => Inner.Memory;

                public void Dispose()
                {
                    if (Interlocked.Exchange(ref _disposed, 1) == 0)
                    {
                        Interlocked.Add(ref _owner._outstandingBytes, -TrackedSize);
                        Inner.Dispose();
                    }
                }
            }

            public IMemoryOwner<byte> Allocate(int size, int alignment)
            {
                CheckFail();
                var inner = GlobalMemoryManager.Instance.Allocate(size, alignment);
                Interlocked.Add(ref _totalAllocatedBytes, size);
                Interlocked.Add(ref _outstandingBytes, size);
                return new TrackedOwner(this, inner, size);
            }

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
            {
                CheckFail();
                if (memory is TrackedOwner tracked)
                {
                    var newInner = GlobalMemoryManager.Instance.Realloc(tracked.Inner, size, alignment);
                    int delta = size - tracked.TrackedSize;
                    tracked.Inner = newInner;
                    tracked.TrackedSize = size;
                    if (delta > 0)
                    {
                        Interlocked.Add(ref _totalAllocatedBytes, delta);
                    }
                    Interlocked.Add(ref _outstandingBytes, delta);
                    return tracked;
                }
                var reallocated = GlobalMemoryManager.Instance.Realloc(memory, size, alignment);
                Interlocked.Add(ref _totalAllocatedBytes, size);
                Interlocked.Add(ref _outstandingBytes, size);
                return new TrackedOwner(this, reallocated, size);
            }

            public FlowtideMemory AllocateMemory(int size)
            {
                CheckFail();
                var mem = ((IMemoryAllocator)GlobalMemoryManager.Instance).AllocateMemory(size);
                Interlocked.Add(ref _totalAllocatedBytes, mem.Length);
                Interlocked.Add(ref _outstandingBytes, mem.Length);
                return mem;
            }

            public void Realloc(ref FlowtideMemory memory, int size)
            {
                CheckFail();
                int oldLen = memory.Length;
                ((IMemoryAllocator)GlobalMemoryManager.Instance).Realloc(ref memory, size);
                int delta = memory.Length - oldLen;
                if (delta > 0)
                {
                    Interlocked.Add(ref _totalAllocatedBytes, delta);
                }
                Interlocked.Add(ref _outstandingBytes, delta);
            }

            public void Free(ref FlowtideMemory memory)
            {
                int len = memory.Length;
                ((IMemoryAllocator)GlobalMemoryManager.Instance).Free(ref memory);
                Interlocked.Add(ref _outstandingBytes, -len);
            }

            public void RegisterAllocationToMetrics(int size)
            {
                Interlocked.Add(ref _totalAllocatedBytes, size);
                Interlocked.Add(ref _outstandingBytes, size);
            }

            public void RegisterFreeToMetrics(int size)
            {
                Interlocked.Add(ref _outstandingBytes, -size);
            }
        }

        private sealed class OperatorConfig
        {
            public bool Buffering = true;
            public bool StageEvery;
            public long MinSwapBytes = 32L * 1024 * 1024;
            public long MaxBytes;
            public int DrainPages = 32;
            public int MaxPeerCoalesceMs = 150;
            public int? WaveMinMs;
            public int? WaveMaxMs;
            public long? WaveMaxBytes;
            public int? OuterWaveMaxMs;
            public long? OuterWaveMaxBytes;
            public bool ForceStageSecondaries;
            public long? SecondaryMaxBytes;
            public long? SecondaryRootFlushBytes;
            public long? SecondaryL1FlushBytes;
            public int? SecondaryBufferPageBytes;
            public int? SecondaryEmitChunkRows;

            public void Apply(MultiJoinOperator op, MultiJoinPlan plan)
            {
                var counts = new int[plan.Inputs.Count];
                for (int i = 0; i < counts.Length; i++)
                {
                    counts[i] = plan.Inputs[i].SecondaryLayouts.Count;
                }
                Apply(op, counts);
            }

            public void Apply(MultiJoinOperator op, int input0SecondaryCount)
            {
                Apply(op, new[] { input0SecondaryCount });
            }

            public void Apply(MultiJoinOperator op, int[] secondaryCounts)
            {
                var coord = op.CoordinatorForTests;
                coord.StagedTreeBufferingOverride = Buffering;
                coord.StageEveryBatchOverride = StageEvery;
                coord.StagedTreeMinSwapBytesOverride = MinSwapBytes;
                coord.StagedTreeMaxBytesOverride = MaxBytes;
                coord.StagedTreeDrainPagesOverride = DrainPages;
                coord.MaxPeerCoalesceMsOverride = MaxPeerCoalesceMs;
                coord.WaveMinMsOverride = WaveMinMs;
                coord.WaveMaxMsOverride = WaveMaxMs;
                coord.WaveMaxBytesOverride = WaveMaxBytes;
                coord.OuterJoinWaveMaxMsOverride = OuterWaveMaxMs;
                coord.OuterJoinWaveMaxBytesOverride = OuterWaveMaxBytes;

                for (int input = 0; input < secondaryCounts.Length; input++)
                {
                    for (int s = 0; s < secondaryCounts[input]; s++)
                    {
                        var stage = op.GetSecondaryStageForTests(input, s);
                        stage.MaxBytesOverrideForTests = SecondaryMaxBytes;
                        stage.RootFlushBytesOverrideForTests = SecondaryRootFlushBytes;
                        stage.L1FlushBytesOverrideForTests = SecondaryL1FlushBytes;
                        stage.BufferPageBytesOverrideForTests = SecondaryBufferPageBytes;
                        stage.EmitChunkRowsOverrideForTests = SecondaryEmitChunkRows;
                        if (ForceStageSecondaries)
                        {
                            stage.ForceEscalatedForTests();
                        }
                    }
                }
            }
        }

        protected override StateManagerOptions CreateStateManagerOptions()
        {
            _storage?.Dispose();
            _storage = _useReservoirStorage
                ? new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() })
                : new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/persistent_{Guid.NewGuid():N}" });
            var tempOpts = new FileCacheOptions() { DirectoryPath = $"{_directory}/tmp_{Guid.NewGuid():N}" };
            var opts = new StateManagerOptions()
            {
                PersistentStorage = _storage,
                TemporaryStorageOptions = tempOpts,
                FileCacheFactory = _wrapFileCacheFactory != null
                    ? _wrapFileCacheFactory(new DefaultFileCacheFactory(tempOpts))
                    : null
            };
            if (_cachePageCount.HasValue)
            {
                opts.CachePageCount = _cachePageCount.Value;
                opts.MinCachePageCount = Math.Min(16, _cachePageCount.Value);
            }
            if (_pageSizeBytes.HasValue)
            {
                opts.DefaultBPlusTreePageSizeBytes = _pageSizeBytes.Value;
            }
            opts.SeparatorModeOverride = _separatorMode;
            opts.InOrderLeafSplits = _inOrderLeafSplits;
            return opts;
        }

        public Task InitializeAsync() => Task.CompletedTask;

        public async Task DisposeAsync()
        {
            foreach (var op in _operators)
            {
                await op.DisposeAsync();
            }
            _operators.Clear();
        }

        void IDisposable.Dispose()
        {
            Dispose();
            _storage?.Dispose();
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

        private async Task CleanupOperatorRunAsync(MultiJoinOperator op)
        {
            _operators.Remove(op);
            await op.DisposeAsync();
            Dispose();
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

        private static MergeJoinRelation Join(JoinType type, Relation left, Relation right, params (int left, int right)[] keys)
        {
            return new MergeJoinRelation()
            {
                Type = type,
                Left = left,
                Right = right,
                LeftKeys = keys.Select(x => Field(x.left)).ToList(),
                RightKeys = keys.Select(x => Field(x.right)).ToList()
            };
        }

        // a(k1, k2, v) join b(k1, v) and c(k2, v) — input 0 (a) has 1 primary + 1 secondary index (on k2)
        private static MergeJoinRelation Star3(JoinType first = JoinType.Inner, JoinType second = JoinType.Inner)
        {
            return Join(second, Join(first, Read("a", 3), Read("b", 2), (0, 3)), Read("c", 2), (1, 5));
        }

        // a(k1, k2, k3, v) join b(k1, v) and c(k2, v) and d(k3, v) — input 0 (a) has 1 primary + 2 secondary indexes (on k2 and k3)
        private static MergeJoinRelation Star4(JoinType first = JoinType.Inner, JoinType second = JoinType.Inner, JoinType third = JoinType.Inner)
        {
            var ab = Join(first, Read("a", 4), Read("b", 2), (0, 4));
            var abc = Join(second, ab, Read("c", 2), (1, 6));
            return Join(third, abc, Read("d", 2), (2, 8));
        }

        // a(k0, k1, k2, k3, k4, v) join b1(k0, v), b2(k0, k3, v), b3(k0, k3, k4, v), d(k1, v), c(k1, k2, v)
        // — chain {k0}->{k0,k3}->{k0,k3,k4} (length 3) wins primary, while d(k1) and c(k1,k2) share secondary s0_0 (keyLength 2)
        private static MergeJoinRelation SharedPrefixStar6()
        {
            var ab1 = Join(JoinType.Inner, Read("a", 6), Read("b1", 2), (0, 6));
            var ab2 = Join(JoinType.Inner, ab1, Read("b2", 3), (0, 8), (3, 9));
            var ab3 = Join(JoinType.Inner, ab2, Read("b3", 4), (0, 11), (3, 12), (4, 13));
            var abd = Join(JoinType.Inner, ab3, Read("d", 2), (1, 15));
            return Join(JoinType.Inner, abd, Read("c", 3), (1, 17), (2, 18));
        }

        // a(a1, a2, va) join b(b1, b2, vb) on a1==b1, c(c1, vc) on a2==c1, d(d1, vd) on b2==d1
        // — BOTH input 0 (a) AND input 1 (b) own a secondary index!
        private static MergeJoinRelation Bowtie4()
        {
            var ab = Join(JoinType.Inner, Read("a", 3), Read("b", 3), (0, 3));
            var abc = Join(JoinType.Inner, ab, Read("c", 2), (1, 6));
            return Join(JoinType.Inner, abc, Read("d", 2), (4, 8));
        }

        // a(k1, k2, va) join b(k1, vb) join c(k2, k3, vc) join d(k3, vd)
        // — input 3 (d) probes c first (frame 0 -> frame 1), then probes a's secondary s0_0 using KeyFrame == 1 -> RequireFullFlush = true!
        private static MergeJoinRelation ChainedSecondary4()
        {
            var ab = Join(JoinType.Inner, Read("a", 3), Read("b", 2), (0, 3));
            var abc = Join(JoinType.Inner, ab, Read("c", 3), (1, 5));
            return Join(JoinType.Inner, abc, Read("d", 2), (6, 8));
        }

        // 5-way join where E (input 2) probes BOTH A's secondary (s0_0 on k1) AND C's secondary (s3_0 on k3) in one probe!
        // A(k0, k1, va) [0..2], B(k0, vb) [3..4], E(k1, k3, ve) [5..7], C(k2, k3, vc) [8..10], D(k2, vd) [11..12]
        private static MergeJoinRelation CrossInputDualSecondaryProbe5()
        {
            var ab = Join(JoinType.Inner, Read("a", 3), Read("b", 2), (0, 3));
            var abe = Join(JoinType.Inner, ab, Read("e", 3), (1, 5));
            var cd = Join(JoinType.Inner, Read("c", 3), Read("d", 2), (0, 3));
            return Join(JoinType.Inner, abe, cd, (6, 9));
        }

        // 3-input same-key join with zero secondary indexes
        private static MergeJoinRelation ThreeWayNoSecondaries()
        {
            var ab = Join(JoinType.Inner, Read("a", 2), Read("b", 2), (0, 2));
            return Join(JoinType.Inner, ab, Read("c", 2), (0, 4));
        }

        private async Task<MultiJoinOperator> Start(MergeJoinRelation root, OperatorConfig? config = null, TaskScheduler? scheduler = null)
        {
            var plan = MultiJoinPlanBuilder.Discover(root, 9)!;
            var options = new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            };
            if (scheduler != null)
            {
                options.TaskScheduler = scheduler;
            }
            var op = MultiJoinOperator.Create(plan, FunctionsRegister, options);
            _operators.Add(op);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(op);
            config?.Apply(op, plan);
            return op;
        }

        private static StreamMessage<StreamEventBatch> CreateMessage(IReadOnlyList<(object?[] row, int weight)> rows, int columnCount, uint iteration = 0)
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
                iterations.Add(iteration);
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
                    else if (val is int iv)
                    {
                        cols[c].Add(new Int64Value(iv));
                    }
                    else if (val is string s)
                    {
                        cols[c].Add(new StringValue(s));
                    }
                    else if (val is IDataValue dv)
                    {
                        cols[c].Add(dv);
                    }
                    else
                    {
                        throw new NotSupportedException($"Unsupported test value type {val.GetType()}");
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
            var weights = batch.Data.Weights;
            var container = new DataValueContainer();
            for (int r = 0; r < batch.Data.Count; r++)
            {
                var parts = new string[data.Columns.Count];
                for (int c = 0; c < data.Columns.Count; c++)
                {
                    data.Columns[c].GetValueAt(r, container, default);
                    parts[c] = container.IsNull ? "null" : container.Type == ArrowTypeId.Int64 ? container.AsLong.ToString() : container.AsString.ToString();
                }
                string key = string.Join("|", parts);
                long next = (actual.TryGetValue(key, out long cur) ? cur : 0) + weights[r];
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

        private async Task<IStreamEvent> ReceiveOrFail(MultiJoinOperator op, int timeoutSeconds = 120)
        {
            var receive = _outputBlock.ReceiveAsync(TimeSpan.FromSeconds(timeoutSeconds));
            if (await Task.WhenAny(receive, op.Completion) != receive)
            {
                await op.Completion;
                throw new InvalidOperationException("Operator completed before producing expected output.");
            }
            return await receive;
        }

        private async Task DrainUntilCheckpoint(MultiJoinOperator op, Dictionary<string, long> actual, long checkpointTime)
        {
            var cp = new Checkpoint(checkpointTime - 1, checkpointTime, checkpointTime);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    Accumulate(msg.Data, actual);
                    msg.Data.Return();
                }
                else if (ev is Checkpoint)
                {
                    break;
                }
            }
        }

        private async Task InitWatermarksAsync(MultiJoinOperator op)
        {
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await SendWatermarkInitialize(op.Targets[i], new HashSet<string>() { "t" + i });
            }
        }

        private async Task DrainUntilWatermark(MultiJoinOperator op, Dictionary<string, long> actual, long value = 1)
        {
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(new Watermark("t" + i, LongWatermarkValue.Create(value)));
            }
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    Accumulate(msg.Data, actual);
                    msg.Data.Return();
                }
                else if (ev is Watermark)
                {
                    break;
                }
            }
        }

        private static async Task<Dictionary<string, long>> ReceiveDirect(
            MultiJoinOperator op,
            int targetId,
            IReadOnlyList<(object?[] row, int weight)> rows,
            int columnCount,
            uint iteration = 0)
        {
            var actual = new Dictionary<string, long>();
            var message = CreateMessage(rows, columnCount, iteration);
            try
            {
                await foreach (var part in op.OnRecieve(targetId, message.Data, 0))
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
            }
            finally
            {
                message.Data.Data.Return();
            }
            return actual;
        }

        private async Task<Dictionary<string, long>> RunWorkloadAsync(
            MergeJoinRelation plan,
            List<(int targetId, List<(object?[] row, int weight)> rows, int colCount)> batches,
            OperatorConfig config,
            bool checkpointMidway = false,
            Action<MultiJoinOperator>? configureOperator = null,
            Action<MultiJoinOperator>? inspectBeforeDispose = null)
        {
            var op = await Start(plan, config);
            try
            {
                configureOperator?.Invoke(op);
                var actual = new Dictionary<string, long>();
                int mid = batches.Count / 2;
                for (int i = 0; i < batches.Count; i++)
                {
                    var b = batches[i];
                    await op.Targets[b.targetId].SendAsync(CreateMessage(b.rows, b.colCount));
                    if (checkpointMidway && i == mid)
                    {
                        await DrainUntilCheckpoint(op, actual, 1);
                    }
                }
                await DrainUntilCheckpoint(op, actual, checkpointMidway ? 2 : 1);
                Assert.False(op.HasDeferredRows);
                inspectBeforeDispose?.Invoke(op);
                return actual;
            }
            finally
            {
                await CleanupOperatorRunAsync(op);
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task CachedDormantSecondaryDoesNotReadMissCounterDuringPrimaryFlush(bool preSorted)
        {
            var op = await Start(Star3(), new OperatorConfig { Buffering = true, MaxPeerCoalesceMs = 0 });
            await ReceiveDirect(op, 0, Enumerable.Range(0, 100)
                .Select(i => (new object?[] { (long)i, (long)i, $"seed_{i}" }, 1)).ToList(), 3);

            var inputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(op)!;
            var input = inputs[0];
            var secondaries = (MultiJoinSecondaryIndex[])typeof(MultiJoinInputState)
                .GetField("_secondaries", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(input)!;
            var writer = secondaries[0].Writer;
            var countedTree = new SecondaryMissCounterTree(writer.Tree);
            typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, countedTree);

            if (!preSorted)
            {
                input.Defer.OnBatchApplied(100, 100);
                Assert.True(input.Defer.Buffering);
            }
            var message = CreateMessage(Enumerable.Range(0, 100)
                .Select(i => (new object?[] { (long)i, (long)i, $"next_{i}" }, 1)).ToList(), 3);
            try
            {
                await input.Insert(message.Data.Data.EventBatchData, message.Data.Data.Weights, 100,
                    GlobalMemoryManager.Instance, preSorted: preSorted, updateDeferSignal: false);

                var stage = op.GetSecondaryStageForTests(0, 0);
                Assert.False(stage.IsEscalated);
                Assert.False(stage.IsAllocatedForTests);
                Assert.Equal(0L, countedTree.CacheMissReads);

                // Also verify sparse 0.8% restore-warming misses on a dense batch and a single cold dense Tier-2 flush do not falsely escalate
                for (int i = 0; i < 40; i++)
                {
                    stage.RecordDirectApply(4096, 256, 2, fromStagedPrimaryDrain: true);
                }
                Assert.False(stage.IsEscalated);
                stage.RecordDirectApply(4096, 200, 200, fromStagedPrimaryDrain: false);
                Assert.False(stage.IsEscalated);

                // Tiny hot in-memory secondary tree (no multi-level depth, leafHits = 8 < 64, 0 misses) must NOT over-escalate.
                for (int i = 0; i < 600; i++)
                {
                    stage.RecordDirectApply(64, 8, 0, fromStagedPrimaryDrain: false);
                }
                Assert.False(stage.IsEscalated);

                // Verify sustained low rows/leaf density on a large leaf footprint (leafHits >= 64) escalates even with 0 cache misses.
                for (int i = 0; i < 200 && !stage.IsEscalated; i++)
                {
                    stage.RecordDirectApply(200, 100, 0, fromStagedPrimaryDrain: false);
                }
                Assert.True(stage.IsEscalated);
            }
            finally
            {
                message.Data.Data.Return();
            }
        }

        [Fact]
        public async Task SynchronousSecondaryMissesStillEscalateDuringStagedPrimaryDrain()
        {
            var op = await Start(Star3(), new OperatorConfig { Buffering = true, MaxPeerCoalesceMs = 0 });
            await ReceiveDirect(op, 0, Enumerable.Range(0, 100)
                .Select(i => (new object?[] { (long)i, (long)i, $"seed_{i}" }, 1)).ToList(), 3);

            var inputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(op)!;
            var input = inputs[0];
            var secondaries = (MultiJoinSecondaryIndex[])typeof(MultiJoinInputState)
                .GetField("_secondaries", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(input)!;
            var writer = secondaries[0].Writer;
            // Every counter read reports 1000 new misses while the apply still completes synchronously, as a Linux pread or FileCache read does
            var missingTree = new SecondaryMissCounterTree(writer.Tree, simulatedMissesPerRead: 1000);
            typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, missingTree);

            var stage = op.GetSecondaryStageForTests(0, 0);
            for (int b = 0; b < 16 && !stage.IsEscalated; b++)
            {
                var message = CreateMessage(Enumerable.Range(1000 + b * 100, 100)
                    .Select(i => (new object?[] { (long)i, (long)i, $"drain_{i}" }, 1)).ToList(), 3);
                try
                {
                    await input.Insert(message.Data.Data.EventBatchData, message.Data.Data.Weights, 100,
                        GlobalMemoryManager.Instance, preSorted: true, updateDeferSignal: false);
                }
                finally
                {
                    message.Data.Data.Return();
                }
            }

            Assert.True(stage.IsEscalated, $"Expected synchronously served secondary misses to escalate during staged primary drain; counter reads: {missingTree.CacheMissReads}");
        }

        [Fact]
        public async Task SynchronousFileCacheMissesStillTriggerSecondaryAutoEscalation()
        {
            _cachePageCount = 24;
            _pageSizeBytes = 1024;
            try
            {
                var op = await Start(Star3(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = false
                });

                var inputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                    .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(op)!;
                var secondaries = (MultiJoinSecondaryIndex[])typeof(MultiJoinInputState)
                    .GetField("_secondaries", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(inputs[0])!;
                var secTree = secondaries[0].Writer.Tree;
                var secStage = op.GetSecondaryStageForTests(0, 0);

                var rng = new Random(9911);
                string keyPad = new string('s', 160);
                // Seed and thrash purely against temporary FileCache spills (no checkpoint)
                for (int round = 0; round < 20; round++)
                {
                    var batch = Enumerable.Range(0, 400)
                        .Select(i => (new object?[]
                        {
                            (long)(round * 400 + i),
                            $"{rng.Next(0, 1_000_000):D8}_{keyPad}",
                            $"seed_{round}_{i}"
                        }, 1))
                        .ToList();
                    await ReceiveDirect(op, 0, batch, 3);
                }

                for (int b = 0; b < 10 && !secStage.IsEscalated; b++)
                {
                    var batch = Enumerable.Range(0, 200)
                        .Select(i => (new object?[]
                        {
                            100000L + b * 200 + i,
                            $"{rng.Next(0, 1_000_000):D8}_{keyPad}",
                            $"v_{b}_{i}"
                        }, 1))
                        .ToList();
                    await ReceiveDirect(op, 0, batch, 3);
                }

                Assert.True(secTree.CacheMisses >= 128, $"Expected heavy FileCache misses before escalation, got {secTree.CacheMisses}");
                Assert.True(secStage.IsEscalated, $"Expected secondary stage to auto-escalate after {secTree.CacheMisses} FileCache misses, but IsEscalated was false");
            }
            finally
            {
                _cachePageCount = null;
                _pageSizeBytes = null;
            }
        }

        private sealed class SecondaryMissCounterTree : IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>
        {
            private readonly IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> _inner;
            private readonly long _simulatedMissesPerRead;
            private long _simulatedMisses;
            private long _cacheMissReads;

            public SecondaryMissCounterTree(IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> inner, long simulatedMissesPerRead = 0)
            {
                _inner = inner;
                _simulatedMissesPerRead = simulatedMissesPerRead;
            }
            public long CacheMissReads => Volatile.Read(ref _cacheMissReads);
            public long CacheMisses
            {
                get
                {
                    Interlocked.Increment(ref _cacheMissReads);
                    return _inner.CacheMisses + Interlocked.Add(ref _simulatedMisses, _simulatedMissesPerRead);
                }
            }

            public ValueTask Upsert(in ColumnRowReference key, in MultiJoinWeight value) => _inner.Upsert(in key, in value);
            public ValueTask Delete(in ColumnRowReference key) => _inner.Delete(in key);
            public ValueTask<GenericWriteOperation> RMWNoResult(in ColumnRowReference key, in MultiJoinWeight value, in GenericWriteFunction<MultiJoinWeight> function) => _inner.RMWNoResult(in key, in value, in function);
            public ValueTask<(GenericWriteOperation operation, MultiJoinWeight result)> RMW(in ColumnRowReference key, in MultiJoinWeight value, in GenericWriteFunction<MultiJoinWeight> function) => _inner.RMW(in key, in value, in function);
            public ValueTask<TResult> ReadValue<TState, TResult>(in ColumnRowReference key, TState state, Func<TState, bool, MultiJoinWeight, TResult> reader) => _inner.ReadValue(in key, state, reader);
            public ValueTask<TResult> ReadValue<TResult>(in ColumnRowReference key, Func<bool, MultiJoinWeight, TResult> reader) => _inner.ReadValue(in key, reader);
            public ValueTask<TResult> ReadKey<TState, TResult>(in ColumnRowReference key, TState state, Func<TState, bool, ColumnRowReference, TResult> reader) => _inner.ReadKey(in key, state, reader);
            public ValueTask<TResult> ReadKey<TResult>(in ColumnRowReference key, Func<bool, ColumnRowReference, TResult> reader) => _inner.ReadKey(in key, reader);
            public ValueTask<ColumnKeyStorageContainer> GetLastKeyAsync() => _inner.GetLastKeyAsync();
            public IBPlusTreeIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CreateIterator() => _inner.CreateIterator();
            public IBPlusTreeIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CreateBackwardIterator() => _inner.CreateBackwardIterator();
            Task<string> IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>.Print() => _inner.Print();
            public ValueTask Commit() => _inner.Commit();
            public ValueTask Clear() => _inner.Clear();
            public IBplusTreeBulkSearch<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer, TComparer> CreateBulkSearcher<TComparer>(TComparer comparer) where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> => _inner.CreateBulkSearcher(comparer);
            public IBplusTreeBulkSearch<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer, TComparer> CreateFirstMatchBulkSearcher<TComparer>(TComparer comparer) where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> => _inner.CreateFirstMatchBulkSearcher(comparer);
            public IBPlusTreeBulkInserter<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CreateBulkInserter() => _inner.CreateBulkInserter();
        }

        [Fact]
        public async Task SecondaryStageStaysDormantWhenInCache()
        {
            var op = await Start(Star3(), new OperatorConfig { Buffering = true, StageEvery = false, ForceStageSecondaries = false });

            await ReceiveDirect(op, 1, Enumerable.Range(0, 20).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);
            await ReceiveDirect(op, 2, Enumerable.Range(0, 25).Select(i => (new object?[] { (long)i, $"c_{i}" }, 1)).ToList(), 2);

            // Execute 6 separate direct ApplySecondary calls (>= ConsecutiveMissBatchesToEscalate) while everything fits in cache
            var actual = new Dictionary<string, long>();
            for (int b = 0; b < 6; b++)
            {
                var aRows = Enumerable.Range(0, 100)
                    .Select(i => (new object?[] { (long)(i % 20), (long)(i % 25), $"a_{b}_{i}" }, 1))
                    .ToList();
                var batchOut = await ReceiveDirect(op, 0, aRows, 3);
                foreach (var kv in batchOut)
                {
                    actual[kv.Key] = (actual.TryGetValue(kv.Key, out var cur) ? cur : 0) + kv.Value;
                }
            }

            await DrainUntilCheckpoint(op, actual, 1);

            Assert.Equal(600, actual.Count);
            var secStage = op.GetSecondaryStageForTests(0, 0);
            Assert.False(secStage.IsEscalated);
            Assert.False(secStage.IsAllocatedForTests);
            Assert.Equal(0, secStage.SelectiveFlushCountForTests);
            Assert.Equal(0, secStage.FullBarrierFlushCountForTests);
        }

        [Fact]
        public async Task DormantSecondaryDoesNotRunStagingInsertInstrumentation()
        {
            int observations = 0;
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, meterListener) =>
            {
                if (instrument.Name == "flowtide_secondary_insert_ms")
                {
                    meterListener.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<float>((instrument, measurement, tags, state) =>
            {
                Interlocked.Increment(ref observations);
            });
            listener.Start();

            var op = await Start(Star3(), new OperatorConfig { Buffering = true, MaxPeerCoalesceMs = 0 });
            await ReceiveDirect(op, 0, Enumerable.Range(0, 100)
                .Select(i => (new object?[] { (long)i, (long)i, $"a_{i}" }, 1)).ToList(), 3);

            var stage = op.GetSecondaryStageForTests(0, 0);
            Assert.False(stage.IsEscalated);
            Assert.False(stage.IsAllocatedForTests);
            Assert.Equal(0, Volatile.Read(ref observations));
        }

        private sealed class ColdSecondaryRouter : FlowtideDotNet.Storage.Tree.Internal.IBPlusTreeKeyRouter<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public bool TryRouteSingleLevelBatchFromCache(
                long nodeId,
                ReadOnlySpan<(FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren,
                out long resolvedNodeId,
                out int depth,
                out int childCount,
                out long missingPageId)
            {
                resolvedNodeId = 1;
                depth = 0;
                childCount = 0;
                missingPageId = 1;
                return false;
            }

            public async ValueTask WarmRoutingNodeAsync(long pageId)
            {
                Entered.TrySetResult();
                await Release.Task;
            }

            public async ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                await WarmRoutingNodeAsync(nodeId);
                outputSlices.Clear();
                orderedChildren?.Clear();
                return (1, 1, 0);
            }
        }

        [Fact]
        public async Task SecondaryRoutingDoesNotHoldWriterLockAcrossColdReads()
        {
            var op = await Start(Star3(), new OperatorConfig
            {
                Buffering = true,
                MaxPeerCoalesceMs = 0,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 1024 * 1024
            });
            var stage = op.GetSecondaryStageForTests(0, 0);
            var ensure = typeof(MultiJoinSecondaryStage).GetMethod("EnsureBEpsilon", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var beps = (BEpsilonTreeStage)ensure.Invoke(stage, null)!;
            var router = new ColdSecondaryRouter();
            beps.SetKeyRouter(router);
            await ReceiveDirect(op, 0, Enumerable.Range(1000, 100)
                .Select(i => (new object?[] { (long)i, (long)i, $"a_{i}" }, 1)).ToList(), 3);

            var flush = stage.FlushAllAsync();
            try
            {
                await Task.WhenAny(router.Entered.Task, flush).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(router.Entered.Task.IsCompleted, "Expected WarmRoutingNodeAsync to be invoked for cold routing node");
                Assert.False(stage.IsSecondaryLockHeldForTests);
            }
            finally
            {
                router.Release.TrySetResult();
                await flush.WaitAsync(TimeSpan.FromSeconds(10));
            }
        }

        [Fact]
        public async Task DefaultStagedCoordinatorUsesNonBlockingWaitZeroOnRootFlush()
        {
            using var persistent = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/def_coord_p_{Guid.NewGuid():N}" });
            var smOpts = new StateManagerOptions()
            {
                PersistentStorage = persistent,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/def_coord_t_{Guid.NewGuid():N}" }
            };
            using var meter = new Meter("def_coord_sm");
            using var stateManager = new StateManagerSync<StreamState>(smOpts, NullLoggerFactory.Instance, meter, "stream", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            var client = stateManager.GetOrCreateClient("def_coord");
            var streamMetrics = new FlowtideDotNet.Base.Metrics.StreamMetrics("stream");

            var specs = new[]
            {
                new StagedTreeInputSpec(new List<int> { 0 }, 2, "in0"),
                new StagedTreeInputSpec(new List<int> { 0 }, 2, "in1")
            };
            var drainer0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseDrainer0 = new ManualResetEventSlim(false);
            int held0 = 0;

            await using var coordinator = new StagedTreeCoordinator(
                specs,
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                (_, _, _) => FlowtideDotNet.Base.Utils.EmptyAsyncEnumerable<StreamEventBatch>.Instance,
                (targetId, chunk, writer) => Task.CompletedTask,
                rootFlushL1WaitMs: 0);
            Assert.Equal(0, coordinator.RootFlushL1WaitMsForTests);
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1024;
            coordinator.StagedTreeDrainPagesOverride = 1;
            coordinator.StagedDrainChunkHookForTests = targetId =>
            {
                if (targetId == 0 && Interlocked.Exchange(ref held0, 1) == 0)
                {
                    drainer0Entered.TrySetResult();
                    releaseDrainer0.Wait(TimeSpan.FromSeconds(10));
                }
            };

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, streamMetrics.GetOrCreateVertexMeter("1", () => ""));
            var router = new ColdSecondaryRouter();
            router.Release.SetResult();
            coordinator.SetKeyRouter(0, router);

            var msg0a = CreateMessage(Enumerable.Range(0, 80).Select(i => (new object?[] { (long)i, $"a_{i}_" + new string('x', 40) }, 1)).ToList(), 2);
            var msg0b = CreateMessage(Enumerable.Range(80, 80).Select(i => (new object?[] { (long)i, $"a_{i}_" + new string('x', 40) }, 1)).ToList(), 2);
            try
            {
                if (coordinator.TryRoute(0, msg0a.Data, 0, out var r0a))
                {
                    await foreach (var _ in r0a) { }
                }
                await drainer0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                if (coordinator.TryRoute(0, msg0b.Data, 0, out var r0b))
                {
                    await foreach (var _ in r0b) { }
                }
                Assert.Equal(0, coordinator.RootFlushL1WaitCountForTests);

                releaseDrainer0.Set();
                await foreach (var _ in coordinator.FlushAll()) { }
            }
            finally
            {
                releaseDrainer0.Set();
                msg0a.Data.Data.Return();
                msg0b.Data.Data.Return();
            }

            // Positive control: default StagedTreeDefaults.RootFlushL1WaitMs > 0 (and explicit > 0) enters AcquireL1LockAndDrain on contention
            Assert.Equal(500, new StagedTreeDefaults().RootFlushL1WaitMs);
            var optEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var relOpt = new ManualResetEventSlim(false);
            int optHeld = 0;
            await using var optInCoord = new StagedTreeCoordinator(
                specs,
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                (_, _, _) => FlowtideDotNet.Base.Utils.EmptyAsyncEnumerable<StreamEventBatch>.Instance,
                (_, _, _) => Task.CompletedTask,
                rootFlushL1WaitMs: 30);
            Assert.Equal(30, optInCoord.RootFlushL1WaitMsForTests);
            optInCoord.StageEveryBatchOverride = true;
            optInCoord.StagedTreeMinSwapBytesOverride = 1024;
            optInCoord.StagedTreeDrainPagesOverride = 1;
            optInCoord.StagedDrainChunkHookForTests = targetId =>
            {
                if (targetId == 0 && Interlocked.Exchange(ref optHeld, 1) == 0)
                {
                    optEntered.TrySetResult();
                    relOpt.Wait(TimeSpan.FromSeconds(10));
                }
            };
            await optInCoord.InitializeOrRestore(client, GlobalMemoryManager.Instance, streamMetrics.GetOrCreateVertexMeter("2", () => ""));
            optInCoord.SetKeyRouter(0, router);
            var msgOptA = CreateMessage(Enumerable.Range(0, 80).Select(i => (new object?[] { (long)i, $"a_{i}_" + new string('x', 40) }, 1)).ToList(), 2);
            var msgOptB = CreateMessage(Enumerable.Range(80, 80).Select(i => (new object?[] { (long)i, $"a_{i}_" + new string('x', 40) }, 1)).ToList(), 2);
            try
            {
                if (optInCoord.TryRoute(0, msgOptA.Data, 0, out var roA))
                {
                    await foreach (var _ in roA) { }
                }
                await optEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                if (optInCoord.TryRoute(0, msgOptB.Data, 0, out var roB))
                {
                    await foreach (var _ in roB) { }
                }
                Assert.Equal(1, optInCoord.RootFlushL1WaitCountForTests);
                relOpt.Set();
                await foreach (var _ in optInCoord.FlushAll()) { }
            }
            finally
            {
                relOpt.Set();
                msgOptA.Data.Data.Return();
                msgOptB.Data.Data.Return();
            }
        }

        [Fact]
        public async Task DefaultStagedCoordinatorDoesNotEngageWaveSchedulerForTwoDrainers()
        {
            string coordStream = $"def_wave_{Guid.NewGuid():N}";
            string? activeMeterPrefix = $"flowtide.{coordStream}.";
            var registeredMetrics = new HashSet<string>(StringComparer.Ordinal);
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, _) =>
            {
                string? prefix = Volatile.Read(ref activeMeterPrefix);
                if (prefix != null && !instrument.Meter.Name.StartsWith(prefix, StringComparison.Ordinal))
                {
                    return;
                }
                if (instrument.Name.StartsWith("flowtide_staged_", StringComparison.Ordinal) ||
                    instrument.Name.StartsWith("flowtide_secondary_", StringComparison.Ordinal))
                {
                    lock (registeredMetrics)
                    {
                        registeredMetrics.Add(instrument.Name);
                    }
                }
            };
            listener.Start();
            // Clear instruments replayed from earlier tests in the same process; only assert instruments created by this test.
            lock (registeredMetrics)
            {
                registeredMetrics.Clear();
            }

            using var persistent = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/def_wave_p_{Guid.NewGuid():N}" });
            var smOpts = new StateManagerOptions()
            {
                PersistentStorage = persistent,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/def_wave_t_{Guid.NewGuid():N}" }
            };
            using var meter = new Meter("def_wave_sm");
            using var stateManager = new StateManagerSync<StreamState>(smOpts, NullLoggerFactory.Instance, meter, "stream", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            var client = stateManager.GetOrCreateClient("def_wave");
            var streamMetrics = new FlowtideDotNet.Base.Metrics.StreamMetrics(coordStream);

            var specs = new[]
            {
                new StagedTreeInputSpec(new List<int> { 0 }, 2, "in0"),
                new StagedTreeInputSpec(new List<int> { 0 }, 2, "in1")
            };
            var drainer0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseDrainer0 = new ManualResetEventSlim(false);
            int held0 = 0;
            int activeWaveObserved = -1;
            int chunk1Count = 0;

            await using var coordinator = new StagedTreeCoordinator(
                specs,
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                (_, _, _) => FlowtideDotNet.Base.Utils.EmptyAsyncEnumerable<StreamEventBatch>.Instance,
                (targetId, chunk, writer) => Task.CompletedTask,
                rootFlushL1WaitMs: 0);
            Assert.Equal(0, coordinator.RootFlushL1WaitMsForTests);
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1024;
            coordinator.StagedTreeDrainPagesOverride = 1;
            coordinator.WaveMinMsOverride = 1;
            coordinator.WaveMaxMsOverride = 1;
            coordinator.WaveMaxBytesOverride = 256;
            coordinator.StagedDrainChunkHookForTests = targetId =>
            {
                int owner = coordinator.ActiveWaveOwnerForTests;
                if (owner >= 0)
                {
                    Interlocked.CompareExchange(ref activeWaveObserved, owner, -1);
                }
                if (targetId == 0 && Interlocked.Exchange(ref held0, 1) == 0)
                {
                    drainer0Entered.TrySetResult();
                    releaseDrainer0.Wait(TimeSpan.FromSeconds(10));
                }
                else if (targetId == 1)
                {
                    Interlocked.Increment(ref chunk1Count);
                }
            };

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, streamMetrics.GetOrCreateVertexMeter("1", () => ""));

            var msg0 = CreateMessage(Enumerable.Range(0, 80).Select(i => (new object?[] { (long)i, $"a_{i}_" + new string('x', 40) }, 1)).ToList(), 2);
            var msg1 = CreateMessage(Enumerable.Range(0, 80).Select(i => (new object?[] { (long)i, $"b_{i}_" + new string('y', 40) }, 1)).ToList(), 2);
            try
            {
                if (coordinator.TryRoute(0, msg0.Data, 0, out var r0))
                {
                    await foreach (var _ in r0) { }
                }
                await drainer0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                if (coordinator.TryRoute(1, msg1.Data, 0, out var r1))
                {
                    await foreach (var _ in r1) { }
                }
                Assert.True(coordinator.IsStagedDraining(0));
                Assert.True(coordinator.IsStagedDraining(1));
                Assert.False(coordinator.IsWaveWaitingForTests(1));

                releaseDrainer0.Set();
                await foreach (var _ in coordinator.FlushAll()) { }

                Assert.Equal(-1, activeWaveObserved);
                Assert.Equal(0, coordinator.WaveSwitchesForTests);
                Assert.True(Volatile.Read(ref chunk1Count) > 0);
            }
            finally
            {
                releaseDrainer0.Set();
                msg0.Data.Data.Return();
                msg1.Data.Data.Return();
            }

            // Also verify 0-secondary MultiJoin keeps default 32/128 MiB + 60 KiB sizing, registers staged metrics on its own meter,
            // and does not register secondary metrics.
            lock (registeredMetrics)
            {
                registeredMetrics.Clear();
            }
            Volatile.Write(ref activeMeterPrefix, "flowtide.stream.");
            var threeWay = await Start(ThreeWayNoSecondaries(), new OperatorConfig { Buffering = true, StageEvery = false });
            Assert.Equal(32L * 1024 * 1024, MultiJoinOperator.StagedDefaults.L1FlushBytes);
            Assert.Equal(128L * 1024 * 1024, MultiJoinOperator.StagedDefaults.MaxGroupFlushBytes);
            Assert.Equal(60 * 1024, MultiJoinOperator.StagedDefaults.BufferPageBytes);
            Assert.Equal(0, threeWay.WaveSwitchesForTests);
            lock (registeredMetrics)
            {
                Assert.DoesNotContain("flowtide_secondary_insert_ms", registeredMetrics);
                Assert.DoesNotContain("flowtide_secondary_barrier_ms", registeredMetrics);
                Assert.Contains("flowtide_staged_backpressure_ms", registeredMetrics);
                Assert.Contains("flowtide_staged_root_flush_ms", registeredMetrics);
                Assert.Contains("flowtide_staged_direct_fallbacks", registeredMetrics);
                Assert.Contains("flowtide_staged_buffered_bytes", registeredMetrics);
                Assert.Contains("flowtide_staged_buckets", registeredMetrics);
            }
        }

        [Fact]
        public async Task StagedSecondaryStar4WithInterleavedDeletesNullsAndPartialChangesMatchesExactReference()
        {
            var rng = new Random(4207);
            var batches = new List<(int targetId, List<(object?[] row, int weight)> rows, int colCount)>();
            var insertedA = new List<object?[]>();

            for (int step = 0; step < 32; step++)
            {
                var aBatch = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 40; i++)
                {
                    long? k1 = rng.Next(20) == 0 ? null : rng.Next(30);
                    long? k2 = rng.Next(20) == 0 ? null : rng.Next(30);
                    string? k3 = rng.Next(20) == 0 ? null : $"k3_{rng.Next(25):D2}";
                    var row = new object?[] { k1, k2, k3, $"a_{step}_{i}" };
                    aBatch.Add((row, 1));
                    insertedA.Add(row);
                }
                if (insertedA.Count > 20 && step % 3 == 2)
                {
                    for (int r = 0; r < 10; r++)
                    {
                        int idx = rng.Next(insertedA.Count);
                        aBatch.Add((insertedA[idx], -1));
                        insertedA.RemoveAt(idx);
                    }
                }
                batches.Add((0, aBatch, 4));

                var bBatch = Enumerable.Range(0, 12)
                    .Select(_ => (new object?[] { (long)rng.Next(30), $"b_{step}_{rng.Next(4)}" }, 1))
                    .ToList();
                batches.Add((1, bBatch, 2));

                var cBatch = Enumerable.Range(0, 12)
                    .Select(_ => (new object?[] { (long)rng.Next(30), $"c_{step}_{rng.Next(4)}" }, 1))
                    .ToList();
                batches.Add((2, cBatch, 2));

                var dBatch = Enumerable.Range(0, 12)
                    .Select(_ => (new object?[] { $"k3_{rng.Next(25):D2}", $"d_{step}_{rng.Next(4)}" }, 1))
                    .ToList();
                batches.Add((3, dBatch, 2));
            }

            var reference = await RunWorkloadAsync(
                Star4(),
                batches,
                new OperatorConfig { Buffering = false, StageEvery = false, ForceStageSecondaries = false },
                checkpointMidway: true);

            bool sec0Allocated = false;
            bool sec1Allocated = false;
            var staged = await RunWorkloadAsync(
                Star4(),
                batches,
                new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = true,
                    MinSwapBytes = 1024,
                    DrainPages = 2,
                    MaxPeerCoalesceMs = 25,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 2048,
                    SecondaryL1FlushBytes = 1024,
                    SecondaryEmitChunkRows = 64
                },
                checkpointMidway: true,
                inspectBeforeDispose: op =>
                {
                    sec0Allocated = op.GetSecondaryStageForTests(0, 0).IsAllocatedForTests;
                    sec1Allocated = op.GetSecondaryStageForTests(0, 1).IsAllocatedForTests;
                });

            Assert.True(sec0Allocated);
            Assert.True(sec1Allocated);
            Assert.NotEmpty(reference);
            Assert.Equal(reference, staged);
        }

        [Theory]
        [InlineData(JoinType.Left, JoinType.Left)]
        [InlineData(JoinType.Right, JoinType.Inner)]
        [InlineData(JoinType.Outer, JoinType.Left)]
        public async Task StagedSecondaryOuterJoinsWithRetractionsMatchExactReference(JoinType first, JoinType second)
        {
            var rng = new Random(1337 + (int)first * 31 + (int)second * 7);
            var batches = new List<(int targetId, List<(object?[] row, int weight)> rows, int colCount)>();
            var activeA = new List<object?[]>();
            var activeC = new List<object?[]>();

            for (int step = 0; step < 24; step++)
            {
                var aBatch = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 30; i++)
                {
                    var row = new object?[] { (long)rng.Next(20), (long)rng.Next(20), $"a_{step}_{i}" };
                    aBatch.Add((row, 1));
                    activeA.Add(row);
                }
                if (activeA.Count > 15 && step % 2 == 1)
                {
                    for (int r = 0; r < 8; r++)
                    {
                        int idx = rng.Next(activeA.Count);
                        aBatch.Add((activeA[idx], -1));
                        activeA.RemoveAt(idx);
                    }
                }
                batches.Add((0, aBatch, 3));

                var bBatch = Enumerable.Range(0, 10)
                    .Select(_ => (new object?[] { (long)rng.Next(20), $"b_{step}_{rng.Next(3)}" }, 1))
                    .ToList();
                batches.Add((1, bBatch, 2));

                var cBatch = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 10; i++)
                {
                    var row = new object?[] { (long)rng.Next(20), $"c_{step}_{i}" };
                    cBatch.Add((row, 1));
                    activeC.Add(row);
                }
                if (activeC.Count > 10 && step % 3 == 2)
                {
                    for (int r = 0; r < 5; r++)
                    {
                        int idx = rng.Next(activeC.Count);
                        cBatch.Add((activeC[idx], -1));
                        activeC.RemoveAt(idx);
                    }
                }
                batches.Add((2, cBatch, 2));
            }

            var reference = await RunWorkloadAsync(
                Star3(first, second),
                batches,
                new OperatorConfig { Buffering = false, StageEvery = false, ForceStageSecondaries = false },
                checkpointMidway: true);

            bool secAllocated = false;
            var staged = await RunWorkloadAsync(
                Star3(first, second),
                batches,
                new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = true,
                    MinSwapBytes = 1024,
                    DrainPages = 2,
                    MaxPeerCoalesceMs = 25,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 2048,
                    SecondaryL1FlushBytes = 1024,
                    SecondaryEmitChunkRows = 64
                },
                checkpointMidway: true,
                inspectBeforeDispose: op => secAllocated = op.GetSecondaryStageForTests(0, 0).IsAllocatedForTests);

            Assert.True(secAllocated);
            Assert.NotEmpty(reference);
            Assert.Equal(reference, staged);
        }

        [Fact]
        public async Task SelectiveFlushDrainsOnlyOverlappingBucketsHandlesZeroOverlapAndBroadFallback()
        {
            _pageSizeBytes = 1024;
            // Short text separators leave too few buckets here
            _separatorMode = FlowtideDotNet.Storage.Tree.SeparatorMode.FullKeys;
            try
            {
                var config = new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 256L * 1024,
                    SecondaryL1FlushBytes = 256L * 1024,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 64
                };

                var op = await Start(Star3(), config);
                await InitWatermarksAsync(op);

                var bRows = Enumerable.Range(0, 1200)
                    .Select(i => (new object?[] { (long)i, $"b_{i}" }, 1))
                    .ToList();
                await ReceiveDirect(op, 1, bRows, 2);

                var initialA = Enumerable.Range(0, 1200)
                    .Select(i => (new object?[] { (long)i, $"k2_{i * 2:D5}_" + new string('p', 40), $"init_a_{i:D4}" }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, initialA, 3);

                var afterInit = new Dictionary<string, long>();
                await DrainUntilWatermark(op, afterInit, 1);

                var secStage = op.GetSecondaryStageForTests(0, 0);
                Assert.Equal(1, secStage.FullBarrierFlushCountForTests);

                // Re-escalate after watermark cleared escalation
                secStage.ForceEscalatedForTests();

                var secondWaveA = Enumerable.Range(0, 800)
                    .Select(i => (new object?[] { (long)(i % 1200), $"k2_{i * 2 + 1:D5}_" + new string('q', 40), $"wave2_a_{i:D4}" }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, secondWaveA, 3);
                Assert.True(secStage.HasStagedData);

                // 1. Localized probe touching ONLY one key near the high end
                string targetKey1 = $"k2_{750 * 2 + 1:D5}_" + new string('q', 40);
                var probeOut = await ReceiveDirect(op, 2, new[] { (new object?[] { targetKey1, "c_750" }, 1) }, 2);

                Assert.Single(probeOut);
                Assert.Contains(probeOut.Keys, k => k.Contains("wave2_a_0750") && k.Contains("c_750"));
                Assert.Equal(1, secStage.SelectiveFlushCountForTests);
                Assert.Equal(1, secStage.FullBarrierFlushCountForTests);
                Assert.True(secStage.HasStagedData);
                Assert.True(secStage.BucketCount > 1);

                // 2. Zero-overlap probe (key completely outside staged bucket bounds)
                var probeMissing = await ReceiveDirect(op, 2, new[] { (new object?[] { "k2_99999_missing", "c_miss" }, 1) }, 2);
                Assert.Empty(probeMissing);
                Assert.Equal(1, secStage.SelectiveFlushZeroOverlapCountForTests);
                Assert.Equal(1, secStage.FullBarrierFlushCountForTests);
                Assert.True(secStage.HasStagedData);

                // 3. Second localized probe on a distant bucket
                string targetKey2 = $"k2_{550 * 2 + 1:D5}_" + new string('q', 40);
                var probeOut2 = await ReceiveDirect(op, 2, new[] { (new object?[] { targetKey2, "c_550" }, 1) }, 2);
                Assert.Single(probeOut2);
                Assert.Contains(probeOut2.Keys, k => k.Contains("wave2_a_0550") && k.Contains("c_550"));
                Assert.Equal(2, secStage.SelectiveFlushCountForTests);
                Assert.Equal(1, secStage.FullBarrierFlushCountForTests);
                Assert.True(secStage.HasStagedData);

                // 4. Broad-overlap probe spanning all remaining buckets must fall back to full barrier cleanly
                var broadProbe = Enumerable.Range(0, 800)
                    .Where(i => i != 750 && i != 550 && i % 4 == 0)
                    .Select(i => (new object?[] { $"k2_{i * 2 + 1:D5}_" + new string('q', 40), $"c_broad_{i}" }, 1))
                    .ToList();
                var broadOut = await ReceiveDirect(op, 2, broadProbe, 2);
                Assert.Equal(broadProbe.Count, broadOut.Count);
                Assert.Equal(2, secStage.FullBarrierFlushCountForTests);

                var finalOut = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, finalOut, 1);
                Assert.False(op.HasDeferredRows);
                Assert.False(secStage.HasStagedData);
            }
            finally
            {
                _pageSizeBytes = null;
                _separatorMode = null;
            }
        }

        // Short text separators: a larger tree still gives buckets to pick from
        [Fact]
        public async Task SelectiveFlushDrainsOnlyOverlappingBucketsWithShortTextSeparators()
        {
            _pageSizeBytes = 1024;
            _separatorMode = FlowtideDotNet.Storage.Tree.SeparatorMode.Truncated;
            try
            {
                var config = new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 256L * 1024,
                    SecondaryL1FlushBytes = 256L * 1024,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 64
                };

                var op = await Start(Star3(), config);
                await InitWatermarksAsync(op);

                var bRows = Enumerable.Range(0, 9000)
                    .Select(i => (new object?[] { (long)i, $"b_{i}" }, 1))
                    .ToList();
                await ReceiveDirect(op, 1, bRows, 2);

                var initialA = Enumerable.Range(0, 9000)
                    .Select(i => (new object?[] { (long)i, $"k2_{i * 2:D5}_" + new string('p', 40), $"init_a_{i:D4}" }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, initialA, 3);

                var afterInit = new Dictionary<string, long>();
                await DrainUntilWatermark(op, afterInit, 1);

                var secStage = op.GetSecondaryStageForTests(0, 0);
                long fullBefore = secStage.FullBarrierFlushCountForTests;
                secStage.ForceEscalatedForTests();

                // Spread over the whole key range
                var secondWaveA = Enumerable.Range(0, 2500)
                    .Select(i => (new object?[] { (long)i, $"k2_{i * 6 + 1:D5}_" + new string('q', 40), $"wave2_a_{i:D4}" }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, secondWaveA, 3);
                Assert.True(secStage.HasStagedData);

                string targetKey = $"k2_{1250 * 6 + 1:D5}_" + new string('q', 40);
                var found = await ReceiveDirect(op, 2, new[] { (new object?[] { targetKey, "c_1250" }, 1) }, 2);

                Assert.Single(found);
                Assert.Contains(found.Keys, k => k.Contains("wave2_a_1250") && k.Contains("c_1250"));
                Assert.True(secStage.BucketCount > 4, $"{secStage.BucketCount} buckets");
                Assert.Equal(1, secStage.SelectiveFlushCountForTests);
                Assert.Equal(fullBefore, secStage.FullBarrierFlushCountForTests);
                Assert.True(secStage.HasStagedData);

                var finalOut = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, finalOut, 1);
                Assert.False(op.HasDeferredRows);
                Assert.False(secStage.HasStagedData);
            }
            finally
            {
                _pageSizeBytes = null;
                _separatorMode = null;
            }
        }

        [Fact]
        public async Task SharedSecondaryShorterPrefixProbeOverlapsExactBucketMinBoundary()
        {
            _pageSizeBytes = 1024;
            // Its buckets need this tree shape
            _separatorMode = FlowtideDotNet.Storage.Tree.SeparatorMode.FullKeys;
            try
            {
                var config = new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 256L * 1024,
                    SecondaryL1FlushBytes = 256L * 1024,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 64
                };

                var op = await Start(SharedPrefixStar6(), config);
                await InitWatermarksAsync(op);

                // Pre-populate B1..B3, C (input 5), and initial A so shared secondary s0_0 = (k1, k2, k0, k3, k4) has many leaves
                await ReceiveDirect(op, 1, Enumerable.Range(0, 900).Select(i => (new object?[] { (long)i, $"b1_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(op, 2, Enumerable.Range(0, 900).Select(i => (new object?[] { (long)i, (long)i, $"b2_{i}" }, 1)).ToList(), 3);
                await ReceiveDirect(op, 3, Enumerable.Range(0, 900).Select(i => (new object?[] { (long)i, (long)i, (long)i, $"b3_{i}" }, 1)).ToList(), 4);
                await ReceiveDirect(op, 5, Enumerable.Range(0, 900).Select(i => (new object?[] { $"k1_{i * 2:D5}_" + new string('p', 24), $"k2_{i:D4}", $"c_{i}" }, 1)).ToList(), 3);
                await ReceiveDirect(op, 0, Enumerable.Range(0, 900).Select(i => (new object?[] { (long)i, $"k1_{i * 2:D5}_" + new string('p', 24), $"k2_{i:D4}", (long)i, (long)i, $"a_init_{i}" }, 1)).ToList(), 6);

                var afterInit = new Dictionary<string, long>();
                await DrainUntilWatermark(op, afterInit, 1);

                var secStage = op.GetSecondaryStageForTests(0, 0);
                secStage.ForceEscalatedForTests();

                // Put the probed key at i == 0 (k1_00001) — mathematically guaranteed to be MinKey[0] of bucket 0!
                // A buggy CompareKeys with length tie-breaking compares [k1_00001] < [k1_00001, "k2_target"] and misses this bucket;
                // CompareKeyPrefix compares only min(lenA, lenB) == 1 columns -> 0 (overlap!).
                string minBoundaryK1 = $"k1_{0 * 2 + 1:D5}_" + new string('q', 24);
                await ReceiveDirect(op, 5, new[] { (new object?[] { minBoundaryK1, "k2_target", "c_min" }, 1) }, 3);

                var wave2 = Enumerable.Range(0, 600)
                    .Select(i => (new object?[]
                    {
                        (long)(i % 900),
                        i == 0 ? minBoundaryK1 : $"k1_{i * 2 + 1:D5}_" + new string('q', 24),
                        i == 0 ? "k2_target" : $"k2_w2_{i:D4}",
                        (long)(i % 900),
                        (long)(i % 900),
                        $"a_w2_{i}"
                    }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, wave2, 6);
                Assert.True(secStage.HasStagedData);

                // Input 4 (D) probes s0_0 with prefix length 1 (k1 == minBoundaryK1) against composite key length 2 (k1, k2)
                var probeOut = await ReceiveDirect(op, 4, new[] { (new object?[] { minBoundaryK1, "d_min" }, 1) }, 2);
                Assert.Single(probeOut);
                Assert.Contains(probeOut.Keys, k => k.Contains("a_w2_0") && k.Contains("c_min") && k.Contains("d_min"));
                Assert.Equal(1, secStage.SelectiveFlushCountForTests);
                Assert.Equal(1, secStage.FullBarrierFlushCountForTests);
                Assert.True(secStage.HasStagedData);
            }
            finally
            {
                _pageSizeBytes = null;
                _separatorMode = null;
            }
        }

        [Fact]
        public async Task ProcessRoundBypassesWhenSecondaryEscalatedAndPeerCoalesceDisabled()
        {
            var op = await Start(Star3(), new OperatorConfig
            {
                Buffering = true,
                StageEvery = false,
                MaxPeerCoalesceMs = 0,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 256L * 1024,
                SecondaryL1FlushBytes = 256L * 1024
            });

            await ReceiveDirect(op, 1, Enumerable.Range(0, 50).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);

            var msgA = CreateMessage(Enumerable.Range(0, 50).Select(i => (new object?[] { (long)i, (long)i, $"a_{i}" }, 1)).ToList(), 3);
            var msgC = CreateMessage(Enumerable.Range(0, 50).Select(i => (new object?[] { (long)i, $"c_{i}" }, 1)).ToList(), 2);
            var actual = new Dictionary<string, long>();
            try
            {
                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(0, msgA.Data),
                    new RoundMessage<StreamEventBatch>(2, msgC.Data)
                };
                await foreach (var part in op.OnRecieveRound(round, 0))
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
            }
            finally
            {
                msgA.Data.Data.Return();
                msgC.Data.Data.Return();
            }

            Assert.Equal(0, op.RoundsSideBySide);
            Assert.Equal(50, actual.Count);
            for (int i = 0; i < 50; i++)
            {
                Assert.Equal(1L, actual[$"{i}|{i}|a_{i}|{i}|b_{i}|{i}|c_{i}"]);
            }
        }

        [Fact]
        public async Task LowThroughputPeerCoalescesAndFlushesPendingOnTransitionToInactive()
        {
            var op = await Start(Star3(), new OperatorConfig
            {
                Buffering = true,
                StageEvery = false,
                MaxPeerCoalesceMs = 5000,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 4096,
                SecondaryL1FlushBytes = 64L * 1024 * 1024
            });
            await InitWatermarksAsync(op);

            await ReceiveDirect(op, 1, Enumerable.Range(0, 50).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);
            await ReceiveDirect(op, 0, Enumerable.Range(0, 50).Select(i => (new object?[] { (long)i, (long)i, $"a_{i}" }, 1)).ToList(), 3);

            var secStage = op.GetSecondaryStageForTests(0, 0);
            Assert.True(secStage.HasStagedData);

            for (int i = 0; i < 5; i++)
            {
                var immediate = await ReceiveDirect(op, 2, new[] { (new object?[] { (long)i, $"c_{i}" }, 1) }, 2);
                Assert.Empty(immediate);
            }
            Assert.True(op.HasDeferredRows);

            // Transition secondary from active -> inactive while C still has pending coalesced rows
            await secStage.FlushAllAsync();
            secStage.ClearEscalationForWatermark();
            Assert.False(secStage.HasStagedData);
            Assert.False(secStage.IsEscalated);

            // Next C probe must flush all 5 previously coalesced rows + itself immediately (no orphaned rows)
            var flushed = await ReceiveDirect(op, 2, new[] { (new object?[] { 5L, "c_5" }, 1) }, 2);
            Assert.Equal(6, flushed.Count);
            for (int i = 0; i < 6; i++)
            {
                Assert.Equal(1L, flushed[$"{i}|{i}|a_{i}|{i}|b_{i}|{i}|c_{i}"]);
            }
            Assert.False(op.HasDeferredRows);
        }

        private static void MergeWeights(Dictionary<string, long> src, Dictionary<string, long> dst)
        {
            foreach (var kv in src)
            {
                long next = (dst.TryGetValue(kv.Key, out long cur) ? cur : 0) + kv.Value;
                if (next == 0)
                {
                    dst.Remove(kv.Key);
                }
                else
                {
                    dst[kv.Key] = next;
                }
            }
        }

        [Fact]
        public async Task WaveSchedulerOuterJoinNullablePrioritySwitchesWavesDeterministically()
        {
            // Part 1: 3-drainer Star3(Inner, Left): input 0 = preserved, input 1 = inner/non-nullable (round-robin next after 0!),
            // input 2 = outer-join nullable. With WaveMinMs = WaveMaxMs = 60s, WaveMaxBytes = 64MB, OuterWaveMaxBytes = 512:
            // preserved input 0 yields mid-wave due to OuterWaveMaxBytes AND Priority 2 MUST pick nullable input 2 ahead of round-robin input 1!
            var op = await Start(Star3(JoinType.Inner, JoinType.Left), new OperatorConfig
            {
                Buffering = true,
                StageEvery = true,
                MinSwapBytes = 1024,
                DrainPages = 1,
                MaxPeerCoalesceMs = 0,
                WaveMinMs = 60_000,
                WaveMaxMs = 60_000,
                WaveMaxBytes = 64L * 1024 * 1024,
                OuterWaveMaxMs = 60_000,
                OuterWaveMaxBytes = 512,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 4096,
                SecondaryL1FlushBytes = 2048,
                SecondaryEmitChunkRows = 32
            });

            var chunkOrder = new List<int>();
            var drainer1Chunk0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var drainer0Chunk0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseDrainer1Chunk0 = new ManualResetEventSlim(false);
            using var releaseDrainer0Chunk0 = new ManualResetEventSlim(false);
            int held1Once = 0;
            int held0Once = 0;
            op.CoordinatorForTests.StagedDrainChunkHookForTests = targetId =>
            {
                lock (chunkOrder)
                {
                    chunkOrder.Add(targetId);
                }
                if (targetId == 1 && Interlocked.Exchange(ref held1Once, 1) == 0)
                {
                    drainer1Chunk0Entered.TrySetResult();
                    releaseDrainer1Chunk0.Wait(TimeSpan.FromSeconds(10));
                }
                else if (targetId == 0 && Interlocked.Exchange(ref held0Once, 1) == 0)
                {
                    drainer0Chunk0Entered.TrySetResult();
                    releaseDrainer0Chunk0.Wait(TimeSpan.FromSeconds(10));
                }
            };

            var actual = new Dictionary<string, long>();
            try
            {
                // 1. Start drainer 1 (non-nullable B) alone and pause on chunk 0 (holds single-drainer reservation ActiveWaveOwner == 1)
                var bRows = Enumerable.Range(0, 64)
                    .Select(i => (new object?[] { (long)i, $"b_{i}_" + new string('y', 80) }, 1))
                    .ToList();
                MergeWeights(await ReceiveDirect(op, 1, bRows, 2), actual);
                await drainer1Chunk0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, op.CoordinatorForTests.ActiveWaveOwnerForTests);

                // 2. Start drainer 0 (preserved A) -> waits while drainer 1 holds its chunk-0 group reservation
                var aRows = Enumerable.Range(0, 128)
                    .Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('x', 80) }, 1))
                    .ToList();
                MergeWeights(await ReceiveDirect(op, 0, aRows, 3), actual);
                await WaitUntilAsync(() => op.CoordinatorForTests.IsWaveWaitingForTests(0));

                // 3. Release drainer 1 chunk 0 -> hands off to drainer 0 (pauses on chunk 0), drainer 1 enters waiting
                releaseDrainer1Chunk0.Set();
                await drainer0Chunk0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilAsync(() => op.CoordinatorForTests.IsWaveWaitingForTests(1));

                // 4. Start drainer 2 (nullable C) -> enters waiting while preserved input 0 holds chunk 0
                var cRows = Enumerable.Range(0, 64)
                    .Select(i => (new object?[] { (long)i, $"c_{i}_" + new string('z', 80) }, 1))
                    .ToList();
                MergeWeights(await ReceiveDirect(op, 2, cRows, 2), actual);
                await WaitUntilAsync(() =>
                    op.CoordinatorForTests.IsWaveWaitingForTests(1) && op.CoordinatorForTests.IsWaveWaitingForTests(2));

                // Stage additional rows on input 0 so it definitely has remaining chunks after chunk 0 yields
                var aRows2 = Enumerable.Range(128, 64)
                    .Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('x', 80) }, 1))
                    .ToList();
                MergeWeights(await ReceiveDirect(op, 0, aRows2, 3), actual);
            }
            finally
            {
                releaseDrainer1Chunk0.Set();
                releaseDrainer0Chunk0.Set();
            }

            await DrainUntilCheckpoint(op, actual, 1);

            Assert.True(op.WaveSwitchesForTests > 0);
            int first0 = chunkOrder.IndexOf(0);
            int last0 = chunkOrder.LastIndexOf(0);
            Assert.True(first0 >= 0 && first0 + 1 < chunkOrder.Count);
            // The chunk IMMEDIATELY after preserved input 0's first chunk MUST be nullable input 2 (NOT round-robin next input 1!)
            Assert.Equal(2, chunkOrder[first0 + 1]);
            Assert.True(last0 > first0 + 1, $"Expected input 0 to resume later; order: [{string.Join(",", chunkOrder)}]");
            Assert.Equal(64, actual.Count);
            Assert.False(op.HasDeferredRows);

            await CleanupOperatorRunAsync(op);

            // Part 2: Negative control on Star3(Inner, Inner) with identical huge WaveMaxMs/WaveMaxBytes and tiny OuterWaveMaxBytes=512:
            // with NO outer-join nullable inputs, input 0 must NOT yield mid-wave!
            var innerOp = await Start(Star3(JoinType.Inner, JoinType.Inner), new OperatorConfig
            {
                Buffering = true,
                StageEvery = true,
                MinSwapBytes = 1024,
                DrainPages = 1,
                MaxPeerCoalesceMs = 0,
                WaveMinMs = 60_000,
                WaveMaxMs = 60_000,
                WaveMaxBytes = 64L * 1024 * 1024,
                OuterWaveMaxMs = 60_000,
                OuterWaveMaxBytes = 512,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 4096,
                SecondaryL1FlushBytes = 2048,
                SecondaryEmitChunkRows = 32
            });

            var innerOrder = new List<int>();
            var i1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var i0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var relI1 = new ManualResetEventSlim(false);
            using var relI0 = new ManualResetEventSlim(false);
            int i1Held = 0;
            int i0Held = 0;
            innerOp.CoordinatorForTests.StagedDrainChunkHookForTests = targetId =>
            {
                lock (innerOrder)
                {
                    innerOrder.Add(targetId);
                }
                if (targetId == 1 && Interlocked.Exchange(ref i1Held, 1) == 0)
                {
                    i1Entered.TrySetResult();
                    relI1.Wait(TimeSpan.FromSeconds(10));
                }
                else if (targetId == 0 && Interlocked.Exchange(ref i0Held, 1) == 0)
                {
                    i0Entered.TrySetResult();
                    relI0.Wait(TimeSpan.FromSeconds(10));
                }
            };

            try
            {
                await ReceiveDirect(innerOp, 1, Enumerable.Range(0, 64).Select(i => (new object?[] { (long)i, $"b_{i}_" + new string('y', 80) }, 1)).ToList(), 2);
                await i1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await ReceiveDirect(innerOp, 0, Enumerable.Range(0, 192).Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('x', 80) }, 1)).ToList(), 3);
                Assert.True(SpinWait.SpinUntil(() => innerOp.CoordinatorForTests.ActiveWaveOwnerForTests == 0, TimeSpan.FromSeconds(10)));
                await ReceiveDirect(innerOp, 2, Enumerable.Range(0, 64).Select(i => (new object?[] { (long)i, $"c_{i}_" + new string('z', 80) }, 1)).ToList(), 2);
                Assert.True(SpinWait.SpinUntil(() => innerOp.CoordinatorForTests.IsWaveWaitingForTests(2), TimeSpan.FromSeconds(10)));
                relI1.Set();
                await i0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(SpinWait.SpinUntil(() => innerOp.CoordinatorForTests.IsWaveWaitingForTests(1) && innerOp.CoordinatorForTests.IsWaveWaitingForTests(2), TimeSpan.FromSeconds(10)));
            }
            finally
            {
                relI1.Set();
                relI0.Set();
            }

            var innerOut = new Dictionary<string, long>();
            await DrainUntilCheckpoint(innerOp, innerOut, 1);

            // Unlike Part 1 (where chunkOrder[first0 + 1] == 2 due to OuterWaveMaxBytes), input 0 must NOT yield after chunk 0 on an inner join!
            int inFirst0 = innerOrder.IndexOf(0);
            int inLast0 = innerOrder.LastIndexOf(0);
            Assert.True(inFirst0 >= 0 && inLast0 > inFirst0);
            Assert.Equal(0, innerOrder[inFirst0 + 1]);
        }

        [Fact]
        public async Task WaveSchedulerWithTwoNullableInputsDoesNotStarvePreservedInput()
        {
            // Star3(Left, Left): input 0 = preserved, inputs 1 and 2 = BOTH nullable.
            // Use 1 KiB B+ tree pages and seed b/c so their trees are depth >= 2 and route into multiple distinct B-epsilon
            // sibling buckets (wave groups), guaranteeing > OverdueQuantum (4) nullable groups before checkpoint.
            _pageSizeBytes = 1024;
            var op = await Start(Star3(JoinType.Left, JoinType.Left), new OperatorConfig
            {
                Buffering = true,
                StageEvery = true,
                MinSwapBytes = 1024,
                DrainPages = 1,
                MaxPeerCoalesceMs = 0,
                WaveMinMs = 60_000,
                WaveMaxMs = 60_000,
                WaveMaxBytes = 512,
                OuterWaveMaxMs = 60_000,
                OuterWaveMaxBytes = 512,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 4096,
                SecondaryL1FlushBytes = 2048,
                SecondaryEmitChunkRows = 32
            });

            var actual = new Dictionary<string, long>();
            // Seed b & c with 120 keys so both primary B+ trees split into multiple leaf pages (multiple B-epsilon buckets).
            MergeWeights(await ReceiveDirect(op, 1, Enumerable.Range(1000, 120).Select(i => (new object?[] { (long)i, $"sb_{i}_" + new string('y', 64) }, 1)).ToList(), 2), actual);
            MergeWeights(await ReceiveDirect(op, 2, Enumerable.Range(1000, 120).Select(i => (new object?[] { (long)i, $"sc_{i}_" + new string('z', 64) }, 1)).ToList(), 2), actual);
            await DrainUntilCheckpoint(op, actual, 1);

            var chunkOrder = new List<int>();
            var drainer0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var drainer1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var release0 = new ManualResetEventSlim(false);
            using var release1 = new ManualResetEventSlim(false);
            int held0 = 0;
            int held1 = 0;
            int chunks0 = 0;
            op.CoordinatorForTests.StagedDrainChunkHookForTests = targetId =>
            {
                lock (chunkOrder)
                {
                    chunkOrder.Add(targetId);
                }
                if (targetId == 0)
                {
                    Interlocked.Increment(ref chunks0);
                    if (Interlocked.Exchange(ref held0, 1) == 0)
                    {
                        drainer0Entered.TrySetResult();
                        release0.Wait(TimeSpan.FromSeconds(10));
                    }
                }
                else if (targetId == 1 && Interlocked.Exchange(ref held1, 1) == 0)
                {
                    drainer1Entered.TrySetResult();
                    release1.Wait(TimeSpan.FromSeconds(10));
                }
            };

            try
            {
                // Start drainer 0 (preserved) and pause on chunk 0 (holds single-drainer reservation ActiveWaveOwner == 0)
                MergeWeights(await ReceiveDirect(op, 0, Enumerable.Range(0, 160).Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('x', 80) }, 1)).ToList(), 3), actual);
                await drainer0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(0, op.CoordinatorForTests.ActiveWaveOwnerForTests);

                // Start drainer 1 (nullable) -> waits while drainer 0 holds chunk 0
                MergeWeights(await ReceiveDirect(op, 1, Enumerable.Range(0, 160).Select(i => (new object?[] { (long)i, $"b_{i}_" + new string('y', 80) }, 1)).ToList(), 2), actual);
                await WaitUntilAsync(() => op.CoordinatorForTests.IsWaveWaitingForTests(1));

                // Release drainer 0 -> hands off to nullable drainer 1 (pauses on chunk 0), drainer 0 enters waiting
                release0.Set();
                await drainer1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilAsync(() => op.CoordinatorForTests.IsWaveWaitingForTests(0));

                // Start drainer 2 (nullable) -> enters waiting while nullable 1 holds chunk 0
                MergeWeights(await ReceiveDirect(op, 2, Enumerable.Range(0, 160).Select(i => (new object?[] { (long)i, $"c_{i}_" + new string('z', 80) }, 1)).ToList(), 2), actual);
                await WaitUntilAsync(() =>
                    op.CoordinatorForTests.IsWaveWaitingForTests(0) && op.CoordinatorForTests.IsWaveWaitingForTests(2));
            }
            finally
            {
                release0.Set();
                release1.Set();
            }

            // Wait for preserved input 0 to receive its overdue fairness turn BEFORE checkpoint injects Urgent scopes.
            await WaitUntilAsync(() => Volatile.Read(ref chunks0) >= 2);
            await DrainUntilCheckpoint(op, actual, 2);

            // Under bounded-fairness outer wave scheduling (OverdueQuantum = 4), nullable inputs 1 & 2 get initial priority
            // while preserved input 0 is NOT IsHalfFull, and preserved input 0 receives bounded overdue turns BEFORE
            // nullable inputs 1 & 2 finish rather than starving indefinitely.
            int first1 = chunkOrder.IndexOf(1);
            int last1 = chunkOrder.LastIndexOf(1);
            int last2 = chunkOrder.LastIndexOf(2);
            int lastNullable = Math.Max(last1, last2);
            Assert.True(first1 >= 0 && lastNullable > first1);
            int next0 = chunkOrder.IndexOf(0, first1 + 1);
            Assert.True(next0 > first1 && next0 < lastNullable,
                $"Expected preserved input 0 to receive an overdue fairness turn before nullable inputs 1 & 2 finished; order: [{string.Join(",", chunkOrder)}]");
            Assert.Equal(160, actual.Count);

            // Part 2: When preserved input 0 IS under >= 50% backpressure (IsHalfFull), two nullable peers
            // must STILL hand off relief turns so preserved input 0 is never starved.
            var opBp = await Start(Star3(JoinType.Left, JoinType.Left), new OperatorConfig
            {
                Buffering = true,
                StageEvery = true,
                MinSwapBytes = 1024,
                MaxBytes = 4096, // small cap so preserved input 0 stays IsHalfFull
                DrainPages = 1,
                MaxPeerCoalesceMs = 0,
                WaveMinMs = 60_000,
                WaveMaxMs = 60_000,
                WaveMaxBytes = 512,
                OuterWaveMaxMs = 60_000,
                OuterWaveMaxBytes = 512,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 4096,
                SecondaryL1FlushBytes = 2048,
                SecondaryEmitChunkRows = 32
            });
            try
            {
                var bpOrder = new List<int>();
                var bp0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var bp1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var bpRel0 = new ManualResetEventSlim(false);
                using var bpRel1 = new ManualResetEventSlim(false);
                int bpH0 = 0;
                int bpH1 = 0;
                int bp0Chunks = 0;
                opBp.CoordinatorForTests.StagedDrainChunkHookForTests = targetId =>
                {
                    lock (bpOrder)
                    {
                        bpOrder.Add(targetId);
                    }
                    if (targetId == 0)
                    {
                        Interlocked.Increment(ref bp0Chunks);
                        if (Interlocked.Exchange(ref bpH0, 1) == 0)
                        {
                            bp0Entered.TrySetResult();
                            bpRel0.Wait(TimeSpan.FromSeconds(10));
                        }
                    }
                    else if (targetId == 1 && Interlocked.Exchange(ref bpH1, 1) == 0)
                    {
                        bp1Entered.TrySetResult();
                        bpRel1.Wait(TimeSpan.FromSeconds(10));
                    }
                };
                var bpActual = new Dictionary<string, long>();
                try
                {
                    MergeWeights(await ReceiveDirect(opBp, 0, Enumerable.Range(0, 160).Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('x', 80) }, 1)).ToList(), 3), bpActual);
                    await bp0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    MergeWeights(await ReceiveDirect(opBp, 1, Enumerable.Range(0, 160).Select(i => (new object?[] { (long)i, $"b_{i}_" + new string('y', 80) }, 1)).ToList(), 2), bpActual);
                    await WaitUntilAsync(() => opBp.CoordinatorForTests.IsWaveWaitingForTests(1));
                    bpRel0.Set();
                    await bp1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    await WaitUntilAsync(() => opBp.CoordinatorForTests.IsWaveWaitingForTests(0));
                    MergeWeights(await ReceiveDirect(opBp, 2, Enumerable.Range(0, 160).Select(i => (new object?[] { (long)i, $"c_{i}_" + new string('z', 80) }, 1)).ToList(), 2), bpActual);
                    await WaitUntilAsync(() =>
                        opBp.CoordinatorForTests.IsWaveWaitingForTests(0) && opBp.CoordinatorForTests.IsWaveWaitingForTests(2));
                }
                finally
                {
                    bpRel0.Set();
                    bpRel1.Set();
                }

                // Wait for IsHalfFull preserved input 0 to get a relief turn before checkpoint starts.
                await WaitUntilAsync(() => Volatile.Read(ref bp0Chunks) >= 2);
                await DrainUntilCheckpoint(opBp, bpActual, 1);

                int bpFirst1 = bpOrder.IndexOf(1);
                int bpLastNullable = Math.Max(bpOrder.LastIndexOf(1), bpOrder.LastIndexOf(2));
                int bpRelief0 = bpOrder.IndexOf(0, bpFirst1 + 1);
                Assert.True(bpRelief0 > bpFirst1 && bpRelief0 < bpLastNullable,
                    $"Expected IsHalfFull preserved input 0 to get relief turn before nullable inputs finished; order: [{string.Join(",", bpOrder)}]");
                Assert.Equal(160, bpActual.Count);
            }
            finally
            {
                await CleanupOperatorRunAsync(opBp);
            }
        }

        [Fact]
        public async Task WaveSchedulerMixedInnerAndOuterDoesNotStarveInnerInput()
        {
            // Star3(Inner, Left): input 0 = preserved, input 1 = inner/non-nullable, input 2 = nullable.
            // With all 3 drainers active under small byte caps, 0 -> 2 -> 1 (inner input 1 MUST NOT be starved by 0 <-> 2!).
            var op = await Start(Star3(JoinType.Inner, JoinType.Left), new OperatorConfig
            {
                Buffering = true,
                StageEvery = true,
                MinSwapBytes = 1024,
                DrainPages = 1,
                MaxPeerCoalesceMs = 0,
                WaveMinMs = 60_000,
                WaveMaxMs = 60_000,
                WaveMaxBytes = 512,
                OuterWaveMaxMs = 60_000,
                OuterWaveMaxBytes = 512,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 4096,
                SecondaryL1FlushBytes = 2048,
                SecondaryEmitChunkRows = 32
            });

            var chunkOrder = new List<int>();
            var drainer1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var drainer0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var rel1 = new ManualResetEventSlim(false);
            using var rel0 = new ManualResetEventSlim(false);
            int h1 = 0;
            int h0 = 0;
            op.CoordinatorForTests.StagedDrainChunkHookForTests = targetId =>
            {
                lock (chunkOrder)
                {
                    chunkOrder.Add(targetId);
                }
                if (targetId == 1 && Interlocked.Exchange(ref h1, 1) == 0)
                {
                    drainer1Entered.TrySetResult();
                    rel1.Wait(TimeSpan.FromSeconds(10));
                }
                else if (targetId == 0 && Interlocked.Exchange(ref h0, 1) == 0)
                {
                    drainer0Entered.TrySetResult();
                    rel0.Wait(TimeSpan.FromSeconds(10));
                }
            };

            var actual = new Dictionary<string, long>();
            try
            {
                MergeWeights(await ReceiveDirect(op, 1, Enumerable.Range(0, 128).Select(i => (new object?[] { (long)i, $"b_{i}_" + new string('y', 80) }, 1)).ToList(), 2), actual);
                await drainer1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                MergeWeights(await ReceiveDirect(op, 0, Enumerable.Range(0, 128).Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('x', 80) }, 1)).ToList(), 3), actual);
                await WaitUntilAsync(() => op.CoordinatorForTests.IsWaveWaitingForTests(0));
                rel1.Set();
                await drainer0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilAsync(() => op.CoordinatorForTests.IsWaveWaitingForTests(1));
                MergeWeights(await ReceiveDirect(op, 2, Enumerable.Range(0, 128).Select(i => (new object?[] { (long)i, $"c_{i}_" + new string('z', 80) }, 1)).ToList(), 2), actual);
                await WaitUntilAsync(() =>
                    op.CoordinatorForTests.IsWaveWaitingForTests(1) && op.CoordinatorForTests.IsWaveWaitingForTests(2));
            }
            finally
            {
                rel1.Set();
                rel0.Set();
            }

            await DrainUntilCheckpoint(op, actual, 1);

            // Bounded outer-join priority + oldest-waiter fairness:
            // 0 yields immediately to nullable 2, and when a non-nullable peer runs next (either on overdue aging
            // or once nullable 2 finishes), inner input 1 (oldest waiter) runs BEFORE 0 resumes.
            int first0 = chunkOrder.IndexOf(0);
            Assert.True(first0 >= 0 && first0 + 1 < chunkOrder.Count,
                $"Expected nullable input 2 to run immediately after 0; order: [{string.Join(",", chunkOrder)}]");
            Assert.Equal(2, chunkOrder[first0 + 1]);
            int firstNonNullableAfter2 = -1;
            for (int idx = first0 + 1; idx < chunkOrder.Count; idx++)
            {
                if (chunkOrder[idx] != 2)
                {
                    firstNonNullableAfter2 = chunkOrder[idx];
                    break;
                }
            }
            Assert.Equal(1, firstNonNullableAfter2);
            Assert.Equal(128, actual.Count);
        }

        [Fact]
        public async Task TightSecondaryBufferCapTriggersBackpressureWithoutDeadlock()
        {
            // Part 1: Deterministic backpressure proof (no lock-held spinning!)
            var opBp = await Start(Star3(), new OperatorConfig
            {
                Buffering = true,
                StageEvery = false,
                MaxPeerCoalesceMs = 0,
                ForceStageSecondaries = true,
                SecondaryMaxBytes = 2048,
                SecondaryRootFlushBytes = 1024,
                SecondaryL1FlushBytes = 512,
                SecondaryBufferPageBytes = 1024,
                SecondaryEmitChunkRows = 16
            });
            try
            {
                var sec0 = opBp.GetSecondaryStageForTests(0, 0);
                var drainerPaused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseDrainer = new ManualResetEventSlim(false);
                int pausedOnce = 0;
                sec0.DrainChunkHookForTests = (_, _) =>
                {
                    if (Interlocked.Exchange(ref pausedOnce, 1) == 0)
                    {
                        drainerPaused.TrySetResult();
                        releaseDrainer.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                try
                {
                    var batch1 = Enumerable.Range(1000, 200)
                        .Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('m', 32) }, 1))
                        .ToList();
                    await ReceiveDirect(opBp, 0, batch1, 3);
                    await drainerPaused.Task.WaitAsync(TimeSpan.FromSeconds(10));

                    // Batch 2 pushes buffered bytes over 2048 while drainer is held -> background spill enters backpressure wait
                    var batch2 = Enumerable.Range(2000, 200)
                        .Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('m', 32) }, 1))
                        .ToList();
                    await ReceiveDirect(opBp, 0, batch2, 3);

                    // Wait on main test thread (holding NO locks) for background spill to register backpressure
                    Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref sec0.BackpressureWaitsForTests) > 0, TimeSpan.FromSeconds(10)));
                }
                finally
                {
                    releaseDrainer.Set();
                }

                var bpOut = new Dictionary<string, long>();
                await DrainUntilCheckpoint(opBp, bpOut, 1);
                Assert.True(sec0.BackpressureWaitsForTests > 0);
                Assert.False(opBp.HasDeferredRows);
            }
            finally
            {
                await CleanupOperatorRunAsync(opBp);
            }

            // Part 2: Concurrent 4-way star workload under tight caps matches exact reference
            var batches = new List<(int targetId, List<(object?[] row, int weight)> rows, int colCount)>();
            for (int step = 0; step < 30; step++)
            {
                var aRows = Enumerable.Range(0, 80)
                    .Select(i => (new object?[] { (long)((step * 80 + i) % 200), (long)((step * 37 + i) % 150), $"s3_{(step * 17 + i) % 120:D3}", $"a_{step}_{i}_" + new string('m', 48) }, 1))
                    .ToList();
                batches.Add((0, aRows, 4));
                if (step % 3 == 0)
                {
                    batches.Add((1, Enumerable.Range(0, 20).Select(i => (new object?[] { (long)((step * 13 + i) % 200), $"b_{step}_{i}" }, 1)).ToList(), 2));
                    batches.Add((2, Enumerable.Range(0, 20).Select(i => (new object?[] { (long)((step * 11 + i) % 150), $"c_{step}_{i}" }, 1)).ToList(), 2));
                    batches.Add((3, Enumerable.Range(0, 20).Select(i => (new object?[] { $"s3_{(step * 7 + i) % 120:D3}", $"d_{step}_{i}" }, 1)).ToList(), 2));
                }
            }

            var reference = await RunWorkloadAsync(
                Star4(),
                batches,
                new OperatorConfig { Buffering = false, StageEvery = false, ForceStageSecondaries = false });

            var staged = await RunWorkloadAsync(
                Star4(),
                batches,
                new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = true,
                    MinSwapBytes = 2048,
                    MaxBytes = 32 * 1024,
                    DrainPages = 2,
                    MaxPeerCoalesceMs = 10,
                    ForceStageSecondaries = true,
                    SecondaryMaxBytes = 4 * 1024,
                    SecondaryRootFlushBytes = 2048,
                    SecondaryL1FlushBytes = 1024,
                    SecondaryEmitChunkRows = 16
                });

            Assert.NotEmpty(reference);
            Assert.Equal(reference, staged);
        }

        [Fact]
        public async Task SecondaryDrainerFaultFailsClosedAndSameStateManagerRecoveryCleansEphemeralStores()
        {
            var config = new OperatorConfig
            {
                Buffering = true,
                StageEvery = false,
                MaxPeerCoalesceMs = 0,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 1024,
                SecondaryL1FlushBytes = 512,
                SecondaryEmitChunkRows = 16
            };

            // Seed committed checkpoint state (k = 1000..1049) and overlapping wave2 (k = 1000..1249)
            var seedB = Enumerable.Range(1000, 250).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList();
            var seedA = Enumerable.Range(1000, 50).Select(i => (new object?[] { (long)i, $"k2_{i:D5}_" + new string('s', 24), $"seed_{i}" }, 1)).ToList();
            var wave2A = Enumerable.Range(1000, 250).Select(i => (new object?[] { (long)i, $"k2_{i:D5}_" + new string('s', 24), $"w2_{i}_" + new string('f', 32) }, 1)).ToList();
            var probeC = Enumerable.Range(1000, 250).Select(i => (new object?[] { $"k2_{i:D5}_" + new string('s', 24), $"c_{i}" }, 1)).ToList();

            var referenceBatches = new List<(int, List<(object?[], int)>, int)>
            {
                (1, seedB, 2),
                (0, seedA, 3),
                (0, wave2A, 3),
                (2, probeC, 2)
            };
            var expected = await RunWorkloadAsync(
                Star3(),
                referenceBatches,
                new OperatorConfig { Buffering = false, StageEvery = false, ForceStageSecondaries = false });

            _useReservoirStorage = true;
            try
            {
                var op = await Start(Star3(), config);
                await ReceiveDirect(op, 1, seedB, 2);
                await ReceiveDirect(op, 0, seedA, 3);
                var cpOut = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, cpOut, 1);
                await SaveCheckpoint();

                // Inject a mid-drain fault AFTER chunk 0 has already applied uncommitted mutations to s0_0 and created stg0_s0_beps_pages_0
                var secStage = op.GetSecondaryStageForTests(0, 0);
                var faultObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int chunkCounter = 0;
                secStage.DrainChunkHookForTests = (_, _) =>
                {
                    int n = Interlocked.Increment(ref chunkCounter);
                    if (n == 2)
                    {
                        faultObserved.TrySetResult();
                        throw new IOException("Injected secondary drainer storage failure");
                    }
                };

                await ReceiveDirect(op, 0, wave2A, 3);
                await faultObserved.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(SpinWait.SpinUntil(() => secStage.HasFault, TimeSpan.FromSeconds(10)));
                Assert.True(GetStateClient().StateExists("stg0_s0_beps_pages_0"), "Expected ephemeral secondary page store to exist before recovery");

                var ex = await Assert.ThrowsAsync<IOException>(() =>
                    ReceiveDirect(op, 2, new[] { (new object?[] { $"k2_{1001:D5}_" + new string('s', 24), "c_fail" }, 1) }, 2));
                Assert.Contains("Injected secondary drainer storage failure", ex.Message);
                await Assert.ThrowsAsync<IOException>(() => op.OnCheckpoint());

                // Real StateManager rollback + operator re-init (rolls back partial uncommitted s0_0 chunk 0 AND runs CleanupEphemeralStoresAsync!)
                await RestoreStateManager();
                await ReinitializeOperator(op);
                config.Apply(op, 1);

                // Replay the exact post-checkpoint overlapping batch (k = 1000..1249) + probe all keys and assert exact reference parity
                var recovered = new Dictionary<string, long>();
                await op.Targets[0].SendAsync(CreateMessage(wave2A, 3));
                await op.Targets[2].SendAsync(CreateMessage(probeC, 2));
                await DrainUntilCheckpoint(op, recovered, 2);

                Assert.Equal(expected, recovered);
                Assert.False(op.HasDeferredRows);

                // Part 2: Exercise CleanupEphemeralStoresAsync directly when stg0_s0_beps_pages_0 survives on the same StateManager
                // without RestoreStateManager(), leaving s0_0 dormant after reinit so EnsureBufferStoresAsync does NOT run.
                await CleanupOperatorRunAsync(op);
            }
            finally
            {
                _useReservoirStorage = false;
            }

            var opCleanup = await Start(Star3(), config);
            var cleanupClient = GetStateClient();
            var cleanupCols = new List<int> { 0, 1 };
            // Pre-populate stg0_s0_beps_pages_0 with detached temp buffer pages, simulating surviving ephemeral state before re-init
            var survivingStore = await BEpsilonTreeStage.OpenBufferStoreAsync(cleanupClient, "stg0_s0_beps_pages_0", cleanupCols, 2, GlobalMemoryManager.Instance);
            long WriteDetachedTempPage(long k0, long k1)
            {
                var c0 = Column.Create(GlobalMemoryManager.Instance);
                var c1 = Column.Create(GlobalMemoryManager.Instance);
                c0.Add(new Int64Value(k0));
                c1.Add(new Int64Value(k1));
                var kb = new EventBatchData(new IColumn[] { c0, c1 });
                var kc = new ColumnKeyStorageContainer(2, kb, 1);
                var wm = ((IMemoryAllocator)GlobalMemoryManager.Instance).AllocateMemory(sizeof(int));
                System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(wm.Span)[0] = 1;
                var wc = new MultiJoinWeightContainer(wm, 1, GlobalMemoryManager.Instance);
                return survivingStore.Staging.StoreBufferPageDirect(kc, wc);
            }

            // Positive control BEFORE ReinitializeOperator: a detached temp page is readable via ReadAndFreeBufferPageDirectAsync
            long positiveControlPageId = WriteDetachedTempPage(11, 22);
            using (var positivePage = await survivingStore.Staging.ReadAndFreeBufferPageDirectAsync(positiveControlPageId))
            {
                Assert.Equal(1, positivePage.Keys.Count);
            }

            long survivingPageId = WriteDetachedTempPage(42, 99);
            Assert.True(cleanupClient.StateExists("stg0_s0_beps_pages_0"));

            // ReinitializeOperator without RestoreStateManager and WITHOUT re-escalating s0_0 (stays dormant!)
            await ReinitializeOperator(opCleanup);
            Assert.False(opCleanup.GetSecondaryStageForTests(0, 0).IsEscalated);
            Assert.False(opCleanup.GetSecondaryStageForTests(0, 0).IsAllocatedForTests);

            // Re-open stg0_s0_beps_pages_0 and verify CleanupEphemeralStoresAsync evicted survivingPageId via Clear() -> Reset(true)
            var verifyStore = await BEpsilonTreeStage.OpenBufferStoreAsync(cleanupClient, "stg0_s0_beps_pages_0", cleanupCols, 2, GlobalMemoryManager.Instance);
            await Assert.ThrowsAnyAsync<Exception>(async () =>
            {
                using var leakedPage = await verifyStore.Staging.ReadAndFreeBufferPageDirectAsync(survivingPageId);
            });
        }

        [Fact]
        public async Task SelectiveFlushCancellationWhileWaitingForInFlightThrowsPromptlyWithoutSpinning()
        {
            _pageSizeBytes = 1024;
            try
            {
                var config = new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 1024,
                    SecondaryL1FlushBytes = 512,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 16
                };

                var op = await Start(Star3(), config);
                var secStage = op.GetSecondaryStageForTests(0, 0);

                var drainerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseDrainer = new ManualResetEventSlim(false);
                secStage.DrainChunkHookForTests = (_, _) =>
                {
                    drainerEntered.TrySetResult();
                    releaseDrainer.Wait(TimeSpan.FromSeconds(10));
                };

                var aRows = Enumerable.Range(1000, 150)
                    .Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('w', 32) }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, aRows, 3);

                await drainerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var probeMsg = CreateMessage(Enumerable.Range(1000, 150).Select(i => (new object?[] { (long)i, $"c_{i}" }, 1)).ToList(), 2);
                try
                {
                    using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    {
                        await secStage.FlushOverlappingKeysAsync(
                            probeMsg.Data.Data.EventBatchData,
                            new[] { 0 },
                            150,
                            cts.Token).WaitAsync(TimeSpan.FromSeconds(5));
                    });
                }
                finally
                {
                    probeMsg.Data.Data.Return();
                    releaseDrainer.Set();
                }

                // Also verify FlushAllAsync honors cancellation and fails closed
                await ReinitializeOperator(op);
                config.Apply(op, 1);
                var cancelCheckStage = op.GetSecondaryStageForTests(0, 0);
                var drainerEntered2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseDrainer2 = new ManualResetEventSlim(false);
                cancelCheckStage.DrainChunkHookForTests = (_, _) =>
                {
                    drainerEntered2.TrySetResult();
                    releaseDrainer2.Wait(TimeSpan.FromSeconds(10));
                };
                var aRows2 = Enumerable.Range(2000, 150)
                    .Select(i => (new object?[] { (long)i, (long)i, $"a_{i}_" + new string('w', 32) }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, aRows2, 3);
                await drainerEntered2.Task.WaitAsync(TimeSpan.FromSeconds(10));

                try
                {
                    using var cts2 = new CancellationTokenSource();
                    var flushTask = cancelCheckStage.FlushAllAsync(cts2.Token);
                    cts2.Cancel();
                    releaseDrainer2.Set();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => flushTask.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.True(cancelCheckStage.HasFault);
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => op.OnCheckpoint());
                }
                finally
                {
                    releaseDrainer2.Set();
                }
            }
            finally
            {
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task SecondaryLockLeaseBlocksDrainerDuringProbeAndReleasesOnMidProbeAbort()
        {
            _pageSizeBytes = 1024;
            // Short text separators leave too few buckets here
            _separatorMode = FlowtideDotNet.Storage.Tree.SeparatorMode.FullKeys;
            _inOrderLeafSplits = false;
            try
            {
                var config = new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 2048,
                    SecondaryL1FlushBytes = 1024,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 4
                };

                var op = await Start(Star3(), config);
                await InitWatermarksAsync(op);

                await ReceiveDirect(op, 1, Enumerable.Range(0, 1000).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(op, 0, Enumerable.Range(0, 1000).Select(i => (new object?[] { (long)i, $"k2_{i * 2:D5}_" + new string('p', 40), $"init_{i}" }, 1)).ToList(), 3);
                var afterInit = new Dictionary<string, long>();
                await DrainUntilWatermark(op, afterInit, 1);

                var secStage = op.GetSecondaryStageForTests(0, 0);
                secStage.ForceEscalatedForTests();

                var drainerAtChunk0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var drainerAttemptingLockWhileProbeHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var drainerEnteredChunkAfterDispose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseDrainerChunk0 = new ManualResetEventSlim(false);
                using var allowDrainerToAttemptLock = new ManualResetEventSlim(false);
                var inProbeFlow = new AsyncLocal<bool>();
                int drainerChunk0Started = 0;
                int drainerGatedOnce = 0;
                int probeHoldingLock = 0;
                int probeDisposed = 0;
                int drainerRanWhileProbeHeldLock = 0;
                secStage.BeforeDrainLockWaitHookForTests = (_, _) =>
                {
                    // Gate the background drainer (never the probe's selective drain) before chunk 2's secLock.WaitAsync
                    // so it cannot race to completion before firstMove acquires the _secLock lease!
                    if (!inProbeFlow.Value && Volatile.Read(ref drainerChunk0Started) != 0 && Interlocked.Exchange(ref drainerGatedOnce, 1) == 0)
                    {
                        allowDrainerToAttemptLock.Wait(TimeSpan.FromSeconds(10));
                        drainerAttemptingLockWhileProbeHeld.TrySetResult();
                    }
                };
                secStage.DrainChunkHookForTests = (_, _) =>
                {
                    if (!inProbeFlow.Value)
                    {
                        if (Volatile.Read(ref probeHoldingLock) != 0)
                        {
                            Interlocked.Exchange(ref drainerRanWhileProbeHeldLock, 1);
                        }
                        if (Volatile.Read(ref probeDisposed) != 0)
                        {
                            drainerEnteredChunkAfterDispose.TrySetResult();
                        }
                        if (Interlocked.Exchange(ref drainerChunk0Started, 1) == 0)
                        {
                            drainerAtChunk0.TrySetResult();
                            releaseDrainerChunk0.Wait(TimeSpan.FromSeconds(10));
                        }
                    }
                };

                // Stage a multi-bucket wave2 (600 rows across many buckets, chunk size 4) so background drainer starts and pauses at chunk 0 (lowest bucket)
                var wave2 = Enumerable.Range(0, 600)
                    .Select(i => (new object?[] { (long)(i % 1000), $"k2_{i * 2 + 1:D5}_" + new string('q', 40), $"w2_{i}" }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, wave2, 3);
                await drainerAtChunk0.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(secStage.IsDraining);

                // Probe a distant high-end key (non-overlapping with chunk 0) and suspend MID-ENUMERATION after cursor.MoveNext() yields a live match!
                string highKey = $"k2_{550 * 2 + 1:D5}_" + new string('q', 40);
                var probeMsg = CreateMessage(new[] { (new object?[] { highKey, "c_mid_abort" }, 1) }, 2);
                try
                {
                    inProbeFlow.Value = true;
                    var enumerator = op.OnRecieve(2, probeMsg.Data, 0).GetAsyncEnumerator();
                    try
                    {
                        var firstMove = enumerator.MoveNextAsync().AsTask();
                        releaseDrainerChunk0.Set();
                        bool yielded = await firstMove.WaitAsync(TimeSpan.FromSeconds(10));
                        Assert.True(yielded, "Expected probe to yield match for highKey");
                        var part = enumerator.Current;
                        part.Rent(1);
                        part.Return();

                        Assert.True(secStage.IsDraining, "Expected secondary drainer to still be active on remaining buckets");
                        Assert.True(secStage.IsSecondaryLockHeldForTests, "Expected probe to hold _secLock lease across cursor enumeration");
                        Volatile.Write(ref probeHoldingLock, 1);

                        // Release the drainer from BeforeDrainLockWaitHookForTests into secLock.WaitAsync while probe holds _secLock!
                        allowDrainerToAttemptLock.Set();
                        await drainerAttemptingLockWhileProbeHeld.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        Assert.Equal(0, Volatile.Read(ref drainerRanWhileProbeHeldLock));
                        Assert.True(secStage.IsSecondaryLockHeldForTests);
                    }
                    finally
                    {
                        Volatile.Write(ref probeHoldingLock, 0);
                        Volatile.Write(ref probeDisposed, 1);
                        allowDrainerToAttemptLock.Set();
                        await enumerator.DisposeAsync();
                        inProbeFlow.Value = false;
                    }
                }
                finally
                {
                    releaseDrainerChunk0.Set();
                    allowDrainerToAttemptLock.Set();
                    probeMsg.Data.Data.Return();
                }

                // Once mid-probe abort released _secLock, the blocked drainer MUST immediately acquire _secLock and execute its next chunk
                await drainerEnteredChunkAfterDispose.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Subsequent probe and checkpoint MUST succeed cleanly with _secLock released
                var okProbe = await ReceiveDirect(op, 2, new[] { (new object?[] { highKey, "c_after" }, 1) }, 2);
                Assert.Single(okProbe);
                Assert.Contains(okProbe.Keys, k => k.Contains("w2_550") && k.Contains("c_after"));

                var finalOut = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, finalOut, 1);
                Assert.False(secStage.IsSecondaryLockHeldForTests);
                Assert.False(secStage.HasStagedData);
                Assert.False(op.HasDeferredRows);
            }
            finally
            {
                _pageSizeBytes = null;
                _separatorMode = null;
                _inOrderLeafSplits = true;
            }
        }

        [Fact]
        public async Task OnLockingEventPrepareFlushesSecondaryOnlyStagedData()
        {
            var op = await Start(Star3(), new OperatorConfig
            {
                Buffering = true,
                StageEvery = false,
                MaxPeerCoalesceMs = 0,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 256L * 1024,
                SecondaryL1FlushBytes = 256L * 1024
            });

            await ReceiveDirect(op, 1, new[] { (new object?[] { 10L, "b_10" }, 1) }, 2);
            await ReceiveDirect(op, 0, new[] { (new object?[] { 10L, 20L, "a_10" }, 1) }, 3);

            var secStage = op.GetSecondaryStageForTests(0, 0);
            Assert.True(secStage.HasStagedData);

            // Send LockingEventPrepare across all inputs while ONLY secondary staging has buffered data
            var prep = new LockingEventPrepare(new Checkpoint(0, 1, 1), isInitEvent: false);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(prep);
            }
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    msg.Data.Return();
                }
                else if (ev is LockingEventPrepare)
                {
                    break;
                }
            }

            Assert.False(secStage.HasStagedData);
            Assert.False(op.HasDeferredRows);
        }

        [Fact]
        public async Task SecondaryStageAutoEscalatesOnCacheMissesAndDeEscalatesAtWatermark()
        {
            _cachePageCount = 24;
            _pageSizeBytes = 1024;
            try
            {
                var op = await Start(Star3(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = false,
                    SecondaryRootFlushBytes = 4096,
                    SecondaryL1FlushBytes = 2048,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 64
                });
                await InitWatermarksAsync(op);

                var rng = new Random(9911);
                var secStage = op.GetSecondaryStageForTests(0, 0);
                Assert.False(secStage.IsEscalated);

                string keyPad = new string('s', 160);
                for (int round = 0; round < 20; round++)
                {
                    var seedBatch = Enumerable.Range(0, 400)
                        .Select(i => (new object?[]
                        {
                            (long)(round * 400 + i),
                            $"{rng.Next(0, 1_000_000):D8}_{keyPad}",
                            $"seed_{round}_{i}"
                        }, 1))
                        .ToList();
                    await ReceiveDirect(op, 0, seedBatch, 3);
                }
                var cpOut = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, cpOut, 1);

                for (int b = 0; b < 8 && !secStage.IsEscalated; b++)
                {
                    var aBatch = Enumerable.Range(0, 200)
                        .Select(i => (new object?[]
                        {
                            100000L + b * 200 + i,
                            $"{rng.Next(0, 1_000_000):D8}_{keyPad}",
                            $"v_{b}_{i}"
                        }, 1))
                        .ToList();
                    await ReceiveDirect(op, 0, aBatch, 3);
                    await DrainUntilCheckpoint(op, cpOut, b + 2);
                }

                Assert.True(secStage.IsEscalated, "Expected secondary stage to auto-escalate on sustained cache misses");

                // Stage a batch directly so Defer exits or flushes into secondary staging BEFORE the watermark
                op.CoordinatorForTests.GetDefer(0).ExitBuffering();
                var extraBatch = Enumerable.Range(0, 120)
                    .Select(i => (new object?[] { 900000L + i, $"k2_extra_{i:D4}_{keyPad}", $"vx_{i}" }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, extraBatch, 3);
                Assert.True(secStage.IsAllocatedForTests);
                Assert.True(secStage.HasStagedData);

                // Watermark flushes the staged secondary deltas AND de-escalates cleanly
                var outAfterWm = new Dictionary<string, long>();
                await DrainUntilWatermark(op, outAfterWm, 1);
                Assert.False(secStage.IsEscalated);
                Assert.False(secStage.HasStagedData);
                Assert.False(op.HasDeferredRows);
            }
            finally
            {
                _cachePageCount = null;
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task FeedbackLoopNonZeroIterationFlushesStagedSecondariesAndClearsEscalation()
        {
            var op = await Start(Star3(), new OperatorConfig
            {
                Buffering = true,
                StageEvery = false,
                MaxPeerCoalesceMs = 0,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 256L * 1024,
                SecondaryL1FlushBytes = 256L * 1024
            });

            await ReceiveDirect(op, 1, new[] { (new object?[] { 10L, "b_10" }, 1) }, 2);
            await ReceiveDirect(op, 0, new[] { (new object?[] { 10L, 20L, "a_10" }, 1) }, 3);

            var secStage = op.GetSecondaryStageForTests(0, 0);
            Assert.True(secStage.HasStagedData);
            Assert.True(secStage.IsEscalated);

            var feedbackOut = await ReceiveDirect(op, 2, new[] { (new object?[] { 20L, "c_20" }, 1) }, 2, iteration: 1);
            Assert.Single(feedbackOut);
            Assert.Equal(1L, feedbackOut["10|20|a_10|10|b_10|20|c_20"]);
            Assert.False(secStage.HasStagedData);
            Assert.False(secStage.IsEscalated);
        }

        [Fact]
        public async Task SecondaryStageZeroNativeMemoryLeakAcrossNormalPartialGatedAbortAndAllocationFailure()
        {
            async Task RunWithIsolatedStateManagerAsync(Func<IStateManagerClient, MultiJoinSecondaryIndex, CountingAllocator, Task> scenario)
            {
                var allocator = new CountingAllocator();
                using var persistent = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/leak_persistent_{Guid.NewGuid():N}" });
                var smOpts = new StateManagerOptions()
                {
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/leak_tmp_{Guid.NewGuid():N}" },
                    DefaultBPlusTreePageSizeBytes = 1024
                };
                using (var meter = new Meter("leak_test_sm"))
                using (var stateManager = new StateManagerSync<StreamState>(smOpts, NullLoggerFactory.Instance, meter, "stream", GlobalMemoryManager.Instance))
                {
                    await stateManager.InitializeAsync();
                    var client = stateManager.GetOrCreateClient("sec_leak");
                    var allCols = new List<int> { 0, 1 };
                    var writer = await MultiJoinInputState.CreateWriter(client, "s0_0", allCols, 2, GlobalMemoryManager.Instance);
                    var writeCols = new IColumn[2];
                    var secIndex = new MultiJoinSecondaryIndex()
                    {
                        Layout = new[] { 1, 0 },
                        Writer = writer,
                        AllColumns = allCols,
                        WriteColumns = writeCols,
                        WriteBatch = new EventBatchData(writeCols)
                    };
                    await scenario(client, secIndex, allocator);
                }
                Assert.True(allocator.TotalAllocatedBytes > 0, "Expected non-zero native allocations to be tracked");
                Assert.Equal(0L, allocator.OutstandingBytes);
            }

            // 1. Normal spill + partial-change <= 256 (stackalloc) + partial-change > 256 (ArrayPool) + selective flush + full flush + dispose
            await RunWithIsolatedStateManagerAsync(async (client, secIndex, allocator) =>
            {
                await using var stage = new MultiJoinSecondaryStage(0, 0, secIndex, 1, client, allocator, TaskScheduler.Default);
                stage.RootFlushBytesOverrideForTests = 2048;
                stage.L1FlushBytesOverrideForTests = 1024;
                stage.BufferPageBytesOverrideForTests = 1024;
                stage.EmitChunkRowsOverrideForTests = 32;

                var batchMsg = CreateMessage(Enumerable.Range(1000, 400).Select(i => (new object?[] { (long)i, $"k_{i:D4}_" + new string('z', 24) }, 1)).ToList(), 2);
                using var changed = new PrimitiveList<int>(GlobalMemoryManager.Instance, 400);
                var deltas = new int[400];
                for (int i = 0; i < 400; i++) { changed.Add(i); deltas[i] = 1; }
                try
                {
                    // Full-batch change (changedCount == batchCount)
                    await stage.StageChangedBatchAsync(batchMsg.Data.Data.EventBatchData, changed, deltas, 400, 400, allocator, CancellationToken.None);
                    // Small partial change (<= 256 -> stackalloc path)
                    await stage.StageChangedBatchAsync(batchMsg.Data.Data.EventBatchData, changed, deltas, 50, 400, allocator, CancellationToken.None);
                    // Large partial change (> 256 -> ArrayPool<int> path)
                    await stage.StageChangedBatchAsync(batchMsg.Data.Data.EventBatchData, changed, deltas, 300, 400, allocator, CancellationToken.None);

                    var probeMsg = CreateMessage(new[] { (new object?[] { "k_1050_" + new string('z', 24) }, 1) }, 1);
                    try
                    {
                        var lease = await stage.FlushOverlappingKeysAsync(probeMsg.Data.Data.EventBatchData, new[] { 0 }, 1, CancellationToken.None);
                        lease?.Release();
                    }
                    finally
                    {
                        probeMsg.Data.Data.Return();
                    }
                    await stage.FlushAllAsync(CancellationToken.None);
                }
                finally
                {
                    batchMsg.Data.Data.Return();
                }
            });

            // 2. Gated AbortAsync racing with BOTH an active drainer AND a backpressured _pendingSpillTask
            await RunWithIsolatedStateManagerAsync(async (client, secIndex, allocator) =>
            {
                await using var stage = new MultiJoinSecondaryStage(0, 0, secIndex, 1, client, allocator, TaskScheduler.Default);
                stage.MaxBytesOverrideForTests = 2048;
                stage.RootFlushBytesOverrideForTests = 1024;
                stage.L1FlushBytesOverrideForTests = 512;
                stage.BufferPageBytesOverrideForTests = 1024;
                stage.EmitChunkRowsOverrideForTests = 16;

                var drainerPaused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseDrainer = new ManualResetEventSlim(false);
                int pausedOnce = 0;
                stage.DrainChunkHookForTests = (_, _) =>
                {
                    if (Interlocked.Exchange(ref pausedOnce, 1) == 0)
                    {
                        drainerPaused.TrySetResult();
                        releaseDrainer.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                var batchMsg1 = CreateMessage(Enumerable.Range(2000, 150).Select(i => (new object?[] { (long)i, $"k_{i:D4}_" + new string('a', 24) }, 1)).ToList(), 2);
                var batchMsg2 = CreateMessage(Enumerable.Range(3000, 150).Select(i => (new object?[] { (long)i, $"k_{i:D4}_" + new string('b', 24) }, 1)).ToList(), 2);
                using var changed = new PrimitiveList<int>(GlobalMemoryManager.Instance, 150);
                var deltas = new int[150];
                for (int i = 0; i < 150; i++) { changed.Add(i); deltas[i] = 1; }
                try
                {
                    await stage.StageChangedBatchAsync(batchMsg1.Data.Data.EventBatchData, changed, deltas, 150, 150, allocator, CancellationToken.None);
                    await drainerPaused.Task.WaitAsync(TimeSpan.FromSeconds(10));

                    // Launch batch 2 while drainer is held -> _pendingSpillTask enters backpressure wait
                    await stage.StageChangedBatchAsync(batchMsg2.Data.Data.EventBatchData, changed, deltas, 150, 150, allocator, CancellationToken.None);
                    Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref stage.BackpressureWaitsForTests) > 0, TimeSpan.FromSeconds(10)));

                    // Kick off AbortAsync while BOTH _pendingSpillTask and _drainTask are active; release drainer hook so abort completes cleanly
                    var abortTask = stage.AbortAsync();
                    releaseDrainer.Set();
                    await abortTask.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.False(stage.IsDraining);
                    Assert.False(stage.HasStagedData);
                }
                finally
                {
                    releaseDrainer.Set();
                    batchMsg1.Data.Data.Return();
                    batchMsg2.Data.Data.Return();
                }
            });

            // 3. Partial column allocation failure inside AppendChangedRowsToAccumulator disposes ragged columns, fails closed, and leaks 0 bytes
            await RunWithIsolatedStateManagerAsync(async (client, secIndex, allocator) =>
            {
                await using var stage = new MultiJoinSecondaryStage(0, 0, secIndex, 1, client, allocator, TaskScheduler.Default);
                stage.RootFlushBytesOverrideForTests = 1024 * 1024;
                var batchMsg = CreateMessage(Enumerable.Range(4000, 50).Select(i => (new object?[] { (long)i, $"k_{i:D4}_" + new string('c', 24) }, 1)).ToList(), 2);
                using var changed = new PrimitiveList<int>(GlobalMemoryManager.Instance, 50);
                var deltas = new int[50];
                for (int i = 0; i < 50; i++) { changed.Add(i); deltas[i] = 1; }
                try
                {
                    // Allow column 0's allocations to succeed and fail mid-append on column 1 / weights
                    allocator.FailAfterAllocations(2);
                    await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                        await stage.StageChangedBatchAsync(batchMsg.Data.Data.EventBatchData, changed, deltas, 50, 50, allocator, CancellationToken.None));
                    allocator.FailAfterAllocations(-1);

                    // Assert BEFORE stage.DisposeAsync() that AppendChangedRowsToAccumulator's catch freed the ragged column immediately!
                    Assert.True(allocator.TotalAllocatedBytes > 0);
                    Assert.Equal(0L, allocator.OutstandingBytes);
                    Assert.True(stage.HasFault);
                    Assert.Throws<InvalidOperationException>(() => stage.ThrowIfFaulted());
                }
                finally
                {
                    allocator.FailAfterAllocations(-1);
                    batchMsg.Data.Data.Return();
                }
            });

            // 4. Allocation failure sweep across StageChangedBatchAsync / background root spill / FlushAllAsync leaks 0 native bytes
            await RunWithIsolatedStateManagerAsync(async (client, secIndex, allocator) =>
            {
                await using var stage = new MultiJoinSecondaryStage(0, 0, secIndex, 1, client, allocator, TaskScheduler.Default);
                stage.RootFlushBytesOverrideForTests = 1;
                var batchMsg = CreateMessage(Enumerable.Range(5000, 30).Select(i => (new object?[] { (long)i, $"k_{i:D4}_" + new string('d', 24) }, 1)).ToList(), 2);
                using var changed = new PrimitiveList<int>(GlobalMemoryManager.Instance, 30);
                var deltas = new int[30];
                for (int i = 0; i < 30; i++) { changed.Add(i); deltas[i] = 1; }
                try
                {
                    int failAt = -1;
                    for (int attempt = 4; attempt <= 20; attempt++)
                    {
                        var probeAlloc = new CountingAllocator();
                        await using var probeStage = new MultiJoinSecondaryStage(0, 0, secIndex, 1, client, probeAlloc, TaskScheduler.Default);
                        probeStage.RootFlushBytesOverrideForTests = 1;
                        probeAlloc.FailAfterAllocations(attempt);
                        try
                        {
                            await probeStage.StageChangedBatchAsync(batchMsg.Data.Data.EventBatchData, changed, deltas, 30, 30, probeAlloc, CancellationToken.None);
                            await probeStage.FlushAllAsync(CancellationToken.None);
                            break;
                        }
                        catch (InvalidOperationException)
                        {
                            probeAlloc.FailAfterAllocations(-1);
                            await probeStage.DisposeAsync();
                            Assert.Equal(0L, probeAlloc.OutstandingBytes);
                            failAt = attempt;
                        }
                    }
                    Assert.True(failAt >= 4, "Expected allocation failure across spill/flush path");

                    allocator.FailAfterAllocations(failAt);
                    await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    {
                        await stage.StageChangedBatchAsync(batchMsg.Data.Data.EventBatchData, changed, deltas, 30, 30, allocator, CancellationToken.None);
                        await stage.FlushAllAsync(CancellationToken.None);
                    });
                    allocator.FailAfterAllocations(-1);
                    Assert.True(stage.HasFault);
                }
                finally
                {
                    allocator.FailAfterAllocations(-1);
                    batchMsg.Data.Data.Return();
                }
            });

            // 5. Allocation failure sweep inside DrainWorkItemDirectAsync (selective drain: page read, merger ctor, chunk emit, multi-bucket abandon)
            for (int failIndex = 0; failIndex <= 7; failIndex++)
            {
                int currentFailIndex = failIndex;
                await RunWithIsolatedStateManagerAsync(async (client, secIndex, allocator) =>
                {
                    await using var stage = new MultiJoinSecondaryStage(0, 0, secIndex, 1, client, allocator, TaskScheduler.Default);
                    stage.RootFlushBytesOverrideForTests = 1024 * 1024;
                    stage.L1FlushBytesOverrideForTests = 1024 * 1024;
                    stage.BufferPageBytesOverrideForTests = 1024;
                    stage.EmitChunkRowsOverrideForTests = 16;

                    // Seed s0_0 first with 1200 rows so it has > 8 L1 buckets (above the totalBucketsWithPages <= 4 full-flush floor)
                    var seedMsg = CreateMessage(Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"k_{i * 2:D5}_" + new string('s', 40) }, 1)).ToList(), 2);
                    using var seedChanged = new PrimitiveList<int>(GlobalMemoryManager.Instance, 1200);
                    var seedDeltas = new int[1200];
                    for (int i = 0; i < 1200; i++) { seedChanged.Add(i); seedDeltas[i] = 1; }
                    try
                    {
                        await stage.StageChangedBatchAsync(seedMsg.Data.Data.EventBatchData, seedChanged, seedDeltas, 1200, 1200, allocator, CancellationToken.None);
                        await stage.FlushAllAsync(CancellationToken.None);
                    }
                    finally
                    {
                        seedMsg.Data.Data.Return();
                    }

                    var batchMsg = CreateMessage(Enumerable.Range(0, 800).Select(i => (new object?[] { (long)(1200 + i), $"k_{i * 2 + 1:D5}_" + new string('e', 40) }, 1)).ToList(), 2);
                    // Probe 2 distant keys so >= 2 buckets are stolen and AbandonStolenWorkItem is exercised on bucket 0 failure!
                    var probeMsg = CreateMessage(new[]
                    {
                        (new object?[] { $"k_{50 * 2 + 1:D5}_" + new string('e', 40) }, 1),
                        (new object?[] { $"k_{750 * 2 + 1:D5}_" + new string('e', 40) }, 1)
                    }, 1);
                    using var changed = new PrimitiveList<int>(GlobalMemoryManager.Instance, 800);
                    var deltas = new int[800];
                    for (int i = 0; i < 800; i++) { changed.Add(i); deltas[i] = 1; }
                    try
                    {
                        await stage.StageChangedBatchAsync(batchMsg.Data.Data.EventBatchData, changed, deltas, 800, 800, allocator, CancellationToken.None);
                        var missProbe = CreateMessage(new[] { (new object?[] { "k_99999_miss" }, 1) }, 1);
                        try
                        {
                            var missLease = await stage.FlushOverlappingKeysAsync(missProbe.Data.Data.EventBatchData, new[] { 0 }, 1, CancellationToken.None);
                            missLease?.Release();
                        }
                        finally
                        {
                            missProbe.Data.Data.Return();
                        }
                        Assert.True(stage.BucketCount > 4, $"Expected > 4 L1 buckets ready for multi-bucket selective steal, got {stage.BucketCount}");

                        allocator.FailAfterAllocations(currentFailIndex);
                        try
                        {
                            var lease = await stage.FlushOverlappingKeysAsync(probeMsg.Data.Data.EventBatchData, new[] { 0 }, 2, CancellationToken.None);
                            lease?.Release();
                        }
                        catch (InvalidOperationException)
                        {
                            Assert.True(stage.HasFault);
                        }
                        allocator.FailAfterAllocations(-1);
                    }
                    finally
                    {
                        allocator.FailAfterAllocations(-1);
                        batchMsg.Data.Data.Return();
                        probeMsg.Data.Data.Return();
                    }
                });
            }

            // 6. Selective streaming-compaction (> 32 pages in one stolen bucket) allocation failure sweep across PrepareBucketAsync -> CompactPagesToRunsAsync -> CreateStreamingAsync -> ReadNextChunkAsync
            async Task<long> RunSelectiveStreamingCaseAsync(int failIndex, Action<Exception>? onFault)
            {
                long measuredAllocs = 0;
                await RunWithIsolatedStateManagerAsync(async (client, secIndex, allocator) =>
                {
                    await using var stage = new MultiJoinSecondaryStage(0, 0, secIndex, 1, client, allocator, TaskScheduler.Default);
                    stage.RootFlushBytesOverrideForTests = 1024 * 1024;
                    stage.L1FlushBytesOverrideForTests = 8 * 1024 * 1024;
                    stage.BufferPageBytesOverrideForTests = 1024;
                    stage.EmitChunkRowsOverrideForTests = 16;

                    // Seed 1200 rows so the tree has > 8 sibling buckets
                    var seedMsg = CreateMessage(Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"k_{i * 2:D5}_" + new string('s', 40) }, 1)).ToList(), 2);
                    using var seedChanged = new PrimitiveList<int>(GlobalMemoryManager.Instance, 1200);
                    var seedDeltas = new int[1200];
                    for (int i = 0; i < 1200; i++) { seedChanged.Add(i); seedDeltas[i] = 1; }
                    try
                    {
                        await stage.StageChangedBatchAsync(seedMsg.Data.Data.EventBatchData, seedChanged, seedDeltas, 1200, 1200, allocator, CancellationToken.None);
                        await stage.FlushAllAsync(CancellationToken.None);
                    }
                    finally
                    {
                        seedMsg.Data.Data.Return();
                    }

                    // In ONE root flush: 800 rows concentrated in bucket 0 (~50 disk pages > MaxMergeRamPages=32, forcing streaming compaction)
                    // plus 800 rows spread across > 8 other buckets so stealing bucket 0 stays < 25% of buckets (true selective steal).
                    var combinedRows = new List<(object?[] row, int weight)>(1600);
                    for (int i = 0; i < 800; i++)
                    {
                        combinedRows.Add((new object?[] { (long)(1200 + i), $"k_00001_h{i:D4}_" + new string('h', 44) }, 1));
                    }
                    for (int i = 0; i < 800; i++)
                    {
                        combinedRows.Add((new object?[] { (long)(2000 + i), $"k_{(i + 1) * 2 + 1:D5}_" + new string('m', 40) }, 1));
                    }
                    var combinedMsg = CreateMessage(combinedRows, 2);
                    using var combinedChanged = new PrimitiveList<int>(GlobalMemoryManager.Instance, 1600);
                    var combinedDeltas = new int[1600];
                    for (int i = 0; i < 1600; i++) { combinedChanged.Add(i); combinedDeltas[i] = 1; }
                    var missProbe = CreateMessage(new[] { (new object?[] { "k_99999_miss" }, 1) }, 1);
                    try
                    {
                        await stage.StageChangedBatchAsync(combinedMsg.Data.Data.EventBatchData, combinedChanged, combinedDeltas, 1600, 1600, allocator, CancellationToken.None);
                        var flushLease = await stage.FlushOverlappingKeysAsync(missProbe.Data.Data.EventBatchData, new[] { 0 }, 1, CancellationToken.None);
                        flushLease?.Release();
                    }
                    finally
                    {
                        combinedMsg.Data.Data.Return();
                        missProbe.Data.Data.Return();
                    }
                    Assert.True(stage.BucketCount > 4, $"Expected > 4 buckets before streaming selective steal, got {stage.BucketCount}");

                    int compactionsBefore = stage.Pass1CompactionCountForTests;
                    long selectiveBefore = stage.SelectiveFlushCountForTests;
                    var targetProbe = CreateMessage(new[] { (new object?[] { "k_00001_h0000_" + new string('h', 44) }, 1) }, 1);
                    try
                    {
                        long allocsBefore = allocator.AllocationCount;
                        allocator.FailAfterAllocations(failIndex);
                        try
                        {
                            var lease = await stage.FlushOverlappingKeysAsync(targetProbe.Data.Data.EventBatchData, new[] { 0 }, 1, CancellationToken.None);
                            lease?.Release();
                        }
                        catch (InvalidOperationException ex)
                        {
                            Assert.True(stage.HasFault);
                            onFault?.Invoke(ex);
                        }
                        allocator.FailAfterAllocations(-1);
                        measuredAllocs = allocator.AllocationCount - allocsBefore;
                        Assert.True(stage.Pass1CompactionCountForTests > compactionsBefore, "Expected selective streaming compaction to run");
                        if (failIndex < 0)
                        {
                            Assert.Equal(selectiveBefore + 1, stage.SelectiveFlushCountForTests);
                        }
                    }
                    finally
                    {
                        allocator.FailAfterAllocations(-1);
                        targetProbe.Data.Data.Return();
                    }
                });
                return measuredAllocs;
            }

            // Fault-free baseline run measures exact native allocation count across compaction + CreateStreamingAsync + ReadNextChunkAsync
            long baselineStreamingAllocs = await RunSelectiveStreamingCaseAsync(-1, null);
            Assert.True(baselineStreamingAllocs > 20, $"Expected > 20 native allocations in streaming selective drain, got {baselineStreamingAllocs}");

            // Build deterministic failure indices spanning early compaction, mid compaction/run-write, and the streaming prep/emission tail
            var failureIndices = new SortedSet<int>();
            for (int i = 0; i <= 8; i++) failureIndices.Add(i);
            int step = Math.Max(1, (int)(baselineStreamingAllocs / 18));
            for (int i = 10; i < baselineStreamingAllocs; i += step) failureIndices.Add(i);
            for (int i = Math.Max(0, (int)baselineStreamingAllocs - 30); i < baselineStreamingAllocs; i += 2) failureIndices.Add(i);

            int totalStreamingFaults = 0;
            int totalStreamingPrepOrEmitFaults = 0;
            foreach (int failIndex in failureIndices)
            {
                await RunSelectiveStreamingCaseAsync(failIndex, ex =>
                {
                    totalStreamingFaults++;
                    if (ex.StackTrace?.Contains("BEpsilonPageMerger.CreateStreamingAsync", StringComparison.Ordinal) == true
                        || ex.StackTrace?.Contains("BEpsilonPageMerger.ReadNextChunkAsync", StringComparison.Ordinal) == true)
                    {
                        totalStreamingPrepOrEmitFaults++;
                    }
                });
            }
            Assert.True(totalStreamingFaults == failureIndices.Count, $"Expected every injected index to fault ({totalStreamingFaults}/{failureIndices.Count})");
            Assert.True(totalStreamingPrepOrEmitFaults > 0, $"Expected injected failures inside BEpsilonPageMerger.CreateStreamingAsync or ReadNextChunkAsync; observed {totalStreamingPrepOrEmitFaults}");
        }

        [Fact]
        public async Task RandomizedSelectiveFlushAndInFlightWaitMatchesExactReference()
        {
            _pageSizeBytes = 1024;
            // Short text separators leave too few buckets here
            _separatorMode = FlowtideDotNet.Storage.Tree.SeparatorMode.FullKeys;
            try
            {
                // Part 1: Randomized multi-leaf selective flush parity proving BOTH selective steals AND zero-overlap probes run
                var rng = new Random(7711);
                var batches = new List<(int targetId, List<(object?[] row, int weight)> rows, int colCount)>();
                batches.Add((1, Enumerable.Range(0, 800).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2));
                batches.Add((0, Enumerable.Range(0, 800).Select(i => (new object?[] { (long)i, $"k2_{i * 2:D5}_" + new string('r', 36), $"seed_{i}" }, 1)).ToList(), 3));

                var activeWave = new List<object?[]>();
                for (int step = 0; step < 6; step++)
                {
                    var aBatch = new List<(object?[] row, int weight)>();
                    for (int i = 0; i < 300; i++)
                    {
                        int keyNum = rng.Next(0, 800) * 2 + 1;
                        var row = new object?[] { (long)(keyNum % 800), $"k2_{keyNum:D5}_" + new string('r', 36), $"w_{step}_{i}" };
                        aBatch.Add((row, 1));
                        activeWave.Add(row);
                    }
                    if (activeWave.Count > 20 && step % 2 == 1)
                    {
                        for (int d = 0; d < 15; d++)
                        {
                            int idx = rng.Next(activeWave.Count);
                            aBatch.Add((activeWave[idx], -1));
                            activeWave.RemoveAt(idx);
                        }
                    }
                    batches.Add((0, aBatch, 3));

                    // Localized overlapping probe (guaranteed to hit a key staged in aBatch) + zero-overlap probe
                    string hitKey = (string)aBatch[0].row[1]!;
                    batches.Add((2, new List<(object?[], int)> { (new object?[] { hitKey, $"c_hit_{step}" }, 1) }, 2));
                    batches.Add((2, new List<(object?[], int)> { (new object?[] { $"k2_99{step:D3}_miss_" + new string('z', 36), $"c_miss_{step}" }, 1) }, 2));
                }

                var reference = await RunWorkloadAsync(
                    Star3(),
                    batches,
                    new OperatorConfig { Buffering = false, StageEvery = false, ForceStageSecondaries = false });

                var op = await Start(Star3(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 256L * 1024,
                    SecondaryL1FlushBytes = 256L * 1024,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 64
                });
                await InitWatermarksAsync(op);
                var actual = new Dictionary<string, long>();
                foreach (var kv in await ReceiveDirect(op, batches[0].targetId, batches[0].rows, batches[0].colCount))
                {
                    actual[kv.Key] = (actual.TryGetValue(kv.Key, out var cur) ? cur : 0) + kv.Value;
                }
                foreach (var kv in await ReceiveDirect(op, batches[1].targetId, batches[1].rows, batches[1].colCount))
                {
                    actual[kv.Key] = (actual.TryGetValue(kv.Key, out var cur) ? cur : 0) + kv.Value;
                }
                await DrainUntilWatermark(op, actual, 1);

                var secStage = op.GetSecondaryStageForTests(0, 0);
                secStage.ForceEscalatedForTests();

                for (int i = 2; i < batches.Count; i++)
                {
                    var b = batches[i];
                    var partOut = await ReceiveDirect(op, b.targetId, b.rows, b.colCount);
                    foreach (var kv in partOut)
                    {
                        long next = (actual.TryGetValue(kv.Key, out var cur) ? cur : 0) + kv.Value;
                        if (next == 0) actual.Remove(kv.Key); else actual[kv.Key] = next;
                    }
                }
                await DrainUntilCheckpoint(op, actual, 1);

                Assert.True(secStage.SelectiveFlushCountForTests > 0, "Expected selective bucket steals during randomized parity workload");
                Assert.True(secStage.SelectiveFlushZeroOverlapCountForTests > 0, "Expected zero-overlap selective probes during randomized parity workload");
                Assert.Equal(reference, actual);

                await CleanupOperatorRunAsync(op);

                // Part 2: Deterministic waitForInFlight SUCCESS path (F46/F21):
                // Stage 80 rows as a SINGLE multi-chunk work item (SecondaryEmitChunkRows = 4 -> 20 chunks),
                // park the drainer on chunk 0 inside _secLock, and probe the item's LARGEST key (which lives in chunk 19!).
                // Removing the in-flight overlap wait lets the probe take FIFO _secLock right after chunk 0 and miss w2_79!
                var opWait = await Start(Star3(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 1024,
                    SecondaryL1FlushBytes = 512,
                    SecondaryBufferPageBytes = 8192,
                    SecondaryEmitChunkRows = 4
                });
                await ReceiveDirect(opWait, 1, Enumerable.Range(0, 80).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);

                var waitStage = opWait.GetSecondaryStageForTests(0, 0);
                var drainerInChunk0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseChunk0 = new ManualResetEventSlim(false);
                int pausedOnce = 0;
                waitStage.DrainChunkHookForTests = (_, _) =>
                {
                    if (Interlocked.Exchange(ref pausedOnce, 1) == 0)
                    {
                        drainerInChunk0.TrySetResult();
                        releaseChunk0.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                // Unseeded s0_0 routes via DirectLeafFallback as ONE 20-chunk work item covering k2_00001..k2_00159
                var wave2 = Enumerable.Range(0, 80)
                    .Select(i => (new object?[] { (long)i, $"k2_{i * 2 + 1:D5}_" + new string('q', 40), $"w2_{i}" }, 1))
                    .ToList();
                await ReceiveDirect(opWait, 0, wave2, 3);
                await drainerInChunk0.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Probe the LARGEST key (w2_79 in the final chunk 19, NOT chunk 0!)
                string lastChunkKey = $"k2_{79 * 2 + 1:D5}_" + new string('q', 40);
                var probeTask = ReceiveDirect(opWait, 2, new[] { (new object?[] { lastChunkKey, "c_inflight_ok" }, 1) }, 2);
                Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref waitStage.InFlightWaitCountForTests) > 0, TimeSpan.FromSeconds(10)),
                    "Expected probe on in-flight work item's last-chunk key to enter waitForInFlight");
                Assert.False(probeTask.IsCompleted, "Probe must remain blocked until in-flight item finishes");
                releaseChunk0.Set();
                var waitOut = await probeTask.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(waitStage.InFlightWaitCountForTests > 0);
                Assert.Single(waitOut);
                Assert.Contains(waitOut.Keys, k => k.Contains("w2_79") && k.Contains("c_inflight_ok"));
            }
            finally
            {
                _pageSizeBytes = null;
                _separatorMode = null;
            }
        }

        [Fact]
        public async Task CrossInputSecondaryStagingMatchesExactReference()
        {
            var plan = MultiJoinPlanBuilder.Discover(Bowtie4(), 9)!;
            Assert.True(plan.Inputs[0].SecondaryLayouts.Count >= 1, "Expected input 0 to own a secondary index");
            Assert.True(plan.Inputs[1].SecondaryLayouts.Count >= 1, "Expected input 1 to own a secondary index");

            var rng = new Random(8831);
            var batches = new List<(int targetId, List<(object?[] row, int weight)> rows, int colCount)>();
            var activeA = new List<object?[]>();
            var activeB = new List<object?[]>();

            for (int step = 0; step < 24; step++)
            {
                var aBatch = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 30; i++)
                {
                    var row = new object?[] { (long)rng.Next(25), (long)rng.Next(25), $"a_{step}_{i}_" + new string('a', 20) };
                    aBatch.Add((row, 1));
                    activeA.Add(row);
                }
                if (activeA.Count > 15 && step % 3 == 1)
                {
                    for (int r = 0; r < 6; r++)
                    {
                        int idx = rng.Next(activeA.Count);
                        aBatch.Add((activeA[idx], -1));
                        activeA.RemoveAt(idx);
                    }
                }
                batches.Add((0, aBatch, 3));

                var bBatch = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 30; i++)
                {
                    var row = new object?[] { (long)rng.Next(25), (long)rng.Next(25), $"b_{step}_{i}_" + new string('b', 20) };
                    bBatch.Add((row, 1));
                    activeB.Add(row);
                }
                if (activeB.Count > 15 && step % 3 == 2)
                {
                    for (int r = 0; r < 6; r++)
                    {
                        int idx = rng.Next(activeB.Count);
                        bBatch.Add((activeB[idx], -1));
                        activeB.RemoveAt(idx);
                    }
                }
                batches.Add((1, bBatch, 3));

                batches.Add((2, Enumerable.Range(0, 12).Select(i => (new object?[] { (long)rng.Next(25), $"c_{step}_{i}" }, 1)).ToList(), 2));
                batches.Add((3, Enumerable.Range(0, 12).Select(i => (new object?[] { (long)rng.Next(25), $"d_{step}_{i}" }, 1)).ToList(), 2));
            }

            var reference = await RunWorkloadAsync(
                Bowtie4(),
                batches,
                new OperatorConfig { Buffering = false, StageEvery = false, ForceStageSecondaries = false },
                checkpointMidway: true);

            bool input0SecAllocated = false;
            bool input1SecAllocated = false;
            var staged = await RunWorkloadAsync(
                Bowtie4(),
                batches,
                new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = true,
                    MinSwapBytes = 1024,
                    DrainPages = 2,
                    MaxPeerCoalesceMs = 10,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 1024,
                    SecondaryL1FlushBytes = 512,
                    SecondaryEmitChunkRows = 32
                },
                checkpointMidway: true,
                inspectBeforeDispose: op =>
                {
                    input0SecAllocated = op.GetSecondaryStageForTests(0, 0).IsAllocatedForTests;
                    input1SecAllocated = op.GetSecondaryStageForTests(1, 0).IsAllocatedForTests;
                });

            Assert.True(input0SecAllocated);
            Assert.True(input1SecAllocated);
            Assert.NotEmpty(reference);
            Assert.Equal(reference, staged);

            // Part 2: Simultaneous cross-input secondary draining and ordered dual-lease acquisition in ONE probe (CrossInputDualSecondaryProbe5)
            _pageSizeBytes = 1024;
            // Short text separators leave too few buckets here
            _separatorMode = FlowtideDotNet.Storage.Tree.SeparatorMode.FullKeys;
            try
            {
                var dualPlan = MultiJoinPlanBuilder.Discover(CrossInputDualSecondaryProbe5(), 9)!;
                Assert.True(dualPlan.Inputs[0].SecondaryLayouts.Count >= 1);
                Assert.True(dualPlan.Inputs[3].SecondaryLayouts.Count >= 1);

                var dualOp = await Start(CrossInputDualSecondaryProbe5(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 2048,
                    SecondaryL1FlushBytes = 1024,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 4
                });
                await InitWatermarksAsync(dualOp);

                // Seed B(1), D(4), A(0), C(3) with 1200 rows so BOTH s0_0 and s3_0 have > 8 L1 buckets for selective steal
                await ReceiveDirect(dualOp, 1, Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(dualOp, 4, Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"d_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(dualOp, 0, Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"ka_{i * 2:D5}_" + new string('p', 40), $"ai_{i}" }, 1)).ToList(), 3);
                await ReceiveDirect(dualOp, 3, Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"kc_{i * 2:D5}_" + new string('p', 40), $"ci_{i}" }, 1)).ToList(), 3);
                var dualInit = new Dictionary<string, long>();
                await DrainUntilWatermark(dualOp, dualInit, 1);

                var stageA = dualOp.GetSecondaryStageForTests(0, 0);
                var stageC = dualOp.GetSecondaryStageForTests(3, 0);
                stageA.ForceEscalatedForTests();
                stageC.ForceEscalatedForTests();

                var aAt0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var cAt0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var relA0 = new ManualResetEventSlim(false);
                using var relC0 = new ManualResetEventSlim(false);
                using var allowDrainersNext = new ManualResetEventSlim(false);
                var inDualProbe = new AsyncLocal<bool>();
                int aStarted = 0, cStarted = 0, aGated = 0, cGated = 0;
                var lockOrderObserved = new List<int>();

                stageA.BeforeDrainLockWaitHookForTests = (_, _) =>
                {
                    if (!inDualProbe.Value && Volatile.Read(ref aStarted) != 0 && Interlocked.Exchange(ref aGated, 1) == 0)
                    {
                        allowDrainersNext.Wait(TimeSpan.FromSeconds(10));
                    }
                    else if (inDualProbe.Value)
                    {
                        lock (lockOrderObserved) lockOrderObserved.Add(0);
                    }
                };
                stageC.BeforeDrainLockWaitHookForTests = (_, _) =>
                {
                    if (!inDualProbe.Value && Volatile.Read(ref cStarted) != 0 && Interlocked.Exchange(ref cGated, 1) == 0)
                    {
                        allowDrainersNext.Wait(TimeSpan.FromSeconds(10));
                    }
                    else if (inDualProbe.Value)
                    {
                        lock (lockOrderObserved) lockOrderObserved.Add(3);
                    }
                };
                stageA.DrainChunkHookForTests = (_, _) =>
                {
                    if (!inDualProbe.Value && Interlocked.Exchange(ref aStarted, 1) == 0)
                    {
                        aAt0.TrySetResult();
                        relA0.Wait(TimeSpan.FromSeconds(10));
                    }
                };
                stageC.DrainChunkHookForTests = (_, _) =>
                {
                    if (!inDualProbe.Value && Interlocked.Exchange(ref cStarted, 1) == 0)
                    {
                        cAt0.TrySetResult();
                        relC0.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                var dualInputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                    .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(dualOp)!;
                await ReceiveDirect(dualOp, 0, Enumerable.Range(0, 800).Select(i => (new object?[] { (long)i, $"ka_{i * 2 + 1:D5}_" + new string('q', 40), $"aw2_{i}" }, 1)).ToList(), 3);
                var dualWaveC = CreateMessage(Enumerable.Range(0, 800).Select(i => (new object?[] { (long)i, $"kc_{i * 2 + 1:D5}_" + new string('q', 40), $"cw2_{i}" }, 1)).ToList(), 3);
                try
                {
                    await dualInputs[3].Insert(dualWaveC.Data.Data.EventBatchData, dualWaveC.Data.Data.Weights, 800, GlobalMemoryManager.Instance);
                }
                finally
                {
                    dualWaveC.Data.Data.Return();
                }
                await aAt0.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await cAt0.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(stageA.IsDraining);
                Assert.True(stageC.IsDraining);

                // Input 2 (E) probes BOTH s0_0 (high key) AND s3_0 (high key) simultaneously in ascending (0,0) -> (3,0) order!
                var probeMsg = CreateMessage(new[]
                {
                    (new object?[] { $"ka_{750 * 2 + 1:D5}_" + new string('q', 40), $"kc_{750 * 2 + 1:D5}_" + new string('q', 40), "e_dual" }, 1)
                }, 3);
                try
                {
                    inDualProbe.Value = true;
                    var enumerator = dualOp.OnRecieve(2, probeMsg.Data, 0).GetAsyncEnumerator();
                    try
                    {
                        var moveTask = enumerator.MoveNextAsync().AsTask();
                        relA0.Set();
                        relC0.Set();
                        Assert.True(await moveTask.WaitAsync(TimeSpan.FromSeconds(10)));
                        // While suspended mid-enumeration, BOTH cross-input _secLock leases are held simultaneously!
                        Assert.True(stageA.IsSecondaryLockHeldForTests);
                        Assert.True(stageC.IsSecondaryLockHeldForTests);
                        var dualActual = new Dictionary<string, long>();
                        var part = enumerator.Current;
                        part.Rent(1);
                        try { Accumulate(part, dualActual); } finally { part.Return(); }
                        Assert.Single(dualActual);
                        Assert.Contains(dualActual.Keys, k => k.Contains("aw2_750") && k.Contains("cw2_750") && k.Contains("e_dual"));
                        // Verify strictly ascending cross-input lock order (input 0 before input 3)
                        int idxA = lockOrderObserved.IndexOf(0);
                        int idxC = lockOrderObserved.IndexOf(3);
                        Assert.True(idxA >= 0 && idxC > idxA, $"Expected ascending lock order (0 before 3); observed: [{string.Join(",", lockOrderObserved)}]");
                    }
                    finally
                    {
                        allowDrainersNext.Set();
                        await enumerator.DisposeAsync();
                    }
                }
                finally
                {
                    inDualProbe.Value = false;
                    relA0.Set();
                    relC0.Set();
                    allowDrainersNext.Set();
                    probeMsg.Data.Data.Return();
                }

                var dualFinal = new Dictionary<string, long>();
                await DrainUntilCheckpoint(dualOp, dualFinal, 1);
                Assert.False(stageA.IsSecondaryLockHeldForTests);
                Assert.False(stageC.IsSecondaryLockHeldForTests);
                await CleanupOperatorRunAsync(dualOp);
            }
            finally
            {
                _pageSizeBytes = null;
                _separatorMode = null;
            }
        }

        [Fact]
        public async Task SelectiveFlushProbeKeySortingUsesConstantManagedAllocations()
        {
            _pageSizeBytes = 1024;
            try
            {
                var op = await Start(Star3(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 256L * 1024,
                    SecondaryL1FlushBytes = 256L * 1024,
                    SecondaryBufferPageBytes = 2048
                });
                await InitWatermarksAsync(op);
                await ReceiveDirect(op, 1, Enumerable.Range(0, 600).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(op, 0, Enumerable.Range(0, 600).Select(i => (new object?[] { (long)i, $"k2_{i * 2:D5}_" + new string('p', 40), $"init_{i}" }, 1)).ToList(), 3);
                var initOut = new Dictionary<string, long>();
                await DrainUntilWatermark(op, initOut, 1);

                var secStage = op.GetSecondaryStageForTests(0, 0);
                secStage.ForceEscalatedForTests();

                var wave2 = Enumerable.Range(0, 400)
                    .Select(i => (new object?[] { (long)(i % 600), $"k2_{i * 2 + 1:D5}_" + new string('q', 40), $"w2_{i}" }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, wave2, 3);

                // Warm up buckets + ArrayPool with one zero-overlap 2048-row probe
                var probeMsg = CreateMessage(Enumerable.Range(0, 2048).Select(i => (new object?[] { $"k2_99999_{i:D4}", $"c_{i}" }, 1)).ToList(), 2);
                try
                {
                    var warmLease = await secStage.FlushOverlappingKeysAsync(probeMsg.Data.Data.EventBatchData, new[] { 0 }, 2048, CancellationToken.None);
                    warmLease?.Release();

                    // The warm-up may return its array on another thread
                    System.Buffers.ArrayPool<int>.Shared.Return(System.Buffers.ArrayPool<int>.Shared.Rent(2048));
                    long before = GC.GetAllocatedBytesForCurrentThread();
                    var lease = await secStage.FlushOverlappingKeysAsync(probeMsg.Data.Data.EventBatchData, new[] { 0 }, 2048, CancellationToken.None);
                    long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
                    lease?.Release();

                    // Zero per-row IDataValue[] or StringValue boxing: total managed alloc for 2048 string probe rows stays tiny (< 8 KB)
                    Assert.True(secStage.SelectiveFlushZeroOverlapCountForTests >= 2, "Expected selective zero-overlap path to execute");
                    Assert.True(allocated < 8192, $"Expected constant managed allocations (< 8 KB) for 2048-row selective probe, got {allocated} bytes");
                }
                finally
                {
                    probeMsg.Data.Data.Return();
                }
            }
            finally
            {
                _pageSizeBytes = null;
                _separatorMode = null;
            }
        }

        [Fact]
        public async Task PeerCoalescingFlushesExpiredPeerWhenAnotherInputReceives()
        {
            var op = await Start(Star3(), new OperatorConfig
            {
                Buffering = true,
                StageEvery = false,
                MaxPeerCoalesceMs = 150,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 256L * 1024,
                SecondaryL1FlushBytes = 256L * 1024
            });
            long nowTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            op.CoordinatorForTests.TimestampProviderForTests = () => nowTicks;

            await ReceiveDirect(op, 1, new[] { (new object?[] { 10L, "b_10" }, 1) }, 2);
            await ReceiveDirect(op, 0, new[] { (new object?[] { 10L, 20L, "a_10" }, 1) }, 3);

            // Peer C sends one small batch and then goes completely silent
            var firstC = await ReceiveDirect(op, 2, new[] { (new object?[] { 20L, "c_20" }, 1) }, 2);
            Assert.Empty(firstC);
            Assert.True(op.HasDeferredRows);

            // Advance fake clock past 150ms deadline; another input (input 1) receives a batch -> MUST flush expired peer C!
            nowTicks += (long)(System.Diagnostics.Stopwatch.Frequency * 0.25);
            var triggeredByOtherInput = await ReceiveDirect(op, 1, new[] { (new object?[] { 99L, "b_99" }, 1) }, 2);
            Assert.Single(triggeredByOtherInput);
            Assert.Equal(1L, triggeredByOtherInput["10|20|a_10|10|b_10|20|c_20"]);
        }

        [Fact]
        public async Task PeerCoalescingFlushesOwnExpiredBatchTogetherWithLateBatch()
        {
            var op = await Start(Star3(), new OperatorConfig
            {
                Buffering = true,
                StageEvery = false,
                MaxPeerCoalesceMs = 150,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 256L * 1024,
                SecondaryL1FlushBytes = 256L * 1024
            });
            long nowTicks = System.Diagnostics.Stopwatch.GetTimestamp();
            op.CoordinatorForTests.TimestampProviderForTests = () => nowTicks;

            await ReceiveDirect(op, 1, new[] { (new object?[] { 10L, "b_10" }, 1) }, 2);
            await ReceiveDirect(op, 0, new[] { (new object?[] { 10L, 20L, "a_10" }, 1) }, 3);

            var firstC = await ReceiveDirect(op, 2, new[] { (new object?[] { 20L, "c_20" }, 1) }, 2);
            Assert.Empty(firstC);

            // The same peer receives again after its own deadline: both old and new rows must flush together in this call
            nowTicks += (long)(System.Diagnostics.Stopwatch.Frequency * 0.25);
            var secondC = await ReceiveDirect(op, 2, new[] { (new object?[] { 20L, "c_20b" }, 1) }, 2);
            Assert.Equal(2, secondC.Count);
            Assert.Equal(1L, secondC["10|20|a_10|10|b_10|20|c_20"]);
            Assert.Equal(1L, secondC["10|20|a_10|10|b_10|20|c_20b"]);
            Assert.False(op.CoordinatorForTests.GetDefer(2).HasPending);
        }

        [Fact]
        public async Task RoutingTimeoutStopsOutputPumpingPromptly()
        {
            using var persistent = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/rt_to_p_{Guid.NewGuid():N}" });
            var smOpts = new StateManagerOptions()
            {
                PersistentStorage = persistent,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/rt_to_t_{Guid.NewGuid():N}" }
            };
            using var meter = new Meter("rt_to_sm");
            using var stateManager = new StateManagerSync<StreamState>(smOpts, NullLoggerFactory.Instance, meter, "stream", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            var client = stateManager.GetOrCreateClient("rt_to");
            var streamMetrics = new FlowtideDotNet.Base.Metrics.StreamMetrics("stream");

            var specs = new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "in0") };
            var drainerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var threeOutputsQueued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var waitCtsCreated = new TaskCompletionSource<CancellationTokenSource>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var startEmitting = new ManualResetEventSlim(false);
            using var releaseDrainer = new ManualResetEventSlim(false);
            int enteredOnce = 0;

            await using var coordinator = new StagedTreeCoordinator(
                specs,
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                (_, _, _) => FlowtideDotNet.Base.Utils.EmptyAsyncEnumerable<StreamEventBatch>.Instance,
                async (targetId, chunk, writer) =>
                {
                    if (Interlocked.Exchange(ref enteredOnce, 1) == 0)
                    {
                        drainerEntered.TrySetResult();
                        startEmitting.Wait(TimeSpan.FromSeconds(10));
                        // Pre-queue 3 outputs with ZERO delay while holding _l1Lock so TryTakeAvailableOutput stays non-empty
                        for (int i = 0; i < 3; i++)
                        {
                            var outMsg = CreateMessage(new[] { (new object?[] { (long)i, "o" }, 1) }, 2);
                            try
                            {
                                await writer.WriteAsync(outMsg.Data);
                            }
                            finally
                            {
                                outMsg.Data.Data.Return();
                            }
                        }
                        threeOutputsQueued.TrySetResult();
                        releaseDrainer.Wait(TimeSpan.FromSeconds(10));
                    }
                },
                rootFlushL1WaitMs: 30_000);
            coordinator.OnRootFlushWaitCtsCreatedForTests = cts => waitCtsCreated.TrySetResult(cts);
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1024;
            coordinator.StagedTreeDrainPagesOverride = 1;

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, streamMetrics.GetOrCreateVertexMeter("1", () => ""));
            var router = new ColdSecondaryRouter();
            router.Release.SetResult();
            coordinator.SetKeyRouter(0, router);

            var msgA = CreateMessage(Enumerable.Range(0, 80).Select(i => (new object?[] { (long)i, $"a_{i}_" + new string('x', 40) }, 1)).ToList(), 2);
            var msgB = CreateMessage(Enumerable.Range(80, 80).Select(i => (new object?[] { (long)i, $"a_{i}_" + new string('x', 40) }, 1)).ToList(), 2);
            try
            {
                Assert.True(coordinator.TryRoute(0, msgA.Data, 0, out var rA));
                await foreach (var _ in rA) { }
                await drainerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.True(coordinator.TryRoute(0, msgB.Data, 0, out var rB));
                await using (var enumerator = rB.GetAsyncEnumerator())
                {
                    // Start enumerating rB; wait deterministically until AcquireL1LockAndDrain creates its 30s waitCts (zero timer race!)
                    var firstMove = enumerator.MoveNextAsync().AsTask();
                    var capturedWaitCts = await waitCtsCreated.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    // Queue all 3 outputs simultaneously; AcquireL1LockAndDrain yields output #1 and suspends while #2 and #3 remain queued
                    startEmitting.Set();
                    await threeOutputsQueued.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.True(await firstMove.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.Equal(1, coordinator.RoutingTimeoutPumpedOutputsForTests);

                    // Deterministically expire the routing wait CTS while #2 and #3 are already queued in DrainChannel (zero Task.Delay!)
                    capturedWaitCts.Cancel();
                    // Resume enumeration: AcquireL1LockAndDrain MUST stop pumping immediately on timeout (NOT pump #2 or #3!)
                    while (await enumerator.MoveNextAsync()) { }
                }

                // If !waitTask.IsCompleted is removed from AcquireL1LockAndDrain's inner loop, this becomes 3 instead of 1!
                Assert.Equal(1, coordinator.RoutingTimeoutPumpedOutputsForTests);
            }
            finally
            {
                startEmitting.Set();
                releaseDrainer.Set();
                msgA.Data.Data.Return();
                msgB.Data.Data.Return();
            }
        }

        [Fact]
        public async Task ReleaseHeldSecondaryLocksIgnoresDisposedSemaphoreOnTeardown()
        {
            _pageSizeBytes = 1024;
            // Short text separators leave too few buckets here
            _separatorMode = FlowtideDotNet.Storage.Tree.SeparatorMode.FullKeys;
            _inOrderLeafSplits = false;
            try
            {
                var op = await Start(Star3(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 2048,
                    SecondaryL1FlushBytes = 1024,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 4
                });
                await InitWatermarksAsync(op);
                await ReceiveDirect(op, 1, Enumerable.Range(0, 600).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(op, 0, Enumerable.Range(0, 600).Select(i => (new object?[] { (long)i, $"k2_{i * 2:D5}_" + new string('p', 40), $"init_{i}" }, 1)).ToList(), 3);
                var initOut = new Dictionary<string, long>();
                await DrainUntilWatermark(op, initOut, 1);

                var secStage = op.GetSecondaryStageForTests(0, 0);
                secStage.ForceEscalatedForTests();

                var drainerAtChunk0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseChunk0 = new ManualResetEventSlim(false);
                using var allowDrainerNext = new ManualResetEventSlim(false);
                var inTeardownProbe = new AsyncLocal<bool>();
                int chunk0Started = 0;
                int gatedOnce = 0;
                secStage.BeforeDrainLockWaitHookForTests = (_, _) =>
                {
                    if (!inTeardownProbe.Value && Volatile.Read(ref chunk0Started) != 0 && Interlocked.Exchange(ref gatedOnce, 1) == 0)
                    {
                        allowDrainerNext.Wait(TimeSpan.FromSeconds(10));
                    }
                };
                secStage.DrainChunkHookForTests = (_, _) =>
                {
                    if (!inTeardownProbe.Value && Interlocked.Exchange(ref chunk0Started, 1) == 0)
                    {
                        drainerAtChunk0.TrySetResult();
                        releaseChunk0.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                await ReceiveDirect(op, 0, Enumerable.Range(0, 500).Select(i => (new object?[] { (long)(i % 600), $"k2_{i * 2 + 1:D5}_" + new string('q', 40), $"w2_{i}" }, 1)).ToList(), 3);
                await drainerAtChunk0.Task.WaitAsync(TimeSpan.FromSeconds(10));

                string highKey = $"k2_{450 * 2 + 1:D5}_" + new string('q', 40);
                var probeMsg = CreateMessage(new[] { (new object?[] { highKey, "c_teardown" }, 1) }, 2);
                try
                {
                    inTeardownProbe.Value = true;
                    var enumerator = op.OnRecieve(2, probeMsg.Data, 0).GetAsyncEnumerator();
                    var firstMove = enumerator.MoveNextAsync().AsTask();
                    releaseChunk0.Set();
                    Assert.True(await firstMove.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.True(secStage.IsSecondaryLockHeldForTests);

                    // Release drainer before operator dispose so AbortAsync finishes cleanly while enumerator still holds the lease,
                    // then dispose enumerator -> ReleaseHeldSecondaryLocks MUST swallow ObjectDisposedException!
                    allowDrainerNext.Set();
                    await CleanupOperatorRunAsync(op);
                    await enumerator.DisposeAsync();
                }
                finally
                {
                    inTeardownProbe.Value = false;
                    releaseChunk0.Set();
                    allowDrainerNext.Set();
                    probeMsg.Data.Data.Return();
                }
            }
            finally
            {
                _pageSizeBytes = null;
                _separatorMode = null;
                _inOrderLeafSplits = true;
            }
        }

        [Fact]
        public async Task SecondaryStageNegativePathsRequireFullFlushShapesAndKillSwitch()
        {
            _pageSizeBytes = 1024;
            // Short text separators leave too few buckets here
            _separatorMode = FlowtideDotNet.Storage.Tree.SeparatorMode.FullKeys;
            try
            {
                // 1. Chained KeyFrame > 0 probe forces RequireFullFlush (full barrier, exact match)
                var chainOp = await Start(ChainedSecondary4(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 256L * 1024,
                    SecondaryL1FlushBytes = 256L * 1024
                });
                await ReceiveDirect(chainOp, 1, new[] { (new object?[] { 1L, "b1" }, 1) }, 2);
                await ReceiveDirect(chainOp, 2, new[] { (new object?[] { 2L, 3L, "c23" }, 1) }, 3);
                await ReceiveDirect(chainOp, 0, new[] { (new object?[] { 1L, 2L, "a12" }, 1) }, 3);
                var chainSec = chainOp.GetSecondaryStageForTests(0, 0);
                Assert.True(chainSec.HasStagedData);
                var chainOut = await ReceiveDirect(chainOp, 3, new[] { (new object?[] { 3L, "d3" }, 1) }, 2);
                Assert.Single(chainOut);
                Assert.Equal(1, chainSec.FullBarrierFlushCountForTests);
                Assert.Equal(0, chainSec.SelectiveFlushCountForTests);
                await CleanupOperatorRunAsync(chainOp);

                // 2. Unbounded/complex key (ListValue) with > 4 seeded L1 buckets falls back via AreProbeKeyColsComparable to full barrier
                var complexOp = await Start(Star3(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 256L * 1024,
                    SecondaryL1FlushBytes = 256L * 1024,
                    SecondaryBufferPageBytes = 2048
                });
                await InitWatermarksAsync(complexOp);
                await ReceiveDirect(complexOp, 1, Enumerable.Range(0, 600).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(complexOp, 0, Enumerable.Range(0, 600).Select(i => (new object?[] { (long)i, new ListValue(new IDataValue[] { new Int64Value(i * 2), new StringValue(new string('p', 32)) }), $"init_{i}" }, 1)).ToList(), 3);
                var complexInitOut = new Dictionary<string, long>();
                await DrainUntilWatermark(complexOp, complexInitOut, 1);

                var complexSec = complexOp.GetSecondaryStageForTests(0, 0);
                complexSec.ForceEscalatedForTests();
                long fullBeforeComplex = complexSec.FullBarrierFlushCountForTests;
                var targetListKey = new ListValue(new IDataValue[] { new Int64Value(401), new StringValue(new string('q', 32)) });
                await ReceiveDirect(complexOp, 0, Enumerable.Range(0, 400).Select(i => (new object?[] { (long)i, i == 200 ? targetListKey : new ListValue(new IDataValue[] { new Int64Value(i * 2 + 1), new StringValue(new string('q', 32)) }), $"w2_{i}" }, 1)).ToList(), 3);
                Assert.True(complexSec.HasStagedData);
                var complexOut = await ReceiveDirect(complexOp, 2, new[] { (new object?[] { targetListKey, "c_list" }, 1) }, 2);
                Assert.Single(complexOut);
                Assert.Equal(fullBeforeComplex + 1, complexSec.FullBarrierFlushCountForTests);
                Assert.Equal(0, complexSec.SelectiveFlushCountForTests);
                await CleanupOperatorRunAsync(complexOp);

                // 3. Multi-secondary partial lease rollback (F42):
                // CrossInputDualSecondaryProbe5 where input 2 (E) probes BOTH s0_0 and s3_0:
                // s0_0 succeeds and acquires a LIVE _secLock lease (verified inside s3_0's hook!),
                // then s3_0 throws IOException during selective drain -> EnsureSecondariesVisibleForProbeAsync catch MUST release s0_0's lease!
                var rollbackOp = await Start(CrossInputDualSecondaryProbe5(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 2048,
                    SecondaryL1FlushBytes = 1024,
                    SecondaryBufferPageBytes = 2048,
                    SecondaryEmitChunkRows = 4
                });
                await InitWatermarksAsync(rollbackOp);
                await ReceiveDirect(rollbackOp, 1, Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(rollbackOp, 4, Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"d_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(rollbackOp, 0, Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"ka_{i * 2:D5}_" + new string('p', 40), $"ai_{i}" }, 1)).ToList(), 3);
                await ReceiveDirect(rollbackOp, 3, Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)i, $"kc_{i * 2:D5}_" + new string('p', 40), $"ci_{i}" }, 1)).ToList(), 3);
                var rbInit = new Dictionary<string, long>();
                await DrainUntilWatermark(rollbackOp, rbInit, 1);

                var rbStageA = rollbackOp.GetSecondaryStageForTests(0, 0);
                var rbStageC = rollbackOp.GetSecondaryStageForTests(3, 0);
                rbStageA.ForceEscalatedForTests();
                rbStageC.ForceEscalatedForTests();

                var rbA0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var rbC0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var relRbA0 = new ManualResetEventSlim(false);
                using var relRbC0 = new ManualResetEventSlim(false);
                using var allowRbDrainers = new ManualResetEventSlim(false);
                var inRbProbe = new AsyncLocal<bool>();
                int rbAStarted = 0, rbCStarted = 0, rbAGated = 0, rbCGated = 0;
                bool observedSpec0HeldLeaseBeforeSpec1Fault = false;

                rbStageA.BeforeDrainLockWaitHookForTests = (_, _) =>
                {
                    if (!inRbProbe.Value && Volatile.Read(ref rbAStarted) != 0 && Interlocked.Exchange(ref rbAGated, 1) == 0)
                    {
                        allowRbDrainers.Wait(TimeSpan.FromSeconds(10));
                    }
                };
                rbStageC.BeforeDrainLockWaitHookForTests = (_, _) =>
                {
                    if (!inRbProbe.Value && Volatile.Read(ref rbCStarted) != 0 && Interlocked.Exchange(ref rbCGated, 1) == 0)
                    {
                        allowRbDrainers.Wait(TimeSpan.FromSeconds(10));
                    }
                };
                rbStageA.DrainChunkHookForTests = (_, _) =>
                {
                    if (!inRbProbe.Value && Interlocked.Exchange(ref rbAStarted, 1) == 0)
                    {
                        rbA0.TrySetResult();
                        relRbA0.Wait(TimeSpan.FromSeconds(10));
                    }
                };
                rbStageC.DrainChunkHookForTests = (_, _) =>
                {
                    if (inRbProbe.Value)
                    {
                        // Spec 0 (s0_0) MUST already hold its _secLock lease when spec 1 (s3_0) runs selective drain!
                        observedSpec0HeldLeaseBeforeSpec1Fault = rbStageA.IsSecondaryLockHeldForTests;
                        throw new IOException("Injected spec 1 selective drain fault");
                    }
                    if (Interlocked.Exchange(ref rbCStarted, 1) == 0)
                    {
                        rbC0.TrySetResult();
                        relRbC0.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                try
                {
                    var rbInputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                        .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(rollbackOp)!;
                    await ReceiveDirect(rollbackOp, 0, Enumerable.Range(0, 800).Select(i => (new object?[] { (long)i, $"ka_{i * 2 + 1:D5}_" + new string('q', 40), $"aw2_{i}" }, 1)).ToList(), 3);
                    var rbWaveC = CreateMessage(Enumerable.Range(0, 800).Select(i => (new object?[] { (long)i, $"kc_{i * 2 + 1:D5}_" + new string('q', 40), $"cw2_{i}" }, 1)).ToList(), 3);
                    try
                    {
                        await rbInputs[3].Insert(rbWaveC.Data.Data.EventBatchData, rbWaveC.Data.Data.Weights, 800, GlobalMemoryManager.Instance);
                    }
                    finally
                    {
                        rbWaveC.Data.Data.Return();
                    }
                    await rbA0.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    await rbC0.Task.WaitAsync(TimeSpan.FromSeconds(10));

                    inRbProbe.Value = true;
                    relRbA0.Set();
                    relRbC0.Set();
                    await Assert.ThrowsAsync<IOException>(() => ReceiveDirect(rollbackOp, 2, new[]
                    {
                        (new object?[] { $"ka_{750 * 2 + 1:D5}_" + new string('q', 40), $"kc_{750 * 2 + 1:D5}_" + new string('q', 40), "e_rb" }, 1)
                    }, 3));
                    inRbProbe.Value = false;

                    // Proves spec 0 ACTUALLY acquired a live lease AND EnsureSecondariesVisibleForProbeAsync's catch rolled it back!
                    Assert.True(observedSpec0HeldLeaseBeforeSpec1Fault, "Expected spec 0 (s0_0) to hold a live _secLock lease before spec 1 (s3_0) faulted");
                    Assert.False(rbStageA.IsSecondaryLockHeldForTests, "Expected spec 0 (s0_0) lease to be released on spec 1 rollback");
                    Assert.False(rbStageC.IsSecondaryLockHeldForTests);
                }
                finally
                {
                    inRbProbe.Value = false;
                    relRbA0.Set();
                    relRbC0.Set();
                    allowRbDrainers.Set();
                    await CleanupOperatorRunAsync(rollbackOp);
                }

                // 4. DrainWorkItemDirectAsync fault during multi-bucket selective flush abandons remaining stolen buckets cleanly
                var directFaultOp = await Start(Star3(), new OperatorConfig
                {
                    Buffering = true,
                    StageEvery = false,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 256L * 1024,
                    SecondaryL1FlushBytes = 256L * 1024,
                    SecondaryBufferPageBytes = 1024,
                    SecondaryEmitChunkRows = 32
                });
                await InitWatermarksAsync(directFaultOp);
                await ReceiveDirect(directFaultOp, 1, Enumerable.Range(0, 2000).Select(i => (new object?[] { (long)i, $"b_{i}" }, 1)).ToList(), 2);
                await ReceiveDirect(directFaultOp, 0, Enumerable.Range(0, 2000).Select(i => (new object?[] { (long)i, $"k2_{i * 2:D5}_" + new string('p', 40), $"init_{i}" }, 1)).ToList(), 3);
                var dfInit = new Dictionary<string, long>();
                await DrainUntilWatermark(directFaultOp, dfInit, 1);

                var dfStage = directFaultOp.GetSecondaryStageForTests(0, 0);
                dfStage.ForceEscalatedForTests();
                await ReceiveDirect(directFaultOp, 0, Enumerable.Range(0, 1200).Select(i => (new object?[] { (long)(i % 2000), $"k2_{i * 2 + 1:D5}_" + new string('q', 40), $"w2_{i}" }, 1)).ToList(), 3);
                // Force live raw into L1 buckets via zero-overlap probe so we can measure exact BucketCount & BufferedBytes before steal
                await ReceiveDirect(directFaultOp, 2, new[] { (new object?[] { "k2_99999_miss", "c_m" }, 1) }, 2);
                int bucketsBefore = dfStage.BucketCount;
                long bytesBefore = dfStage.BufferedBytes;
                Assert.True(bucketsBefore > 8, $"Expected > 8 buckets before multi-bucket steal, got {bucketsBefore}");

                int directChunk = 0;
                dfStage.DrainChunkHookForTests = (_, _) =>
                {
                    if (Interlocked.Increment(ref directChunk) == 1)
                    {
                        throw new IOException("Injected selective drain fault");
                    }
                };
                // Probe 2 keys in distant buckets -> steals >= 2 buckets, faults on first, AbandonStolenWorkItem frees remaining bucket's pages & in-flight bytes
                await Assert.ThrowsAsync<IOException>(() => ReceiveDirect(directFaultOp, 2, new[]
                {
                    (new object?[] { $"k2_{50 * 2 + 1:D5}_" + new string('q', 40), "c50" }, 1),
                    (new object?[] { $"k2_{1100 * 2 + 1:D5}_" + new string('q', 40), "c1100" }, 1)
                }, 2));
                Assert.True(dfStage.HasFault);
                Assert.False(dfStage.IsSecondaryLockHeldForTests);
                Assert.True(bucketsBefore - dfStage.BucketCount >= 2, $"Expected >= 2 buckets stolen (before={bucketsBefore}, after={dfStage.BucketCount})");
                Assert.Equal(0L, dfStage.InFlightBytesForTests);
                Assert.True(dfStage.BufferedBytes < bytesBefore, "Expected stolen and abandoned buckets' bytes to be released");
                await CleanupOperatorRunAsync(directFaultOp);

                // 5. SecondaryStagingEnabled = false kill switch (with identical positive control proving the workload DOES escalate when enabled!)
                async Task<bool> RunCacheMissWorkloadAsync(bool enabled)
                {
                    MultiJoinSecondaryStage.SecondaryStagingEnabled = enabled;
                    _cachePageCount = 24;
                    try
                    {
                        var ksOp = await Start(Star3(), new OperatorConfig { Buffering = true, StageEvery = false, MaxPeerCoalesceMs = 0 });
                        var rng = new Random(9911);
                        string pad = new string('s', 160);
                        for (int r = 0; r < 20; r++)
                        {
                            await ReceiveDirect(ksOp, 0, Enumerable.Range(0, 400).Select(i => (new object?[] { (long)(r * 400 + i), $"{rng.Next(0, 1_000_000):D8}_{pad}", $"seed_{r}_{i}" }, 1)).ToList(), 3);
                        }
                        var cpOut = new Dictionary<string, long>();
                        await DrainUntilCheckpoint(ksOp, cpOut, 1);
                        var ksStage = ksOp.GetSecondaryStageForTests(0, 0);
                        for (int b = 0; b < 8 && !ksStage.IsEscalated; b++)
                        {
                            await ReceiveDirect(ksOp, 0, Enumerable.Range(0, 200).Select(i => (new object?[] { 100000L + b * 200 + i, $"{rng.Next(0, 1_000_000):D8}_{pad}", $"v_{b}_{i}" }, 1)).ToList(), 3);
                            await DrainUntilCheckpoint(ksOp, cpOut, b + 2);
                        }
                        bool escalated = ksStage.IsEscalated;
                        if (!enabled)
                        {
                            Assert.False(ksStage.IsAllocatedForTests);
                        }
                        await CleanupOperatorRunAsync(ksOp);
                        return escalated;
                    }
                    finally
                    {
                        MultiJoinSecondaryStage.SecondaryStagingEnabled = true;
                        _cachePageCount = null;
                    }
                }

                Assert.True(await RunCacheMissWorkloadAsync(enabled: true), "Positive control: workload must escalate when SecondaryStagingEnabled = true");
                Assert.False(await RunCacheMissWorkloadAsync(enabled: false), "Kill switch: workload must stay dormant when SecondaryStagingEnabled = false");
            }
            finally
            {
                _pageSizeBytes = null;
                _separatorMode = null;
            }
        }

        [Fact]
        public async Task SecondaryStage_IncrementalReleaseDropsInFlightMidBucket()
        {
            var allocator = new CountingAllocator();
            using var persistent = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/sec_inc_p_{Guid.NewGuid():N}" });
            var smOpts = new StateManagerOptions()
            {
                PersistentStorage = persistent,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/sec_inc_t_{Guid.NewGuid():N}" },
                DefaultBPlusTreePageSizeBytes = 1024
            };
            using (var meter = new Meter("sec_inc_sm"))
            using (var stateManager = new StateManagerSync<StreamState>(smOpts, NullLoggerFactory.Instance, meter, "stream", GlobalMemoryManager.Instance))
            {
                await stateManager.InitializeAsync();
                var client = stateManager.GetOrCreateClient("sec_inc");
                var allCols = new List<int> { 0, 1 };
                var writer = await MultiJoinInputState.CreateWriter(client, "s0_inc", allCols, 2, GlobalMemoryManager.Instance);
                var writeCols = new IColumn[2];
                var secIndex = new MultiJoinSecondaryIndex()
                {
                    Layout = new[] { 1, 0 },
                    Writer = writer,
                    AllColumns = allCols,
                    WriteColumns = writeCols,
                    WriteBatch = new EventBatchData(writeCols)
                };

                await using var stage = new MultiJoinSecondaryStage(0, 0, secIndex, 1, client, allocator, TaskScheduler.Default);
                stage.MaxBytesOverrideForTests = 2 * 1024 * 1024;
                stage.RootFlushBytesOverrideForTests = 256 * 1024;
                stage.L1FlushBytesOverrideForTests = 512;
                stage.BufferPageBytesOverrideForTests = 512;
                stage.EmitChunkRowsOverrideForTests = 16;

                long firstInFlight = 0;
                bool sawMidBucketDrop = false;
                stage.DrainChunkHookForTests = (_, _) =>
                {
                    long inf = stage.InFlightBytesForTests;
                    if (firstInFlight == 0 && inf > 0)
                    {
                        firstInFlight = inf;
                    }
                    else if (firstInFlight > 0 && inf > 0 && inf < firstInFlight)
                    {
                        sawMidBucketDrop = true;
                    }
                };

                var batchMsg = CreateMessage(
                    Enumerable.Range(0, 300).Select(i => (new object?[] { (long)i, $"sec_{i:D4}_" + new string('x', 24) }, 1)).ToList(),
                    2);
                using var changed = new PrimitiveList<int>(GlobalMemoryManager.Instance, 300);
                var deltas = new int[300];
                for (int i = 0; i < 300; i++) { changed.Add(i); deltas[i] = 1; }
                try
                {
                    await stage.StageChangedBatchAsync(batchMsg.Data.Data.EventBatchData, changed, deltas, 300, 300, allocator, CancellationToken.None);
                    await stage.FlushAllAsync(CancellationToken.None);

                    Assert.True(sawMidBucketDrop, $"Expected MultiJoinSecondaryStage consumer to release InFlightBytes mid-bucket (firstInFlight={firstInFlight}).");
                    Assert.Equal(0L, stage.InFlightBytesForTests);
                }
                finally
                {
                    batchMsg.Data.Data.Return();
                }
            }
            Assert.Equal(0L, allocator.OutstandingBytes);
        }

        [Fact]
        public async Task FlushAllSecondaryStagesAsync_FlushesStagesSequentially()
        {
            var op = await Start(Star4(), new OperatorConfig
            {
                Buffering = true,
                MaxPeerCoalesceMs = 0,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 1024 * 1024
            });
            var sec0 = op.GetSecondaryStageForTests(0, 0);
            var sec1 = op.GetSecondaryStageForTests(0, 1);
            var ensure = typeof(MultiJoinSecondaryStage).GetMethod("EnsureBEpsilon", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var beps0 = (BEpsilonTreeStage)ensure.Invoke(sec0, null)!;
            var beps1 = (BEpsilonTreeStage)ensure.Invoke(sec1, null)!;
            var router0 = new ColdSecondaryRouter();
            var router1 = new ColdSecondaryRouter();
            beps0.SetKeyRouter(router0);
            beps1.SetKeyRouter(router1);

            await ReceiveDirect(op, 0, Enumerable.Range(1000, 100)
                .Select(i => (new object?[] { (long)i, (long)i, $"k3_{i}", $"a_{i}" }, 1)).ToList(), 4);

            var inputsField = typeof(MultiJoinOperator).GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var input0 = ((MultiJoinInputState[])inputsField.GetValue(op)!)[0];

            var flush = input0.FlushAllSecondaryStagesAsync(CancellationToken.None);
            try
            {
                await router0.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                // FlushAllAsync increments FullBarrierFlushCountForTests synchronously before its first await when no spill is pending,
                // so a parallel Task.WhenAll launch would already show >= 1 on sec1 the moment flush yields on router0.
                Assert.Equal(0, Volatile.Read(ref sec1.FullBarrierFlushCountForTests));
                Assert.False(router1.Entered.Task.IsCompleted, "Secondary stage 1 must not start flushing concurrently while secondary stage 0 is still flushing.");

                router0.Release.TrySetResult();
                await router1.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, Volatile.Read(ref sec1.FullBarrierFlushCountForTests));
            }
            finally
            {
                router0.Release.TrySetResult();
                router1.Release.TrySetResult();
                await flush.WaitAsync(TimeSpan.FromSeconds(10));
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task FlushAllSecondaryStagesAsync_Stage0FaultOrCancel_DoesNotStartStage1AndAbortLeavesZeroMemory(bool useCancellation)
        {
            var op = await Start(Star4(), new OperatorConfig
            {
                Buffering = true,
                MaxPeerCoalesceMs = 0,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 1024 * 1024
            });
            var opMemAlloc = typeof(MultiJoinOperator)
                .GetProperty("MemoryAllocator", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public)!
                .GetValue(op)!;
            var streamMem = (StreamMemoryManager)typeof(OperatorMemoryManager)
                .GetField("_streamMemoryManager", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                .GetValue(opMemAlloc)!;
            var sec0 = op.GetSecondaryStageForTests(0, 0);
            var sec1 = op.GetSecondaryStageForTests(0, 1);
            var ensure = typeof(MultiJoinSecondaryStage).GetMethod("EnsureBEpsilon", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var beps0 = (BEpsilonTreeStage)ensure.Invoke(sec0, null)!;
            var beps1 = (BEpsilonTreeStage)ensure.Invoke(sec1, null)!;
            var router0 = new ColdSecondaryRouter();
            var router1 = new ColdSecondaryRouter();
            beps0.SetKeyRouter(router0);
            beps1.SetKeyRouter(router1);

            await ReceiveDirect(op, 0, Enumerable.Range(2000, 100)
                .Select(i => (new object?[] { (long)i, (long)i, $"k3_{i}", $"a_{i}" }, 1)).ToList(), 4);

            var inputsField = typeof(MultiJoinOperator).GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var input0 = ((MultiJoinInputState[])inputsField.GetValue(op)!)[0];

            using var cts = new CancellationTokenSource();
            var flush = input0.FlushAllSecondaryStagesAsync(cts.Token);
            try
            {
                await router0.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                if (useCancellation)
                {
                    cts.Cancel();
                    router0.Release.TrySetCanceled(cts.Token);
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => flush.WaitAsync(TimeSpan.FromSeconds(10)));
                }
                else
                {
                    router0.Release.TrySetException(new InvalidOperationException("stage0 router boom"));
                    var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => flush.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.Equal("stage0 router boom", ex.Message);
                }

                Assert.False(router1.Entered.Task.IsCompleted, "Secondary stage 1 must not start after stage 0 faults or cancels.");
            }
            finally
            {
                router0.Release.TrySetResult();
                router1.Release.TrySetResult();
                await sec0.AbortAsync();
                await sec1.AbortAsync();
            }
            Assert.False(sec0.HasStagedData);
            Assert.False(sec1.HasStagedData);
            await CleanupOperatorRunAsync(op);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        private sealed class CountingClearFileCacheFactory : IFileCacheFactory
        {
            private readonly IFileCacheFactory _inner;
            private readonly System.Collections.Concurrent.ConcurrentDictionary<string, int> _clearCounts = new();

            public CountingClearFileCacheFactory(IFileCacheFactory inner)
            {
                _inner = inner;
            }

            public int TotalClearCalls => _clearCounts.Values.Sum();

            public int ClearCallsContaining(string substring) =>
                _clearCounts.Where(kv => kv.Key.Contains(substring, StringComparison.Ordinal)).Sum(kv => kv.Value);

            public IFileCache Create(string name, IMemoryAllocator allocator) =>
                new TrackingFileCache(_inner.Create(name, allocator), name, _clearCounts);

            private sealed class TrackingFileCache : IFileCache
            {
                private readonly IFileCache _inner;
                private readonly string _name;
                private readonly System.Collections.Concurrent.ConcurrentDictionary<string, int> _clearCounts;

                public TrackingFileCache(IFileCache inner, string name, System.Collections.Concurrent.ConcurrentDictionary<string, int> clearCounts)
                {
                    _inner = inner;
                    _name = name;
                    _clearCounts = clearCounts;
                }

                public void Write(long id, SerializableObject value) => _inner.Write(id, value);
                public ValueTask<ReadOnlyMemory<byte>> Read(long pageKey) => _inner.Read(pageKey);
                public ValueTask<T> Read<T>(long pageKey, IStateSerializer<T> serializer) where T : ICacheObject => _inner.Read(pageKey, serializer);
                public void Free(in long pageKey) => _inner.Free(in pageKey);
                public void FreeAll(IEnumerable<long> keys) => _inner.FreeAll(keys);
                public void Flush() => _inner.Flush();

                public void ClearTemporaryAllocations()
                {
                    _clearCounts.AddOrUpdate(_name, 1, (_, c) => c + 1);
                    _inner.ClearTemporaryAllocations();
                }

                public void Dispose() => _inner.Dispose();
            }
        }

        [Fact]
        public async Task SelectiveDrainFollowedByIdleCheckpointFlush_ReleasesSecondaryBufferTempAllocations()
        {
            var allocator = new CountingAllocator();
            using var persistent = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/sec_sel_p_{Guid.NewGuid():N}" });
            var smOpts = new StateManagerOptions()
            {
                PersistentStorage = persistent,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/sec_sel_t_{Guid.NewGuid():N}" },
                DefaultBPlusTreePageSizeBytes = 1024,
                // Legacy FileCacheBufferWriter temporary-buffer retention path.
                SpillStoreOptions = new SpillStoreOptions { UseSpillStore = false }
            };
            using (var meter = new Meter("sec_sel_sm"))
            using (var stateManager = new StateManagerSync<StreamState>(smOpts, NullLoggerFactory.Instance, meter, "stream", GlobalMemoryManager.Instance))
            {
                await stateManager.InitializeAsync();
                var client = stateManager.GetOrCreateClient("sec_sel");
                var allCols = new List<int> { 0, 1 };
                var writer = await MultiJoinInputState.CreateWriter(client, "s0_sel", allCols, 2, GlobalMemoryManager.Instance, pageSizeBytes: 1024);
                var writeCols = new IColumn[2];
                var secIndex = new MultiJoinSecondaryIndex()
                {
                    Layout = new[] { 0, 1 },
                    Writer = writer,
                    AllColumns = allCols,
                    WriteColumns = writeCols,
                    WriteBatch = new EventBatchData(writeCols)
                };

                await using (var stage = new MultiJoinSecondaryStage(0, 0, secIndex, 1, client, allocator, TaskScheduler.Default))
                {
                    stage.MaxBytesOverrideForTests = 8 * 1024 * 1024;
                    stage.RootFlushBytesOverrideForTests = 512 * 1024;
                    stage.L1FlushBytesOverrideForTests = 8 * 1024 * 1024;
                    stage.BufferPageBytesOverrideForTests = 64 * 1024;

                    var ensureBeps = typeof(MultiJoinSecondaryStage).GetMethod("EnsureBEpsilon", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                    var flushAccum = typeof(MultiJoinSecondaryStage).GetMethod("FlushAccumulatedToBEpsilon", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;

                    // Part 1a: Genuine selective drain via DrainWorkItemDirectAsync (DirectLeafFallback into _directQueue with
                    // totalBucketsWithPages == 0 -> SelectiveFlushCountForTests == 1, FullBarrierFlushCountForTests == 0)
                    // exercises ClearIdleBufferTempAllocations() at the end of FlushOverlappingKeysAsync().
                    var rows = Enumerable.Range(0, 48).Select(i => (new object?[] { (long)i * 10, new string('S', 2048) + i }, 1)).ToList();
                    var batchMsg = CreateMessage(rows, 2);
                    using var changed = new PrimitiveList<int>(GlobalMemoryManager.Instance, rows.Count);
                    var deltas = new int[rows.Count];
                    for (int i = 0; i < rows.Count; i++) { changed.Add(i); deltas[i] = 1; }
                    try
                    {
                        await stage.StageChangedBatchAsync(batchMsg.Data.Data.EventBatchData, changed, deltas, rows.Count, rows.Count, allocator, CancellationToken.None);
                        flushAccum.Invoke(stage, null);
                        var beps = (BEpsilonTreeStage)ensureBeps.Invoke(stage, null)!;
                        var plan = beps.DetachLiveBatchesToPlan();
                        plan.DirectLeafFallback = true;
                        await beps.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, allocator, CancellationToken.None);
                        Assert.False(stage.IsDraining);
                        Assert.True(allocator.OutstandingBytes >= 32 * 1024,
                            $"Expected spilled secondary stage to retain >= 32 KiB temp buffers before selective drain, got {allocator.OutstandingBytes}.");

                        var probeMsg = CreateMessage(new[] { (new object?[] { 0L }, 1) }, 1);
                        try
                        {
                            var heldLock = await stage.FlushOverlappingKeysAsync(probeMsg.Data.Data.EventBatchData, new[] { 0 }, 1, CancellationToken.None);
                            heldLock?.Release();
                            Assert.False(stage.HasStagedData);
                            Assert.Equal(1, stage.SelectiveFlushCountForTests);
                            Assert.Equal(0, stage.FullBarrierFlushCountForTests);
                            Assert.Equal(0L, allocator.OutstandingBytes);
                        }
                        finally
                        {
                            probeMsg.Data.Data.Return();
                        }
                    }
                    finally
                    {
                        batchMsg.Data.Data.Return();
                    }

                    // Part 1b: Idle early return in FlushOverlappingKeysAsync() clears retained temp buffers immediately.
                    var wave2Rows = Enumerable.Range(0, 48).Select(i => (new object?[] { (long)i * 10, new string('W', 2048) + i }, 1)).ToList();
                    var wave2Msg = CreateMessage(wave2Rows, 2);
                    try
                    {
                        await stage.StageChangedBatchAsync(wave2Msg.Data.Data.EventBatchData, changed, deltas, wave2Rows.Count, wave2Rows.Count, allocator, CancellationToken.None);
                        flushAccum.Invoke(stage, null);
                        var beps = (BEpsilonTreeStage)ensureBeps.Invoke(stage, null)!;
                        var plan = beps.DetachLiveBatchesToPlan();
                        plan.DirectLeafFallback = true;
                        await beps.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, allocator, CancellationToken.None);
                        var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                        var prod = beps.RunContinuousElevatorProducerAsync(ch.Writer, allocator, CancellationToken.None);
                        await foreach (var item in ch.Reader.ReadAllAsync())
                        {
                            item.Chunk?.Return();
                            if (item.ReleaseBytes > 0) beps.ReleaseInFlightBytes(item.ReleaseBytes);
                        }
                        await prod;
                        Assert.False(stage.HasStagedData);
                        Assert.True(allocator.OutstandingBytes >= 32 * 1024,
                            $"Expected drained idle secondary stage to retain >= 32 KiB temp buffers, got {allocator.OutstandingBytes}.");

                        var idleProbe = CreateMessage(new[] { (new object?[] { 0L }, 1) }, 1);
                        try
                        {
                            var held = await stage.FlushOverlappingKeysAsync(idleProbe.Data.Data.EventBatchData, new[] { 0 }, 1, CancellationToken.None);
                            Assert.Null(held);
                            Assert.Equal(0L, allocator.OutstandingBytes);
                        }
                        finally
                        {
                            idleProbe.Data.Data.Return();
                        }
                    }
                    finally
                    {
                        wave2Msg.Data.Data.Return();
                    }
                }
                Assert.Equal(0L, allocator.OutstandingBytes);
            }

            // Part 2: Real MultiJoinOperator + MultiJoinInputState wiring verification (mutation-sensitive for MultiJoinOperator
            // onIdleFlushClearExtra and MultiJoinInputState.FlushAllSecondaryStagesAsync's idle else branch).
            CountingClearFileCacheFactory? countingFactory = null;
            _wrapFileCacheFactory = inner =>
            {
                countingFactory = new CountingClearFileCacheFactory(inner);
                return countingFactory;
            };
            try
            {
                var op = await Start(Star3(), new OperatorConfig
                {
                    Buffering = true,
                    MaxPeerCoalesceMs = 0,
                    ForceStageSecondaries = true,
                    SecondaryRootFlushBytes = 256,
                    SecondaryL1FlushBytes = 8 * 1024 * 1024,
                    SecondaryBufferPageBytes = 64 * 1024
                });
                await InitWatermarksAsync(op);
                Assert.NotNull(countingFactory);

                // Stage wide rows into secondary stage 0 so its FileCache buffer stores are created and written.
                var wideRows = Enumerable.Range(0, 64)
                    .Select(i => (new object?[] { (long)i, $"k2_{i:D5}_" + new string('p', 40), new string('X', 1024) + i }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, wideRows, 3);
                var secStage = op.GetSecondaryStageForTests(0, 0);
                // Wait for the background root spill to finish opening/clearing buffer stores so
                // EnsureBufferStoresAsync's Tree.Clear() calls cannot race with the snapshot below.
                // Reading _pendingSpillTask directly without reaping keeps the stage active (HasStagedData == true).
                var pendingSpillField = typeof(MultiJoinSecondaryStage).GetField("_pendingSpillTask", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                if (pendingSpillField.GetValue(secStage) is Task pendingSpill)
                {
                    await pendingSpill;
                }
                // Active-state negative guard: ClearIdleBufferTempAllocations must be a no-op while staged data exists.
                Assert.True(secStage.HasStagedData);
                int clearsWhileActive = countingFactory!.ClearCallsContaining("stg0_s0");
                secStage.ClearIdleBufferTempAllocations();
                Assert.Equal(clearsWhileActive, countingFactory.ClearCallsContaining("stg0_s0"));

                await secStage.FlushAllAsync(CancellationToken.None);
                Assert.False(secStage.HasStagedData);

                // 2a: Real MultiJoinOperator.CoordinatorForTests.FlushAll() idle checkpoint fast path invokes onIdleFlushClearExtra.
                int clearsBeforeCheckpoint = countingFactory.ClearCallsContaining("stg0_s0");
                await foreach (var _ in op.CoordinatorForTests.FlushAll())
                {
                }
                Assert.True(countingFactory.ClearCallsContaining("stg0_s0") > clearsBeforeCheckpoint,
                    "Expected MultiJoinOperator's idle checkpoint FlushAll() to invoke ClearTemporaryAllocations on idle secondary buffer store stg0_s0.");

                // 2b: MultiJoinInputState.FlushAllSecondaryStagesAsync() else branch clears idle secondary stages too.
                var inputsField = typeof(MultiJoinOperator).GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var input0 = ((MultiJoinInputState[])inputsField.GetValue(op)!)[0];
                int clearsBeforeInputFlush = countingFactory.ClearCallsContaining("stg0_s0");
                await input0.FlushAllSecondaryStagesAsync(CancellationToken.None);
                Assert.True(countingFactory.ClearCallsContaining("stg0_s0") > clearsBeforeInputFlush,
                    "Expected MultiJoinInputState.FlushAllSecondaryStagesAsync() to clear temp allocations on idle secondary stage stg0_s0.");

                // 2c: FlushAllSlow() clears idle primary _bEpsilon[0] buffers even when only secondary stages have pending work (F7).
                var getOrCreatePrimary = typeof(StagedTreeCoordinator).GetMethod("GetOrCreateBEpsilon", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var primary0 = (BEpsilonTreeStage)getOrCreatePrimary.Invoke(op.CoordinatorForTests, new object[] { 0 })!;
                var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(primary0, new object[] { GlobalMemoryManager.Instance })!;
                string primaryPrefix = (string)typeof(BEpsilonTreeStage).GetField("_namePrefix", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(primary0)!;
                Assert.False(primary0.HasData);
                var newRows = Enumerable.Range(1000, 8)
                    .Select(i => (new object?[] { (long)i, $"k2_{i:D5}_" + new string('p', 40), new string('X', 1024) + i }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, newRows, 3);
                Assert.True(secStage.HasStagedData);
                int primaryClearsBefore = countingFactory.ClearCallsContaining($"{primaryPrefix}_pages_");
                await foreach (var _ in op.CoordinatorForTests.FlushAll())
                {
                }
                Assert.True(countingFactory.ClearCallsContaining($"{primaryPrefix}_pages_") > primaryClearsBefore,
                    "Expected FlushAllSlow() to clear idle primary B-epsilon temp allocations when only secondary stages are pending.");
            }
            finally
            {
                _wrapFileCacheFactory = null;
            }
        }

        private sealed class DepthReportingSecondaryTree :
            IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>,
            IBPlusTreeUpperLevelGuardHost
        {
            private readonly IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> _inner;
            public int RoutingDepth { get; set; }
            public IBPlusTreeUpperLevelGuard? UpperLevelGuard { get; set; }

            public DepthReportingSecondaryTree(IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> inner, int routingDepth)
            {
                _inner = inner;
                RoutingDepth = routingDepth;
            }

            public long CacheMisses => _inner.CacheMisses;
            public ValueTask Upsert(in ColumnRowReference key, in MultiJoinWeight value) => _inner.Upsert(in key, in value);
            public ValueTask Delete(in ColumnRowReference key) => _inner.Delete(in key);
            public ValueTask<GenericWriteOperation> RMWNoResult(in ColumnRowReference key, in MultiJoinWeight value, in GenericWriteFunction<MultiJoinWeight> function) => _inner.RMWNoResult(in key, in value, in function);
            public ValueTask<(GenericWriteOperation operation, MultiJoinWeight result)> RMW(in ColumnRowReference key, in MultiJoinWeight value, in GenericWriteFunction<MultiJoinWeight> function) => _inner.RMW(in key, in value, in function);
            public ValueTask<TResult> ReadValue<TState, TResult>(in ColumnRowReference key, TState state, Func<TState, bool, MultiJoinWeight, TResult> reader) => _inner.ReadValue(in key, state, reader);
            public ValueTask<TResult> ReadValue<TResult>(in ColumnRowReference key, Func<bool, MultiJoinWeight, TResult> reader) => _inner.ReadValue(in key, reader);
            public ValueTask<TResult> ReadKey<TState, TResult>(in ColumnRowReference key, TState state, Func<TState, bool, ColumnRowReference, TResult> reader) => _inner.ReadKey(in key, state, reader);
            public ValueTask<TResult> ReadKey<TResult>(in ColumnRowReference key, Func<bool, ColumnRowReference, TResult> reader) => _inner.ReadKey(in key, reader);
            public ValueTask<ColumnKeyStorageContainer> GetLastKeyAsync() => _inner.GetLastKeyAsync();
            public IBPlusTreeIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CreateIterator() => _inner.CreateIterator();
            public IBPlusTreeIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CreateBackwardIterator() => _inner.CreateBackwardIterator();
            Task<string> IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>.Print() => _inner.Print();
            public ValueTask Commit() => _inner.Commit();
            public ValueTask Clear() => _inner.Clear();
            public IBplusTreeBulkSearch<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer, TComparer> CreateBulkSearcher<TComparer>(TComparer comparer) where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> => _inner.CreateBulkSearcher(comparer);
            public IBplusTreeBulkSearch<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer, TComparer> CreateFirstMatchBulkSearcher<TComparer>(TComparer comparer) where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> => _inner.CreateFirstMatchBulkSearcher(comparer);
            public IBPlusTreeBulkInserter<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CreateBulkInserter() => _inner.CreateBulkInserter();
        }

        [Fact]
        public async Task SecondaryScatterEscalation_RespectsDepthMissGates_ResetsOnDenseAndAbort_AndWiresCoalescingAndAdaptiveChunks()
        {
            var op = await Start(Star3(), new OperatorConfig { Buffering = true, MaxPeerCoalesceMs = 0 });
            try
            {
                var inputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                    .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(op)!;
                var secondaries = (MultiJoinSecondaryIndex[])typeof(MultiJoinInputState)
                    .GetField("_secondaries", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(inputs[0])!;
                var writer = secondaries[0].Writer;
                var originalTree = writer.Tree;
                var depthTree = new DepthReportingSecondaryTree(originalTree, routingDepth: 1);
                typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, depthTree);

                try
                {
                    var stage = op.GetSecondaryStageForTests(0, 0);

                    // 1. Shallow tree (RoutingDepth = 1) with small leafHits (< 64) and 0 misses must NOT escalate.
                    for (int i = 0; i < 600; i++)
                    {
                        stage.RecordDirectApply(64, 16, 0, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated);

                    // 2. Single cold miss followed by 0-miss batches resets scatter; sustained misses (delta = 1, leafHits = 16) escalate at 32,768 rows.
                    stage.RecordDirectApply(64, 16, 1, fromStagedPrimaryDrain: false);
                    for (int i = 0; i < 600; i++)
                    {
                        stage.RecordDirectApply(64, 16, 0, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated);
                    for (int i = 0; i < 511; i++)
                    {
                        stage.RecordDirectApply(64, 16, 1, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated);
                    stage.RecordDirectApply(64, 16, 1, fromStagedPrimaryDrain: false);
                    Assert.True(stage.IsEscalated);

                    // 3. Multi-level tree (RoutingDepth = 2) with small 64-row CDC batches (leafHits = 16) escalates at 32,768 rows even with 0 misses.
                    stage.ClearEscalationForWatermark();
                    depthTree.RoutingDepth = 2;
                    for (int i = 0; i < 511; i++)
                    {
                        stage.RecordDirectApply(64, 16, 0, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated); // 511 * 64 = 32,704 < 32,768
                    stage.RecordDirectApply(64, 16, 0, fromStagedPrimaryDrain: false);
                    Assert.True(stage.IsEscalated);  // 512 * 64 = 32,768

                    // 4. Dense batch resets _cumulativeScatteredRows so alternating patterns below threshold do not escalate.
                    stage.ClearEscalationForWatermark();
                    for (int cycle = 0; cycle < 4; cycle++)
                    {
                        for (int i = 0; i < 400; i++)
                        {
                            stage.RecordDirectApply(64, 16, 0, fromStagedPrimaryDrain: false); // 25,600 < 32,768
                        }
                        stage.RecordDirectApply(256, 16, 0, fromStagedPrimaryDrain: false); // density 16 >= 16 -> dense reset
                    }
                    Assert.False(stage.IsEscalated);

                    // 5a. ClearEscalationForWatermark resets _sampleCounter parity (odd -> 0) independently of _sampleNextBatch.
                    Assert.False(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: true)); // _sampleCounter: 0 -> 1 (odd)
                    stage.ClearEscalationForWatermark();
                    Assert.False(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: true)); // reset to 0 -> 1 (would be true if not reset)
                    Assert.True(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: true));  // 1 -> 2 (even)

                    // 5b. AbortAsync resets _cumulativeScatteredRows, _sampleCounter parity, and _sampleNextBatch.
                    Assert.False(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: true)); // 2 -> 3 (odd)
                    for (int i = 0; i < 500; i++)
                    {
                        stage.RecordDirectApply(64, 16, 0, fromStagedPrimaryDrain: false); // 32,000 accumulated
                    }
                    stage.MaybeArmNextSampleFromLeafHits(64, 8);
                    Assert.False(stage.IsEscalated);
                    await stage.AbortAsync();
                    // _sampleNextBatch must be cleared (untracked returns false without touching _sampleCounter).
                    Assert.False(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: false));
                    // _sampleCounter must be reset to 0: first tracked call returns false (0 -> 1), second returns true (1 -> 2).
                    Assert.False(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: true));
                    Assert.True(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: true));
                    // 12 more batches (768 rows) must NOT cross 32,768 because AbortAsync cleared the prior 32,000 rows.
                    for (int i = 0; i < 12; i++)
                    {
                        stage.RecordDirectApply(64, 16, 0, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated);

                    // 6. Overflow safety when leafHits * ScatterDensityThreshold exceeds int.MaxValue.
                    stage.MaybeArmNextSampleFromLeafHits(rows: 1_000_000_000, leafHits: 200_000_000);
                    Assert.True(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: false));

                    // 7. Verify production 64/128 MiB + 60 KiB wiring, EmitChunkRowsOverrideForTests disable, and L1Flush override scaling.
                    var ensureBeps = typeof(MultiJoinSecondaryStage).GetMethod("EnsureBEpsilon", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                    var beps = (BEpsilonTreeStage)ensureBeps.Invoke(stage, null)!;
                    Assert.Equal(32768, beps.ComputeEffectiveEmitChunkRows(byteSize: 12L * 100_000, rowCount: 100_000));
                    Assert.Equal(1024, beps.ComputeEffectiveEmitChunkRows(byteSize: 512L * 100_000, rowCount: 100_000));
                    var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage)
                        .GetField("_buckets", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                        .GetValue(beps)!;
                    var l1FlushField = typeof(BEpsilonSiblingBuckets).GetField("_l1FlushBytes", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                    var maxGroupField = typeof(BEpsilonSiblingBuckets).GetField("_maxGroupFlushBytes", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                    Assert.Equal(64L * 1024 * 1024, (long)l1FlushField.GetValue(buckets)!);
                    Assert.Equal(128L * 1024 * 1024, (long)maxGroupField.GetValue(buckets)!);

                    await stage.AbortAsync();
                    stage.EmitChunkRowsOverrideForTests = 512;
                    stage.L1FlushBytesOverrideForTests = 1L * 1024 * 1024;
                    stage.MaxBytesOverrideForTests = 8L * 1024 * 1024;
                    var bepsOverride = (BEpsilonTreeStage)ensureBeps.Invoke(stage, null)!;
                    Assert.Equal(512, bepsOverride.ComputeEffectiveEmitChunkRows(byteSize: 12L * 100_000, rowCount: 100_000));
                    var overrideBuckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage)
                        .GetField("_buckets", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                        .GetValue(bepsOverride)!;
                    Assert.Equal(2L * 1024 * 1024, (long)maxGroupField.GetValue(overrideBuckets)!);
                }
                finally
                {
                    typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, originalTree);
                }
            }
            finally
            {
                await CleanupOperatorRunAsync(op);
            }
        }

        [Fact]
        public async Task SecondaryScatterEscalation_ScatteredMicroBatchBelowMinLeafHits_DoesNotResetAccumulation()
        {
            var op = await Start(Star3(), new OperatorConfig { Buffering = true, MaxPeerCoalesceMs = 0 });
            try
            {
                var inputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                    .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(op)!;
                var secondaries = (MultiJoinSecondaryIndex[])typeof(MultiJoinInputState)
                    .GetField("_secondaries", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(inputs[0])!;
                var writer = secondaries[0].Writer;
                var originalTree = writer.Tree;
                var depthTree = new DepthReportingSecondaryTree(originalTree, routingDepth: 2);
                typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, depthTree);
                try
                {
                    var stage = op.GetSecondaryStageForTests(0, 0);
                    for (int i = 0; i < 511; i++)
                    {
                        stage.RecordDirectApply(64, 16, 0, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated);

                    // Scattered micro-batch (density 32 / 7 = 4.57 < 16) must not erase prior 32,704 scattered rows.
                    stage.RecordDirectApply(32, 7, 0, fromStagedPrimaryDrain: false);
                    stage.RecordDirectApply(64, 16, 0, fromStagedPrimaryDrain: false);
                    Assert.True(stage.IsEscalated);

                    // Shallow (RoutingDepth = 1) 0-miss micro-batch resets prior scattered accumulation so tiny trees cannot ratchet.
                    stage.ClearEscalationForWatermark();
                    depthTree.RoutingDepth = 1;
                    for (int i = 0; i < 511; i++)
                    {
                        stage.RecordDirectApply(64, 64, 0, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated);
                    stage.RecordDirectApply(32, 7, 0, fromStagedPrimaryDrain: false);
                    stage.RecordDirectApply(64, 64, 0, fromStagedPrimaryDrain: false);
                    Assert.False(stage.IsEscalated);

                    // Depth-qualified (RoutingDepth = 2) 32-row batches touching 4 leaves arm sampling and escalate at 32,768 rows.
                    stage.ClearEscalationForWatermark();
                    depthTree.RoutingDepth = 1;
                    stage.MaybeArmNextSampleFromLeafHits(32, 4);
                    Assert.False(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: false));
                    depthTree.RoutingDepth = 2;
                    stage.MaybeArmNextSampleFromLeafHits(32, 4);
                    Assert.True(stage.ShouldSampleNextDirectApply(trackedPrimaryContext: false));
                    for (int i = 0; i < 1023; i++)
                    {
                        stage.RecordDirectApply(32, 4, 0, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated);
                    stage.RecordDirectApply(32, 4, 0, fromStagedPrimaryDrain: false);
                    Assert.True(stage.IsEscalated);
                }
                finally
                {
                    typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, originalTree);
                }
            }
            finally
            {
                await CleanupOperatorRunAsync(op);
            }
        }

        [Fact]
        public async Task LiveApplySecondaryAtIndex_DepthQualifiedScatteredBatches_EscalateEndToEnd()
        {
            var op = await Start(Star3(), new OperatorConfig { Buffering = true, MaxPeerCoalesceMs = 0 });
            try
            {
                // Seed enough distinct secondary keys so the secondary B+Tree spans multiple leaves.
                var seedRows = Enumerable.Range(0, 8000)
                    .Select(i => (new object?[] { (long)i, (long)(i * 7919 % 8000), new string('s', 48) + i }, 1))
                    .ToList();
                await ReceiveDirect(op, 0, seedRows, 3);

                var inputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                    .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(op)!;
                var input = inputs[0];
                var secondaries = (MultiJoinSecondaryIndex[])typeof(MultiJoinInputState)
                    .GetField("_secondaries", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(input)!;
                var writer = secondaries[0].Writer;
                var originalTree = writer.Tree;
                var stage = op.GetSecondaryStageForTests(0, 0);
                await stage.FlushAllAsync(CancellationToken.None);
                stage.ClearEscalationForWatermark();
                Assert.False(stage.IsEscalated);

                var depthTree = new DepthReportingSecondaryTree(originalTree, routingDepth: 2);
                typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, depthTree);
                try
                {
                    // Drive live MultiJoinInputState.Insert -> ApplySecondaryAtIndex -> MaybeArmNextSampleFromLeafHits -> ApplySecondarySampled -> RecordDirectApply.
                    const int batchSize = 128;
                    for (int b = 0; b < 700 && !stage.IsEscalated; b++)
                    {
                        var rows = new List<(object?[] Values, int Weight)>(batchSize);
                        for (int j = 0; j < batchSize; j++)
                        {
                            long k0 = 100_000L + (long)b * batchSize + j;
                            long k1 = (j * 61L + b) % 8000;
                            rows.Add((new object?[] { k0, k1, "u" }, 1));
                        }
                        var msg = CreateMessage(rows, 3);
                        try
                        {
                            await input.Insert(msg.Data.Data.EventBatchData, msg.Data.Data.Weights, batchSize,
                                GlobalMemoryManager.Instance, preSorted: false, updateDeferSignal: false);
                        }
                        finally
                        {
                            msg.Data.Data.Return();
                        }
                    }

                    Assert.True(stage.IsEscalated, "Expected live ApplySecondaryAtIndex scattered batches to escalate secondary stage.");
                    Assert.Equal(0L, originalTree.CacheMisses);
                    Assert.False(input.Defer.Buffering);
                    int secondaryLeafPages = 0;
                    using (var secIter = originalTree.CreateIterator())
                    {
                        await secIter.SeekFirst();
                        await foreach (var _ in secIter)
                        {
                            secondaryLeafPages++;
                        }
                    }
                    Assert.InRange(secondaryLeafPages, 9, 63);
                    await stage.FlushAllAsync(CancellationToken.None);
                }
                finally
                {
                    typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, originalTree);
                }
            }
            finally
            {
                await CleanupOperatorRunAsync(op);
            }
        }

        [Fact]
        public async Task SecondaryScatterEscalation_ShallowTreeWithPositiveMissesBelowEightLeaves_EscalatesAtCumulativeThreshold()
        {
            var op = await Start(Star3(), new OperatorConfig { Buffering = true, MaxPeerCoalesceMs = 0 });
            try
            {
                var inputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                    .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(op)!;
                var secondaries = (MultiJoinSecondaryIndex[])typeof(MultiJoinInputState)
                    .GetField("_secondaries", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(inputs[0])!;
                var writer = secondaries[0].Writer;
                var originalTree = writer.Tree;
                var depthTree = new DepthReportingSecondaryTree(originalTree, routingDepth: 1);
                typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, depthTree);
                try
                {
                    var stage = op.GetSecondaryStageForTests(0, 0);
                    for (int i = 0; i < 1023; i++)
                    {
                        stage.RecordDirectApply(32, 4, 1, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated);
                    stage.RecordDirectApply(32, 4, 1, fromStagedPrimaryDrain: false);
                    Assert.True(stage.IsEscalated);
                }
                finally
                {
                    typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, originalTree);
                }
            }
            finally
            {
                await CleanupOperatorRunAsync(op);
            }
        }

        [Fact]
        public async Task SecondaryScatterEscalation_TinyFourLeafTree_SingleMissFollowedByZeroMissBatches_ResetsAccumulation()
        {
            var op = await Start(Star3(), new OperatorConfig { Buffering = true, MaxPeerCoalesceMs = 0 });
            try
            {
                var inputs = (MultiJoinInputState[])typeof(MultiJoinOperator)
                    .GetField("_inputs", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(op)!;
                var secondaries = (MultiJoinSecondaryIndex[])typeof(MultiJoinInputState)
                    .GetField("_secondaries", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(inputs[0])!;
                var writer = secondaries[0].Writer;
                var originalTree = writer.Tree;
                var depthTree = new DepthReportingSecondaryTree(originalTree, routingDepth: 1);
                typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, depthTree);
                try
                {
                    var stage = op.GetSecondaryStageForTests(0, 0);
                    for (int i = 0; i < 1024; i++)
                    {
                        stage.RecordDirectApply(32, 4, 1, fromStagedPrimaryDrain: false);
                        stage.RecordDirectApply(32, 4, 0, fromStagedPrimaryDrain: false);
                    }
                    Assert.False(stage.IsEscalated);
                }
                finally
                {
                    typeof(MultiJoinTreeWriter).GetProperty(nameof(MultiJoinTreeWriter.Tree))!.SetValue(writer, originalTree);
                }
            }
            finally
            {
                await CleanupOperatorRunAsync(op);
            }
        }

        [Fact]
        public async Task OuterMultiJoin_OnInputWatermark_WithForceStageSecondaries_FlushesTargetSecondaryOnly()
        {
            // Chain(Left, Left): a(k1,v) LEFT b(k1,k2,v) LEFT c(k2,v) where input 1 (b) has a secondary index on k2.
            var chainLeftLeft = Join(JoinType.Left, Join(JoinType.Left, Read("a", 2), Read("b", 3), (0, 2)), Read("c", 2), (3, 5));
            var op = await Start(chainLeftLeft, new OperatorConfig
            {
                Buffering = true,
                StageEvery = false,
                MinSwapBytes = 64 * 1024,
                MaxPeerCoalesceMs = 0,
                ForceStageSecondaries = true,
                SecondaryRootFlushBytes = 64 * 1024,
                SecondaryL1FlushBytes = 64 * 1024
            });
            try
            {
                await op.Targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "sa" }));
                await op.Targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "sb" }));
                await op.Targets[2].SendAsync(new InitWatermarksEvent(new HashSet<string> { "sc" }));
                Assert.IsType<InitWatermarksEvent>(await ReceiveOrFail(op));

                // Prevent wall-clock idle expiry from racing with explicit watermark assertions.
                op.CoordinatorForTests.NullableIdleFlushMsOverride = 60_000;

                var bSecStage = op.GetSecondaryStageForTests(1, 0);
                const int rowCount = 24;
                var bRows = Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, (long)i, $"b{i}" }, 1)).ToList();
                await op.Targets[1].SendAsync(CreateMessage(bRows, 3));
                await WaitUntilAsync(() => bSecStage.HasStagedData);

                // Stage primary rows on input 2 (c) so we also verify target-scoped watermark drain does not flush peer input 2.
                op.CoordinatorForTests.StageEveryBatchOverride = true;
                var cRows = Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, $"c{i}" }, 1)).ToList();
                await op.Targets[2].SendAsync(CreateMessage(cRows, 2));
                await WaitUntilAsync(() => op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(2));

                // Watermark on input 1 must flush input 1's staged secondary without forwarding watermark or flushing input 2.
                await op.Targets[1].SendAsync(new Watermark("sb", LongWatermarkValue.Create(10)));
                await WaitUntilAsync(() => !bSecStage.HasStagedData);
                Assert.True(op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(2),
                    "Input 1 watermark must not flush peer input 2's staged primary rows.");
                Assert.False(_outputBlock.TryReceive(out _), "Watermark must not be forwarded downstream early.");

                // Now flush input 2 via its watermark, send preserved input 0, and checkpoint with zero NULL retractions.
                await op.Targets[2].SendAsync(new Watermark("sc", LongWatermarkValue.Create(10)));
                await WaitUntilAsync(() => !op.HasDeferredRows);

                op.CoordinatorForTests.StageEveryBatchOverride = false;
                var aRows = Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, $"a{i}" }, 1)).ToList();
                await op.Targets[0].SendAsync(CreateMessage(aRows, 2));

                var cp = new Checkpoint(0, 1, 1);
                for (int i = 0; i < op.Targets.Length; i++)
                {
                    await op.Targets[i].SendAsync(cp);
                }

                var actual = new Dictionary<string, long>();
                long negativeWeights = 0;
                while (true)
                {
                    var ev = await ReceiveOrFail(op);
                    if (ev is StreamMessage<StreamEventBatch> msg)
                    {
                        for (int r = 0; r < msg.Data.Data.Count; r++)
                        {
                            if (msg.Data.Data.Weights[r] < 0) negativeWeights++;
                        }
                        Accumulate(msg.Data, actual);
                        msg.Data.Return();
                    }
                    else if (ev is Checkpoint)
                    {
                        break;
                    }
                    else
                    {
                        Assert.Fail($"Unexpected control event before checkpoint: {ev.GetType().Name}");
                    }
                }

                Assert.Equal(0L, negativeWeights);
                Assert.Equal(rowCount, actual.Count);
                for (int i = 0; i < rowCount; i++)
                {
                    string expectedKey = $"{i}|a{i}|{i}|{i}|b{i}|{i}|c{i}";
                    Assert.True(actual.TryGetValue(expectedKey, out long w) && w == 1,
                        $"Missing expected matched row after secondary-only watermark drain: {expectedKey}");
                }
            }
            finally
            {
                await CleanupOperatorRunAsync(op);
            }
        }

        private static async Task WaitUntilAsync(Func<bool> predicate, string? failureMessage = null, int timeoutMs = 10_000)
        {
            var deadline = System.Diagnostics.Stopwatch.GetTimestamp() + (long)(timeoutMs * (System.Diagnostics.Stopwatch.Frequency / 1000.0));
            while (!predicate())
            {
                if (System.Diagnostics.Stopwatch.GetTimestamp() >= deadline)
                {
                    Assert.Fail(failureMessage ?? $"Condition was not satisfied within {timeoutMs} ms.");
                }
                await Task.Delay(1);
            }
        }
    }
}
