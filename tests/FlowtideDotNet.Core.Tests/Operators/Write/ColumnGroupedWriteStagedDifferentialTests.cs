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
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators.Write
{
    public class ColumnGroupedWriteStagedDifferentialTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-write-staged-diff", Guid.NewGuid().ToString("N"));
        private readonly List<IStreamVertex> _operators = new();
        private readonly List<BackgroundSendGate> _bgGates = new();
        private readonly List<StateManagerSync<StreamState>> _stateManagers = new();
        private readonly List<ReservoirPersistentStorage> _storages = new();
        private readonly List<(string Tag, StreamMemoryManager Manager)> _memoryManagers = new();
        private readonly List<Meter> _meters = new();

        public Task InitializeAsync() => Task.CompletedTask;

        public async Task DisposeAsync()
        {
            foreach (var gate in _bgGates)
            {
                gate.EnableAutoCompleteAndReleaseAll();
            }
            _bgGates.Clear();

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

            foreach (var st in _storages)
            {
                st.Dispose();
            }
            _storages.Clear();

            List<string>? leaks = null;
            foreach (var (tag, mem) in _memoryManagers)
            {
                long allocated = mem.GetAllocatedMemory();
                if (allocated != 0)
                {
                    leaks ??= new List<string>();
                    leaks.Add($"{tag}={allocated}B");
                }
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

            if (leaks != null)
            {
                Assert.Fail("Native memory leak detected in differential test: " + string.Join(", ", leaks));
            }
        }

        private static WriteRelation MakeWriteRelation(int columnCount)
        {
            var names = Enumerable.Range(0, columnCount).Select(i => $"c{i}").ToList();
            return new WriteRelation()
            {
                Input = new ReadRelation()
                {
                    NamedTable = new NamedTable() { Names = new List<string>() { "src" } },
                    BaseSchema = new NamedStruct() { Names = names }
                },
                NamedObject = new NamedTable() { Names = new List<string>() { "out" } },
                TableSchema = new NamedStruct() { Names = names }
            };
        }

        private sealed class BackgroundSendGate
        {
            private readonly object _lock = new();
            private readonly Queue<TaskCompletionSource> _pending = new();
            private bool _autoComplete;
            public int PendingCount
            {
                get { lock (_lock) { return _pending.Count; } }
            }

            public Task CreateSendTask()
            {
                lock (_lock)
                {
                    if (_autoComplete)
                    {
                        return Task.CompletedTask;
                    }
                    var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _pending.Enqueue(tcs);
                    return tcs.Task;
                }
            }

            public void EnableAutoCompleteAndReleaseAll()
            {
                List<TaskCompletionSource>? toRelease = null;
                lock (_lock)
                {
                    _autoComplete = true;
                    if (_pending.Count > 0)
                    {
                        toRelease = new List<TaskCompletionSource>(_pending);
                        _pending.Clear();
                    }
                }
                if (toRelease != null)
                {
                    foreach (var tcs in toRelease)
                    {
                        tcs.TrySetResult();
                    }
                }
            }

            public void DisableAutoComplete()
            {
                lock (_lock)
                {
                    _autoComplete = false;
                }
            }

            public int ReleaseAll()
            {
                List<TaskCompletionSource> toRelease;
                lock (_lock)
                {
                    if (_pending.Count == 0)
                    {
                        return 0;
                    }
                    toRelease = new List<TaskCompletionSource>(_pending);
                    _pending.Clear();
                }
                foreach (var tcs in toRelease)
                {
                    tcs.TrySetResult();
                }
                return toRelease.Count;
            }
        }

        private async Task<(ColumnGroupedWriteStagedTreeTests.TestGroupedSink sink, StateManagerSync<StreamState> sm, IMemoryAllocator alloc, BackgroundSendGate? bgGate, string runDir)> CreateSinkAsync(
            string tag,
            ExecutionMode mode,
            int columnCount,
            IReadOnlyList<int> primaryKeys,
            string tierMode,
            bool usesBackgroundSend = false,
            long minSwapBytes = 1,
            string? existingRunDir = null)
        {
            string runDir = existingRunDir ?? Path.Combine(_directory, $"{tag}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = new LocalDiskProvider(Path.Combine(runDir, "state"))
            });
            var mem = new StreamMemoryManager(tag);
            var smMeter = new Meter($"write-diff-sm-{tag}-{Guid.NewGuid():N}");
            var opMeter = new Meter($"write-diff-op-{tag}-{Guid.NewGuid():N}");
            var sm = new StateManagerSync<StreamState>(new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(runDir, "tmp") },
                DefaultBPlusTreePageSizeBytes = 2048
            }, NullLoggerFactory.Instance, smMeter, "write_diff", GlobalMemoryManager.Instance);
            await sm.InitializeAsync();

            var bgGate = usesBackgroundSend ? new BackgroundSendGate() : null;
            ColumnGroupedWriteStagedTreeTests.TestGroupedSink sink = usesBackgroundSend
                ? new ColumnGroupedWriteStagedTreeTests.ObservableBackgroundSendSink(
                    mode,
                    MakeWriteRelation(columnCount),
                    primaryKeys,
                    bgGate!.CreateSendTask)
                : new ColumnGroupedWriteStagedTreeTests.TestGroupedSink(
                    mode,
                    MakeWriteRelation(columnCount),
                    primaryKeys);

            if (tierMode == "direct")
            {
                sink.StagedTreeBufferingOverride = false;
            }
            else if (tierMode == "tier2")
            {
                sink.DeferEveryBatchForTests = true;
            }
            else
            {
                sink.StageEveryBatchForTests = true;
                sink.StagedTreeMinSwapBytesOverride = minSwapBytes;
                sink.StagedTreeDrainPagesOverride = 1;
            }

            if (bgGate != null)
            {
                _bgGates.Add(bgGate);
            }
            _storages.Add(storage);
            _memoryManagers.Add((tag, mem));
            _meters.Add(smMeter);
            _meters.Add(opMeter);
            _stateManagers.Add(sm);
            _operators.Add(sink);

            sink.Setup("write_diff", tag);
            ((IStreamEgressVertex)sink).SetCheckpointDoneFunction((_, _) => { }, (_, _) => { });
            sink.CreateBlock();
            sink.Link();
            var client = sm.GetOrCreateClient(tag);
            var opMem = new OperatorMemoryManager("write_diff", tag, opMeter, mem);
            var vh = new VertexHandler(
                "write_diff",
                tag,
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                new StreamMetrics("write_diff").GetOrCreateVertexMeter(tag, () => ""),
                client,
                NullLoggerFactory.Instance,
                opMem,
                (_, _) => Task.CompletedTask);
            await sink.Initialize(tag, 0, 0, vh, null);
            return (sink, sm, opMem, bgGate, runDir);
        }

        private static StreamEventBatch BuildBatch(IReadOnlyList<(object?[] Values, int Weight)> rows, int columnCount, IMemoryAllocator alloc, bool forceAlwaysNullCol3)
        {
            var cols = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                cols[c] = (forceAlwaysNullCol3 && c == columnCount - 1)
                    ? AlwaysNullColumn.Instance
                    : Column.Create(alloc);
            }
            var weights = new PrimitiveList<int>(alloc);
            var iterations = new PrimitiveList<uint>(alloc);
            for (int i = 0; i < rows.Count; i++)
            {
                var (vals, w) = rows[i];
                for (int c = 0; c < columnCount; c++)
                {
                    if (forceAlwaysNullCol3 && c == columnCount - 1)
                    {
                        continue;
                    }
                    AddValue(cols[c], vals[c]);
                }
                weights.Add(w);
                iterations.Add(0);
            }
            var weighted = new EventBatchWeighted(weights, iterations, new EventBatchData(cols));
            weighted.Rent(1);
            return new StreamEventBatch(weighted);
        }

        private static void AddValue(IColumn col, object? val)
        {
            switch (val)
            {
                case null:
                    col.Add(NullValue.Instance);
                    break;
                case long l:
                    col.Add(new Int64Value(l));
                    break;
                case string s:
                    col.Add(new StringValue(s));
                    break;
                case double d:
                    col.Add(new DoubleValue(d));
                    break;
                default:
                    throw new NotSupportedException(val.GetType().Name);
            }
        }

        private static async Task SendAndReturn(ColumnGroupedWriteStagedTreeTests.TestGroupedSink sink, StreamEventBatch batch, long time)
        {
            if (sink is ColumnGroupedWriteStagedTreeTests.ObservableBackgroundSendSink obs)
            {
                var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                obs.OnReceiveCompleted = _ => done.TrySetResult();
                try
                {
                    await obs.SendAsync(new StreamMessage<StreamEventBatch>(batch, time));
                    await done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                }
                finally
                {
                    obs.OnReceiveCompleted = null;
                }
                return;
            }
            try
            {
                await sink.DirectReceiveAsync(batch, time);
            }
            finally
            {
                batch.Data.Return();
            }
        }

        private static async Task SendWatermarkAsync(ColumnGroupedWriteStagedTreeTests.TestGroupedSink sink, Watermark wm)
        {
            if (sink is ColumnGroupedWriteStagedTreeTests.ObservableBackgroundSendSink obs)
            {
                var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                obs.OnWatermarkCompleted = () => done.TrySetResult();
                try
                {
                    await obs.SendAsync(wm);
                    await done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                }
                finally
                {
                    obs.OnWatermarkCompleted = null;
                }
                return;
            }
            await sink.DirectWatermarkAsync(wm);
        }

        private static async Task ReleaseBackgroundSendAndAwaitTriggerAsync(
            ColumnGroupedWriteStagedTreeTests.TestGroupedSink sink,
            BackgroundSendGate bgGate)
        {
            var triggerDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            sink.OnTriggerCompleted = name =>
            {
                if (name == "__column_write_background_send_done")
                {
                    triggerDone.TrySetResult();
                }
            };
            try
            {
                Assert.True(bgGate.ReleaseAll() > 0);
                await triggerDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                sink.OnTriggerCompleted = null;
            }
        }

        private static void AssertDestinationsEqual(Dictionary<string, string> expected, Dictionary<string, string> actual, string context)
        {
            Assert.True(expected.Count == actual.Count, $"{context}: expected {expected.Count} rows, got {actual.Count}.");
            foreach (var kv in expected)
            {
                Assert.True(actual.TryGetValue(kv.Key, out var actualVal), $"{context}: missing key {kv.Key}.");
                Assert.True(string.Equals(kv.Value, actualVal, StringComparison.Ordinal), $"{context}: key {kv.Key} mismatch: expected '{kv.Value}', got '{actualVal}'.");
            }
        }

        private static void AssertUploadLogsEqual(IReadOnlyList<string> expected, IReadOnlyList<string> actual, string context)
        {
            Assert.True(expected.Count == actual.Count, $"{context}: expected {expected.Count} upload ops, got {actual.Count}.");
            for (int i = 0; i < expected.Count; i++)
            {
                Assert.True(string.Equals(expected[i], actual[i], StringComparison.Ordinal), $"{context}: upload op[{i}] mismatch: expected '{expected[i]}', got '{actual[i]}'.");
            }
        }

        private static async Task CheckpointWithBackgroundGateAsync(
            ColumnGroupedWriteStagedTreeTests.TestGroupedSink sink,
            StateManagerSync<StreamState> sm,
            BackgroundSendGate? bgGate,
            long checkpointId)
        {
            if (bgGate == null)
            {
                await sink.DirectCheckpointAsync(checkpointId);
                await sm.CheckpointAsync();
                return;
            }

            var obs = (ColumnGroupedWriteStagedTreeTests.ObservableBackgroundSendSink)sink;
            var cpDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            obs.OnCheckpointCompleted = _ => cpDone.TrySetResult();
            bgGate.EnableAutoCompleteAndReleaseAll();
            try
            {
                await obs.SendAsync(new Checkpoint(checkpointId, checkpointId + 1, checkpointId));
                await cpDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await sm.CheckpointAsync();
            }
            finally
            {
                bgGate.DisableAutoComplete();
                obs.OnCheckpointCompleted = null;
            }
        }

        [Theory]
        [InlineData(101, ExecutionMode.OnCheckpoint, new int[] { 0 }, false)]
        [InlineData(202, ExecutionMode.OnWatermark, new int[] { 0 }, false)]
        [InlineData(303, ExecutionMode.Hybrid, new int[] { 2, 0 }, false)]
        [InlineData(404, ExecutionMode.OnWatermark, new int[] { 2, 0 }, true)]
        public async Task RandomizedThreeWayDifferentialMatchesAcrossModesKeysAndOperations(
            int seed,
            ExecutionMode mode,
            int[] primaryKeys,
            bool usesBackgroundSend)
        {
            const int columnCount = 4;
            var (direct, smD, memD, bgD, _) = await CreateSinkAsync($"d_{seed}", mode, columnCount, primaryKeys, "direct", usesBackgroundSend);
            var (tier2, sm2, mem2, bg2, _) = await CreateSinkAsync($"t2_{seed}", mode, columnCount, primaryKeys, "tier2", usesBackgroundSend);
            var (tier3, sm3, mem3, bg3, _) = await CreateSinkAsync($"t3_{seed}", mode, columnCount, primaryKeys, "tier3", usesBackgroundSend);

            var rng = new Random(seed);
            // Track live multiset of exact rows so retractions can target live rows realistically
            var liveRows = new List<object?[]>();
            string[] stringPool = ["alpha", "a|b:c", "", "beta", "gamma|1", "delta:2"];

            long watermarkCounter = 0;
            long checkpointCounter = 0;
            int deferredWatermarks = 0;
            bool tier2Engaged = false;
            bool concurrentTier3SwapDuringBgSend = false;

            for (int step = 0; step < 30; step++)
            {
                int rowCount = rng.Next(10, 60);
                bool allNullLastCol = step % 7 == 0;
                var batchRows = new List<(object?[], int)>(rowCount);

                for (int r = 0; r < rowCount; r++)
                {
                    int action = rng.Next(100);
                    if (action < 8)
                    {
                        // Zero-weight row
                        long k0 = rng.Next(0, 40);
                        object?[] row = [k0, stringPool[rng.Next(stringPool.Length)], (long)rng.Next(0, 15), allNullLastCol ? null : (double)rng.Next(-5, 5)];
                        batchRows.Add((row, 0));
                    }
                    else if (action < 18 && !allNullLastCol)
                    {
                        // Same-batch exact cancellation pair
                        long k0 = rng.Next(0, 40);
                        object?[] row = [k0, stringPool[rng.Next(stringPool.Length)], (long)rng.Next(0, 15), (double)rng.Next(-5, 5)];
                        batchRows.Add((row, 1));
                        batchRows.Add((row, -1));
                    }
                    else if (action < 45 && liveRows.Count > 0 && !allNullLastCol)
                    {
                        // Retract an existing live row (and optionally replace with updated payload)
                        int idx = rng.Next(liveRows.Count);
                        var existing = liveRows[idx];
                        liveRows.RemoveAt(idx);
                        batchRows.Add((existing, -1));
                        if (rng.Next(2) == 0)
                        {
                            object?[] updated = [existing[0], stringPool[rng.Next(stringPool.Length)], existing[2], rng.Next(5) == 0 ? null : (double)rng.Next(-20, 20)];
                            liveRows.Add(updated);
                            batchRows.Add((updated, 1));
                        }
                    }
                    else
                    {
                        // Insert new row (including occasional NULL primary key components and NULL payloads)
                        object? c0 = rng.Next(15) == 0 ? null : (long)rng.Next(0, 40);
                        object? c1 = rng.Next(10) == 0 ? null : stringPool[rng.Next(stringPool.Length)];
                        object? c2 = rng.Next(15) == 0 ? null : (long)rng.Next(0, 15);
                        object? c3 = allNullLastCol || rng.Next(6) == 0 ? null : (double)rng.Next(-20, 20);
                        object?[] row = [c0, c1, c2, c3];
                        liveRows.Add(row);
                        batchRows.Add((row, 1));
                    }
                }

                long tier3SwapsBefore = tier3.StagedSwapsCount;
                await SendAndReturn(direct, BuildBatch(batchRows, columnCount, memD, allNullLastCol), step + 1);
                await SendAndReturn(tier2, BuildBatch(batchRows, columnCount, mem2, allNullLastCol), step + 1);
                await SendAndReturn(tier3, BuildBatch(batchRows, columnCount, mem3, allNullLastCol), step + 1);

                Assert.False(direct.IsBufferingForTests);
                Assert.False(direct.IsStagedActiveForTests);
                Assert.Equal(0, direct.StagedSwapsCount);
                if (tier2.IsBufferingForTests || tier2.HasDeferredRows)
                {
                    tier2Engaged = true;
                }
                if (usesBackgroundSend && bg3!.PendingCount > 0 && tier3.StagedSwapsCount > tier3SwapsBefore)
                {
                    concurrentTier3SwapDuringBgSend = true;
                }

                if (step % 4 == 3)
                {
                    watermarkCounter++;
                    var wm = new Watermark("src", LongWatermarkValue.Create(watermarkCounter));
                    bool expectDeferred = usesBackgroundSend && bgD!.PendingCount > 0;
                    int dUploadsBefore = direct.UploadCalls;
                    int t2UploadsBefore = tier2.UploadCalls;
                    int t3UploadsBefore = tier3.UploadCalls;

                    await SendWatermarkAsync(direct, wm);
                    await SendWatermarkAsync(tier2, wm);
                    await SendWatermarkAsync(tier3, wm);

                    if (expectDeferred)
                    {
                        deferredWatermarks++;
                        Assert.Equal(dUploadsBefore, direct.UploadCalls);
                        Assert.Equal(t2UploadsBefore, tier2.UploadCalls);
                        Assert.Equal(t3UploadsBefore, tier3.UploadCalls);

                        await ReleaseBackgroundSendAndAwaitTriggerAsync(direct, bgD!);
                        await ReleaseBackgroundSendAndAwaitTriggerAsync(tier2, bg2!);
                        await ReleaseBackgroundSendAndAwaitTriggerAsync(tier3, bg3!);
                        Assert.True(direct.UploadCalls > dUploadsBefore);
                        Assert.True(tier2.UploadCalls > t2UploadsBefore);
                        Assert.True(tier3.UploadCalls > t3UploadsBefore);
                    }

                    AssertDestinationsEqual(direct.Destination, tier2.Destination, $"seed={seed} step={step} wm={watermarkCounter} tier2");
                    AssertDestinationsEqual(direct.Destination, tier3.Destination, $"seed={seed} step={step} wm={watermarkCounter} tier3");
                }

                if (step % 10 == 9)
                {
                    checkpointCounter++;
                    await CheckpointWithBackgroundGateAsync(direct, smD, bgD, checkpointCounter);
                    await CheckpointWithBackgroundGateAsync(tier2, sm2, bg2, checkpointCounter);
                    await CheckpointWithBackgroundGateAsync(tier3, sm3, bg3, checkpointCounter);
                    AssertDestinationsEqual(direct.Destination, tier2.Destination, $"seed={seed} step={step} cp={checkpointCounter} tier2");
                    AssertDestinationsEqual(direct.Destination, tier3.Destination, $"seed={seed} step={step} cp={checkpointCounter} tier3");
                }
            }

            // Final checkpoint flush & comparison
            checkpointCounter++;
            await CheckpointWithBackgroundGateAsync(direct, smD, bgD, checkpointCounter);
            await CheckpointWithBackgroundGateAsync(tier2, sm2, bg2, checkpointCounter);
            await CheckpointWithBackgroundGateAsync(tier3, sm3, bg3, checkpointCounter);

            Assert.True(tier2Engaged);
            Assert.Equal(0, direct.StagedSwapsCount);
            Assert.True(tier3.PreSortedSkipCountForTests > 0);
            Assert.True(tier3.StagedSwapsCount > 0);
            Assert.False(tier3.HasDeferredRows);
            if (usesBackgroundSend)
            {
                Assert.True(deferredWatermarks > 0);
                Assert.True(concurrentTier3SwapDuringBgSend);
            }
            AssertDestinationsEqual(direct.Destination, tier2.Destination, $"seed={seed} final tier2");
            AssertDestinationsEqual(direct.Destination, tier3.Destination, $"seed={seed} final tier3");
            AssertUploadLogsEqual(direct.UploadLog, tier2.UploadLog, $"seed={seed} final uploadLog tier2");
            AssertUploadLogsEqual(direct.UploadLog, tier3.UploadLog, $"seed={seed} final uploadLog tier3");
        }

        [Fact]
        public async Task ThreeWayDifferentialRecoveryWithPrePopulatedDestinationAndLargeMinSwapBytes()
        {
            const int columnCount = 4;
            int[] primaryKeys = [0, 2];
            const long largeMinSwapBytes = 64L * 1024L * 1024L;

            var (direct, smD, memD, _, dirD) = await CreateSinkAsync("rec_d", ExecutionMode.OnWatermark, columnCount, primaryKeys, "direct");
            var (tier2, sm2, mem2, _, dir2) = await CreateSinkAsync("rec_t2", ExecutionMode.OnWatermark, columnCount, primaryKeys, "tier2");
            var (tier3, sm3, mem3, _, dir3) = await CreateSinkAsync("rec_t3", ExecutionMode.OnWatermark, columnCount, primaryKeys, "tier3", minSwapBytes: largeMinSwapBytes);

            var rng = new Random(707);
            string[] stringPool = ["alpha", "beta", "gamma", "delta"];
            var prePopulated = new List<object?[]>();
            var initialBatch = new List<(object?[], int)>();
            for (int i = 0; i < 40; i++)
            {
                object?[] row = [(long)i, stringPool[i % stringPool.Length], (long)(i % 5), (double)i];
                prePopulated.Add(row);
                initialBatch.Add((row, 1));
            }

            // Phase 1: commit initial pre-populated rows into state and destination
            await SendAndReturn(direct, BuildBatch(initialBatch, columnCount, memD, false), 1);
            await SendAndReturn(tier2, BuildBatch(initialBatch, columnCount, mem2, false), 1);
            await SendAndReturn(tier3, BuildBatch(initialBatch, columnCount, mem3, false), 1);

            var wm1 = new Watermark("src", LongWatermarkValue.Create(1));
            await direct.DirectWatermarkAsync(wm1);
            await tier2.DirectWatermarkAsync(wm1);
            await tier3.DirectWatermarkAsync(wm1);

            await direct.DirectCheckpointAsync(1);
            await smD.CheckpointAsync();
            await tier2.DirectCheckpointAsync(1);
            await sm2.CheckpointAsync();
            await tier3.DirectCheckpointAsync(1);
            await sm3.CheckpointAsync();

            AssertDestinationsEqual(direct.Destination, tier2.Destination, "pre-crash cp1 tier2");
            AssertDestinationsEqual(direct.Destination, tier3.Destination, "pre-crash cp1 tier3");
            AssertUploadLogsEqual(direct.UploadLog, tier2.UploadLog, "pre-crash cp1 uploadLog tier2");
            AssertUploadLogsEqual(direct.UploadLog, tier3.UploadLog, "pre-crash cp1 uploadLog tier3");

            // Phase 2: send uncommitted updates + deletions that reach Destination via watermark, then crash before checkpoint 2
            var preCrashUncommitted = new List<(object?[], int)>();
            // Retract first 10 pre-populated keys, update next 10, insert 10 new keys
            for (int i = 0; i < 10; i++)
            {
                preCrashUncommitted.Add((prePopulated[i], -1));
            }
            for (int i = 10; i < 20; i++)
            {
                preCrashUncommitted.Add((prePopulated[i], -1));
                preCrashUncommitted.Add(([prePopulated[i][0], "pre_crash_upd", prePopulated[i][2], 99.0], 1));
            }
            for (int i = 40; i < 50; i++)
            {
                preCrashUncommitted.Add(([(long)i, "ghost_before_crash", (long)(i % 5), (double)i], 1));
            }

            await SendAndReturn(direct, BuildBatch(preCrashUncommitted, columnCount, memD, false), 2);
            await SendAndReturn(tier2, BuildBatch(preCrashUncommitted, columnCount, mem2, false), 2);
            await SendAndReturn(tier3, BuildBatch(preCrashUncommitted, columnCount, mem3, false), 2);

            var wm2 = new Watermark("src", LongWatermarkValue.Create(2));
            await direct.DirectWatermarkAsync(wm2);
            await tier2.DirectWatermarkAsync(wm2);
            await tier3.DirectWatermarkAsync(wm2);

            // Snapshot Destination (persisted in external sink before crash) and UploadLog before crash
            var destD = new Dictionary<string, string>(direct.Destination, StringComparer.Ordinal);
            var dest2 = new Dictionary<string, string>(tier2.Destination, StringComparer.Ordinal);
            var dest3 = new Dictionary<string, string>(tier3.Destination, StringComparer.Ordinal);
            AssertDestinationsEqual(destD, dest2, "pre-crash wm2 tier2");
            AssertDestinationsEqual(destD, dest3, "pre-crash wm2 tier3");

            // Simulate crash by disposing without checkpointing cp2
            await direct.DisposeAsync();
            await tier2.DisposeAsync();
            await tier3.DisposeAsync();
            smD.Dispose();
            sm2.Dispose();
            sm3.Dispose();
            _operators.Clear();
            _stateManagers.Clear();
            foreach (var st in _storages) st.Dispose();
            _storages.Clear();

            // Phase 3: restore from committed checkpoint 1 with pre-populated external Destination and large MinSwapBytes
            var (directR, smDR, memDR, _, _) = await CreateSinkAsync("rec_d", ExecutionMode.OnWatermark, columnCount, primaryKeys, "direct", existingRunDir: dirD);
            var (tier2R, sm2R, mem2R, _, _) = await CreateSinkAsync("rec_t2", ExecutionMode.OnWatermark, columnCount, primaryKeys, "tier2", existingRunDir: dir2);
            var (tier3R, sm3R, mem3R, _, _) = await CreateSinkAsync("rec_t3", ExecutionMode.OnWatermark, columnCount, primaryKeys, "tier3", minSwapBytes: largeMinSwapBytes, existingRunDir: dir3);

            foreach (var kv in destD) directR.Destination[kv.Key] = kv.Value;
            foreach (var kv in dest2) tier2R.Destination[kv.Key] = kv.Value;
            foreach (var kv in dest3) tier3R.Destination[kv.Key] = kv.Value;

            // Replay batches including keys sent before crash that cancel to zero-net within a single large Tier-3 active tree
            var replayBatch1 = new List<(object?[], int)>();
            var replayBatch2 = new List<(object?[], int)>();
            for (int i = 40; i < 50; i++)
            {
                object?[] row = [(long)i, "ghost_before_crash", (long)(i % 5), (double)i];
                replayBatch1.Add((row, 1));
                replayBatch2.Add((row, -1)); // Cross-batch cancellation inside single 64 MB active StagedTree
            }
            for (int i = 0; i < 10; i++)
            {
                replayBatch1.Add((prePopulated[i], -1));
            }
            for (int i = 10; i < 20; i++)
            {
                replayBatch1.Add((prePopulated[i], -1));
                replayBatch2.Add(([prePopulated[i][0], "post_recovery_upd", prePopulated[i][2], 123.0], 1));
            }
            for (int i = 0; i < 20; i++)
            {
                long k0 = rng.Next(50, 70);
                object?[] row = [k0, stringPool[rng.Next(stringPool.Length)], (long)rng.Next(0, 5), (double)rng.Next(-10, 10)];
                replayBatch1.Add((row, 1));
                if (i % 3 == 0)
                {
                    replayBatch1.Add((row, -1)); // Same-batch cancellation
                }
            }

            await SendAndReturn(directR, BuildBatch(replayBatch1, columnCount, memDR, false), 3);
            await SendAndReturn(tier2R, BuildBatch(replayBatch1, columnCount, mem2R, false), 3);
            await SendAndReturn(tier3R, BuildBatch(replayBatch1, columnCount, mem3R, false), 3);

            await SendAndReturn(directR, BuildBatch(replayBatch2, columnCount, memDR, false), 4);
            await SendAndReturn(tier2R, BuildBatch(replayBatch2, columnCount, mem2R, false), 4);
            await SendAndReturn(tier3R, BuildBatch(replayBatch2, columnCount, mem3R, false), 4);

            // With 64 MB MinSwapBytes, Tier-3 must have buffered both replay batches in one active tree without mid-stream swaps
            Assert.Equal(0, tier3R.StagedSwapsCount);

            var wm3 = new Watermark("src", LongWatermarkValue.Create(3));
            await directR.DirectWatermarkAsync(wm3);
            await tier2R.DirectWatermarkAsync(wm3);
            await tier3R.DirectWatermarkAsync(wm3);

            await directR.DirectCheckpointAsync(2);
            await smDR.CheckpointAsync();
            await tier2R.DirectCheckpointAsync(2);
            await sm2R.CheckpointAsync();
            await tier3R.DirectCheckpointAsync(2);
            await sm3R.CheckpointAsync();

            Assert.True(tier3R.PreSortedSkipCountForTests > 0);
            AssertDestinationsEqual(directR.Destination, tier2R.Destination, "post-recovery tier2");
            AssertDestinationsEqual(directR.Destination, tier3R.Destination, "post-recovery tier3");
            AssertUploadLogsEqual(directR.UploadLog, tier2R.UploadLog, "post-recovery uploadLog tier2");
            AssertUploadLogsEqual(directR.UploadLog, tier3R.UploadLog, "post-recovery uploadLog tier3");
        }
    }
}
