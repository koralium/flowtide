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
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Queue;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Channels;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class StagedTreeCoordinatorTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), $"ft_stg_coord_{Guid.NewGuid():N}");
        private StateManagerSync<object>? _stateManager;
        private FileCachePersistentStorage? _persistentStorage;
        private Meter? _meter;
        private StreamMetrics? _streamMetrics;

        public async Task InitializeAsync()
        {
            Directory.CreateDirectory(_directory);
            _persistentStorage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "p") });
            _meter = new Meter($"stg_coord_{Guid.NewGuid():N}");
            _streamMetrics = new StreamMetrics($"stg_coord_{Guid.NewGuid():N}");
            _stateManager = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = _persistentStorage,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "t") },
                    DefaultBPlusTreePageSizeBytes = 1024
                },
                NullLoggerFactory.Instance,
                _meter,
                "stg_coord",
                GlobalMemoryManager.Instance);
            await _stateManager.InitializeAsync();
        }

        public async Task DisposeAsync()
        {
            _stateManager?.Dispose();
            _persistentStorage?.Dispose();
            _meter?.Dispose();
            if (Directory.Exists(_directory))
            {
                try { Directory.Delete(_directory, true); } catch { }
            }
            await Task.CompletedTask;
        }

        private async Task<StagedTreeCoordinator> CreateSingleInputCoordinator(
            StagedProcessDirectDelegate processDirect,
            StagedProcessChunkDelegate processChunk,
            Action? abandonLookups = null,
            StagedTreeDefaults? defaults = null)
        {
            var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "single_stg") },
                defaults ?? new StagedTreeDefaults(),
                TaskScheduler.Default,
                processDirect,
                processChunk,
                abandonLookups);

            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"op_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"v_{Guid.NewGuid():N}", () => ""));
            return coordinator;
        }

        private static StreamEventBatch CreateBatch(IReadOnlyList<(long key, string val, int weight)> rows, uint iteration = 0, IMemoryAllocator? allocator = null)
        {
            allocator ??= GlobalMemoryManager.Instance;
            var kCol = Column.Create(allocator);
            var vCol = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                kCol.Add(new Int64Value(rows[i].key));
                vCol.Add(new StringValue(rows[i].val));
                weights.Add(rows[i].weight);
                iterations.Add(iteration);
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { kCol, vCol })));
            batch.Rent(1);
            return batch;
        }

        private static void Accumulate(StreamEventBatch batch, Dictionary<(long key, string val, uint iter), long> target)
        {
            var container = new DataValueContainer();
            var cols = batch.Data.EventBatchData.Columns;
            for (int i = 0; i < batch.Data.Count; i++)
            {
                cols[0].GetValueAt(i, container, default);
                long k = container.AsLong;
                cols[1].GetValueAt(i, container, default);
                string v = container.AsString.ToString();
                uint iter = batch.Data.Iterations[i];
                var id = (k, v, iter);
                long next = (target.TryGetValue(id, out long cur) ? cur : 0) + batch.Data.Weights[i];
                if (next == 0) target.Remove(id); else target[id] = next;
            }
        }

        private static async Task Drain(IAsyncEnumerable<StreamEventBatch> stream, Dictionary<(long key, string val, uint iter), long> target)
        {
            await Task.Run(async () =>
            {
                await foreach (var part in stream)
                {
                    part.Rent(1);
                    try
                    {
                        Accumulate(part, target);
                    }
                    finally
                    {
                        part.Return();
                    }
                }
            }).WaitAsync(TimeSpan.FromSeconds(30));
        }

        private static async IAsyncEnumerable<StreamEventBatch> PassThroughDirect(int targetId, StreamEventBatch msg, long time)
        {
            yield return msg;
            await Task.CompletedTask;
        }

        [Fact]
        public async Task SingleInputCoordinatorStagesSortsDrainsAndPreservesExactMultiset()
        {
            bool allChunksSorted = true;
            int chunkCount = 0;

            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    Interlocked.Increment(ref chunkCount);
                    var container = new DataValueContainer();
                    long prev = long.MinValue;
                    for (int i = 0; i < chunk.Count; i++)
                    {
                        chunk.EventBatchData.Columns[0].GetValueAt(i, container, default);
                        long k = container.AsLong;
                        if (k < prev)
                        {
                            allChunksSorted = false;
                        }
                        prev = k;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                });

            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 512;
            coordinator.StagedTreeDrainPagesOverride = 1;

            var rng = new Random(123);
            var pad = new string('x', 40);
            var expected = new Dictionary<(long key, string val, uint iter), long>();
            var actual = new Dictionary<(long key, string val, uint iter), long>();

            for (int r = 0; r < 6; r++)
            {
                var rows = new List<(long key, string val, int weight)>(40);
                for (int i = 0; i < 35; i++)
                {
                    long k = rng.Next(0, 1000);
                    string v = $"v_{r}_{i}_{pad}";
                    rows.Add((k, v, 1));
                    var id = (k, v, 0u);
                    expected[id] = expected.GetValueOrDefault(id) + 1;
                }
                // Include a canceling pair inside the same batch
                rows.Add((500L, $"cancel_{r}_{pad}", 1));
                rows.Add((500L, $"cancel_{r}_{pad}", -1));

                var batch = CreateBatch(rows);
                try
                {
                    Assert.True(coordinator.TryRoute(0, batch, r, out var routed));
                    await Drain(routed!, actual);
                }
                finally
                {
                    batch.Return();
                }
            }

            await Drain(coordinator.FlushAll(), actual);

            Assert.True(allChunksSorted, "Every drained chunk from a staged tree must be sorted by key order");
            Assert.True(chunkCount >= 2);
            Assert.True(coordinator.StagedSwapsCount >= 2);
            Assert.False(coordinator.HasDeferredRows);
            coordinator.EnsureFlushedForCheckpoint();
            Assert.Equal(expected, actual);
        }

        [Fact]
        public async Task WatermarkFlush_StagedRowsLeftAfterFinalDrain_ThrowsInsteadOfEmittingWatermark()
        {
            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;

            var actual = new Dictionary<(long key, string val, uint iter), long>();
            var batch = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            try
            {
                Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                await Drain(routed!, actual);
            }
            finally
            {
                batch.Return();
            }

            // Drift the row count so one row looks stranded.
            var stages = (Array)typeof(StagedTreeCoordinator).GetField("_bEpsilon", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(coordinator)!;
            var stage = stages.GetValue(0)!;
            var rowsField = stage.GetType().GetField("_totalStagedRows", BindingFlags.NonPublic | BindingFlags.Instance)!;
            rowsField.SetValue(stage, (long)rowsField.GetValue(stage)! + 1);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(coordinator.OnWatermark(), actual));
            Assert.Contains("remained after the final watermark drain", ex.Message);
            Assert.True(coordinator.IsAbortedForTests);
            Assert.Throws<InvalidOperationException>(() => coordinator.EnsureFlushedForCheckpoint());
        }

        [Fact]
        public async Task SingleInputCoordinatorEarlyStopCleansUpAndBlocksCheckpointUntilRestore()
        {
            var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int abandonCount = 0;

            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    // Emit 80 single-row slices to saturate the 64-slot bounded channel
                    for (int i = 0; i < 80; i++)
                    {
                        var single = CreateBatch(new[] { ((long)i, $"out_{i}", 1) });
                        try
                        {
                            await writer.WriteAsync(single);
                        }
                        finally
                        {
                            single.Return();
                        }
                    }
                },
                abandonLookups: () => Interlocked.Increment(ref abandonCount));

            int abandonBaseline = Volatile.Read(ref abandonCount);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256;
            coordinator.StagedTreeDrainPagesOverride = 1;
            coordinator.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();

            var rows = Enumerable.Range(0, 20).Select(i => ((long)i, $"in_{i}_" + new string('a', 32), 1)).ToList();
            var batch = CreateBatch(rows);
            try
            {
                Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                await Drain(routed!, new Dictionary<(long, string, uint), long>());
            }
            finally
            {
                batch.Return();
            }

            await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(coordinator.IsStagedDraining(0));

            // Stop early on first yielded batch during FlushAll
            await Task.Run(async () =>
            {
                await foreach (var part in coordinator.FlushAll())
                {
                    part.Rent(1);
                    part.Return();
                    break;
                }
            }).WaitAsync(TimeSpan.FromSeconds(30));

            Assert.False(coordinator.IsStagedDraining(0));
            Assert.False(coordinator.HasDeferredRows);
            Assert.True(coordinator.L1LockAvailableForTests);
            Assert.True(Volatile.Read(ref abandonCount) > abandonBaseline, "Expected drainer abort to invoke abandonLookups");
            Assert.Throws<InvalidOperationException>(() => coordinator.EnsureFlushedForCheckpoint());
            Assert.Throws<InvalidOperationException>(() => coordinator.OnWatermark());

            // Restore clears the aborted latch so checkpointing and watermarks are permitted again
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"op_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"v_{Guid.NewGuid():N}", () => ""));
            coordinator.EnsureFlushedForCheckpoint();
            await Drain(coordinator.OnWatermark(), new Dictionary<(long, string, uint), long>());
        }

        [Fact]
        public async Task SingleInputCoordinatorHandlesNonZeroIterationWatermarkAndCheckpointGuard()
        {
            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));

            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1024 * 1024;

            var actual = new Dictionary<(long key, string val, uint iter), long>();
            var stagedBatch = CreateBatch(new[] { (1L, "staged", 1) }, iteration: 0);
            try
            {
                Assert.True(coordinator.TryRoute(0, stagedBatch, 1, out var routed));
                await Drain(routed!, actual);
            }
            finally
            {
                stagedBatch.Return();
            }

            Assert.True(coordinator.HasDeferredRows);
            Assert.Throws<InvalidOperationException>(() => coordinator.EnsureFlushedForCheckpoint());

            // Non-zero iteration batch flushes staged tree and preserves its iteration
            var loopBatch = CreateBatch(new[] { (2L, "loop", 1) }, iteration: 7);
            try
            {
                Assert.True(coordinator.TryRoute(0, loopBatch, 2, out var routed));
                await Drain(routed!, actual);
            }
            finally
            {
                loopBatch.Return();
            }

            Assert.False(coordinator.HasDeferredRows);
            Assert.Equal(1L, actual[(1L, "staged", 0u)]);
            Assert.Equal(1L, actual[(2L, "loop", 7u)]);

            // Activate BOTH Tier-2 buffering and Tier-3 escalation before calling OnWatermark so assertions are non-vacuous
            coordinator.StageEveryBatchOverride = false;
            coordinator.RecordPrimaryBatch(0, rowCount: 100, leafHits: 50, primaryCacheMissesDelta: 0, wasBuffering: false, hitByteCeiling: false);
            Assert.True(coordinator.IsBuffering(0));
            coordinator.RecordPrimaryBatch(0, rowCount: 20_000, leafHits: 4_000, primaryCacheMissesDelta: 2_500, wasBuffering: true, hitByteCeiling: false);
            Assert.True(coordinator.ShouldEscalate(0));

            // Flush a buffered batch so Tier-3 activates naturally
            var trigBatch = CreateBatch(new[] { (3L, "trig", 1) }, iteration: 0);
            try
            {
                Assert.True(coordinator.TryRoute(0, trigBatch, 3, out var routed));
                await Drain(routed!, actual);
                await Drain(coordinator.FlushAll(), actual);
            }
            finally
            {
                trigBatch.Return();
            }
            Assert.True(coordinator.IsBuffering(0));
            Assert.True(coordinator.IsStagedActive(0));

            await Drain(coordinator.OnWatermark(), actual);
            Assert.False(coordinator.ShouldEscalate(0));
            Assert.False(coordinator.IsStagedActive(0));
            Assert.False(coordinator.IsBuffering(0));
            coordinator.EnsureFlushedForCheckpoint();
        }

        [Fact]
        public async Task FlushAllCancelsWaitingFirstInputWhenSiblingDrainerFails()
        {
            var siblingEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var failSibling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "first_fault"),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "sibling_fault")
                },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (input, _, writer) =>
                {
                    if (input == 1)
                    {
                        siblingEntered.TrySetResult();
                        await failSibling.Task;
                        throw new InvalidOperationException("Sibling review fault");
                    }
                    firstEntered.TrySetResult();
                    await releaseFirst.Task.WaitAsync(writer.CancellationToken);
                });
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"op_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"v_{Guid.NewGuid():N}", () => ""));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1;

            Task? flush = null;
            try
            {
                var b1 = CreateBatch(new[] { (1L, "s1", 1) });
                try
                {
                    Assert.True(coordinator.TryRoute(1, b1, 0, out var r1));
                    await Drain(r1!, new Dictionary<(long, string, uint), long>());
                }
                finally { b1.Return(); }
                await siblingEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var b0 = CreateBatch(new[] { (0L, "s0", 1) });
                try
                {
                    Assert.True(coordinator.TryRoute(0, b0, 0, out var r0));
                    await Drain(r0!, new Dictionary<(long, string, uint), long>());
                }
                finally { b0.Return(); }

                failSibling.TrySetResult();
                await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await Assert.ThrowsAsync<InvalidOperationException>(
                    () => coordinator.GetStaged(1).DrainTask!.WaitAsync(TimeSpan.FromSeconds(10)));

                flush = Drain(coordinator.FlushAll(), new Dictionary<(long, string, uint), long>());
                var error = await Assert.ThrowsAsync<InvalidOperationException>(() => flush.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Contains("Sibling review fault", error.ToString());
            }
            finally
            {
                failSibling.TrySetResult();
                releaseFirst.TrySetResult();
                if (flush != null)
                {
                    try { await flush.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                }
            }
        }

        [Fact]
        public async Task ClearDrainingThrowingOnEarlyStopStillCompletesChannelWithoutDeadlock()
        {
            var chunkEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var clearFaultArmed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var throwingClient = new FaultingClearStateManagerClient(_stateManager!.GetOrCreateClient($"op_{Guid.NewGuid():N}"));

            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "clear_fault_stg") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                    chunkEntered.TrySetResult();
                    await clearFaultArmed.Task.WaitAsync(writer.CancellationToken);
                });
            await coordinator.InitializeOrRestore(
                throwingClient,
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"v_{Guid.NewGuid():N}", () => ""));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1;

            var b = CreateBatch(new[] { (1L, "x_" + new string('a', 32), 1) });
            try
            {
                Assert.True(coordinator.TryRoute(0, b, 0, out var routed));
                await Drain(routed!, new Dictionary<(long, string, uint), long>());
            }
            finally { b.Return(); }

            await chunkEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            throwingClient.ThrowOnNextClear = true;

            // Break early out of FlushAll: ClearDraining throws IOException inside OCE catch; channel MUST still complete (no hang)
            var earlyStop = Task.Run(async () =>
            {
                await foreach (var part in coordinator.FlushAll())
                {
                    part.Rent(1);
                    part.Return();
                    break;
                }
            });
            await Assert.ThrowsAsync<IOException>(() => earlyStop.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.False(coordinator.IsStagedDraining(0));
        }

        [Fact]
        public async Task TogglingStagedEnabledMidBufferDoesNotCorruptDeferredRowsOrCheckpointGuard()
        {
            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));

            coordinator.StagedTreeBufferingOverride = true;
            coordinator.DeferEveryBatchOverride = true;

            var b = CreateBatch(new[] { (1L, "buf", 1) });
            try
            {
                Assert.True(coordinator.TryRoute(0, b, 0, out var routed));
                await Drain(routed!, new Dictionary<(long, string, uint), long>());
            }
            finally { b.Return(); }

            Assert.Equal(1L, coordinator.DeferredRowsForTests);

            // Flip disabled mid-buffer, then flush and verify counter reconciles to 0 and checkpoint passes
            coordinator.StagedTreeBufferingOverride = false;
            var actual = new Dictionary<(long, string, uint), long>();
            await Drain(coordinator.FlushAll(), actual);

            Assert.Equal(0L, coordinator.DeferredRowsForTests);
            Assert.False(coordinator.HasDeferredRows);
            coordinator.EnsureFlushedForCheckpoint();
            Assert.Single(actual);
        }

        [Fact]
        public async Task MultiInputShouldBypassRoundAndForegroundFaultSurfacingAndReinitWorkCorrectly()
        {
            var drainerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseDrainer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            bool throwUnexpectedOce = false;

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "mi_0"),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "mi_1")
                },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (input, _, writer) =>
                {
                    drainerEntered.TrySetResult();
                    await releaseDrainer.Task.WaitAsync(writer.CancellationToken);
                    if (throwUnexpectedOce)
                    {
                        throw new OperationCanceledException("Unexpected storage cancel");
                    }
                    throw new InvalidOperationException($"Drainer {input} faulted");
                });
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"op_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"v_{Guid.NewGuid():N}", () => ""));

            // 1. ShouldBypassRound checks dormant vs active states
            var dummy = CreateBatch(new[] { (1L, "r", 1) });
            try
            {
                var roundMsgs = new[] { new RoundMessage<StreamEventBatch>(0, dummy) };
                Assert.False(coordinator.ShouldBypassRound(roundMsgs));

                coordinator.StagedTreeBufferingOverride = true;
                coordinator.StageEveryBatchOverride = true;
                Assert.True(coordinator.ShouldBypassRound(roundMsgs));

                // 2. Fault on input 1 surfaces immediately from foreground StageBatch, BufferBatch, and ProcessWithL1Lock on input 0
                coordinator.StagedTreeMinSwapBytesOverride = 1;
                Assert.True(coordinator.TryRoute(1, dummy, 0, out var r1));
                await Drain(r1!, new Dictionary<(long, string, uint), long>());
                await drainerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(coordinator.ShouldBypassRound(roundMsgs));

                releaseDrainer.TrySetResult();
                await Assert.ThrowsAsync<InvalidOperationException>(
                    () => coordinator.GetStaged(1).DrainTask!.WaitAsync(TimeSpan.FromSeconds(10)));

                // Surface via StageBatch on input 0 BEFORE checkpoint
                Assert.True(coordinator.TryRoute(0, dummy, 0, out var stage0));
                await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(stage0!, new Dictionary<(long, string, uint), long>()));

                // Surface via BufferBatch on input 0 BEFORE checkpoint
                coordinator.StageEveryBatchOverride = false;
                coordinator.DeferEveryBatchOverride = true;
                Assert.True(coordinator.TryRoute(0, dummy, 0, out var buf0));
                await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(buf0!, new Dictionary<(long, string, uint), long>()));

                // Surface via ProcessWithL1Lock on input 0 BEFORE checkpoint
                coordinator.DeferEveryBatchOverride = false;
                Assert.True(coordinator.TryRoute(0, dummy, 0, out var direct0));
                await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(direct0!, new Dictionary<(long, string, uint), long>()));

                // 3. InitializeOrRestore WITHOUT prior DisposeAsync abandons parked/faulted drainers cleanly
                drainerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                releaseDrainer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                throwUnexpectedOce = true;
                await coordinator.InitializeOrRestore(
                    _stateManager!.GetOrCreateClient($"op_{Guid.NewGuid():N}"),
                    GlobalMemoryManager.Instance,
                    _streamMetrics!.GetOrCreateVertexMeter($"v_{Guid.NewGuid():N}", () => ""));
                Assert.False(coordinator.HasDeferredRows);

                // 4. Unexpected OperationCanceledException -> TaskStatus.Canceled is surfaced promptly too
                coordinator.StageEveryBatchOverride = true;
                Assert.True(coordinator.TryRoute(1, dummy, 0, out var r1b));
                await Drain(r1b!, new Dictionary<(long, string, uint), long>());
                await drainerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                releaseDrainer.TrySetResult();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => coordinator.GetStaged(1).DrainTask!.WaitAsync(TimeSpan.FromSeconds(10)));

                Assert.True(coordinator.TryRoute(0, dummy, 0, out var stage0b));
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Drain(stage0b!, new Dictionary<(long, string, uint), long>()));
            }
            finally
            {
                releaseDrainer.TrySetResult();
                dummy.Return();
            }
        }

        [Fact]
        public async Task ColumnWithOffsetViewDoesNotInflateStagedActiveBytes()
        {
            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));

            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024;

            // Build a 4,096-row base column and take a 100-row ColumnWithOffset view over it
            var baseK = Column.Create(GlobalMemoryManager.Instance);
            var baseV = Column.Create(GlobalMemoryManager.Instance);
            var pad = new string('z', 200);
            for (int i = 0; i < 4096; i++)
            {
                baseK.Add(new Int64Value(i));
                baseV.Add(new StringValue($"v_{i}_{pad}"));
            }
            var offsets = new PrimitiveList<int>(GlobalMemoryManager.Instance, 100);
            var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance, 100);
            var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance, 100);
            for (int i = 0; i < 100; i++)
            {
                offsets.Add(i);
                weights.Add(1);
                iterations.Add(0);
            }
            var viewK = new ColumnWithOffset(baseK, offsets);
            var viewV = new ColumnWithOffset(baseV, offsets);
            int expectedSliceBytes = viewK.GetByteSize(0, 99) + viewV.GetByteSize(0, 99) + 100 * sizeof(int);
            int inflatedFullBytes = baseK.GetByteSize() + baseV.GetByteSize();

            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { viewK, viewV })));
            batch.Rent(1);
            try
            {
                Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                await Drain(routed!, new Dictionary<(long, string, uint), long>());
                long activeBytes = coordinator.GetStaged(0).ActiveBytes;
                Assert.True(activeBytes > 0, "Expected ActiveBytes to track staged BEpsilon live raw bytes (not 0)");
                Assert.True(activeBytes <= expectedSliceBytes * 2L,
                    $"Expected ActiveBytes ({activeBytes}) within 2x of 100-row slice ({expectedSliceBytes}), not inflated full inner ({inflatedFullBytes})");
            }
            finally
            {
                batch.Return();
            }
        }

        private sealed class PinTrackingAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner = GlobalMemoryManager.Instance;
            private long _bytes;
            public long AllocatedBytes => Volatile.Read(ref _bytes);

            public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
            public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);

            public FlowtideMemory AllocateMemory(int size)
            {
                var mem = _inner.AllocateMemory(size);
                Interlocked.Add(ref _bytes, mem.Length);
                return mem;
            }

            public void Free(ref FlowtideMemory memory)
            {
                int len = memory.Length;
                _inner.Free(ref memory);
                Interlocked.Add(ref _bytes, -len);
            }

            public void Realloc(ref FlowtideMemory memory, int size)
            {
                int oldLen = memory.Length;
                _inner.Realloc(ref memory, size);
                Interlocked.Add(ref _bytes, memory.Length - oldLen);
            }
        }

        [Fact]
        public async Task ZeroCopyStagedViewsDoNotPinUpstreamBatchesBeyondRootFlushBudget()
        {
            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));

            const long rootFlushBytes = 1L * 1024 * 1024;
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = rootFlushBytes;

            // Each batch is a 1-row ColumnWithOffset view over its own ~0.9 MB upstream batch, as a selective filter emits
            var upstream = new PinTrackingAllocator();
            var pad = new string('z', 200);
            for (int b = 0; b < 24; b++)
            {
                var baseK = Column.Create(upstream);
                var baseV = Column.Create(upstream);
                for (int i = 0; i < 4096; i++)
                {
                    baseK.Add(new Int64Value(b * 4096L + i));
                    baseV.Add(new StringValue($"v_{i}_{pad}"));
                }
                var offsets = new PrimitiveList<int>(GlobalMemoryManager.Instance, 1);
                var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance, 1);
                var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance, 1);
                offsets.Add(0);
                weights.Add(1);
                iterations.Add(0);
                var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations,
                    new EventBatchData(new IColumn[] { new ColumnWithOffset(baseK, offsets), new ColumnWithOffset(baseV, offsets) })));
                batch.Rent(1);
                try
                {
                    Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                    await Drain(routed!, new Dictionary<(long, string, uint), long>());
                }
                finally
                {
                    // The sender releases its batch, only the stage can keep the upstream memory alive now
                    batch.Return();
                }
            }

            long pinned = upstream.AllocatedBytes;
            Assert.True(pinned <= 4 * rootFlushBytes,
                $"Tier-3 keeps {pinned} bytes of upstream batches alive while its root-flush budget is {rootFlushBytes} " +
                $"(ActiveBytes reports {coordinator.GetStaged(0).ActiveBytes})");
        }

        [Fact]
        public async Task ZeroCopyStagedViewsOverSmallUpstreamBatchesDoNotPinBeyondRootFlushBudget()
        {
            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));

            const long rootFlushBytes = 1L * 1024 * 1024;
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = rootFlushBytes;

            // Each batch is a 1-row view over its own 32-row (~3 KB) upstream batch, below the 4 KB compaction floor
            var upstream = new PinTrackingAllocator();
            var pad = new string('z', 74);
            for (int b = 0; b < 2000; b++)
            {
                var baseK = Column.Create(upstream);
                var baseV = Column.Create(upstream);
                for (int i = 0; i < 32; i++)
                {
                    baseK.Add(new Int64Value(b * 32L + i));
                    baseV.Add(new StringValue($"v_{i}_{pad}"));
                }
                var offsets = new PrimitiveList<int>(GlobalMemoryManager.Instance, 1);
                var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance, 1);
                var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance, 1);
                offsets.Add(0);
                weights.Add(1);
                iterations.Add(0);
                var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations,
                    new EventBatchData(new IColumn[] { new ColumnWithOffset(baseK, offsets), new ColumnWithOffset(baseV, offsets) })));
                batch.Rent(1);
                try
                {
                    Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                    await Drain(routed!, new Dictionary<(long, string, uint), long>());
                }
                finally
                {
                    batch.Return();
                }
            }

            long pinned = upstream.AllocatedBytes;
            Assert.True(pinned <= 4 * rootFlushBytes,
                $"Tier-3 keeps {pinned} bytes of small upstream batches alive while its root-flush budget is {rootFlushBytes} " +
                $"(ActiveBytes reports {coordinator.GetStaged(0).ActiveBytes})");
        }

        [Fact]
        public async Task StagedTreeDefaultsRespectsAppContextDisableSwitch()
        {
            string switchName = $"FlowtideDotNet.TestDisableStaged_{Guid.NewGuid():N}";
            Assert.True(new StagedTreeDefaults(switchName).Buffering);

            AppContext.SetSwitch(switchName, true);
            var disabledDefaults = new StagedTreeDefaults(switchName);
            Assert.False(disabledDefaults.Buffering);

            // End-to-end check: unoverridden coordinator using disabled defaults does not stage even with StageEveryBatchOverride
            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)),
                defaults: disabledDefaults);
            coordinator.StageEveryBatchOverride = true;
            Assert.False(coordinator.IsStagedEnabled);

            var batch = CreateBatch(new[] { (1L, "direct", 1) });
            try
            {
                Assert.False(coordinator.TryRoute(0, batch, 0, out _));
                Assert.Equal(0, coordinator.StagedSwapsCount);
                Assert.False(coordinator.HasDeferredRows);
            }
            finally
            {
                batch.Return();
            }

            AppContext.SetSwitch(switchName, false);
            Assert.True(new StagedTreeDefaults(switchName).Buffering);
        }

        [Fact]
        public void DeferredViewMustCountTheBackingColumnThatItsRentRetains()
        {
            var allocator = GlobalMemoryManager.Instance;
            var backing = Column.Create(allocator);
            var payload = new string('x', 9 * 1024 * 1024);
            backing.Add(new StringValue(payload));
            backing.Add(new StringValue(payload));
            Assert.True(backing.GetByteSize() > DeferredInsertBuffer.MaxPendingBytes);
            var offsets = new PrimitiveList<int>(allocator);
            offsets.Add(ColumnWithOffset.NullValueIndex);
            var weights = new PrimitiveList<int>(allocator);
            weights.Add(1);
            var iterations = new PrimitiveList<uint>(allocator);
            iterations.Add(0);
            var batch = new EventBatchWeighted(weights, iterations,
                new EventBatchData(new IColumn[] { new ColumnWithOffset(backing, offsets) }));
            batch.Rent(1);
            var buffer = new DeferredInsertBuffer();
            try
            {
                bool shouldFlush = buffer.Add(batch);
                Assert.True(shouldFlush, $"A retained view rooting more than 16 MiB must hit the Tier-2 memory ceiling; PendingBytes={buffer.PendingBytes}");
                Assert.True(buffer.PendingBytes >= DeferredInsertBuffer.MaxPendingBytes);
            }
            finally
            {
                buffer.ReturnPending();
                batch.Return();
            }
        }

        [Fact]
        public void DeferredBufferPendingBytesCoversInnerColumnRetainedBySparseView()
        {
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            var baseK = Column.Create(tracker);
            var baseV = Column.Create(tracker);
            var pad = new string('z', 200);
            for (int i = 0; i < 4096; i++)
            {
                baseK.Add(new Int64Value(i));
                baseV.Add(new StringValue($"v_{i}_{pad}"));
            }
            long retainedBytes = baseK.GetByteSize() + baseV.GetByteSize();

            var offsetsK1 = new PrimitiveList<int>(tracker, 41);
            var offsetsV1 = new PrimitiveList<int>(tracker, 41);
            var weights1 = new PrimitiveList<int>(tracker, 41);
            var iterations1 = new PrimitiveList<uint>(tracker, 41);
            var offsetsK2 = new PrimitiveList<int>(tracker, 41);
            var offsetsV2 = new PrimitiveList<int>(tracker, 41);
            var weights2 = new PrimitiveList<int>(tracker, 41);
            var iterations2 = new PrimitiveList<uint>(tracker, 41);
            for (int i = 0; i < 41; i++)
            {
                offsetsK1.Add(i * 100);
                offsetsV1.Add(i * 100);
                weights1.Add(1);
                iterations1.Add(0);
                offsetsK2.Add(i * 100 + 1);
                offsetsV2.Add(i * 100 + 1);
                weights2.Add(1);
                iterations2.Add(0);
            }
            var batch1 = new EventBatchWeighted(weights1, iterations1, new EventBatchData(new IColumn[] { new ColumnWithOffset(baseK, offsetsK1), new ColumnWithOffset(baseV, offsetsV1) }));
            var batch2 = new EventBatchWeighted(weights2, iterations2, new EventBatchData(new IColumn[] { new ColumnWithOffset(baseK, offsetsK2), new ColumnWithOffset(baseV, offsetsV2) }));

            try
            {
                buffer.Add(batch1);
                long afterFirst = buffer.PendingBytes;
                Assert.True(afterFirst >= retainedBytes,
                    $"PendingBytes ({afterFirst}) must cover the inner columns retained by the view ({retainedBytes})");

                buffer.Add(batch2);
                long afterSecond = buffer.PendingBytes;
                Assert.Equal(afterFirst + retainedBytes + 41L * 8, afterSecond);
            }
            finally
            {
                buffer.ReturnPending();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void ConsecutiveFlattenedViewsMustChargeTheirIndependentlyRetainedOffsets()
        {
            const int columnCount = 64;
            const int rowsPerChunk = 128;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            for (int i = 0; i < 7; i++)
            {
                buffer.OnBatchApplied(20_000, 20_000);
            }
            var sourceOffsets = new PrimitiveList<int>(tracker, 1024);
            for (int i = 0; i < 1024; i++) sourceOffsets.Add(i * 4);
            var source = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                var backing = Column.Create(tracker);
                for (int r = 0; r < 4096; r++) backing.Add(new Int64Value(r));
                source[c] = new ColumnWithOffset(backing, sourceOffsets);
                source[c].Rent(1);
            }
            try
            {
                bool flushRequested = false;
                for (int chunk = 0; chunk < 512; chunk++)
                {
                    var positions = new PrimitiveList<int>(tracker, rowsPerChunk);
                    var weights = new PrimitiveList<int>(tracker, rowsPerChunk);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerChunk);
                    for (int r = 0; r < rowsPerChunk; r++)
                    {
                        positions.Add(r);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var columns = new IColumn[columnCount];
                    for (int c = 0; c < columnCount; c++)
                    {
                        columns[c] = ColumnWithOffset.CreateFlattened(source[c], positions, tracker, out var used);
                        Assert.False(used);
                    }
                    positions.Dispose();
                    bool flush = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(columns)));
                    long retainedOffsetsLowerBound = (long)(chunk + 1) * columnCount * rowsPerChunk * sizeof(int);
                    // Independent of which ceiling trips first, so not tied to the backing column's value width
                    Assert.True(buffer.PendingBytes >= retainedOffsetsLowerBound,
                        $"PendingBytes ({buffer.PendingBytes}) must cover the {retainedOffsetsLowerBound} offset bytes retained after chunk {chunk + 1}");
                    if (flush)
                    {
                        flushRequested = true;
                        Assert.True(buffer.PendingBytes >= DeferredInsertBuffer.MaxPendingBytes,
                            $"Expected byte ceiling to request the flush; PendingBytes={buffer.PendingBytes}");
                        break;
                    }
                    Assert.True(retainedOffsetsLowerBound < DeferredInsertBuffer.MaxPendingBytes,
                        $"Offsets alone retain at least {retainedOffsetsLowerBound} bytes ({tracker.ActiveBytes} tracked total), but PendingBytes={buffer.PendingBytes} and Add did not request a flush at chunk {chunk + 1}");
                }
                Assert.True(flushRequested, $"Expected flush before 512 chunks; PendingBytes={buffer.PendingBytes}");
            }
            finally
            {
                buffer.ReturnPending();
                foreach (var column in source) column.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void DeferredBufferByteCeilingBoundsRowsMaterializedFromFanOutViews()
        {
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            // Learned flush cap of a large scattered tree
            for (int i = 0; i < 12; i++)
            {
                buffer.OnBatchApplied(1000, 1000);
            }

            // One wide probe batch fanning out into many 100-row join output views over the same inner column
            var inner = Column.Create(tracker);
            var payload = new string('p', 1024);
            for (int i = 0; i < 4096; i++)
            {
                inner.Add(new StringValue($"{i}_{payload}"));
            }

            long materialized = 0;
            bool flushRequested = false;
            try
            {
                for (int b = 0; b < 400 && !flushRequested; b++)
                {
                    var offsets = new PrimitiveList<int>(tracker, 100);
                    var weights = new PrimitiveList<int>(tracker, 100);
                    var iterations = new PrimitiveList<uint>(tracker, 100);
                    for (int i = 0; i < 100; i++)
                    {
                        offsets.Add((b * 100 + i) % 4096);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var view = new ColumnWithOffset(inner, offsets);
                    long viewBytes = view.GetByteSize(0, 99);
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { view })));
                    materialized += viewBytes;
                    if (!flushRequested)
                    {
                        // TakePending copies every pending row, so the ceiling must bound what a flush materializes
                        Assert.True(materialized - viewBytes < DeferredInsertBuffer.MaxPendingBytes,
                            $"No flush requested with {materialized} bytes of pending rows to materialize after {b + 1} batches; PendingBytes={buffer.PendingBytes}");
                    }
                }
                Assert.True(flushRequested, $"No flush requested after 400 batches; PendingBytes={buffer.PendingBytes}");
                Assert.True(buffer.PendingBytes >= DeferredInsertBuffer.MaxPendingBytes);
            }
            finally
            {
                buffer.ReturnPending();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void NullPaddedViewsMustBoundWhatTakePendingMaterializes()
        {
            const int columnCount = 32;
            const int rowsPerBatch = 100;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            for (int i = 0; i < 12; i++) buffer.OnBatchApplied(1000, 1000);

            var inners = new IColumn[columnCount];
            var payload = new string('p', 64);
            for (int c = 0; c < columnCount; c++)
            {
                var inner = Column.Create(tracker);
                inner.Add(new StringValue(string.Empty));
                for (int i = 1; i < 512; i++) inner.Add(new StringValue(payload));
                inner.Rent(1);
                inners[c] = inner;
            }

            EventBatchWeighted? materialized = null;
            try
            {
                bool flushRequested = false;
                long previousAccounting = 0;
                int batches = 0;
                for (; batches < 1500 && !flushRequested; batches++)
                {
                    var offsets = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var weights = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        offsets.Add(r % 2 == 0 ? 0 : ColumnWithOffset.NullValueIndex);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var views = new IColumn[columnCount];
                    for (int c = 0; c < columnCount; c++)
                    {
                        views[c] = new ColumnWithOffset(inners[c], offsets);
                        previousAccounting += inners[c].GetByteSize();
                    }
                    previousAccounting += rowsPerBatch * 8L;
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(views)));
                }

                long pendingBytes = buffer.PendingBytes;
                materialized = buffer.TakePending(tracker);
                long actualCopyBytes = materialized.EventBatchData.GetByteSize() + materialized.Count * 8L;
                long largestBatchBytes = (rowsPerBatch * 4L + ((rowsPerBatch + 31) / 32) * 4L) * columnCount + rowsPerBatch * 8L;
                Assert.True(previousAccounting >= DeferredInsertBuffer.MaxPendingBytes,
                    "Original per-view accounting must have requested an earlier flush for this input");
                Assert.True(flushRequested, $"Null-padded views must trigger flush; pending={pendingBytes}");
                Assert.True(actualCopyBytes <= DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes,
                    $"{batches} null-padded batches materialized {actualCopyBytes} bytes despite pending={pendingBytes}, flushRequested={flushRequested}; allowed ceiling plus one batch is {DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes}");
            }
            finally
            {
                materialized?.Return();
                buffer.ReturnPending();
                foreach (var inner in inners) inner.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void DeferredBufferCopyCeilingCoversFanOutViewsOverFixedWidthColumns()
        {
            const int columnCount = 8;
            const int rowsPerBatch = 100;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            // Learned flush cap of a large scattered tree
            for (int i = 0; i < 12; i++)
            {
                buffer.OnBatchApplied(1000, 1000);
            }

            // Fan-out join output over one probe batch of 8-byte values, no variable-width column
            var inners = new Column[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                inners[c] = Column.Create(tracker);
                for (int r = 0; r < 4096; r++)
                {
                    inners[c].Add(new Int64Value(r + (1L << 40)));
                }
                inners[c].Rent(1);
            }

            long materialized = 0;
            bool flushRequested = false;
            try
            {
                for (int b = 0; b < 4000 && !flushRequested; b++)
                {
                    var offsets = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var weights = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerBatch);
                    for (int i = 0; i < rowsPerBatch; i++)
                    {
                        offsets.Add((b * rowsPerBatch + i) % 4096);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var columns = new IColumn[columnCount];
                    long batchBytes = (long)rowsPerBatch * 8;
                    for (int c = 0; c < columnCount; c++)
                    {
                        var view = new ColumnWithOffset(inners[c], offsets);
                        batchBytes += view.GetByteSize(0, rowsPerBatch - 1);
                        columns[c] = view;
                    }
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(columns)));
                    materialized += batchBytes;
                    if (!flushRequested)
                    {
                        // Views sharing the previous batch's inner still copy their rows on flush
                        Assert.True(materialized - batchBytes < DeferredInsertBuffer.MaxPendingBytes,
                            $"No flush requested with {materialized} bytes of pending fixed-width rows to materialize after {b + 1} batches; PendingBytes={buffer.PendingBytes}");
                    }
                }
                Assert.True(flushRequested, $"No flush requested after 4000 batches; PendingBytes={buffer.PendingBytes}");
                Assert.True(buffer.PendingBytes >= DeferredInsertBuffer.MaxPendingBytes);
            }
            finally
            {
                buffer.ReturnPending();
                foreach (var inner in inners)
                {
                    inner.Return();
                }
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void BooleanViewSizingCoversMaterializedDataAndValidityBitmaps()
        {
            const int count = 100;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var inner = Column.Create(tracker);
            var materialized = Column.Create(tracker);
            var offsets = new PrimitiveList<int>(tracker, count);
            try
            {
                inner.Add(BoolValue.True);
                for (int i = 0; i < count; i++)
                {
                    offsets.Add(i % 2 == 0 ? 0 : ColumnWithOffset.NullValueIndex);
                }
                var view = new ColumnWithOffset(inner, offsets);
                long estimate = view.GetSelectedByteSize(count, inner.GetByteSize());
                materialized.InsertRangeFrom(0, view, 0, count);
                Assert.True(estimate >= materialized.GetByteSize(),
                    $"Selected Boolean bytes {estimate} must cover {materialized.GetByteSize()} materialized bytes");
            }
            finally
            {
                materialized.Dispose();
                inner.Dispose();
                offsets.Dispose();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void NullPaddedDoubleViewSizingCoversMaterializedValidityBitmap()
        {
            const int rows = 100;
            var allocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var inner = Column.Create(allocator);
            var materialized = Column.Create(allocator);
            var offsets = new PrimitiveList<int>(allocator, rows);
            try
            {
                inner.Add(new DoubleValue(1.0));
                for (int r = 0; r < rows; r++)
                {
                    offsets.Add(r % 2 == 0 ? 0 : ColumnWithOffset.NullValueIndex);
                }
                var view = new ColumnWithOffset(inner, offsets);
                long estimate = view.GetSelectedByteSize(rows, inner.GetByteSize());
                materialized.InsertRangeFrom(0, view, 0, rows);
                Assert.True(estimate >= materialized.GetByteSize(),
                    $"Estimated {estimate} bytes, materialized {materialized.GetByteSize()} bytes");
            }
            finally
            {
                materialized.Dispose();
                inner.Dispose();
                offsets.Dispose();
                Assert.Equal(0L, allocator.ActiveBytes);
            }
        }

        [Fact]
        public void NullPaddedStructBooleanViewSizingCoversMaterializedDataAndValidityBitmaps()
        {
            const int count = 100;
            const int fieldCount = 64;
            var allocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var inner = Column.Create(allocator);
            var materialized = Column.Create(allocator);
            var offsets = new PrimitiveList<int>(allocator, count);
            try
            {
                var names = new string[fieldCount];
                var fields = new IDataValue[fieldCount];
                for (int i = 0; i < fieldCount; i++)
                {
                    names[i] = $"f{i}";
                    fields[i] = BoolValue.True;
                }
                inner.Add(new StructValue(StructHeader.Create(names), fields));
                for (int i = 0; i < count; i++)
                {
                    offsets.Add(i % 2 == 0 ? 0 : ColumnWithOffset.NullValueIndex);
                }
                var view = new ColumnWithOffset(inner, offsets);
                long estimate = view.GetSelectedByteSize(count, inner.GetByteSize());
                materialized.InsertRangeFrom(0, view, 0, count);
                Assert.True(estimate >= materialized.GetByteSize(),
                    $"Selected struct Boolean bytes {estimate} must cover {materialized.GetByteSize()} materialized bytes");
            }
            finally
            {
                materialized.Dispose();
                inner.Dispose();
                offsets.Dispose();
                Assert.Equal(0L, allocator.ActiveBytes);
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void NullPaddedFixedWidthFanOutMustBoundWhatTakePendingMaterializes(bool doubleValues)
        {
            const int fixedColumnCount = 64;
            const int rowsPerBatch = 100;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            for (int i = 0; i < 12; i++) buffer.OnBatchApplied(1000, 1000);

            var inners = new IColumn[fixedColumnCount + 1];
            for (int c = 0; c < fixedColumnCount; c++)
            {
                var inner = Column.Create(tracker);
                if (doubleValues) inner.Add(new DoubleValue(1e300));
                else inner.Add(new Int64Value(1L << 40));
                inner.Rent(1);
                inners[c] = inner;
            }
            var stringInner = Column.Create(tracker);
            stringInner.Add(new StringValue(string.Empty));
            var payload = new string('p', 4096);
            for (int i = 1; i < 512; i++) stringInner.Add(new StringValue(payload));
            stringInner.Rent(1);
            inners[fixedColumnCount] = stringInner;

            EventBatchWeighted? materialized = null;
            try
            {
                bool flushRequested = false;
                long originalAccounting = 0;
                int batches = 0;
                for (; batches < 4000 && !flushRequested; batches++)
                {
                    var offsets = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var weights = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        offsets.Add(r % 2 == 0 ? 0 : ColumnWithOffset.NullValueIndex);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var views = new IColumn[inners.Length];
                    for (int c = 0; c < inners.Length; c++)
                    {
                        views[c] = new ColumnWithOffset(inners[c], offsets);
                        originalAccounting += inners[c].GetByteSize();
                    }
                    originalAccounting += rowsPerBatch * 8L;
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(views)));
                }

                long pendingBytes = buffer.PendingBytes;
                materialized = buffer.TakePending(tracker);
                long actualCopyBytes = materialized.EventBatchData.GetByteSize() + materialized.Count * 8L;
                long bitmapBytes = ((rowsPerBatch + 31L) / 32) * 4;
                long largestBatchBytes = fixedColumnCount * (rowsPerBatch * 8L + bitmapBytes) + rowsPerBatch * 4L + bitmapBytes + rowsPerBatch * 8L;
                Assert.True(originalAccounting >= DeferredInsertBuffer.MaxPendingBytes,
                    "Original whole-inner accounting must have flushed earlier for this input");
                Assert.True(flushRequested, $"Null-padded fixed-width views must trigger flush; pending={pendingBytes}");
                Assert.True(actualCopyBytes <= DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes,
                    $"{batches} null-padded fixed-width batches materialized {actualCopyBytes} bytes despite pending={pendingBytes}, flushRequested={flushRequested}; allowed ceiling plus one batch is {DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes}");
            }
            finally
            {
                materialized?.Return();
                buffer.ReturnPending();
                foreach (var inner in inners) inner.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void NullPaddedStructBooleanFanOutMustBoundWhatTakePendingMaterializes()
        {
            const int structColumnCount = 4;
            const int fieldCount = 64;
            const int rowsPerBatch = 100;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            for (int i = 0; i < 12; i++) buffer.OnBatchApplied(1000, 1000);

            var names = new string[fieldCount];
            var fields = new IDataValue[fieldCount];
            for (int i = 0; i < fieldCount; i++)
            {
                names[i] = $"f{i}";
                fields[i] = BoolValue.True;
            }
            var header = StructHeader.Create(names);
            var inners = new IColumn[structColumnCount + 1];
            for (int c = 0; c < structColumnCount; c++)
            {
                var inner = Column.Create(tracker);
                inner.Add(new StructValue(header, fields));
                inner.Rent(1);
                inners[c] = inner;
            }
            var stringInner = Column.Create(tracker);
            stringInner.Add(new StringValue(string.Empty));
            var payload = new string('p', 4096);
            for (int i = 1; i < 512; i++) stringInner.Add(new StringValue(payload));
            stringInner.Rent(1);
            inners[structColumnCount] = stringInner;

            EventBatchWeighted? materialized = null;
            try
            {
                bool flushRequested = false;
                long originalAccounting = 0;
                int batches = 0;
                for (; batches < 4000 && !flushRequested; batches++)
                {
                    var offsets = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var weights = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        offsets.Add(r % 2 == 0 ? 0 : ColumnWithOffset.NullValueIndex);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var views = new IColumn[inners.Length];
                    for (int c = 0; c < inners.Length; c++)
                    {
                        views[c] = new ColumnWithOffset(inners[c], offsets);
                        originalAccounting += inners[c].GetByteSize();
                    }
                    originalAccounting += rowsPerBatch * 8L;
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(views)));
                }

                long pendingBytes = buffer.PendingBytes;
                materialized = buffer.TakePending(tracker);
                long actualCopyBytes = materialized.EventBatchData.GetByteSize() + materialized.Count * 8L;
                long bitmapBytes = ((rowsPerBatch + 31L) / 32) * 4;
                long largestBatchBytes = structColumnCount * (fieldCount * bitmapBytes * 2 + bitmapBytes)
                    + rowsPerBatch * 4L + bitmapBytes + rowsPerBatch * 8L;
                Assert.True(originalAccounting >= DeferredInsertBuffer.MaxPendingBytes,
                    "Original whole-inner accounting must have flushed earlier for this input");
                Assert.True(flushRequested, $"Null-padded Boolean struct views must trigger flush; pending={pendingBytes}");
                Assert.True(actualCopyBytes <= DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes,
                    $"{batches} null-padded Boolean struct batches materialized {actualCopyBytes} bytes despite pending={pendingBytes}; allowed ceiling plus one batch is {DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes}");
            }
            finally
            {
                materialized?.Return();
                buffer.ReturnPending();
                foreach (var inner in inners) inner.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void NullPaddedStructViewsMustBoundWhatTakePendingMaterializes()
        {
            const int columnCount = 4;
            const int fieldCount = 8;
            const int rowsPerBatch = 100;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            for (int i = 0; i < 12; i++) buffer.OnBatchApplied(1000, 1000);

            var fieldNames = new string[fieldCount];
            for (int f = 0; f < fieldCount; f++) fieldNames[f] = $"f{f}";
            var header = StructHeader.Create(fieldNames);
            var fields = new IDataValue[fieldCount];
            for (int f = 0; f < fieldCount; f++) fields[f] = new StringValue(string.Empty);

            var inners = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                var inner = Column.Create(tracker);
                for (int i = 0; i < 512; i++) inner.Add(new StructValue(header, fields));
                inner.Rent(1);
                inners[c] = inner;
            }

            EventBatchWeighted? materialized = null;
            try
            {
                bool flushRequested = false;
                int batches = 0;
                for (; batches < 4000 && !flushRequested; batches++)
                {
                    var offsets = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var weights = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        offsets.Add(r % 2 == 0 ? 0 : ColumnWithOffset.NullValueIndex);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var views = new IColumn[columnCount];
                    for (int c = 0; c < columnCount; c++)
                    {
                        views[c] = new ColumnWithOffset(inners[c], offsets);
                    }
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(views)));
                }

                long pendingBytes = buffer.PendingBytes;
                materialized = buffer.TakePending(tracker);
                long actualCopyBytes = materialized.EventBatchData.GetByteSize() + materialized.Count * 8L;
                long largestBatchBytes = (long)rowsPerBatch * (columnCount * (fieldCount * 5L + 1) + 8);
                Assert.True(flushRequested, $"Null-padded struct views must trigger flush; pending={pendingBytes}");
                Assert.True(actualCopyBytes <= DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes,
                    $"{batches} null-padded struct batches materialized {actualCopyBytes} bytes despite pending={pendingBytes}; allowed ceiling plus one batch is {DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes}");
            }
            finally
            {
                materialized?.Return();
                buffer.ReturnPending();
                foreach (var inner in inners) inner.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void FanOutViewsOverNarrowIntegersMustBoundWhatTakePendingMaterializesAfterWidening()
        {
            const int columnCount = 8;
            const int rowsPerBatch = 100;
            const int innerRows = 4096;
            const int viewsPerInner = innerRows / rowsPerBatch;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            // Learned flush cap of a large scattered tree
            for (int i = 0; i < 12; i++) buffer.OnBatchApplied(1000, 1000);

            var allInners = new List<IColumn>();
            IColumn[] CreateProbeBatch(bool wide)
            {
                var result = new IColumn[columnCount];
                for (int c = 0; c < columnCount; c++)
                {
                    var col = Column.Create(tracker);
                    for (int r = 0; r < innerRows; r++)
                    {
                        col.Add(new Int64Value(wide ? (1L << 40) + r : r % 100));
                    }
                    col.Rent(1);
                    allInners.Add(col);
                    result[c] = col;
                }
                return result;
            }

            EventBatchWeighted? materialized = null;
            try
            {
                // One probe batch of 8-byte values, then probe batches of 1-byte values, each cut into 100-row join outputs
                var inners = CreateProbeBatch(wide: true);
                bool flushRequested = false;
                long baseAccounting = 0;
                int batches = 0;
                for (; batches < 20000 && !flushRequested; batches++)
                {
                    int slot = batches == 0 ? 0 : (batches - 1) % viewsPerInner;
                    if (batches > 0 && slot == 0)
                    {
                        inners = CreateProbeBatch(wide: false);
                    }
                    var offsets = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var weights = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        offsets.Add(slot * rowsPerBatch + r);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var views = new IColumn[columnCount];
                    for (int c = 0; c < columnCount; c++)
                    {
                        views[c] = new ColumnWithOffset(inners[c], offsets);
                        baseAccounting += inners[c].GetByteSize();
                    }
                    baseAccounting += rowsPerBatch * 8L;
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(views)));
                }

                long pendingBytes = buffer.PendingBytes;
                materialized = buffer.TakePending(tracker);
                long actualCopyBytes = materialized.EventBatchData.GetByteSize() + materialized.Count * 8L;
                long largestBatchBytes = rowsPerBatch * (columnCount * 8L + 8);
                Assert.True(baseAccounting >= DeferredInsertBuffer.MaxPendingBytes,
                    "Base per-view accounting must have requested an earlier flush for this input");
                Assert.True(flushRequested, $"Widened narrow-integer fan-out must trigger flush; pending={pendingBytes}");
                Assert.True(actualCopyBytes <= DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes,
                    $"{batches} batches materialized {actualCopyBytes} bytes after widening despite pending={pendingBytes}, flushRequested={flushRequested}; allowed ceiling plus one batch is {DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes}");
            }
            finally
            {
                materialized?.Return();
                buffer.ReturnPending();
                foreach (var inner in allInners) inner.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void FanOutStructViewsOverNarrowIntegersMustBoundWhatTakePendingMaterializesAfterWidening()
        {
            const int columnCount = 2;
            const int fieldCount = 4;
            const int rowsPerBatch = 100;
            const int innerRows = 4096;
            const int viewsPerInner = innerRows / rowsPerBatch;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            for (int i = 0; i < 12; i++) buffer.OnBatchApplied(1000, 1000);

            var fieldNames = new string[fieldCount];
            for (int f = 0; f < fieldCount; f++) fieldNames[f] = $"f{f}";
            var header = StructHeader.Create(fieldNames);
            var fields = new IDataValue[fieldCount];

            var allInners = new List<IColumn>();
            IColumn[] CreateProbeBatch(bool wide)
            {
                var result = new IColumn[columnCount];
                for (int c = 0; c < columnCount; c++)
                {
                    var col = Column.Create(tracker);
                    for (int r = 0; r < innerRows; r++)
                    {
                        for (int f = 0; f < fieldCount; f++) fields[f] = new Int64Value(wide ? (1L << 40) + r : r % 100);
                        col.Add(new StructValue(header, fields));
                    }
                    col.Rent(1);
                    allInners.Add(col);
                    result[c] = col;
                }
                return result;
            }

            EventBatchWeighted? materialized = null;
            try
            {
                var inners = CreateProbeBatch(wide: true);
                bool flushRequested = false;
                long baseAccounting = 0;
                int batches = 0;
                for (; batches < 20000 && !flushRequested; batches++)
                {
                    int slot = batches == 0 ? 0 : (batches - 1) % viewsPerInner;
                    if (batches > 0 && slot == 0)
                    {
                        inners = CreateProbeBatch(wide: false);
                    }
                    var offsets = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var weights = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        offsets.Add(slot * rowsPerBatch + r);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var views = new IColumn[columnCount];
                    for (int c = 0; c < columnCount; c++)
                    {
                        views[c] = new ColumnWithOffset(inners[c], offsets);
                        baseAccounting += inners[c].GetByteSize();
                    }
                    baseAccounting += rowsPerBatch * 8L;
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(views)));
                }

                long pendingBytes = buffer.PendingBytes;
                materialized = buffer.TakePending(tracker);
                long actualCopyBytes = materialized.EventBatchData.GetByteSize() + materialized.Count * 8L;
                long bitmapBytes = ((rowsPerBatch + 31L) / 32) * 4;
                long largestBatchBytes = columnCount * (fieldCount * (rowsPerBatch * 8L + bitmapBytes) + bitmapBytes) + rowsPerBatch * 8L;
                Assert.True(baseAccounting >= DeferredInsertBuffer.MaxPendingBytes,
                    "Base per-view accounting must have requested an earlier flush for this input");
                Assert.True(flushRequested, $"Widened nested-integer fan-out must trigger flush; pending={pendingBytes}");
                Assert.True(actualCopyBytes <= DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes,
                    $"{batches} struct batches materialized {actualCopyBytes} bytes after nested widening despite pending={pendingBytes}; allowed ceiling plus one batch is {DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes}");
            }
            finally
            {
                materialized?.Return();
                buffer.ReturnPending();
                foreach (var inner in allInners) inner.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void LateWideIntegerBatchMustNotRetroactivelyExceedCopyCeiling()
        {
            const int columnCount = 8;
            const int rowsPerBatch = 100;
            const int innerRows = 4096;
            const int viewsPerInner = innerRows / rowsPerBatch;
            const int narrowBatches = 6000;
            var allocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            for (int i = 0; i < 12; i++) buffer.OnBatchApplied(1000, 1000);
            var allInners = new List<IColumn>();

            IColumn[] CreateProbeBatch(bool wide)
            {
                var result = new IColumn[columnCount];
                for (int c = 0; c < columnCount; c++)
                {
                    var column = Column.Create(allocator);
                    for (int r = 0; r < innerRows; r++)
                    {
                        column.Add(new Int64Value(wide ? (1L << 40) + r : r % 100));
                    }
                    column.Rent(1);
                    allInners.Add(column);
                    result[c] = column;
                }
                return result;
            }

            EventBatchWeighted CreateViewBatch(IColumn[] inners, int slot)
            {
                var offsets = new PrimitiveList<int>(allocator, rowsPerBatch);
                var weights = new PrimitiveList<int>(allocator, rowsPerBatch);
                var iterations = new PrimitiveList<uint>(allocator, rowsPerBatch);
                for (int r = 0; r < rowsPerBatch; r++)
                {
                    offsets.Add(slot * rowsPerBatch + r);
                    weights.Add(1);
                    iterations.Add(0);
                }
                var columns = new IColumn[columnCount];
                for (int c = 0; c < columnCount; c++)
                {
                    columns[c] = new ColumnWithOffset(inners[c], offsets);
                }
                return new EventBatchWeighted(weights, iterations, new EventBatchData(columns));
            }

            void FlushAndAssertWithinCeiling(string context)
            {
                long pending = buffer.PendingBytes;
                var materialized = buffer.TakePending(allocator);
                try
                {
                    long actualCopyBytes = materialized.EventBatchData.GetByteSize() + materialized.Count * 8L;
                    long bitmapBytes = ((rowsPerBatch + 31L) / 32) * 4;
                    long largestBatchBytes = columnCount * (rowsPerBatch * 8L + bitmapBytes) + rowsPerBatch * 8L;
                    Assert.True(actualCopyBytes <= DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes,
                        $"{context} materialized {actualCopyBytes} bytes despite pending={pending}; ceiling plus one wide batch is {DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes}");
                }
                finally
                {
                    materialized.Return();
                }
            }

            try
            {
                IColumn[] inners = Array.Empty<IColumn>();
                for (int batch = 0; batch < narrowBatches; batch++)
                {
                    int slot = batch % viewsPerInner;
                    if (slot == 0) inners = CreateProbeBatch(wide: false);
                    if (buffer.Add(CreateViewBatch(inners, slot)))
                    {
                        FlushAndAssertWithinCeiling($"Narrow batch {batch}");
                    }
                }

                long pendingBeforeWidening = buffer.PendingBytes;
                buffer.Add(CreateViewBatch(CreateProbeBatch(wide: true), 0));
                FlushAndAssertWithinCeiling($"A late wide batch with pending before widening={pendingBeforeWidening}");
            }
            finally
            {
                buffer.ReturnPending();
                foreach (var inner in allInners) inner.Return();
                Assert.Equal(0L, allocator.ActiveBytes);
            }
        }

        [Fact]
        public void OneWidePlainRowMustSetFullWidthForFollowingNarrowViews()
        {
            const int columnCount = 8;
            const int rows = 100;
            var allocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            var narrowInners = new IColumn[columnCount];
            EventBatchWeighted? result = null;
            try
            {
                var wideColumns = new IColumn[columnCount];
                for (int c = 0; c < columnCount; c++)
                {
                    var wide = Column.Create(allocator);
                    wide.Add(new Int64Value(1L << 40));
                    wideColumns[c] = wide;
                    var narrow = Column.Create(allocator);
                    for (int r = 0; r < 4096; r++) narrow.Add(new Int64Value(r % 100));
                    narrow.Rent(1);
                    narrowInners[c] = narrow;
                }
                var firstWeights = new PrimitiveList<int>(allocator);
                var firstIterations = new PrimitiveList<uint>(allocator);
                firstWeights.Add(1);
                firstIterations.Add(0);
                buffer.Add(new EventBatchWeighted(firstWeights, firstIterations, new EventBatchData(wideColumns)));

                var offsets = new PrimitiveList<int>(allocator);
                var weights = new PrimitiveList<int>(allocator);
                var iterations = new PrimitiveList<uint>(allocator);
                for (int r = 0; r < rows; r++)
                {
                    offsets.Add(r);
                    weights.Add(1);
                    iterations.Add(0);
                }
                var views = new IColumn[columnCount];
                for (int c = 0; c < columnCount; c++) views[c] = new ColumnWithOffset(narrowInners[c], offsets);
                buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(views)));
                long estimate = buffer.PendingBytes;
                result = buffer.TakePending(allocator);
                long actual = result.EventBatchData.GetByteSize() + result.Count * 8L;
                Assert.True(estimate >= actual, $"Estimated {estimate} bytes, materialized {actual} bytes");
            }
            finally
            {
                result?.Return();
                buffer.ReturnPending();
                foreach (var inner in narrowInners) inner?.Return();
                Assert.Equal(0L, allocator.ActiveBytes);
            }
        }

        [Fact]
        public void OuterJoinNullTypedColumnsMustBoundWhatTakePendingMaterializes()
        {
            const int probeColumnCount = 4;
            const int nullSideColumnCount = 8;
            const int rowsPerBatch = 100;
            const int innerRows = 4096;
            const int viewsPerInner = innerRows / rowsPerBatch;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            for (int i = 0; i < 12; i++) buffer.OnBatchApplied(1000, 1000);

            var allInners = new List<IColumn>();
            IColumn[] CreateProbeBatch()
            {
                var result = new IColumn[probeColumnCount];
                for (int c = 0; c < probeColumnCount; c++)
                {
                    var col = Column.Create(tracker);
                    for (int r = 0; r < innerRows; r++)
                    {
                        col.Add(new Int64Value((1L << 40) + r));
                    }
                    col.Rent(1);
                    allInners.Add(col);
                    result[c] = col;
                }
                return result;
            }

            EventBatchWeighted? materialized = null;
            try
            {
                IColumn[] inners = Array.Empty<IColumn>();
                bool flushRequested = false;
                long baseAccounting = 0;
                int batches = 0;
                for (; batches < 20000 && !flushRequested; batches++)
                {
                    int slot = batches % viewsPerInner;
                    if (slot == 0)
                    {
                        inners = CreateProbeBatch();
                    }
                    var offsets = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var weights = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        offsets.Add(slot * rowsPerBatch + r);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var columns = new IColumn[probeColumnCount + nullSideColumnCount];
                    for (int c = 0; c < probeColumnCount; c++)
                    {
                        columns[c] = new ColumnWithOffset(inners[c], offsets);
                        baseAccounting += inners[c].GetByteSize();
                    }
                    for (int c = 0; c < nullSideColumnCount; c++)
                    {
                        var col = Column.Create(tracker);
                        for (int r = 0; r < rowsPerBatch; r++)
                        {
                            if (slot == 0) col.Add(new Int64Value((1L << 40) + r));
                            else col.Add(NullValue.Instance);
                        }
                        columns[probeColumnCount + c] = col;
                        baseAccounting += col.GetByteSize();
                    }
                    baseAccounting += rowsPerBatch * 8L;
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations, new EventBatchData(columns)));
                }

                long pendingBytes = buffer.PendingBytes;
                materialized = buffer.TakePending(tracker);
                long actualCopyBytes = materialized.EventBatchData.GetByteSize() + materialized.Count * 8L;
                long bitmapBytes = ((rowsPerBatch + 31L) / 32) * 4;
                long largestBatchBytes = (probeColumnCount + nullSideColumnCount) * (rowsPerBatch * 8L + bitmapBytes) + rowsPerBatch * 8L;
                Assert.True(baseAccounting >= DeferredInsertBuffer.MaxPendingBytes,
                    "Base per-view accounting must have requested an earlier flush for this input");
                Assert.True(flushRequested, $"Null-padded outer join output must trigger flush; pending={pendingBytes}");
                Assert.True(actualCopyBytes <= DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes,
                    $"{batches} outer join batches materialized {actualCopyBytes} bytes despite pending={pendingBytes}; allowed ceiling plus one batch is {DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes}");
            }
            finally
            {
                materialized?.Return();
                buffer.ReturnPending();
                foreach (var inner in allInners) inner.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public void SkewedFanOutViewsMustBoundWhatTakePendingMaterializes()
        {
            const int rowsPerBatch = 100;
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var buffer = new DeferredInsertBuffer();
            for (int i = 0; i < 12; i++) buffer.OnBatchApplied(1000, 1000);

            var inner = Column.Create(tracker);
            inner.Add(new StringValue(new string('w', 64 * 1024)));
            var narrow = new string('n', 2048);
            for (int i = 1; i < 4096; i++) inner.Add(new StringValue(narrow));
            inner.Rent(1);

            EventBatchWeighted? materialized = null;
            try
            {
                long baseAccounting = 0;
                long largestBatchBytes = 0;
                bool baseWouldFlush = false;
                bool flushRequested = false;
                int batches = 0;
                for (; batches < 4 && !flushRequested; batches++)
                {
                    var offsets = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var weights = new PrimitiveList<int>(tracker, rowsPerBatch);
                    var iterations = new PrimitiveList<uint>(tracker, rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        offsets.Add(0);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var view = new ColumnWithOffset(inner, offsets);
                    largestBatchBytes = Math.Max(largestBatchBytes,
                        (long)view.GetByteSize(0, rowsPerBatch - 1) + rowsPerBatch * 8L);
                    baseAccounting += view.GetByteSize() + rowsPerBatch * 8L;
                    baseWouldFlush |= baseAccounting >= DeferredInsertBuffer.MaxPendingBytes;
                    flushRequested = buffer.Add(new EventBatchWeighted(weights, iterations,
                        new EventBatchData(new IColumn[] { view })));
                }

                Assert.True(baseWouldFlush, "Original per-view backing-column accounting would already flush this input");
                Assert.True(flushRequested, $"Skewed fan-out must trigger flush; PendingBytes={buffer.PendingBytes}");
                long pendingBytes = buffer.PendingBytes;
                materialized = buffer.TakePending(tracker);
                long actualCopyBytes = materialized.EventBatchData.GetByteSize() + materialized.Count * 8L;
                Assert.True(actualCopyBytes <= DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes,
                    $"{batches} skewed fan-out batches materialized {actualCopyBytes} bytes despite pending={pendingBytes}, flushRequested={flushRequested}; allowed ceiling plus one batch is {DeferredInsertBuffer.MaxPendingBytes + largestBatchBytes}");
            }
            finally
            {
                materialized?.Return();
                buffer.ReturnPending();
                inner.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public async Task SkewedViewPayloadMustNotBypassStagedLeafSplitting()
        {
            const int sourceRows = 4096;
            const int selectedRows = 128;
            const int pageSize = 32 * 1024;
            var dir = Path.Combine(Path.GetTempPath(), $"ft_skew_stg_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            using var persistent = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "p") });
            using var meter = new Meter($"skew_stg_{Guid.NewGuid():N}");
            using var stateManager = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "t") },
                    DefaultBPlusTreePageSizeBytes = pageSize
                },
                NullLoggerFactory.Instance,
                meter,
                "skew_stg",
                GlobalMemoryManager.Instance);
            try
            {
                await stateManager.InitializeAsync();
                var allocator = GlobalMemoryManager.Instance;
                var client = stateManager.GetOrCreateClient($"skewed_{Guid.NewGuid():N}");
                var order = new List<int> { 0 };
                var staged = new StagedTree(order, 2, "skewed");
                await staged.InitializeAsync(client, allocator);

                var stage = new BEpsilonTreeStage(
                    client,
                    allocator,
                    order,
                    columnCount: 2,
                    namePrefix: "skewed",
                    keepZeroWeightTombstones: false,
                    alignChunksToKeyOrder: false,
                    rootFlushBytes: 64L * 1024 * 1024,
                    l1FlushBytes: 64L * 1024 * 1024,
                    globalMaxBufferedBytes: 64L * 1024 * 1024,
                    bufferPageTargetBytes: pageSize,
                    scheduler: TaskScheduler.Default);
                staged.BEpsilon = stage;

                var keys = Column.Create(allocator);
                var payloads = Column.Create(allocator);
                var widePayload = new string('w', 4096);
                for (int i = 0; i < sourceRows; i++)
                {
                    keys.Add(new Int64Value(i));
                    payloads.Add(new StringValue(i == 0 ? widePayload : string.Empty));
                }
                var keyOffsets = new PrimitiveList<int>(allocator, selectedRows);
                var payloadOffsets = new PrimitiveList<int>(allocator, selectedRows);
                var weights = new PrimitiveList<int>(allocator, selectedRows);
                var iterations = new PrimitiveList<uint>(allocator, selectedRows);
                for (int i = 0; i < selectedRows; i++)
                {
                    keyOffsets.Add(i);
                    payloadOffsets.Add(0);
                    weights.Add(1);
                    iterations.Add(0);
                }
                var keyView = new ColumnWithOffset(keys, keyOffsets);
                var payloadView = new ColumnWithOffset(payloads, payloadOffsets);
                long averageEstimate = (long)keys.GetByteSize() * selectedRows / sourceRows
                    + (long)payloads.GetByteSize() * selectedRows / sourceRows
                    + selectedRows * sizeof(int);
                long copiedBytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(new EventBatchData(new IColumn[] { keyView, payloadView }), selectedRows)
                    + selectedRows * sizeof(int);
                var batch = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { keyView, payloadView }));
                batch.Rent(1);
                try
                {
                    Assert.True(averageEstimate < pageSize,
                        $"Average estimate ({averageEstimate}) must stay below the {pageSize}-byte split guard to exercise skew");
                    Assert.True(copiedBytes > pageSize * 10L,
                        $"Selected rows must copy substantially more than one page: {copiedBytes} bytes");
                    stage.AddBatch(batch, copiedBytes);
                    Assert.True(staged.ActiveBytes >= copiedBytes,
                        $"ActiveBytes ({staged.ActiveBytes}) must reflect exact copied bytes ({copiedBytes})");

                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, allocator, CancellationToken.None);

                    var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage).GetField("_buckets", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
                    var item = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(item);
                    Assert.Equal(selectedRows, item!.RowCount);
                    Assert.True(item.Pages.Count > 1,
                        $"Skewed selected payload bypassed page splitting: {item.Pages.Count} page, ByteSize={item.ByteSize}, average estimate={averageEstimate}, copied bytes={copiedBytes}");
                    Assert.True(item.ByteSize >= copiedBytes,
                        $"Spilled ByteSize ({item.ByteSize}) must reflect exact copied bytes ({copiedBytes})");
                    var stores = (FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinTreeWriter[])typeof(BEpsilonTreeStage).GetField("_bufferStores", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
                    foreach (var p in item.Pages)
                    {
                        stores[p.StoreIdx].Staging.FreeBufferPageDirect(p.PageId);
                    }
                    buckets.ReleaseInFlightBytes(item.ByteSize);
                }
                finally
                {
                    batch.Return();
                    await stage.DisposeAsync();
                }
            }
            finally
            {
                stateManager.Dispose();
                persistent.Dispose();
                if (Directory.Exists(dir))
                {
                    try { Directory.Delete(dir, true); } catch { }
                }
            }
        }

        [Fact]
        public async Task ByteCeilingFlushReportsHitByteCeilingToEscalation()
        {
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            StagedTreeCoordinator? coordinatorRef = null;
            int flushes = 0;
            bool hitCeilingAtFlush = false;
            async IAsyncEnumerable<StreamEventBatch> RecordingDirect(int targetId, StreamEventBatch msg, long time)
            {
                if (Interlocked.Increment(ref flushes) == 1)
                {
                    hitCeilingAtFlush = coordinatorRef!.NextFlushHitByteCeiling(targetId);
                }
                yield return msg;
                await Task.CompletedTask;
            }
            await using var coordinator = await CreateSingleInputCoordinator(
                RecordingDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));
            coordinatorRef = coordinator;
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.DeferEveryBatchOverride = true;
            // Learned flush cap of a large scattered tree
            for (int i = 0; i < 12; i++)
            {
                coordinator.GetDefer(0).OnBatchApplied(1000, 1000);
            }

            // Fan-out join output: 100-row views over one wide probe batch
            var innerK = Column.Create(tracker);
            var innerV = Column.Create(tracker);
            var payload = new string('p', 1024);
            for (int i = 0; i < 4096; i++)
            {
                innerK.Add(new Int64Value(i));
                innerV.Add(new StringValue($"{i}_{payload}"));
            }
            innerK.Rent(1);
            innerV.Rent(1);
            try
            {
                for (int b = 0; b < 400 && Volatile.Read(ref flushes) == 0; b++)
                {
                    var offsetsK = new PrimitiveList<int>(tracker, 100);
                    var offsetsV = new PrimitiveList<int>(tracker, 100);
                    var weights = new PrimitiveList<int>(tracker, 100);
                    var iterations = new PrimitiveList<uint>(tracker, 100);
                    for (int i = 0; i < 100; i++)
                    {
                        int row = (b * 100 + i) % 4096;
                        offsetsK.Add(row);
                        offsetsV.Add(row);
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var msg = new StreamEventBatch(new EventBatchWeighted(weights, iterations,
                        new EventBatchData(new IColumn[] { new ColumnWithOffset(innerK, offsetsK), new ColumnWithOffset(innerV, offsetsV) })));
                    msg.Rent(1);
                    try
                    {
                        Assert.True(coordinator.TryRoute(0, msg, 0, out var routed));
                        await Drain(routed!, new Dictionary<(long, string, uint), long>());
                    }
                    finally
                    {
                        msg.Return();
                    }
                }
                Assert.Equal(1, Volatile.Read(ref flushes));
                Assert.True(hitCeilingAtFlush, "A flush triggered by the byte ceiling must report NextFlushHitByteCeiling to Tier-3 escalation");
            }
            finally
            {
                coordinator.GetDefer(0).ReturnPending();
                innerK.Return();
                innerV.Return();
                Assert.Equal(0L, tracker.ActiveBytes);
            }
        }

        [Fact]
        public async Task SiblingFaultBetweenFaultCheckAndWaitSetScanMustWakeFlush()
        {
            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 1, "race_0"),
                    new StagedTreeInputSpec(new List<int> { 0 }, 1, "race_1")
                },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                (_, _, _) => Task.CompletedTask);

            using var targetCts = new CancellationTokenSource();
            var targetTask = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var siblingTask = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var targetChannel = Channel.CreateUnbounded<StreamEventBatch>();
            var siblingChannel = Channel.CreateUnbounded<StreamEventBatch>();
            var siblingError = new InvalidOperationException("Sibling fault during wait-set construction");
            bool injected = false;

            var gatedTargetChannel = new CompletionGateChannel(targetChannel, () =>
            {
                injected = true;
                siblingChannel.Writer.TryComplete(siblingError);
                siblingTask.TrySetException(siblingError);
            });
            using var cancelRegistration = targetCts.Token.Register(() =>
            {
                targetTask.TrySetCanceled(targetCts.Token);
                targetChannel.Writer.TryComplete(new OperationCanceledException(targetCts.Token));
            });

            var target = coordinator.GetStaged(0);
            target.DrainTask = targetTask.Task;
            target.DrainChannel = gatedTargetChannel;
            target.DrainCts = targetCts;
            var sibling = coordinator.GetStaged(1);
            sibling.DrainTask = siblingTask.Task;
            sibling.DrainChannel = siblingChannel;
            typeof(StagedTreeCoordinator).GetField("_drainingCount", BindingFlags.NonPublic | BindingFlags.Instance)!
                .SetValue(coordinator, 2);

            Task? flush = null;
            try
            {
                flush = Drain(coordinator.FlushAll(), new Dictionary<(long, string, uint), long>());
                var error = await Assert.ThrowsAsync<InvalidOperationException>(() => flush.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.True(injected, "The sibling must fault after the check and before its task is scanned");
                Assert.Same(siblingError, error);
            }
            finally
            {
                try { targetCts.Cancel(); } catch (ObjectDisposedException) { }
                if (flush != null)
                {
                    try { await flush.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                }
            }
        }

        [Fact]
        public async Task InitializeOrRestoreWithoutDisposeAbandonsLiveParkedDrainer()
        {
            var drainerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var drainerCanceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, _, writer) =>
                {
                    drainerEntered.TrySetResult();
                    try
                    {
                        await Task.Delay(Timeout.Infinite, writer.CancellationToken);
                    }
                    catch (OperationCanceledException)
                    {
                        drainerCanceled.TrySetResult();
                        throw;
                    }
                });

            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1;

            var b = CreateBatch(new[] { (1L, "live", 1) });
            try
            {
                Assert.True(coordinator.TryRoute(0, b, 0, out var routed));
                await Drain(routed!, new Dictionary<(long, string, uint), long>());
            }
            finally { b.Return(); }

            await drainerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(coordinator.IsStagedDraining(0));
            var drainCts = coordinator.GetStaged(0).DrainCts;

            try
            {
                // Call InitializeOrRestore WITHOUT prior DisposeAsync: live parked drainer must be cancelled and joined
                await coordinator.InitializeOrRestore(
                    _stateManager!.GetOrCreateClient($"op_{Guid.NewGuid():N}"),
                    GlobalMemoryManager.Instance,
                    _streamMetrics!.GetOrCreateVertexMeter($"v_{Guid.NewGuid():N}", () => "")).WaitAsync(TimeSpan.FromSeconds(10));

                Assert.True(drainerCanceled.Task.IsCompleted, "Drainer must have observed cancellation and exited before InitializeOrRestore returned");
                Assert.False(coordinator.IsStagedDraining(0));
                Assert.False(coordinator.HasDeferredRows);
                coordinator.EnsureFlushedForCheckpoint();
            }
            finally
            {
                try { drainCts?.Cancel(); } catch (ObjectDisposedException) { }
            }
        }

        [Fact]
        public async Task NewInstanceClearsBothHistoricalStagedTreesWithoutReescalating()
        {
            var client = _stateManager!.GetOrCreateClient($"historical_{Guid.NewGuid():N}");
            var allocator = GlobalMemoryManager.Instance;
            var order = new List<int> { 0 };
            Assert.False(client.StateExists("historical_0"));
            Assert.False(client.StateExists("historical_1"));
            var batch = CreateBatch(new[] { (1L, "survivor", 1) });
            try
            {
                var first = await FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinInputState.CreateWriter(
                    client, "historical_0", order, 2, allocator, ephemeral: true);
                var second = await FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinInputState.CreateWriter(
                    client, "historical_1", order, 2, allocator, ephemeral: true);
                var key = new FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference
                {
                    referenceBatch = batch.Data.EventBatchData,
                    RowIndex = 0
                };
                await first.Tree.Upsert(key, new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinWeight(1));
                await second.Tree.Upsert(key, new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinWeight(1));
                Assert.True((await first.Tree.GetValue(key)).found);
                Assert.True((await second.Tree.GetValue(key)).found);

                var replacement = new StagedTree(order, 2, "historical");
                await replacement.InitializeAsync(client, allocator);
                Assert.False(replacement.Active);
                Assert.False(replacement.HasActiveData);
                Assert.False((await first.Tree.GetValue(key)).found);
                Assert.False((await second.Tree.GetValue(key)).found);
            }
            finally
            {
                batch.Return();
            }
        }

        [Fact]
        public async Task InitializeOrRestoreWaitsForCanceledWorkerCleanup()
        {
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancellationObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseCleanup = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, _, writer) =>
                {
                    entered.TrySetResult();
                    try
                    {
                        await Task.Delay(Timeout.Infinite, writer.CancellationToken);
                    }
                    finally
                    {
                        cancellationObserved.TrySetResult();
                        await releaseCleanup.Task;
                    }
                });
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1;
            var batch = CreateBatch(new[] { (1L, "cleanup", 1) });
            Task? restore = null;
            Task? worker = null;
            CancellationTokenSource? drainCts = null;
            try
            {
                Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                await Drain(routed!, new Dictionary<(long, string, uint), long>());
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                worker = coordinator.GetStaged(0).DrainTask!;
                drainCts = coordinator.GetStaged(0).DrainCts;
                restore = coordinator.InitializeOrRestore(
                    _stateManager!.GetOrCreateClient($"cleanup_{Guid.NewGuid():N}"),
                    GlobalMemoryManager.Instance,
                    _streamMetrics!.GetOrCreateVertexMeter($"cleanup_{Guid.NewGuid():N}", () => ""));
                await cancellationObserved.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(worker.IsCompleted);
                Assert.False(restore.IsCompleted, "Restore returned before canceled worker cleanup was released");
                releaseCleanup.TrySetResult();
                await restore.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(worker.IsCompleted);
            }
            finally
            {
                releaseCleanup.TrySetResult();
                try { drainCts?.Cancel(); } catch (ObjectDisposedException) { }
                if (restore != null)
                {
                    try { await restore.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                }
                if (worker != null)
                {
                    try { await worker.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                }
                batch.Return();
            }
        }

        [Fact]
        public async Task ShouldBypassRoundTriggersIndependentlyPerInputStateAndAcquireLockDiscoversSiblingFault()
        {
            var input0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseInput0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var input1SeekEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var failInput1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var rawClient = _stateManager!.GetOrCreateClient($"op_{Guid.NewGuid():N}");
            var faultingClient = new FaultingClearStateManagerClient(rawClient)
            {
                SeekFirstGate = async treeName =>
                {
                    if (treeName.StartsWith("ind_1_", StringComparison.Ordinal))
                    {
                        input1SeekEntered.TrySetResult();
                        await failInput1.Task;
                    }
                }
            };

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "ind_0"),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "ind_1"),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "ind_2")
                },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (input, _, writer) =>
                {
                    if (input == 0)
                    {
                        input0Entered.TrySetResult();
                        await releaseInput0.Task.WaitAsync(writer.CancellationToken);
                    }
                });
            await coordinator.InitializeOrRestore(
                faultingClient,
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"v_{Guid.NewGuid():N}", () => ""));

            var dummy = CreateBatch(new[] { (1L, "r", 1) });
            try
            {
                var round0 = new[] { new RoundMessage<StreamEventBatch>(0, dummy) };
                var round1 = new[] { new RoundMessage<StreamEventBatch>(1, dummy) };
                Assert.False(coordinator.ShouldBypassRound(round0));
                Assert.False(coordinator.ShouldBypassRound(round1));

                // 1. Tier-2 buffering on input 0 ONLY (StageEveryBatchOverride == false)
                coordinator.RecordPrimaryBatch(0, rowCount: 100, leafHits: 50, primaryCacheMissesDelta: 0, wasBuffering: false, hitByteCeiling: false);
                Assert.True(coordinator.IsBuffering(0));
                Assert.True(coordinator.ShouldBypassRound(round0));
                Assert.False(coordinator.ShouldBypassRound(round1));

                // 2. Natural Tier-3 activation on input 0 ONLY
                coordinator.RecordPrimaryBatch(0, rowCount: 20_000, leafHits: 4_000, primaryCacheMissesDelta: 2_500, wasBuffering: true, hitByteCeiling: false);
                Assert.True(coordinator.TryRoute(0, dummy, 0, out var buf0));
                await Drain(buf0!, new Dictionary<(long, string, uint), long>());
                await Drain(coordinator.FlushAll(), new Dictionary<(long, string, uint), long>());
                coordinator.GetDefer(0).ExitBuffering();
                Assert.False(coordinator.IsBuffering(0));
                Assert.True(coordinator.IsStagedActive(0));
                Assert.True(coordinator.ShouldBypassRound(round0));
                Assert.False(coordinator.ShouldBypassRound(round1));

                // 3. AcquireL1LockAndDrain parked on _l1Lock (held by input 0) discovers sibling input 1 fault WITHOUT input 0 releasing _l1Lock
                coordinator.StagedTreeMinSwapBytesOverride = 1;
                Assert.True(coordinator.TryRoute(0, dummy, 0, out var stg0));
                await Drain(stg0!, new Dictionary<(long, string, uint), long>());
                await input0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                // Active drain bypasses round for ALL inputs
                Assert.True(coordinator.ShouldBypassRound(round1));

                // Start sibling input 1 drainer; it pauses in SeekFirst BEFORE acquiring _l1Lock
                coordinator.StageEveryBatchOverride = true;
                Assert.True(coordinator.TryRoute(1, dummy, 0, out var stg1));
                await Drain(stg1!, new Dictionary<(long, string, uint), long>());
                coordinator.StageEveryBatchOverride = false;
                await input1SeekEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Park input 2 inside AcquireL1LockAndDrain while input 0 still holds _l1Lock
                var waitEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                coordinator.WaitDrainChannelHookForTests = () => waitEntered.TrySetResult();
                Assert.True(coordinator.TryRoute(2, dummy, 0, out var direct2));
                var direct2Task = Drain(direct2!, new Dictionary<(long, string, uint), long>());
                await waitEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Fault input 1 while input 0 STILL holds _l1Lock -> AcquireL1LockAndDrain must wake and throw immediately
                failInput1.TrySetException(new InvalidOperationException("Sibling fault while input 2 parked on L1 lock"));
                var err = await Assert.ThrowsAsync<InvalidOperationException>(() => direct2Task.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Contains("Sibling fault while input 2 parked on L1 lock", err.ToString());
                Assert.False(releaseInput0.Task.IsCompleted, "Input 0 must still hold _l1Lock when AcquireL1LockAndDrain surfaces sibling fault");
            }
            finally
            {
                failInput1.TrySetResult();
                releaseInput0.TrySetResult();
                dummy.Return();
            }
        }

        [Fact]
        public async Task SingleInputCoordinatorDisposeReleasesPendingTier2Memory()
        {
            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var coordinator = await CreateSingleInputCoordinator(
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));

            coordinator.StagedTreeBufferingOverride = false;
            coordinator.DeferEveryBatchOverride = true;

            var batch = CreateBatch(new[] { (1L, "pending_" + new string('m', 64), 1) }, allocator: tracker);
            try
            {
                Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                await Drain(routed!, new Dictionary<(long, string, uint), long>());
            }
            finally
            {
                batch.Return();
            }

            Assert.True(coordinator.HasDeferredRows);
            Assert.True(tracker.ActiveBytes > 0);

            await coordinator.DisposeAsync();
            Assert.False(coordinator.HasDeferredRows);
            Assert.Equal(0L, tracker.ActiveBytes);
        }

        [Fact]
        public async Task StagedSupportedFalseRefusesTier3EvenWithOverrides()
        {
            var client = _stateManager!.GetOrCreateClient($"op_unsupported_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_unsupported_{Guid.NewGuid():N}", () => "");
            var observed = new List<int>();
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int>(), 0, "unused_stg") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                (id, msg, _) =>
                {
                    observed.Add(msg.Data.Count);
                    return PassThroughDirect(id, msg, 0);
                },
                (_, _, _) => throw new InvalidOperationException("Chunk drain must not run when stagedSupported is false."),
                stagedSupported: false);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.DeferEveryBatchOverride = true;
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);

            Assert.False(coordinator.IsStagedEnabled);
            coordinator.RecordPrimaryBatch(0, 200, 180, 2000, wasBuffering: true, hitByteCeiling: true);
            Assert.False(coordinator.ShouldEscalate(0));

            var batch = CreateBatch(new[] { (1L, "v1", 1) });
            try
            {
                Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                await Drain(routed!, new Dictionary<(long, string, uint), long>());
            }
            finally
            {
                batch.Return();
            }

            Assert.True(coordinator.HasDeferredRows);
            Assert.False(coordinator.IsStagedActive(0));
            Assert.Equal(0, coordinator.StagedSwapsCount);

            var outRows = new Dictionary<(long, string, uint), long>();
            await Drain(coordinator.FlushAll(), outRows);
            Assert.Single(observed);
            Assert.Equal(1, observed[0]);
            Assert.False(coordinator.IsStagedActive(0));
            Assert.False(client.StateExists("unused_stg_0"));
            Assert.False(client.StateExists("unused_stg_beps_pages_0"));
        }

        [Fact]
        public async Task FailedInlineRootSpillBlocksCheckpointInsteadOfSilentDataLoss()
        {
            // F6 regression: an inline root flush failure after detaching live batches must set _aborted=true.
            var innerClient = _stateManager!.GetOrCreateClient($"op_f6_fail_{Guid.NewGuid():N}");
            var faultingClient = new FaultingClearStateManagerClient(innerClient);
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_f6_fail_{Guid.NewGuid():N}", () => "");

            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "f6_stg") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));

            await coordinator.InitializeOrRestore(faultingClient, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            faultingClient.ThrowOnNextStore = true;
            var batch = CreateBatch(new[] { (1L, "payload_that_triggers_inline_spill_failure", 1), (2L, "second_row_payload", 1) });
            try
            {
                Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                await Assert.ThrowsAsync<IOException>(() => Drain(routed!, new Dictionary<(long, string, uint), long>()));
            }
            finally
            {
                batch.Return();
            }

            // Checkpoint MUST be blocked rather than silently succeeding with lost batches!
            Assert.Throws<InvalidOperationException>(() => coordinator.EnsureFlushedForCheckpoint());
        }

        [Fact]
        public async Task RestoreWithoutReescalationClearsHistoricalBEpsilonPageStores()
        {
            // F12.5 regression: orphaned direct FileCache pages in BOTH {prefix}_beps_pages_0/_1 must be cleared on restore.
            var client = _stateManager!.GetOrCreateClient($"op_f12_restore_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_f12_restore_{Guid.NewGuid():N}", () => "");

            // Simulate orphaned direct temp FileCache pages surviving from a crashed previous generation (without calling FlushAll/DisposeAsync).
            var orphan0 = await BEpsilonTreeStage.OpenBufferStoreAsync(client, "hist_stg_beps_pages_0", new List<int> { 0 }, 2, GlobalMemoryManager.Instance);
            var orphan1 = await BEpsilonTreeStage.OpenBufferStoreAsync(client, "hist_stg_beps_pages_1", new List<int> { 0 }, 2, GlobalMemoryManager.Instance);

            long SeedDirectPage(MultiJoinTreeWriter w, long keyVal)
            {
                IMemoryAllocator alloc = GlobalMemoryManager.Instance;
                var c0 = Column.Create(alloc);
                var c1 = Column.Create(alloc);
                c0.Add(new Int64Value(keyVal));
                c1.Add(new StringValue("orphaned_page"));
                var keys = new FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer(2, new EventBatchData(new IColumn[] { c0, c1 }), 1);
                var wMem = alloc.AllocateMemory(sizeof(int));
                System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(wMem.Span)[0] = 1;
                var vals = new MultiJoinWeightContainer(wMem, 1, alloc);
                return w.Staging.StoreBufferPageDirect(keys, vals);
            }

            long p0 = SeedDirectPage(orphan0, 1L);
            long p1 = SeedDirectPage(orphan1, 2L);
            Assert.True(client.StateExists("hist_stg_beps_pages_0"));
            Assert.True(client.StateExists("hist_stg_beps_pages_1"));

            // Restoring a fresh coordinator that stays in Tier-1 must call Tree.Clear() on BOTH _beps_pages_0 and _1, freeing p0 & p1.
            await using var second = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "hist_stg") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));
            await second.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);

            // Both orphaned temp FileCache pages must now be gone (reading them throws "Segment not found").
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await orphan0.Staging.ReadAndFreeBufferPageDirectAsync(p0));
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await orphan1.Staging.ReadAndFreeBufferPageDirectAsync(p1));
        }

        [Fact]
        public async Task SeparateTier2IterationsFlushesOnIterationChangeWithoutMerging()
        {
            var client = _stateManager!.GetOrCreateClient($"op_sep_iter_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_sep_iter_{Guid.NewGuid():N}", () => "");
            var seenBatchIterations = new List<uint[]>();
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int>() { 0 }, 2, "sep_stg") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                (id, msg, _) =>
                {
                    seenBatchIterations.Add(msg.Data.Iterations.Span.ToArray());
                    return PassThroughDirect(id, msg, 0);
                },
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)),
                separateTier2Iterations: true);
            coordinator.StagedTreeBufferingOverride = false;
            coordinator.DeferEveryBatchOverride = true;
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);

            var b0a = CreateBatch(new[] { (1L, "a", 1) }, iteration: 0);
            var b0b = CreateBatch(new[] { (2L, "b", 1) }, iteration: 0);
            var b1 = CreateBatch(new[] { (3L, "c", 1) }, iteration: 1);
            var b2 = CreateBatch(new[] { (4L, "d", 1) }, iteration: 2);
            var output = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b0a, 0, out var r0a));
                await Drain(r0a!, output);
                Assert.True(coordinator.TryRoute(0, b0b, 0, out var r0b));
                await Drain(r0b!, output);
                Assert.Empty(seenBatchIterations); // Both iter=0 batches coalesced in Tier-2

                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, output);
                Assert.Single(seenBatchIterations);
                Assert.Equal(new uint[] { 0u, 0u }, seenBatchIterations[0]);

                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                await Drain(r2!, output);
                Assert.Equal(2, seenBatchIterations.Count);
                Assert.Equal(new uint[] { 1u }, seenBatchIterations[1]);

                await Drain(coordinator.FlushAll(), output);
                Assert.Equal(3, seenBatchIterations.Count);
                Assert.Equal(new uint[] { 2u }, seenBatchIterations[2]);
            }
            finally
            {
                b0a.Return();
                b0b.Return();
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task SeparateTier2IterationsEscalatingOnFlushRoutesIncomingCorrectly()
        {
            var client = _stateManager!.GetOrCreateClient($"op_sep_iter_esc_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_sep_iter_esc_{Guid.NewGuid():N}", () => "");
            StagedTreeCoordinator? coordinator = null;
            bool escalateOnNextDirect = false;
            var directIterations = new List<uint>();
            var stagedChunkKeys = new List<long>();
            coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int>() { 0 }, 2, "sepesc_stg") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                (id, msg, _) =>
                {
                    directIterations.Add(msg.Data.Iterations[0]);
                    if (escalateOnNextDirect)
                    {
                        escalateOnNextDirect = false;
                        coordinator!.RecordPrimaryBatch(0, 200, 180, 1500, wasBuffering: true, hitByteCeiling: true);
                    }
                    return PassThroughDirect(id, msg, 0);
                },
                async (_, chunk, writer) =>
                {
                    var c0 = chunk.EventBatchData.Columns[0];
                    for (int i = 0; i < chunk.Count; i++)
                    {
                        stagedChunkKeys.Add(c0.GetValueAt(i, default).AsLong);
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                separateTier2Iterations: true);
            await using var _ = coordinator;
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1024 * 1024;
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);

            // Latch Tier-2 buffering via low density signal
            coordinator.RecordPrimaryBatch(0, 100, 90, 0, wasBuffering: false, hitByteCeiling: false);
            Assert.True(coordinator.IsBuffering(0));

            // Subcase A: Tier-2 has iter=0; iter=1 arrives and triggers flush that escalates -> iter=1 must NOT stage, clears escalation and runs direct
            var b0 = CreateBatch(new[] { (1L, "a", 1) }, iteration: 0);
            var b1 = CreateBatch(new[] { (2L, "b", 1) }, iteration: 1);
            var output = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b0, 0, out var r0));
                await Drain(r0!, output);
                escalateOnNextDirect = true;
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, output);
                Assert.Equal(new uint[] { 0u, 1u }, directIterations);
                Assert.False(coordinator.IsStagedActive(0));
                Assert.False(coordinator.HasDeferredRows);

                // Subcase B: Tier-2 has iter=1; iter=0 arrives and triggers flush that escalates -> iter=0 must stage cleanly (Tier-2 stays empty)
                directIterations.Clear();
                var b1b = CreateBatch(new[] { (3L, "c", 1) }, iteration: 1);
                var b0b = CreateBatch(new[] { (4L, "d", 1) }, iteration: 0);
                try
                {
                    Assert.True(coordinator.TryRoute(0, b1b, 0, out var r1b));
                    await Drain(r1b!, output);
                    escalateOnNextDirect = true;
                    Assert.True(coordinator.TryRoute(0, b0b, 0, out var r0b));
                    await Drain(r0b!, output);
                    Assert.Single(directIterations);
                    Assert.Equal(1u, directIterations[0]);
                    Assert.True(coordinator.IsStagedActive(0));
                    Assert.False(coordinator.GetDefer(0).HasPending);
                    Assert.True(coordinator.GetStaged(0).HasActiveData);

                    await Drain(coordinator.FlushAll(), output);
                    Assert.Single(stagedChunkKeys);
                    Assert.Equal(4L, stagedChunkKeys[0]);
                }
                finally
                {
                    b1b.Return();
                    b0b.Return();
                }
            }
            finally
            {
                b0.Return();
                b1.Return();
            }
        }

        [Fact]
        public async Task EarlyStopDuringRoutedBufferBatchOrFlushAllAndProcessBlocksCheckpoint()
        {
            var client = _stateManager!.GetOrCreateClient($"op_early_routed_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_early_routed_{Guid.NewGuid():N}", () => "");
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int>() { 0 }, 2, "er_stg") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)),
                separateTier2Iterations: true);
            coordinator.StagedTreeBufferingOverride = false;
            coordinator.DeferEveryBatchOverride = true;
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);

            // Buffer two batches with iter=0, then receive iter=1 which triggers FlushPendingSide before adding iter=1;
            // breaking out after the first yielded batch must latch _aborted and reject checkpointing.
            var b0 = CreateBatch(new[] { (1L, "a", 1) }, iteration: 0);
            var b1 = CreateBatch(new[] { (2L, "b", 1) }, iteration: 1);
            try
            {
                Assert.True(coordinator.TryRoute(0, b0, 0, out var r0));
                await Drain(r0!, new Dictionary<(long, string, uint), long>());

                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                int seen = 0;
                await foreach (var part in r1!)
                {
                    part.Rent(1);
                    part.Return();
                    seen++;
                    break;
                }
                Assert.Equal(1, seen);
            }
            finally
            {
                b0.Return();
                b1.Return();
            }

            await Drain(coordinator.FlushAll(), new Dictionary<(long, string, uint), long>());
            var ex = Assert.Throws<InvalidOperationException>(() => coordinator.EnsureFlushedForCheckpoint());
            Assert.Contains("aborted", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        private sealed class FaultingClearStateManagerClient : IStateManagerClient
        {
            private readonly IStateManagerClient _inner;
            public volatile bool ThrowOnNextClear;
            public volatile bool ThrowOnNextStore;
            public Func<string, Task>? SeekFirstGate;
            public Action<string>? StoreDirectGate;

            public FaultingClearStateManagerClient(IStateManagerClient inner) => _inner = inner;

            public IStateManagerClient GetChildManager(string name) => new FaultingClearStateManagerClient(_inner.GetChildManager(name))
            {
                SeekFirstGate = SeekFirstGate,
                StoreDirectGate = StoreDirectGate
            };

            public bool StateExists(string name) => _inner.StateExists(name);

            public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V> => _inner.GetOrCreateTree(name, options);

            public async ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateEphemeralTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
            {
                var tree = await _inner.GetOrCreateEphemeralTree(name, options);
                return new FaultingClearTree<K, V, TKeyContainer, TValueContainer>(tree, this, name);
            }

            public ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name) => _inner.GetOrCreateObjectStateAsync<T>(name);
            public ValueTask<IAppendTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateAppendTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V> => _inner.GetOrCreateAppendTree(name, options);
            public ValueTask<IFlowtideQueue<V, TValueContainer>> GetOrCreateQueue<V, TValueContainer>(string name, FlowtideQueueOptions<V, TValueContainer> options)
                where TValueContainer : IValueContainer<V> => _inner.GetOrCreateQueue(name, options);
        }

        private sealed class FaultingClearTree<K, V, TKeyContainer, TValueContainer>
            : IBPlusTree<K, V, TKeyContainer, TValueContainer>,
              IBPlusTreeKeyRouter<K>,
              IBPlusTreeStaging<K, V, TKeyContainer, TValueContainer>
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            private readonly IBPlusTree<K, V, TKeyContainer, TValueContainer> _inner;
            private readonly FaultingClearStateManagerClient _owner;
            private readonly string _name;

            public FaultingClearTree(IBPlusTree<K, V, TKeyContainer, TValueContainer> inner, FaultingClearStateManagerClient owner, string name)
            {
                _inner = inner;
                _owner = owner;
                _name = name;
            }

            public long CacheMisses => _inner.CacheMisses;
            public ValueTask Upsert(in K key, in V value) => _inner.Upsert(in key, in value);
            public ValueTask Delete(in K key) => _inner.Delete(in key);
            public ValueTask<GenericWriteOperation> RMWNoResult(in K key, in V? value, in GenericWriteFunction<V> function) => _inner.RMWNoResult(in key, in value, in function);
            public ValueTask<(GenericWriteOperation operation, V? result)> RMW(in K key, in V? value, in GenericWriteFunction<V> function) => _inner.RMW(in key, in value, in function);
            public ValueTask<TResult> ReadValue<TState, TResult>(in K key, TState state, Func<TState, bool, V?, TResult> reader) => _inner.ReadValue(in key, state, reader);
            public ValueTask<TResult> ReadValue<TResult>(in K key, Func<bool, V?, TResult> reader) => _inner.ReadValue(in key, reader);
            public ValueTask<TResult> ReadKey<TState, TResult>(in K key, TState state, Func<TState, bool, K?, TResult> reader) => _inner.ReadKey(in key, state, reader);
            public ValueTask<TResult> ReadKey<TResult>(in K key, Func<bool, K?, TResult> reader) => _inner.ReadKey(in key, reader);
            public ValueTask<TKeyContainer> GetLastKeyAsync() => _inner.GetLastKeyAsync();
            public IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer> CreateIterator() =>
                _owner.SeekFirstGate != null
                    ? new GatedSeekIterator<K, V, TKeyContainer, TValueContainer>(_inner.CreateIterator(), _owner.SeekFirstGate, _name)
                    : _inner.CreateIterator();
            public IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer> CreateBackwardIterator() => _inner.CreateBackwardIterator();
            public Task<string> Print() => _inner.Print();
            public ValueTask Commit() => _inner.Commit();
            public ValueTask Clear()
            {
                if (_owner.ThrowOnNextClear)
                {
                    _owner.ThrowOnNextClear = false;
                    throw new IOException("Injected ClearDraining failure");
                }
                return _inner.Clear();
            }
            public IBplusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer> CreateBulkSearcher<TComparer>(TComparer comparer) where TComparer : IBplusTreeComparer<K, TKeyContainer> => _inner.CreateBulkSearcher(comparer);
            public IBplusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer> CreateFirstMatchBulkSearcher<TComparer>(TComparer comparer) where TComparer : IBplusTreeComparer<K, TKeyContainer> => _inner.CreateFirstMatchBulkSearcher(comparer);
            public IBPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer> CreateBulkInserter() => _inner.CreateBulkInserter();
            public bool TryRouteSingleLevelBatchFromCache(
                long nodeId,
                ReadOnlySpan<(K BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren,
                out long resolvedNodeId,
                out int depth,
                out int childCount,
                out long missingPageId)
                => ((IBPlusTreeKeyRouter<K>)_inner).TryRouteSingleLevelBatchFromCache(nodeId, inputSlices, outputSlices, orderedChildren, out resolvedNodeId, out depth, out childCount, out missingPageId);
            public ValueTask WarmRoutingNodeAsync(long pageId)
                => ((IBPlusTreeKeyRouter<K>)_inner).WarmRoutingNodeAsync(pageId);
            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(K BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null) => ((IBPlusTreeKeyRouter<K>)_inner).RouteSingleLevelBatchAsync(nodeId, inputSlices, outputSlices, orderedChildren);
            public long StoreBufferPageDirect(TKeyContainer keys, TValueContainer values)
            {
                if (_owner.StoreDirectGate != null)
                {
                    try
                    {
                        _owner.StoreDirectGate(_name);
                    }
                    catch
                    {
                        keys.Dispose();
                        values.Dispose();
                        throw;
                    }
                }
                if (_owner.ThrowOnNextStore)
                {
                    _owner.ThrowOnNextStore = false;
                    keys.Dispose();
                    values.Dispose();
                    throw new IOException("Injected StoreBufferPageDirect failure");
                }
                return ((IBPlusTreeStaging<K, V, TKeyContainer, TValueContainer>)_inner).StoreBufferPageDirect(keys, values);
            }
            public async ValueTask<BPlusTreeBufferPage<K, V, TKeyContainer, TValueContainer>> ReadAndFreeBufferPageDirectAsync(long pageId)
            {
                if (_owner.SeekFirstGate != null)
                {
                    await _owner.SeekFirstGate(_name);
                }
                return await ((IBPlusTreeStaging<K, V, TKeyContainer, TValueContainer>)_inner).ReadAndFreeBufferPageDirectAsync(pageId);
            }
            public void FreeBufferPageDirect(long pageId) => ((IBPlusTreeStaging<K, V, TKeyContainer, TValueContainer>)_inner).FreeBufferPageDirect(pageId);
        }

        private sealed class GatedSeekIterator<K, V, TKeyContainer, TValueContainer> : IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer>
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            private readonly IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer> _inner;
            private readonly Func<string, Task> _gate;
            private readonly string _name;

            public GatedSeekIterator(IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer> inner, Func<string, Task> gate, string name)
            {
                _inner = inner;
                _gate = gate;
                _name = name;
            }

            public ValueTask Seek(in K key, in IBplusTreeComparer<K, TKeyContainer>? searchComparer = null) => _inner.Seek(in key, in searchComparer);
            public void CloneSeekResultTo(IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer> other) => _inner.CloneSeekResultTo(other);
            public async ValueTask SeekFirst()
            {
                await _gate(_name);
                await _inner.SeekFirst();
            }
            public void Reset() => _inner.Reset();
            public IAsyncEnumerator<IBPlusTreePageIterator<K, V, TKeyContainer, TValueContainer>> GetAsyncEnumerator(CancellationToken cancellationToken = default) => _inner.GetAsyncEnumerator(cancellationToken);
            public void Dispose() => _inner.Dispose();
        }

        private sealed class CompletionGateChannel : Channel<StreamEventBatch>
        {
            public CompletionGateChannel(Channel<StreamEventBatch> inner, Action onFirstCompletionRead)
            {
                Reader = new CompletionGateReader(inner.Reader, onFirstCompletionRead);
                Writer = inner.Writer;
            }
        }

        private sealed class CompletionGateReader : ChannelReader<StreamEventBatch>
        {
            private readonly ChannelReader<StreamEventBatch> _inner;
            private Action? _gate;

            public CompletionGateReader(ChannelReader<StreamEventBatch> inner, Action gate)
            {
                _inner = inner;
                _gate = gate;
            }

            public override Task Completion
            {
                get
                {
                    Interlocked.Exchange(ref _gate, null)?.Invoke();
                    return _inner.Completion;
                }
            }

            public override bool TryRead(out StreamEventBatch item) => _inner.TryRead(out item!);

            public override ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken = default)
                => _inner.WaitToReadAsync(cancellationToken);
        }

        private sealed class TrackingMemoryAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private long _activeBytes;

            public long ActiveBytes => Volatile.Read(ref _activeBytes);

            public TrackingMemoryAllocator(IMemoryAllocator inner) => _inner = inner;

            public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => Interlocked.Add(ref _activeBytes, size);
            public void RegisterFreeToMetrics(int size) => Interlocked.Add(ref _activeBytes, -size);
        }

        [Fact]
        public async Task StageBatchThrowsImmediatelyWhenCanceledDuringBackpressure()
        {
            // F19 red test: canceling vertexCancellation while StageBatch waits on backpressure must throw OCE immediately (no 100% CPU spin).
            var enteredChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var vertexCts = new CancellationTokenSource();

            var client = _stateManager!.GetOrCreateClient($"op_f19_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_f19_{Guid.NewGuid():N}", () => "");
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "f19_stg") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    enteredChunk.TrySetResult();
                    await releaseChunk.Task;
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                });
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics, vertexCts.Token);

            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;
            coordinator.StagedTreeMaxBytesOverride = 256;

            var b1 = CreateBatch(Enumerable.Range(0, 64).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(100, 64).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var b3 = CreateBatch(Enumerable.Range(200, 64).Select(i => ((long)i, $"v_{i}", 1)).ToList());

            try
            {
                // First batch triggers flush + starts drainer, which parks inside _processChunk holding _inFlightBytes > 256B.
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, new Dictionary<(long, string, uint), long>());
                await enteredChunk.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // Second batch enters backpressure wait immediately while chunk 1 is paused; cancel vertexCts and assert OCE promptly.
                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                var drainTask = Task.Run(async () => await Drain(r2!, new Dictionary<(long, string, uint), long>()));

                vertexCts.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => drainTask.WaitAsync(TimeSpan.FromSeconds(3)));
            }
            finally
            {
                releaseChunk.TrySetResult();
                b1.Return();
                b2.Return();
                b3.Return();
            }
        }

        [Fact]
        public async Task RoutingColdInternalNodeDoesNotHoldL1LockAcrossStorageIo()
        {
            // F39 red test: routing a root flush when an internal node is uncached must not hold _l1Lock across cold storage I/O.
            var client = _stateManager!.GetOrCreateClient($"op_f39_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_f39_{Guid.NewGuid():N}", () => "");

            var ioEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseIo = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var router = new GatedColdKeyRouter(ioEntered, releaseIo);

            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "f39_stg") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            var b1 = CreateBatch(Enumerable.Range(0, 32).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                var flushTask = Task.Run(async () => await Drain(r1!, new Dictionary<(long, string, uint), long>()));
                await ioEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // While cold routing I/O is paused, _l1Lock MUST NOT be held.
                var l1LockField = typeof(StagedTreeCoordinator).GetField("_l1Lock", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
                var l1Lock = (SemaphoreSlim)l1LockField.GetValue(coordinator)!;
                bool freeDuringIo = l1Lock.Wait(0);
                if (freeDuringIo)
                {
                    l1Lock.Release();
                }
                releaseIo.TrySetResult();
                await flushTask.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.True(freeDuringIo, "_l1Lock was held across cold internal-node storage I/O during root routing.");
            }
            finally
            {
                releaseIo.TrySetResult();
                b1.Return();
            }
        }

        private sealed class GatedColdKeyRouter : FlowtideDotNet.Storage.Tree.Internal.IBPlusTreeKeyRouter<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference>
        {
            private readonly TaskCompletionSource _ioEntered;
            private readonly TaskCompletionSource _releaseIo;
            private bool _warmed;

            public GatedColdKeyRouter(TaskCompletionSource ioEntered, TaskCompletionSource releaseIo)
            {
                _ioEntered = ioEntered;
                _releaseIo = releaseIo;
            }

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
                outputSlices.Clear();
                orderedChildren?.Clear();
                resolvedNodeId = 1;
                if (!_warmed)
                {
                    depth = 0;
                    childCount = 0;
                    missingPageId = 1;
                    return false;
                }
                orderedChildren?.Add(10);
                for (int i = 0; i < inputSlices.Length; i++)
                {
                    outputSlices.Add((i, 10, -1, 0, inputSlices[i].Length));
                }
                depth = 2;
                childCount = 1;
                missingPageId = -1;
                return true;
            }

            public async ValueTask WarmRoutingNodeAsync(long pageId)
            {
                _ioEntered.TrySetResult();
                await _releaseIo.Task;
                _warmed = true;
            }

            public async ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                if (!_warmed)
                {
                    await WarmRoutingNodeAsync(nodeId);
                }
                TryRouteSingleLevelBatchFromCache(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int childCount, out _);
                return (resolved, depth, childCount);
            }
        }

        [Fact]
        public async Task FlushBEpsilonRoot_KeyRouterAlignmentWait0FallbackAndNegativeBeforePositiveDelivery()
        {
            // F5 + F21 + F26: exercises SetKeyRouter + alignChunksToKeyOrder + non-blocking l1Lock.Wait(0) direct fallback
            // delivering -1 ahead of +1 across flushes, verifying exact final Z-set and zero leaks.
            var client = _stateManager!.GetOrCreateClient($"op_f5_align_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_f5_align_{Guid.NewGuid():N}", () => "");

            var enteredChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int chunkCalls = 0;

            var ioEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseIo = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            releaseIo.TrySetResult();
            var router = new GatedColdKeyRouter(ioEntered, releaseIo);

            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "f5_align", alignChunksToKeyOrder: true) },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    if (Interlocked.Increment(ref chunkCalls) == 1)
                    {
                        enteredChunk1.TrySetResult();
                        await releaseChunk1.Task;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                });
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            var b1 = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)i, $"v_{i}", -1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            try
            {
                // Flush 1 routes via key router and starts drainer; drainer parks in chunk 1 holding _l1Lock.
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await enteredChunk1.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // Flush 2 sees _l1Lock held -> Wait(0) returns false -> takes DirectLeafFallback without stalling.
                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                await Drain(r2!, totals);

                releaseChunk1.TrySetResult();
                await Drain(coordinator.FlushAll(), totals);

                // Every +1 canceled cleanly with its -1 despite Wait(0) direct fallback.
                Assert.Empty(totals);
                coordinator.EnsureFlushedForCheckpoint();
            }
            finally
            {
                releaseChunk1.TrySetResult();
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task FlushBEpsilonRoot_EarlyExitObservesFaultedSpillTaskAndBlocksCheckpoint()
        {
            // F18 + F53 + F21: early consumer exit while a background spillTask has ALREADY faulted
            // (spillCompleted == false && spillTask.IsFaulted == true) must latch _aborted,
            // refuse EnsureFlushedForCheckpoint(), observe the faulted spillTask (0 UnobservedTaskException),
            // and dispose cleanly with zero leaks.
            var innerClient = _stateManager!.GetOrCreateClient($"op_f18_spill_{Guid.NewGuid():N}");
            var faultingClient = new FaultingClearStateManagerClient(innerClient);
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_f18_spill_{Guid.NewGuid():N}", () => "");

            var drainerActive = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var allowChunk1Emit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var holdDrainer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var spillEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSpillToFail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var unobservedExceptions = new List<Exception>();
            EventHandler<UnobservedTaskExceptionEventArgs> unobservedHandler = (_, e) =>
            {
                if (e.Exception.Flatten().InnerExceptions.Any(ex => ex is IOException io && io.Message.Contains("Injected F18 background spill failure")))
                {
                    lock (unobservedExceptions)
                    {
                        unobservedExceptions.Add(e.Exception);
                    }
                }
            };
            TaskScheduler.UnobservedTaskException += unobservedHandler;

            var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "f18_spill") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    // Signal drainer is active (_drainingCount == 1), then wait until Flush 2's spillTask has entered
                    // before writing chunk 1 so chunk 1 is yielded from INSIDE FlushBEpsilonRootAsync's spill loop.
                    drainerActive.TrySetResult();
                    await allowChunk1Emit.Task;
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                    await holdDrainer.Task;
                });

            var b1 = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(100, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            try
            {
                await coordinator.InitializeOrRestore(faultingClient, GlobalMemoryManager.Instance, metrics);
                coordinator.StagedTreeBufferingOverride = true;
                coordinator.StageEveryBatchOverride = true;
                coordinator.StagedTreeMinSwapBytesOverride = 64;

                // Flush 1 starts the background drainer (_drainingCount becomes 1) without putting anything in DrainChannel yet.
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, new Dictionary<(long, string, uint), long>());
                await drainerActive.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // Arm gated fault for Flush 2's background spill task.
                faultingClient.StoreDirectGate = _ =>
                {
                    spillEntered.TrySetResult();
                    // Release chunk 1 only once spillTask is running so FlushBEpsilonRootAsync yields chunk 1 mid-spill.
                    allowChunk1Emit.TrySetResult();
                    releaseSpillToFail.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
                    throw new IOException("Injected F18 background spill failure");
                };

                await TriggerFaultedSpillAndEarlyExitAsync(coordinator, b2, spillEntered, releaseSpillToFail);

                // Early exit MUST retain the unfinished/faulted spillTask in _pendingSpillTasks, latch _aborted,
                // refuse checkpoint, and observe spillTask's exception (0 UnobservedTaskException after GC).
                Assert.NotNull(coordinator.LastPendingSpillTaskForTests);
                Assert.True(coordinator.IsAbortedForTests, "Expected early exit during faulted spillTask to latch _aborted.");
                var checkpointEx = Assert.Throws<InvalidOperationException>(() => coordinator.EnsureFlushedForCheckpoint());
                Assert.Contains("aborted", checkpointEx.Message, StringComparison.OrdinalIgnoreCase);

                holdDrainer.TrySetResult();
                await coordinator.DisposeAsync();

                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                lock (unobservedExceptions)
                {
                    Assert.Empty(unobservedExceptions);
                }
            }
            finally
            {
                TaskScheduler.UnobservedTaskException -= unobservedHandler;
                allowChunk1Emit.TrySetResult();
                holdDrainer.TrySetResult();
                releaseSpillToFail.TrySetResult();
                await coordinator.DisposeAsync();
                b1.Return();
                b2.Return();
            }
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
        private static async Task TriggerFaultedSpillAndEarlyExitAsync(
            StagedTreeCoordinator coordinator,
            StreamEventBatch batch,
            TaskCompletionSource spillEntered,
            TaskCompletionSource releaseSpillToFail)
        {
            Assert.True(coordinator.TryRoute(0, batch, 0, out var r2));
            await using var enumerator = r2!.GetAsyncEnumerator();
            // FlushBEpsilonRootAsync launches spillTask (parked at StoreDirectGate), which releases chunk 1;
            // FlushBEpsilonRootAsync then yields chunk 1 while spillTask is still parked.
            bool yieldedChunk1 = await enumerator.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(yieldedChunk1, "Expected FlushBEpsilonRootAsync to yield ready chunk 1 while background spill is in flight.");

            await spillEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var spillTask = coordinator.LastPendingSpillTaskForTests;
            Assert.NotNull(spillTask);

            // Release spillTask so it faults BEFORE enumerator.DisposeAsync() runs:
            // this hits the exact F18 window (spillCompleted == false && spillTask.IsCompleted && spillTask.IsFaulted).
            // IMPORTANT: do NOT await spillTask directly here (awaiting would observe its exception in test code);
            // wait on IsCompleted via Task.Yield so only production code can observe the faulted Task.
            releaseSpillToFail.TrySetResult();
            using (var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
            {
                while (!spillTask!.IsCompleted)
                {
                    deadline.Token.ThrowIfCancellationRequested();
                    await Task.Yield();
                }
            }
            Assert.True(spillTask!.IsFaulted);
        }

        [Fact]
        public async Task FlushBEpsilonRoot_RoutesColdNodeUnderL1LockWithoutUnlockedWarmWhileDrainerIsActive()
        {
            // When a background drainer is active (_drainingCount > 0) and a cold internal routing node misses cache,
            // FlushBEpsilonRootAsync must NOT release _l1Lock to call WarmKeyRouterNodeAsync concurrently with drainer
            // mutations; instead it suspends inside single-pass RoutePlanAsync while exclusively holding _l1Lock so no
            // competing drainer chunk can execute concurrently and the batch routes into L1 buckets with zero fallbacks.
            var client = _stateManager!.GetOrCreateClient($"op_r2_warm_race_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_r2_warm_race_{Guid.NewGuid():N}", () => "");

            int directWarmCalls = 0;
            int asyncRouteCalls = 0;
            int chunksWhileRoutingSuspended = 0;
            int routingSuspended = 0;
            bool lockHeldDuringAsyncRoute = false;
            var asyncRouteEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseAsyncRoute = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            StagedTreeCoordinator? coordRef = null;

            var router = new CountingColdKeyRouter(
                onDirectWarm: () =>
                {
                    Interlocked.Increment(ref directWarmCalls);
                    return Task.CompletedTask;
                },
                onAsyncRoute: async () =>
                {
                    Interlocked.Increment(ref asyncRouteCalls);
                    if (coordRef != null && !coordRef.L1LockAvailableForTests)
                    {
                        lockHeldDuringAsyncRoute = true;
                    }
                    Volatile.Write(ref routingSuspended, 1);
                    asyncRouteEntered.TrySetResult();
                    try
                    {
                        await releaseAsyncRoute.Task;
                    }
                    finally
                    {
                        Volatile.Write(ref routingSuspended, 0);
                    }
                });

            var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var waitQueued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var chunk2Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int chunkSeq = 0;
            int chunksCompleted = 0;
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "r2_warm_race") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    int seq = Interlocked.Increment(ref chunkSeq);
                    if (seq == 1)
                    {
                        chunk1Entered.TrySetResult();
                        await releaseChunk1.Task;
                    }
                    else if (Volatile.Read(ref routingSuspended) != 0)
                    {
                        Interlocked.Increment(ref chunksWhileRoutingSuspended);
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                    Interlocked.Increment(ref chunksCompleted);
                    if (seq >= 2)
                    {
                        chunk2Done.TrySetResult();
                    }
                },
                rootFlushL1WaitMs: 5000);
            coordRef = coordinator;
            coordinator.OnRootFlushL1WaitQueuedForTests = () => waitQueued.TrySetResult();
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;
            coordinator.StagedTreeDrainPagesOverride = 1; // 8-row chunks so 16-row b1 produces chunk 2 behind chunk 1

            var b1 = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(100, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.True(coordinator.IsStagedDraining(0), "Expected background drainer to be active before cold route.");
                Volatile.Write(ref directWarmCalls, 0);
                Volatile.Write(ref asyncRouteCalls, 0);
                lockHeldDuringAsyncRoute = false;
                router.SetCold();

                // Wait until b2 is actually queued at the head of _l1Lock's FIFO waiter queue before releasing chunk 1,
                // so _l1Lock hands off deterministically to b2 before the drainer can acquire _l1Lock for chunk 2.
                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                var drainTask = Drain(r2!, totals);
                await waitQueued.Task.WaitAsync(TimeSpan.FromSeconds(5));
                releaseChunk1.TrySetResult();

                // Confirm routing actually suspended across the async storage read while holding _l1Lock and blocking chunk 2.
                await asyncRouteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(coordinator.L1LockAvailableForTests, "Expected _l1Lock to remain held while RoutePlanAsync is suspended.");
                Assert.False(drainTask.IsCompleted, "Expected root flush to await suspended cold route.");
                Assert.Equal(1, Volatile.Read(ref chunksCompleted));
                Assert.Equal(0, Volatile.Read(ref chunksWhileRoutingSuspended));
                releaseAsyncRoute.TrySetResult();

                await drainTask.WaitAsync(TimeSpan.FromSeconds(5));
                await chunk2Done.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Equal(0, Volatile.Read(ref directWarmCalls));
                Assert.True(router.CacheMissCount >= 1, "Expected cache-first routing to hit the cold-node cache miss path under _l1Lock.");
                Assert.Equal(1, Volatile.Read(ref asyncRouteCalls));
                Assert.True(lockHeldDuringAsyncRoute, "Expected RoutePlanAsync to execute while foreground exclusively holds _l1Lock.");
                Assert.Equal(0, Volatile.Read(ref chunksWhileRoutingSuspended));
                Assert.Equal(0, coordinator.StagedDirectFallbacksCountForTests);

                await Drain(coordinator.FlushAll(), totals);
                Assert.Equal(32, totals.Count);
            }
            finally
            {
                releaseChunk1.TrySetResult();
                releaseAsyncRoute.TrySetResult();
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task FlushBEpsilonRoot_ColdRoutePersistentStorageFailure_FallsBackCleanlyAndIncrementsMetric()
        {
            string streamName = $"cold_fail_{Guid.NewGuid():N}";
            string expectedMeterPrefix = $"flowtide.{streamName}.";
            var dedicatedStreamMetrics = new StreamMetrics(streamName);
            var client = _stateManager!.GetOrCreateClient($"op_{streamName}");
            var metrics = dedicatedStreamMetrics.GetOrCreateVertexMeter($"v_{streamName}", () => "");

            long directFallbackMetric = 0;
            using var listener = new System.Diagnostics.Metrics.MeterListener();
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name.StartsWith(expectedMeterPrefix, StringComparison.Ordinal) &&
                    instrument.Name == "flowtide_staged_direct_fallbacks")
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
            {
                if (instrument.Meter.Name.StartsWith(expectedMeterPrefix, StringComparison.Ordinal) &&
                    instrument.Name == "flowtide_staged_direct_fallbacks")
                {
                    Interlocked.Add(ref directFallbackMetric, value);
                }
            });
            listener.Start();

            int asyncRouteEnteredCount = 0;
            bool lockHeldDuringFailure = false;
            var failEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFail = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            StagedTreeCoordinator? coordRef = null;

            var router = new CountingColdKeyRouter(
                onDirectWarm: () => Task.CompletedTask,
                onAsyncRoute: async () =>
                {
                    Interlocked.Increment(ref asyncRouteEnteredCount);
                    if (coordRef != null && !coordRef.L1LockAvailableForTests)
                    {
                        lockHeldDuringFailure = true;
                    }
                    failEntered.TrySetResult();
                    await releaseFail.Task;
                    throw new FlowtideDotNet.Storage.Exceptions.FlowtidePersistentStorageException("simulated storage read failure");
                });

            var chunk1Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var chunk2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int chunkCount = 0;
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "cold_fail") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    int n = Interlocked.Increment(ref chunkCount);
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                    if (n == 1) chunk1Done.TrySetResult();
                    else if (n >= 2) chunk2Entered.TrySetResult();
                });
            coordRef = coordinator;
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            var b1 = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(100, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await chunk1Done.Task.WaitAsync(TimeSpan.FromSeconds(5));
                using (var lockDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
                {
                    while (!coordinator.L1LockAvailableForTests)
                    {
                        lockDeadline.Token.ThrowIfCancellationRequested();
                        await Task.Yield();
                    }
                }

                Assert.True(coordinator.IsStagedDraining(0), "Expected background drainer active before b2.");
                router.SetCold();
                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                var drainR2 = Drain(r2!, totals);

                await failEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(coordinator.L1LockAvailableForTests, "Expected _l1Lock held while async route is suspended.");
                releaseFail.TrySetResult();

                await drainR2.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.True(router.CacheMissCount >= 1);
                Assert.Equal(1, Volatile.Read(ref asyncRouteEnteredCount));
                Assert.True(lockHeldDuringFailure, "Expected failed cold route to have run under exclusive _l1Lock.");
                Assert.Equal(1, coordinator.StagedDirectFallbacksCountForTests);
                listener.RecordObservableInstruments();
                Assert.Equal(1, Volatile.Read(ref directFallbackMetric));

                // Proves _l1Lock was released after the caught FlowtidePersistentStorageException:
                // the background drainer can immediately acquire _l1Lock to drain the direct fallback chunk.
                await chunk2Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await Drain(coordinator.FlushAll(), totals).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(coordinator.L1LockAvailableForTests);
                Assert.Equal(32, totals.Count);
            }
            finally
            {
                releaseFail.TrySetResult();
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task FlushBEpsilonRoot_Depth3ColdL2Miss_SinglePassDoesNotRerouteRoot()
        {
            var client = _stateManager!.GetOrCreateClient($"op_d3_cold_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_d3_cold_{Guid.NewGuid():N}", () => "");

            var router = new Depth3ColdL2KeyRouter();
            var chunk1Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "d3_cold") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                    chunk1Done.TrySetResult();
                });
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            var b1 = CreateBatch(Enumerable.Range(0, 64).Select(i => ((long)i, $"v_{i}_" + new string('a', 64), 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)(i * 20), $"w_{i}", 1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await chunk1Done.Task.WaitAsync(TimeSpan.FromSeconds(5));
                using (var lockDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
                {
                    while (!coordinator.L1LockAvailableForTests)
                    {
                        lockDeadline.Token.ThrowIfCancellationRequested();
                        await Task.Yield();
                    }
                }

                Assert.True(coordinator.IsStagedDraining(0), "Expected background drainer active before depth-3 cold route.");
                // Mark only one L2 child cold while root remains cached.
                router.ResetCounters();
                router.SetColdChild(201);

                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                await Drain(r2!, totals);

                Assert.Equal(1, router.RootSyncCalls);
                Assert.Equal(0, router.RootAsyncCalls);
                Assert.Equal(1, router.ColdChildAsyncCalls);
                Assert.Equal(0, coordinator.StagedDirectFallbacksCountForTests);

                await Drain(coordinator.FlushAll(), totals);
                Assert.Equal(80, totals.Count);
            }
            finally
            {
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task FlushBEpsilonRoot_NonPersistentExceptionUnderL1Lock_ReleasesLockAndPropagates()
        {
            var client = _stateManager!.GetOrCreateClient($"op_nonpersist_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_nonpersist_{Guid.NewGuid():N}", () => "");

            var router = new CountingColdKeyRouter(
                onDirectWarm: () => Task.CompletedTask,
                onAsyncRoute: async () =>
                {
                    await Task.Yield();
                    throw new InvalidOperationException("unexpected router error");
                });

            var chunk1Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "nonpersist") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                    chunk1Done.TrySetResult();
                });
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            var b1 = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(100, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await chunk1Done.Task.WaitAsync(TimeSpan.FromSeconds(5));
                using (var lockDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
                {
                    while (!coordinator.L1LockAvailableForTests)
                    {
                        lockDeadline.Token.ThrowIfCancellationRequested();
                        await Task.Yield();
                    }
                }

                Assert.True(coordinator.IsStagedDraining(0), "Expected background drainer active before non-persistent router failure.");
                router.SetCold();
                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(r2!, totals));
                Assert.Contains("unexpected router error", ex.Message);
                Assert.True(coordinator.L1LockAvailableForTests, "Expected _l1Lock released on non-persistent routing exception.");
                Assert.True(coordinator.IsAbortedForTests);
            }
            finally
            {
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task FlushBEpsilonRoot_WaitTimeout_IncrementsDirectFallbackMetricAndPreservesRows()
        {
            var client = _stateManager!.GetOrCreateClient($"op_wait_to_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_wait_to_{Guid.NewGuid():N}", () => "");

            var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseChunk1 = new ManualResetEventSlim(false);
            int chunk1Held = 0;

            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "wait_to") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    if (Interlocked.Exchange(ref chunk1Held, 1) == 0)
                    {
                        chunk1Entered.TrySetResult();
                        releaseChunk1.Wait(TimeSpan.FromSeconds(5));
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                rootFlushL1WaitMs: 25);
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, new MultiBucketKeyRouter(bucketCount: 4));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            var b1 = CreateBatch(Enumerable.Range(0, 64).Select(i => ((long)i, $"v_{i}_" + new string('b', 64), 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(100, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                await Drain(r2!, totals);

                Assert.Equal(1, coordinator.RootFlushL1WaitCountForTests);
                Assert.Equal(1, coordinator.StagedDirectFallbacksCountForTests);

                releaseChunk1.Set();
                await Drain(coordinator.FlushAll(), totals);
                Assert.Equal(80, totals.Count);
            }
            finally
            {
                releaseChunk1.Set();
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task BEpsilon_ParallelSpillAndDirectStringBinarySizing_MatchesExactReference()
        {
            // Exercises parallel SpillWorkInlineAsync (>= 8 buckets with verified concurrent worker overlap),
            // > 64 non-null batches per root flush (BinaryList.AppendGathered / Unsafe.CopyBlockUnaligned with 0 fallbacks),
            // plus nullable String/Binary batches with retractions and exact parity.
            var client = _stateManager!.GetOrCreateClient($"op_par_spill_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_par_spill_{Guid.NewGuid():N}", () => "");

            var expected = new Dictionary<(long k, string? s, string? b), long>();
            var actual = new Dictionary<(long k, string? s, string? b), long>();

            // Small BufferPageBytes/L1FlushBytes ensures 12 children remain >= 8 distinct sibling buckets (work.Count >= 4).
            var defaults = new StagedTreeDefaults
            {
                BufferPageBytes = 4 * 1024,
                L1FlushBytes = 16 * 1024,
                MaxGroupFlushBytes = 32 * 1024
            };
            var budget = new BEpsilonTreeStage.SpillWorkerBudget(4);
            using var secondArrived = new ManualResetEventSlim(false);
            int inFlight = 0;
            int gatedCount = 0;
            int concurrentOverlapObserved = 0;
            int trackOverlap = 1;
            var itemFallbacksBefore = new long[32];
            long spillFallbacks = 0;

            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 3, "par_spill") },
                defaults,
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    var d = chunk.EventBatchData;
                    var w = chunk.Weights;
                    var sv = new FlowtideDotNet.Core.ColumnStore.DataValueContainer();
                    var bv = new FlowtideDotNet.Core.ColumnStore.DataValueContainer();
                    for (int i = 0; i < w.Count; i++)
                    {
                        long k = d.Columns[0].GetValueAt(i, default).AsLong;
                        d.Columns[1].GetValueAt(i, sv, default);
                        d.Columns[2].GetValueAt(i, bv, default);
                        string? s = sv.IsNull ? null : sv.AsString.ToString();
                        string? b = bv.IsNull ? null : Convert.ToHexString(bv.AsBinary);
                        var key = (k, s, b);
                        lock (actual)
                        {
                            actual[key] = actual.GetValueOrDefault(key) + w[i];
                            if (actual[key] == 0) actual.Remove(key);
                        }
                    }
                    await Task.CompletedTask;
                });
            coordinator.SpillWorkerBudgetForTests = budget;
            coordinator.OnSpillWorkItemForTests = idx =>
            {
                if ((uint)idx < (uint)itemFallbacksBefore.Length)
                {
                    itemFallbacksBefore[idx] = Column.GatherFallbackCallsForTests;
                }
                int active = Interlocked.Increment(ref inFlight);
                if (Volatile.Read(ref trackOverlap) != 0 && Environment.ProcessorCount > 1)
                {
                    if (active >= 2)
                    {
                        Interlocked.Exchange(ref concurrentOverlapObserved, 1);
                    }
                    int slot = Interlocked.Increment(ref gatedCount);
                    if (slot == 1)
                    {
                        if (secondArrived.Wait(TimeSpan.FromSeconds(5)))
                        {
                            Interlocked.Exchange(ref concurrentOverlapObserved, 1);
                        }
                    }
                    else if (slot == 2)
                    {
                        if (Volatile.Read(ref inFlight) >= 2)
                        {
                            Interlocked.Exchange(ref concurrentOverlapObserved, 1);
                        }
                        secondArrived.Set();
                    }
                }
            };
            coordinator.OnSpillWorkItemAfterWriteForTests = idx =>
            {
                if ((uint)idx < (uint)itemFallbacksBefore.Length)
                {
                    Interlocked.Add(ref spillFallbacks, Column.GatherFallbackCallsForTests - itemFallbacksBefore[idx]);
                }
                Interlocked.Decrement(ref inFlight);
            };
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, new MultiBucketKeyRouter(bucketCount: 12));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 512 * 1024;

            var rng = new Random(1337);
            const int rowsPerBatch = 24;

            async Task IngestBatchesAsync(int startIdx, int count, bool allowNulls)
            {
                for (int bIdx = startIdx; bIdx < startIdx + count; bIdx++)
                {
                    var c0 = Column.Create(GlobalMemoryManager.Instance);
                    var c1 = Column.Create(GlobalMemoryManager.Instance);
                    var c2 = Column.Create(GlobalMemoryManager.Instance);
                    var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance, rowsPerBatch);
                    var iters = new PrimitiveList<uint>(GlobalMemoryManager.Instance, rowsPerBatch);
                    for (int r = 0; r < rowsPerBatch; r++)
                    {
                        long k = (r * 100L + rng.Next(0, 100)) % 1200;
                        bool nullStr = allowNulls && (r % 9 == 0);
                        bool nullBin = allowNulls && (r % 11 == 0);
                        string? s = nullStr ? null : $"str_{k % 37}_{new string('a', (r % 5) * 8 + 16)}";
                        byte[]? raw = nullBin ? null : System.Text.Encoding.UTF8.GetBytes($"bin_{k % 29}_{new string('b', (r % 4) * 6 + 12)}");
                        string? bHex = raw == null ? null : Convert.ToHexString(raw);
                        int wt = (bIdx % 5 == 0 && r % 7 == 0) ? -1 : 1;

                        c0.Add(new Int64Value(k));
                        if (s == null) c1.Add(NullValue.Instance);
                        else c1.Add(new StringValue(s));
                        if (raw == null) c2.Add(NullValue.Instance);
                        else c2.Add(new BinaryValue(raw));
                        weights.Add(wt);
                        iters.Add(0);

                        var key = (k, s, bHex);
                        expected[key] = expected.GetValueOrDefault(key) + wt;
                        if (expected[key] == 0) expected.Remove(key);
                    }
                    var batch = new StreamEventBatch(new EventBatchWeighted(weights, iters, new EventBatchData(new IColumn[] { c0, c1, c2 })));
                    batch.Rent(1);
                    try
                    {
                        Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                        await foreach (var _ in routed!) { }
                    }
                    finally
                    {
                        batch.Return();
                    }
                }
            }

            // Phase 1: 68 strictly non-null String/Binary batches flushed together -> proves parallel overlap AND
            // that every parallel spill worker executes typed BinaryList.AppendGathered with zero fallback calls.
            await IngestBatchesAsync(0, 68, allowNulls: false);
            await foreach (var _ in coordinator.FlushAll()) { }

            Assert.True(coordinator.LastSpillWorkCountForTests(0) >= 4, $"Expected >= 4 spill work items, got {coordinator.LastSpillWorkCountForTests(0)}");
            Assert.True(coordinator.LastSpillWorkCountForTests(0) <= itemFallbacksBefore.Length);
            Assert.Equal(0, Volatile.Read(ref spillFallbacks));
            if (Environment.ProcessorCount > 1)
            {
                Assert.True(coordinator.ParallelSpillCountForTests(0) >= 1, "Expected parallel spill path to execute");
                Assert.Equal(1, Volatile.Read(ref concurrentOverlapObserved));
            }
            Assert.Equal(0, budget.Active);

            // Phase 2: 40 nullable String/Binary batches with retractions -> proves fallback detector fires on nulls and exact final parity.
            Volatile.Write(ref trackOverlap, 0);
            Interlocked.Exchange(ref spillFallbacks, 0);
            await IngestBatchesAsync(68, 40, allowNulls: true);
            await foreach (var _ in coordinator.FlushAll()) { }

            Assert.True(Volatile.Read(ref spillFallbacks) > 0, "Expected nullable String/Binary batches to exercise fallback counter.");
            Assert.Equal(0, budget.Active);
            Assert.Equal(0, coordinator.StagedDirectFallbacksCountForTests);
            Assert.Equal(expected.Count, actual.Count);
            foreach (var kv in expected)
            {
                Assert.True(actual.TryGetValue(kv.Key, out long got), $"Missing key {kv.Key}");
                Assert.Equal(kv.Value, got);
            }
        }

        [Fact]
        public async Task BEpsilon_ParallelSpill_WorkerFaultWaitsForActiveSiblingCancelsOthersAndSurfacesRealFault()
        {
            if (Environment.ProcessorCount <= 1) return;

            var client = _stateManager!.GetOrCreateClient($"op_par_fault_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_par_fault_{Guid.NewGuid():N}", () => "");

            var budget = new BEpsilonTreeStage.SpillWorkerBudget(4);
            var worker0AfterWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancelObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var rollbackStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWorker0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int itemsStarted = 0;
            int faultThrown = 0;

            var defaults = new StagedTreeDefaults
            {
                BufferPageBytes = 4 * 1024,
                L1FlushBytes = 16 * 1024,
                MaxGroupFlushBytes = 32 * 1024
            };
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "par_fault") },
                defaults,
                new FixedConcurrencyTaskScheduler(2),
                PassThroughDirect,
                (_, _, _) => Task.CompletedTask);
            coordinator.SpillWorkerBudgetForTests = budget;
            coordinator.OnParallelSpillCancelForTests = () => cancelObserved.TrySetResult();
            coordinator.OnSpillRollbackStartForTests = () => rollbackStarted.TrySetResult();
            coordinator.OnSpillWorkItemForTests = idx =>
            {
                int n = Interlocked.Increment(ref itemsStarted);
                if (n == 2 && Interlocked.Exchange(ref faultThrown, 1) == 0)
                {
                    worker0AfterWrite.Task.Wait(TimeSpan.FromSeconds(5));
                    throw new IOException("simulated parallel spill I/O failure");
                }
            };
            coordinator.OnSpillWorkItemAfterWriteForTests = idx =>
            {
                if (worker0AfterWrite.TrySetResult())
                {
                    releaseWorker0.Task.Wait(TimeSpan.FromSeconds(5));
                }
            };

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, new MultiBucketKeyRouter(bucketCount: 12));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256 * 1024;

            var batches = new List<StreamEventBatch>();
            try
            {
                for (int b = 0; b < 12; b++)
                {
                    var rows = Enumerable.Range(0, 24).Select(i => ((long)((i * 100 + b) % 1200), new string('z', 120), 1)).ToList();
                    var batch = CreateBatch(rows);
                    batches.Add(batch);
                    Assert.True(coordinator.TryRoute(0, batch, 0, out var r));
                    await foreach (var _ in r!) { }
                }

                var flushTask = Task.Run(async () =>
                {
                    await foreach (var _ in coordinator.FlushAll()) { }
                });

                await worker0AfterWrite.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await cancelObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
                // Bounded negative wait: rollback cleanup must not begin until worker 0 exits Task.WhenAll(workers).
                Assert.False(rollbackStarted.Task.Wait(TimeSpan.FromMilliseconds(50)), "Rollback started before active sibling worker exited.");
                Assert.False(flushTask.IsCompleted, "Cleanup must wait for active sibling worker before returning.");
                releaseWorker0.TrySetResult();

                var ex = await Assert.ThrowsAsync<IOException>(() => flushTask.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Contains("simulated parallel spill I/O failure", ex.Message);
                Assert.True(rollbackStarted.Task.IsCompleted);
                Assert.True(coordinator.LastSpillWorkCountForTests(0) >= 4);
                Assert.True(coordinator.ParallelSpillCountForTests(0) >= 1);
                Assert.True(Volatile.Read(ref itemsStarted) < coordinator.LastSpillWorkCountForTests(0), "Faulting worker must cancel sibling work before all items run.");
                Assert.True(coordinator.SpillRollbackFreedPagesForTests(0) >= 1, "Rollback catch must free pages already written by worker 0.");
                Assert.Equal(0, budget.Active);
                Assert.True(coordinator.IsAbortedForTests);
                Assert.Equal(0, coordinator.TotalBufferedBytesForTests);
            }
            finally
            {
                releaseWorker0.TrySetResult();
                foreach (var b in batches) b.Return();
            }
        }

        [Fact]
        public async Task BEpsilon_ParallelSpill_PartialSchedulerLaunchFailure_WaitsForStartedWorkersAndCleansUp()
        {
            if (Environment.ProcessorCount <= 1) return;

            var client = _stateManager!.GetOrCreateClient($"op_par_launch_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_par_launch_{Guid.NewGuid():N}", () => "");

            var budget = new BEpsilonTreeStage.SpillWorkerBudget(4);
            var worker0AfterWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancelObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var rollbackStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWorker0 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int itemsStarted = 0;
            StagedTreeCoordinator? coordRef = null;
            var scheduler = new RejectNthTaskScheduler(
                beforeReject: () => worker0AfterWrite.Task.Wait(TimeSpan.FromSeconds(5)),
                shouldCount: () => coordRef != null && coordRef.ParallelSpillCountForTests(0) > 0);

            var defaults = new StagedTreeDefaults
            {
                BufferPageBytes = 4 * 1024,
                L1FlushBytes = 16 * 1024,
                MaxGroupFlushBytes = 32 * 1024
            };
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "par_launch") },
                defaults,
                scheduler,
                PassThroughDirect,
                (_, _, _) => Task.CompletedTask);
            coordRef = coordinator;
            coordinator.SpillWorkerBudgetForTests = budget;
            coordinator.OnParallelSpillCancelForTests = () => cancelObserved.TrySetResult();
            coordinator.OnSpillRollbackStartForTests = () => rollbackStarted.TrySetResult();
            coordinator.OnSpillWorkItemForTests = _ => Interlocked.Increment(ref itemsStarted);
            coordinator.OnSpillWorkItemAfterWriteForTests = _ =>
            {
                if (worker0AfterWrite.TrySetResult())
                {
                    releaseWorker0.Task.Wait(TimeSpan.FromSeconds(5));
                }
            };

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, new MultiBucketKeyRouter(bucketCount: 12));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256 * 1024;

            var batches = new List<StreamEventBatch>();
            try
            {
                for (int b = 0; b < 12; b++)
                {
                    var rows = Enumerable.Range(0, 24).Select(i => ((long)((i * 100 + b) % 1200), new string('q', 120), 1)).ToList();
                    var batch = CreateBatch(rows);
                    batches.Add(batch);
                    Assert.True(coordinator.TryRoute(0, batch, 0, out var r));
                    await foreach (var _ in r!) { }
                }

                scheduler.ArmRejection(rejectAtQueueNumber: 2);
                var flushTask = Task.Run(async () =>
                {
                    await foreach (var _ in coordinator.FlushAll()) { }
                });

                await worker0AfterWrite.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await cancelObserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
                // Bounded negative wait: rollback cleanup must not begin until worker 0 exits Task.WhenAll(workers).
                Assert.False(rollbackStarted.Task.Wait(TimeSpan.FromMilliseconds(50)), "Rollback started before already-started worker 0 exited.");
                Assert.False(flushTask.IsCompleted, "Partial launch failure must wait for already-started worker 0.");
                releaseWorker0.TrySetResult();

                var ex = await Assert.ThrowsAsync<TaskSchedulerException>(() => flushTask.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.IsType<InvalidOperationException>(ex.InnerException);
                Assert.Contains("Simulated scheduler rejection", ex.InnerException!.Message);
                Assert.True(rollbackStarted.Task.IsCompleted);
                Assert.Equal(1, Volatile.Read(ref itemsStarted));
                Assert.True(coordinator.ParallelSpillCountForTests(0) >= 1);
                Assert.True(coordinator.SpillRollbackFreedPagesForTests(0) >= 1, "Partial launch rollback must free pages written by worker 0.");
                Assert.Equal(0, budget.Active);
                Assert.True(coordinator.IsAbortedForTests);
                Assert.Equal(0, coordinator.TotalBufferedBytesForTests);
            }
            finally
            {
                releaseWorker0.TrySetResult();
                foreach (var b in batches) b.Return();
            }
        }

        [Fact]
        public async Task BEpsilon_ParallelSpill_PreCanceledToken_ThrowsOperationCanceledInsteadOfSilentlyDroppingData()
        {
            if (Environment.ProcessorCount <= 1) return;

            var client = _stateManager!.GetOrCreateClient($"op_par_precancel_{Guid.NewGuid():N}");
            var budget = new BEpsilonTreeStage.SpillWorkerBudget(4);
            await using var stage = new BEpsilonTreeStage(
                client,
                GlobalMemoryManager.Instance,
                new List<int> { 0 },
                2,
                "par_precancel",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256 * 1024,
                l1FlushBytes: 16 * 1024,
                globalMaxBufferedBytes: 4 * 1024 * 1024,
                bufferPageTargetBytes: 4 * 1024,
                scheduler: TaskScheduler.Default,
                maxGroupFlushBytes: 32 * 1024);
            stage.SpillWorkerBudgetForTests = budget;
            stage.SetKeyRouter(new MultiBucketKeyRouter(bucketCount: 12));

            var batches = new List<StreamEventBatch>();
            try
            {
                for (int b = 0; b < 12; b++)
                {
                    var rows = Enumerable.Range(0, 24).Select(i => ((long)((i * 100 + b) % 1200), new string('p', 120), 1)).ToList();
                    var batch = CreateBatch(rows);
                    batches.Add(batch);
                    long estBytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.Data.EventBatchData, batch.Data.Count) + batch.Data.Count * sizeof(int);
                    stage.AddBatch(batch.Data, estBytes);
                }

                var plan = stage.DetachLiveBatchesToPlan();
                plan = await stage.RoutePlanAsync(plan, CancellationToken.None);
                Assert.NotNull(plan.SpillWork);
                Assert.True(plan.SpillWork!.Count >= 4);

                using var canceled = new CancellationTokenSource();
                canceled.Cancel();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, GlobalMemoryManager.Instance, canceled.Token).AsTask());

                Assert.Equal(0, stage.ParallelSpillCountForTests);
                Assert.Equal(0, budget.Active);
                Assert.Equal(0, stage.TotalBufferedBytes);
            }
            finally
            {
                foreach (var batch in batches) batch.Return();
            }
        }

        [Fact]
        public async Task BEpsilon_ParallelSpill_CanceledBeforeWorkersRun_ThrowsInsteadOfCommittingEmptyResults()
        {
            if (Environment.ProcessorCount <= 1) return;

            using var vertexCancellation = new CancellationTokenSource();
            var scheduler = new CancelBeforeExecutionTaskScheduler(vertexCancellation);
            var budget = new BEpsilonTreeStage.SpillWorkerBudget(4);
            var client = _stateManager!.GetOrCreateClient($"op_par_cancel_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_par_cancel_{Guid.NewGuid():N}", () => "");
            var defaults = new StagedTreeDefaults
            {
                BufferPageBytes = 4 * 1024,
                L1FlushBytes = 16 * 1024,
                MaxGroupFlushBytes = 32 * 1024
            };
            int itemsStarted = 0;
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "par_cancel") },
                defaults,
                scheduler,
                PassThroughDirect,
                (_, _, _) => Task.CompletedTask);
            coordinator.SpillWorkerBudgetForTests = budget;
            coordinator.OnSpillWorkItemForTests = _ => Interlocked.Increment(ref itemsStarted);
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics, vertexCancellation.Token);
            coordinator.SetKeyRouter(0, new MultiBucketKeyRouter(bucketCount: 12));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256 * 1024;

            var batches = new List<StreamEventBatch>();
            try
            {
                for (int b = 0; b < 12; b++)
                {
                    var rows = Enumerable.Range(0, 24).Select(i => ((long)((i * 100 + b) % 1200), new string('c', 120), 1)).ToList();
                    var batch = CreateBatch(rows);
                    batches.Add(batch);
                    Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                    await foreach (var _ in routed!) { }
                }

                scheduler.ArmCancellation();
                var error = await Record.ExceptionAsync(async () =>
                {
                    await foreach (var _ in coordinator.FlushAll()) { }
                });

                Assert.True(coordinator.LastSpillWorkCountForTests(0) >= 4);
                Assert.True(coordinator.ParallelSpillCountForTests(0) >= 1);
                Assert.True(vertexCancellation.IsCancellationRequested);
                Assert.Equal(0, Volatile.Read(ref itemsStarted));
                Assert.IsAssignableFrom<OperationCanceledException>(error);
                Assert.Equal(0, budget.Active);
                Assert.True(coordinator.IsAbortedForTests);
                Assert.Equal(0, coordinator.TotalBufferedBytesForTests);
            }
            finally
            {
                foreach (var batch in batches) batch.Return();
            }
        }

        [Fact]
        public async Task BEpsilon_ParallelSpill_MidSpillExternalCancellation_ThrowsAndRollsBack()
        {
            if (Environment.ProcessorCount <= 1) return;

            using var vertexCancellation = new CancellationTokenSource();
            var scheduler = new FixedConcurrencyTaskScheduler(2);
            var budget = new BEpsilonTreeStage.SpillWorkerBudget(4);
            var client = _stateManager!.GetOrCreateClient($"op_par_midcancel_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_par_midcancel_{Guid.NewGuid():N}", () => "");
            var defaults = new StagedTreeDefaults
            {
                BufferPageBytes = 4 * 1024,
                L1FlushBytes = 16 * 1024,
                MaxGroupFlushBytes = 32 * 1024
            };
            int afterWriteParked = 0;
            var releaseWorkers = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "par_midcancel") },
                defaults,
                scheduler,
                PassThroughDirect,
                (_, _, _) => Task.CompletedTask);
            coordinator.SpillWorkerBudgetForTests = budget;
            coordinator.OnSpillWorkItemAfterWriteForTests = _ =>
            {
                int parked = Interlocked.Increment(ref afterWriteParked);
                if (parked == 2)
                {
                    vertexCancellation.Cancel();
                    releaseWorkers.TrySetResult();
                }
                else if (parked == 1)
                {
                    releaseWorkers.Task.Wait(TimeSpan.FromSeconds(5));
                }
            };
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics, vertexCancellation.Token);
            coordinator.SetKeyRouter(0, new MultiBucketKeyRouter(bucketCount: 12));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256 * 1024;

            var batches = new List<StreamEventBatch>();
            try
            {
                for (int b = 0; b < 12; b++)
                {
                    var rows = Enumerable.Range(0, 24).Select(i => ((long)((i * 100 + b) % 1200), new string('m', 120), 1)).ToList();
                    var batch = CreateBatch(rows);
                    batches.Add(batch);
                    Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                    await foreach (var _ in routed!) { }
                }

                var error = await Record.ExceptionAsync(async () =>
                {
                    await foreach (var _ in coordinator.FlushAll()) { }
                });

                Assert.True(coordinator.LastSpillWorkCountForTests(0) >= 4);
                Assert.True(coordinator.ParallelSpillCountForTests(0) >= 1);
                Assert.True(vertexCancellation.IsCancellationRequested);
                Assert.Equal(2, Volatile.Read(ref afterWriteParked));
                Assert.IsAssignableFrom<OperationCanceledException>(error);
                Assert.True(coordinator.SpillRollbackFreedPagesForTests(0) >= 2, "Cancellation rollback must free partial pages written by both workers.");
                Assert.Equal(0, budget.Active);
                Assert.True(coordinator.IsAbortedForTests);
                Assert.Equal(0, coordinator.TotalBufferedBytesForTests);
            }
            finally
            {
                releaseWorkers.TrySetResult();
                foreach (var batch in batches) batch.Return();
            }
        }

        [Fact]
        public async Task BEpsilon_ParallelSpill_GlobalWorkerBudget_CapsWorkersAndReleasesOnSuccessAndFault()
        {
            if (Environment.ProcessorCount <= 1) return;

            var budget = new BEpsilonTreeStage.SpillWorkerBudget(3);
            var defaults = new StagedTreeDefaults
            {
                BufferPageBytes = 4 * 1024,
                L1FlushBytes = 16 * 1024,
                MaxGroupFlushBytes = 32 * 1024
            };

            async Task RunSpillAsync(StagedTreeCoordinator coord)
            {
                var batches = new List<StreamEventBatch>();
                try
                {
                    for (int b = 0; b < 12; b++)
                    {
                        var rows = Enumerable.Range(0, 24).Select(i => ((long)((i * 100 + b) % 1200), new string('g', 120), 1)).ToList();
                        var batch = CreateBatch(rows);
                        batches.Add(batch);
                        Assert.True(coord.TryRoute(0, batch, 0, out var routed));
                        await foreach (var _ in routed!) { }
                    }
                    await foreach (var _ in coord.FlushAll()) { }
                }
                finally
                {
                    foreach (var batch in batches) batch.Return();
                }
            }

            // 1. Pre-acquire 2 of 3 extra slots -> spill is capped to 2 workers (1 inline + 1 extra) and restores Active == 2.
            Assert.Equal(2, budget.TryAcquire(2));
            try
            {
                await using var coord1 = new StagedTreeCoordinator(
                    new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "budget_cap") },
                    defaults,
                    new FixedConcurrencyTaskScheduler(4),
                    PassThroughDirect,
                    (_, _, _) => Task.CompletedTask);
                coord1.SpillWorkerBudgetForTests = budget;
                await coord1.InitializeOrRestore(
                    _stateManager!.GetOrCreateClient($"op_budget1_{Guid.NewGuid():N}"),
                    GlobalMemoryManager.Instance,
                    _streamMetrics!.GetOrCreateVertexMeter($"v_budget1_{Guid.NewGuid():N}", () => ""));
                coord1.SetKeyRouter(0, new MultiBucketKeyRouter(bucketCount: 12));
                coord1.StagedTreeBufferingOverride = true;
                coord1.StageEveryBatchOverride = true;
                coord1.StagedTreeMinSwapBytesOverride = 256 * 1024;

                await RunSpillAsync(coord1);
                Assert.True(coord1.LastSpillWorkCountForTests(0) >= 4);
                Assert.Equal(2, coord1.LastSpillWorkerCountForTests(0));
                Assert.Equal(1, coord1.ParallelSpillCountForTests(0));
                Assert.Equal(2, budget.Active);

                // 2. Acquire the final slot (3/3 exhausted) -> spill falls back to 1 worker (inline) without incrementing ParallelSpillCount.
                Assert.Equal(1, budget.TryAcquire(1));
                await RunSpillAsync(coord1);
                Assert.True(coord1.LastSpillWorkCountForTests(0) >= 4);
                Assert.Equal(1, coord1.LastSpillWorkerCountForTests(0));
                Assert.Equal(1, coord1.ParallelSpillCountForTests(0));
                Assert.Equal(3, budget.Active);
            }
            finally
            {
                budget.Release(budget.Active);
            }
            Assert.Equal(0, budget.Active);

            // 3. Faulting parallel spill must release all acquired budget slots.
            int faulted = 0;
            await using var coord2 = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "budget_fault") },
                defaults,
                new FixedConcurrencyTaskScheduler(4),
                PassThroughDirect,
                (_, _, _) => Task.CompletedTask);
            coord2.SpillWorkerBudgetForTests = budget;
            coord2.OnSpillWorkItemForTests = idx =>
            {
                if (idx == 1 && Interlocked.Exchange(ref faulted, 1) == 0)
                {
                    throw new IOException("budget fault test");
                }
            };
            await coord2.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"op_budget2_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"v_budget2_{Guid.NewGuid():N}", () => ""));
            coord2.SetKeyRouter(0, new MultiBucketKeyRouter(bucketCount: 12));
            coord2.StagedTreeBufferingOverride = true;
            coord2.StageEveryBatchOverride = true;
            coord2.StagedTreeMinSwapBytesOverride = 256 * 1024;

            await Assert.ThrowsAsync<IOException>(() => RunSpillAsync(coord2));
            Assert.Equal(1, coord2.ParallelSpillCountForTests(0));
            Assert.Equal(0, budget.Active);
        }

        [Fact]
        public async Task BEpsilon_ParallelSpill_SingleConcurrencyScheduler_RunsInline()
        {
            var client = _stateManager!.GetOrCreateClient($"op_seq_sched_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_seq_sched_{Guid.NewGuid():N}", () => "");

            var defaults = new StagedTreeDefaults
            {
                BufferPageBytes = 4 * 1024,
                L1FlushBytes = 16 * 1024,
                MaxGroupFlushBytes = 32 * 1024
            };
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "seq_sched") },
                defaults,
                new SingleConcurrencyTaskScheduler(),
                PassThroughDirect,
                (_, _, _) => Task.CompletedTask);
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, new MultiBucketKeyRouter(bucketCount: 12));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256 * 1024;

            var batches = new List<StreamEventBatch>();
            try
            {
                for (int b = 0; b < 12; b++)
                {
                    var rows = Enumerable.Range(0, 24).Select(i => ((long)((i * 100 + b) % 1200), new string('s', 120), 1)).ToList();
                    var batch = CreateBatch(rows);
                    batches.Add(batch);
                    Assert.True(coordinator.TryRoute(0, batch, 0, out var r));
                    await foreach (var _ in r!) { }
                }

                await foreach (var _ in coordinator.FlushAll()) { }

                Assert.True(coordinator.LastSpillWorkCountForTests(0) >= 4);
                Assert.Equal(0, coordinator.ParallelSpillCountForTests(0));
            }
            finally
            {
                foreach (var b in batches) b.Return();
            }
        }

        [Fact]
        public void TryGetBinaryOffsetPointer_AndBatchRowSizer_ExactParityAndEdgeCases()
        {
            var alloc = GlobalMemoryManager.Instance;
            using var emptyCol = Column.Create(alloc);
            Assert.False(emptyCol.TryGetBinaryOffsetPointer(out _));

            using var allNullCol = Column.Create(alloc);
            allNullCol.Add(NullValue.Instance);
            allNullCol.Add(NullValue.Instance);
            Assert.False(allNullCol.TryGetBinaryOffsetPointer(out _));

            using var intCol = Column.Create(alloc);
            intCol.Add(new Int64Value(1));
            intCol.Add(new Int64Value(2));
            intCol.Add(new Int64Value(3));
            Assert.False(intCol.TryGetBinaryOffsetPointer(out _));

            using var strCol = Column.Create(alloc);
            strCol.Add(new StringValue("hello"));
            strCol.Add(NullValue.Instance);
            strCol.Add(new StringValue("flowtide_bepsilon"));
            Assert.True(strCol.TryGetBinaryOffsetPointer(out nint strPtr));
            Assert.NotEqual((nint)0, strPtr);

            using var binCol = Column.Create(alloc);
            binCol.Add(new BinaryValue(new byte[] { 1, 2, 3, 4 }));
            binCol.Add(new BinaryValue(Array.Empty<byte>()));
            binCol.Add(NullValue.Instance);
            Assert.True(binCol.TryGetBinaryOffsetPointer(out nint binPtr));
            Assert.NotEqual((nint)0, binPtr);

            using var offsets = new PrimitiveList<int>(alloc, 3);
            offsets.Add(2);
            offsets.Add(0);
            offsets.Add(1);
            var wrappedStr = new ColumnWithOffset(strCol, offsets);

            var batch = new EventBatchData(new IColumn[] { intCol, strCol, binCol, wrappedStr });
            var sizer = BEpsilonPageMerger.BatchRowSizer.Create(batch, 4);
            Assert.Equal(sizeof(int), sizer.BaseRowBytes); // Nullable String/Binary must not add +1 validity byte to BaseRowBytes
            Assert.NotNull(sizer.FastOffsetPtrs);
            Assert.Equal(2, sizer.FastOffsetPtrs!.Length); // direct strCol + direct binCol
            Assert.NotNull(sizer.VarCols);
            Assert.Single(sizer.VarCols!); // ColumnWithOffset falls back cleanly to VarCols

            using var nonNullStr = Column.Create(alloc);
            nonNullStr.Add(new StringValue("a"));
            nonNullStr.Add(new StringValue("bb"));
            nonNullStr.Add(new StringValue("ccc"));
            using var nonNullBin = Column.Create(alloc);
            nonNullBin.Add(new BinaryValue(new byte[] { 1 }));
            nonNullBin.Add(new BinaryValue(new byte[] { 2, 3 }));
            nonNullBin.Add(new BinaryValue(new byte[] { 4, 5, 6 }));
            var nonNullSizer = BEpsilonPageMerger.BatchRowSizer.Create(new EventBatchData(new IColumn[] { intCol, nonNullStr, nonNullBin, wrappedStr }), 4);
            Assert.Equal(nonNullSizer.BaseRowBytes, sizer.BaseRowBytes);

            for (int r = 0; r < 3; r++)
            {
                long expectedVar =
                    Math.Max(0, strCol.GetByteSize(r, r) - sizeof(int)) +
                    Math.Max(0, binCol.GetByteSize(r, r) - sizeof(int)) +
                    Math.Max(0, wrappedStr.GetByteSize(r, r) - sizeof(int));
                Assert.Equal(expectedVar, sizer.GetVarColBytes(r));
            }
        }

        [Fact]
        public async Task BEpsilonPageMerger_WriteSortedDiskPages_EnforcesByteBoundsAcrossOver128Batches()
        {
            var alloc = GlobalMemoryManager.Instance;
            var client = _stateManager!.GetOrCreateClient($"op_sizer128_{Guid.NewGuid():N}");
            const int colCount = 11; // key + 8 Int64 payload cols + String + Binary
            var store = await FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinInputState.CreateWriter(
                client,
                $"sizer128_pages_{Guid.NewGuid():N}",
                new List<int> { 0 },
                colCount,
                alloc,
                ephemeral: true,
                pageSizeBytes: 2048);

            // 132 heterogeneous batches interleaving narrow 1-byte integer slots (0..63) with wide 8-byte integer slots
            // (64..127 and 128..131) on the SAME pages so aliasing _seenBatchesMask1 to _seenBatchesMask0 (bit 0: 0 vs 64,
            // bit 63: 63 vs 127) or mishandling slot >= 128 causes retroactive 1->8 byte widening that overflows targetPageBytes.
            const int batchCount = 132;
            const int targetPageBytes = 2048;
            var rawBatches = new List<BEpsilonIncomingBatch>(batchCount);
            var slices = new List<BEpsilonMemSlice>(batchCount);
            var outPages = new List<BEpsilonBufferPageRef>();
            long expectedTotalRows = 0;
            try
            {
                var keysPerBatch = new List<long>[batchCount];
                for (int b = 0; b < batchCount; b++) keysPerBatch[b] = new List<long>();

                // Wave 1 (bit 0 alias: batch 0 seen, then batch 64 widens 8 int cols from 1B -> 8B across all rows on the page):
                for (int b = 0; b < 56; b++) keysPerBatch[b].Add(b);
                keysPerBatch[64].Add(56);

                // Wave 2 (bit 63 alias: batch 63 seen, then batch 127 widens 8 int cols from 1B -> 8B):
                for (int i = 0; i < 56; i++) keysPerBatch[8 + i].Add(1000 + i);
                keysPerBatch[127].Add(1056);

                // Wave 3 (slot >= 128 guard: narrow slot 65 sets bit 1 of _seenBatchesMask1 on the same page where wide slot 129 arrives,
                // so omitting (uint)batchSlot < 128 causes 1UL << (129 - 64) to wrap to bit 1 of _seenBatchesMask1 and miss 1->8B widening):
                for (int b = 0; b < 55; b++) keysPerBatch[b].Add(2000 + b);
                keysPerBatch[65].Add(2055);
                for (int b = 128; b < 132; b++) keysPerBatch[b].Add(2056 + (b - 128));

                // Remaining slots 66..126 get varied string/binary rows to exercise TryGetBinaryOffsetPointer across >128 batches.
                for (int b = 66; b <= 126; b++) keysPerBatch[b].Add(3000 + b);

                for (int b = 0; b < batchCount; b++)
                {
                    var batchKeys = keysPerBatch[b];
                    batchKeys.Sort();
                    int rowCount = batchKeys.Count;
                    expectedTotalRows += rowCount;
                    var cols = new Column[colCount];
                    for (int c = 0; c < colCount; c++) cols[c] = Column.Create(alloc);
                    var weights = new PrimitiveList<int>(alloc, rowCount);
                    var iters = new PrimitiveList<uint>(alloc, rowCount);
                    var foldedIdx = new PrimitiveList<int>(alloc, rowCount);
                    var foldedW = new PrimitiveList<int>(alloc, rowCount);

                    bool wideInts = b >= 64 && b != 65;
                    for (int r = 0; r < rowCount; r++)
                    {
                        long key = batchKeys[r];
                        cols[0].Add(new Int64Value(key));
                        for (int c = 1; c <= 8; c++)
                        {
                            long iv = wideInts ? ((1L << 42) + b * 100L + c) : (b % 7 + c);
                            cols[c].Add(new Int64Value(iv));
                        }
                        int strLen = wideInts && b >= 65 && b <= 126 ? 64 + (b % 64) : 4;
                        cols[9].Add(new StringValue(new string((char)('a' + (b % 26)), strLen)));
                        if (b % 7 == 0 && r == 0) cols[10].Add(NullValue.Instance);
                        else cols[10].Add(new BinaryValue(System.Text.Encoding.UTF8.GetBytes($"b{b}_r{r}")));
                        weights.Add(1);
                        iters.Add(0);
                        foldedIdx.Add(r);
                        foldedW.Add(1);
                    }

                    var ebw = new EventBatchWeighted(weights, iters, new EventBatchData(cols));
                    ebw.Rent(1);
                    long estBytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(ebw.EventBatchData, rowCount) + rowCount * sizeof(int);
                    var entry = new BEpsilonIncomingBatch(ebw, ebw.EventBatchData, foldedIdx, foldedW, rowCount, estBytes);
                    entry.CachedRowSizer = BEpsilonPageMerger.BatchRowSizer.Create(ebw.EventBatchData, colCount);
                    rawBatches.Add(entry);
                    slices.Add(new BEpsilonMemSlice(entry, 0, rowCount));
                }

                int written;
                using (var merger = new BEpsilonPageMerger(null, slices, colCount, 0, Enumerable.Range(1, colCount - 1).ToArray(), keepZeroWeightTombstones: false, alloc))
                {
                    written = merger.WriteSortedDiskPages(store, 0, maxRowsPerPage: 256, targetPageBytes: targetPageBytes, outPages, out long canceled, out long totalActualBytes);
                    Assert.Equal(0, canceled);
                    Assert.True(totalActualBytes > targetPageBytes * 3);
                }

                Assert.True(written >= 6, $"Expected byte-bounded cuts into >= 6 pages, got {written}");
                long totalRowsRead = 0;
                for (int p = 0; p < outPages.Count; p++)
                {
                    using var page = await store.Staging.ReadAndFreeBufferPageDirectAsync(outPages[p].PageId);
                    long pageBytes = (long)page.Keys.GetByteSize() + (long)page.Keys.Count * sizeof(int);
                    if (page.Keys.Count > 1)
                    {
                        Assert.True(pageBytes <= targetPageBytes + 256, $"Page {p} exceeded targetPageBytes ({pageBytes} > {targetPageBytes})");
                    }
                    totalRowsRead += page.Keys.Count;
                }
                Assert.Equal(expectedTotalRows, totalRowsRead);
            }
            finally
            {
                for (int i = 0; i < rawBatches.Count; i++)
                {
                    rawBatches[i].Dispose();
                    Assert.Null(rawBatches[i].CachedRowSizer);
                }
            }
        }

        private sealed class Depth3ColdL2KeyRouter : FlowtideDotNet.Storage.Tree.Internal.IBPlusTreeKeyRouter<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference>
        {
            private long _coldChildId = -1;
            private int _rootSyncCalls;
            private int _rootAsyncCalls;
            private int _coldChildAsyncCalls;

            public int RootSyncCalls => Volatile.Read(ref _rootSyncCalls);
            public int RootAsyncCalls => Volatile.Read(ref _rootAsyncCalls);
            public int ColdChildAsyncCalls => Volatile.Read(ref _coldChildAsyncCalls);
            public void SetColdChild(long childId) => Volatile.Write(ref _coldChildId, childId);
            public void ResetCounters()
            {
                Volatile.Write(ref _rootSyncCalls, 0);
                Volatile.Write(ref _rootAsyncCalls, 0);
                Volatile.Write(ref _coldChildAsyncCalls, 0);
            }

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
                outputSlices.Clear();
                orderedChildren?.Clear();
                if (nodeId < 0)
                {
                    Interlocked.Increment(ref _rootSyncCalls);
                    resolvedNodeId = 1;
                    depth = 3;
                    childCount = 2;
                    missingPageId = -1;
                    orderedChildren?.Add(200);
                    orderedChildren?.Add(201);
                    RouteBySplit(inputSlices, splitKey: 100, leftChild: 200, rightChild: 201, outputSlices);
                    return true;
                }
                resolvedNodeId = nodeId;
                if (nodeId == Volatile.Read(ref _coldChildId))
                {
                    depth = 0;
                    childCount = 0;
                    missingPageId = nodeId;
                    return false;
                }
                depth = 2;
                childCount = 2;
                missingPageId = -1;
                long baseLeaf = nodeId == 200 ? 300 : 400;
                long split = nodeId == 200 ? 50 : 200;
                orderedChildren?.Add(baseLeaf);
                orderedChildren?.Add(baseLeaf + 1);
                RouteBySplit(inputSlices, split, baseLeaf, baseLeaf + 1, outputSlices);
                return true;
            }

            public async ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                if (nodeId < 0)
                {
                    Interlocked.Increment(ref _rootAsyncCalls);
                }
                else if (nodeId == Volatile.Read(ref _coldChildId))
                {
                    Interlocked.Increment(ref _coldChildAsyncCalls);
                    await Task.Yield();
                    Volatile.Write(ref _coldChildId, -1);
                }
                TryRouteSingleLevelBatchFromCache(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int childCount, out _);
                return (resolved, depth, childCount);
            }

            private static void RouteBySplit(
                ReadOnlySpan<(FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                long splitKey,
                long leftChild,
                long rightChild,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices)
            {
                for (int s = 0; s < inputSlices.Length; s++)
                {
                    var slice = inputSlices[s];
                    var idxSpan = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(slice.SortedIndicesBytes.Span);
                    var col0 = slice.BatchRepKey.referenceBatch.Columns[0];
                    int leftLen = 0;
                    while (leftLen < slice.Length && col0.GetValueAt(idxSpan[slice.Offset + leftLen], default).AsLong < splitKey)
                    {
                        leftLen++;
                    }
                    if (leftLen > 0) outputSlices.Add((s, leftChild, -1, 0, leftLen));
                    if (leftLen < slice.Length) outputSlices.Add((s, rightChild, -1, leftLen, slice.Length - leftLen));
                }
            }
        }

        [Fact]
        public async Task UpperLevelLocking_RootFlushRoutesWhileDrainerHoldsL1Lock_NoWaitNoFallback()
        {
            var client = _stateManager!.GetOrCreateClient($"op_upper_route_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_upper_route_{Guid.NewGuid():N}", () => "");

            var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int chunkSeq = 0;
            var router = new UpperGuardHostKeyRouter(bucketCount: 4);
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "upper_route") },
                new StagedTreeDefaults { UpperLevelLocking = true },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    if (Interlocked.Increment(ref chunkSeq) == 1)
                    {
                        chunk1Entered.TrySetResult();
                        await releaseChunk1.Task;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                rootFlushL1WaitMs: 5000);
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            var upperLock = coordinator.UpperLevelLockForTests(0);
            Assert.NotNull(upperLock);
            Assert.Same(upperLock, router.UpperLevelGuard);

            var b1 = CreateBatch(Enumerable.Range(0, 64).Select(i => ((long)i, $"v_{i}_" + new string('b', 64), 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(100, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(coordinator.IsStagedDraining(0));
                Assert.False(coordinator.L1LockAvailableForTests, "Drainer chunk 1 must hold _l1Lock.");

                int routeCallsBefore = router.RouteCalls;
                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                // With the old protocol this root flush would block on _l1Lock for up to 5 s (chunk 1 is parked).
                await Drain(r2!, totals).WaitAsync(TimeSpan.FromSeconds(5));

                Assert.False(coordinator.L1LockAvailableForTests, "Root flush must route without taking _l1Lock from the parked drainer.");
                Assert.Equal(0, coordinator.RootFlushL1WaitCountForTests);
                Assert.Equal(1, coordinator.UpperLockRouteCountForTests);
                Assert.Equal(0, coordinator.StagedDirectFallbacksCountForTests);
                Assert.True(router.RouteCalls > routeCallsBefore, "Expected b2 to be routed through the key router.");
                Assert.True(upperLock!.ReadAcquisitions >= 1);
                Assert.Equal(0, upperLock.ActiveReadersForTests);

                releaseChunk1.TrySetResult();
                await Drain(coordinator.FlushAll(), totals);
                Assert.Equal(80, totals.Count);
            }
            finally
            {
                releaseChunk1.TrySetResult();
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task UpperLevelLocking_RootFlushWaitsWhileDrainerHoldsUpperWrite()
        {
            var client = _stateManager!.GetOrCreateClient($"op_upper_wait_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_upper_wait_{Guid.NewGuid():N}", () => "");

            var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int chunkSeq = 0;
            var router = new UpperGuardHostKeyRouter(bucketCount: 4);
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "upper_wait") },
                new StagedTreeDefaults { UpperLevelLocking = true },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    if (Interlocked.Increment(ref chunkSeq) == 1)
                    {
                        chunk1Entered.TrySetResult();
                        await releaseChunk1.Task;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                rootFlushL1WaitMs: 5000);
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;
            var upperLock = coordinator.UpperLevelLockForTests(0)!;

            var b1 = CreateBatch(Enumerable.Range(0, 64).Select(i => ((long)i, $"v_{i}_" + new string('b', 64), 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(100, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            bool writeHeld = false;
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // Simulate the drainer inside its split/merge phase (upper write held).
                await router.UpperLevelGuard!.EnterUpperWriteAsync();
                writeHeld = true;

                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                var drainTask = Drain(r2!, totals);
                // Wait deterministically for routing to enqueue behind the held upper write lock.
                var deadline = System.Diagnostics.Stopwatch.GetTimestamp() + System.Diagnostics.Stopwatch.Frequency * 5;
                while (upperLock.ReadContended < 1 && System.Diagnostics.Stopwatch.GetTimestamp() < deadline)
                {
                    await Task.Yield();
                }
                Assert.Equal(1, upperLock.ReadContended);
                Assert.False(drainTask.IsCompleted, "Routing must not read upper nodes while the upper write is held.");

                router.UpperLevelGuard.ExitUpperWrite();
                writeHeld = false;
                await drainTask.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Equal(0, coordinator.RootFlushL1WaitCountForTests);
                Assert.Equal(1, coordinator.UpperLockRouteCountForTests);
                Assert.Equal(0, coordinator.StagedDirectFallbacksCountForTests);

                releaseChunk1.TrySetResult();
                await Drain(coordinator.FlushAll(), totals);
                Assert.Equal(80, totals.Count);
            }
            finally
            {
                if (writeHeld)
                {
                    router.UpperLevelGuard!.ExitUpperWrite();
                }
                releaseChunk1.TrySetResult();
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task UpperLevelLocking_ShallowTree_FallsBackDirectlyWithoutWaitingOnL1Lock()
        {
            var client = _stateManager!.GetOrCreateClient($"op_upper_shallow_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_upper_shallow_{Guid.NewGuid():N}", () => "");

            var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int chunkSeq = 0;
            var router = new UpperGuardHostKeyRouter(bucketCount: 4) { RoutingDepth = 1 };
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "upper_shallow") },
                new StagedTreeDefaults { UpperLevelLocking = true },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    if (Interlocked.Increment(ref chunkSeq) == 1)
                    {
                        chunk1Entered.TrySetResult();
                        await releaseChunk1.Task;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                rootFlushL1WaitMs: 5000);
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            var b1 = CreateBatch(Enumerable.Range(0, 64).Select(i => ((long)i, $"v_{i}_" + new string('b', 64), 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(100, 16).Select(i => ((long)i, $"v_{i}", 1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.True(coordinator.TryRoute(0, b2, 0, out var r2));
                // Even with rootFlushL1WaitMs=5000 and chunk 1 parked on _l1Lock, depth < 2 falls back immediately without waiting.
                await Drain(r2!, totals).WaitAsync(TimeSpan.FromSeconds(2));

                Assert.Equal(0, coordinator.UpperLockRouteCountForTests);
                Assert.Equal(0, coordinator.RootFlushL1WaitCountForTests);
                Assert.Equal(1, coordinator.StagedDirectFallbacksCountForTests);

                releaseChunk1.TrySetResult();
                await Drain(coordinator.FlushAll(), totals);
                Assert.Equal(80, totals.Count);
            }
            finally
            {
                releaseChunk1.TrySetResult();
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task UpperLevelLocking_EnabledByDefault_RespectsOverrideSupportsConcurrentFlagAndDetachesOnDispose()
        {
            var client = _stateManager!.GetOrCreateClient($"op_upper_def_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_upper_def_{Guid.NewGuid():N}", () => "");
            var router = new UpperGuardHostKeyRouter(bucketCount: 4);
            var unsupportedRouter = new UpperGuardHostKeyRouter(bucketCount: 4) { SupportsConcurrentRouting = false };

            await using (var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "upper_def") },
                new StagedTreeDefaults(),
                TaskScheduler.Default,
                PassThroughDirect,
                (_, _, _) => Task.CompletedTask))
            {
                await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
                coordinator.SetKeyRouter(0, router);
                Assert.NotNull(router.UpperLevelGuard);
                Assert.NotNull(coordinator.UpperLevelLockForTests(0));

                coordinator.UpperLevelLockingOverride = false;
                coordinator.SetKeyRouter(0, router);
                Assert.Null(router.UpperLevelGuard);

                coordinator.UpperLevelLockingOverride = true;
                coordinator.SetKeyRouter(0, unsupportedRouter);
                Assert.Null(unsupportedRouter.UpperLevelGuard);

                coordinator.SetKeyRouter(0, router);
                Assert.NotNull(router.UpperLevelGuard);
            }

            // DisposeAsync must detach UpperLevelGuard from the tree host.
            Assert.Null(router.UpperLevelGuard);
        }

        private sealed class UpperGuardHostKeyRouter :
            FlowtideDotNet.Storage.Tree.Internal.IBPlusTreeKeyRouter<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference>,
            FlowtideDotNet.Storage.Tree.Internal.IBPlusTreeUpperLevelGuardHost
        {
            private readonly MultiBucketKeyRouter _inner;
            private int _routeCalls;

            public UpperGuardHostKeyRouter(int bucketCount) => _inner = new MultiBucketKeyRouter(bucketCount);

            public FlowtideDotNet.Storage.Tree.Internal.IBPlusTreeUpperLevelGuard? UpperLevelGuard { get; set; }

            public int RoutingDepth { get; set; } = 2;

            public bool SupportsConcurrentRouting { get; set; } = true;

            public int RouteCalls => Volatile.Read(ref _routeCalls);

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
                Interlocked.Increment(ref _routeCalls);
                return _inner.TryRouteSingleLevelBatchFromCache(nodeId, inputSlices, outputSlices, orderedChildren, out resolvedNodeId, out depth, out childCount, out missingPageId);
            }

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                Interlocked.Increment(ref _routeCalls);
                return _inner.RouteSingleLevelBatchAsync(nodeId, inputSlices, outputSlices, orderedChildren);
            }

            public ValueTask WarmRoutingNodeAsync(long pageId) => ValueTask.CompletedTask;
        }

        private sealed class RejectNthTaskScheduler : TaskScheduler
        {
            private readonly Action? _beforeReject;
            private readonly Func<bool>? _shouldCount;
            private int _rejectAt;
            private int _count;
            public RejectNthTaskScheduler(int rejectAtQueueNumber = 0, Action? beforeReject = null, Func<bool>? shouldCount = null)
            {
                _rejectAt = rejectAtQueueNumber;
                _beforeReject = beforeReject;
                _shouldCount = shouldCount;
            }
            public void ArmRejection(int rejectAtQueueNumber)
            {
                Volatile.Write(ref _count, 0);
                Volatile.Write(ref _rejectAt, rejectAtQueueNumber);
            }
            public override int MaximumConcurrencyLevel => 4;
            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
            protected override void QueueTask(Task task)
            {
                int rejectAt = Volatile.Read(ref _rejectAt);
                if (rejectAt > 0 && (_shouldCount == null || _shouldCount()) && Interlocked.Increment(ref _count) == rejectAt)
                {
                    _beforeReject?.Invoke();
                    throw new InvalidOperationException("Simulated scheduler rejection");
                }
                ThreadPool.UnsafeQueueUserWorkItem(_ => TryExecuteTask(task), null);
            }
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        private sealed class SingleConcurrencyTaskScheduler : TaskScheduler
        {
            public override int MaximumConcurrencyLevel => 1;
            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
            protected override void QueueTask(Task task) => ThreadPool.UnsafeQueueUserWorkItem(_ => TryExecuteTask(task), null);
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        private sealed class FixedConcurrencyTaskScheduler : TaskScheduler
        {
            private readonly int _maxConcurrency;
            public FixedConcurrencyTaskScheduler(int maxConcurrency) => _maxConcurrency = maxConcurrency;
            public override int MaximumConcurrencyLevel => _maxConcurrency;
            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
            protected override void QueueTask(Task task) => ThreadPool.UnsafeQueueUserWorkItem(_ => TryExecuteTask(task), null);
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        private sealed class CancelBeforeExecutionTaskScheduler : TaskScheduler
        {
            private readonly CancellationTokenSource _cancellation;
            private int _armed;

            public CancelBeforeExecutionTaskScheduler(CancellationTokenSource cancellation) => _cancellation = cancellation;
            public void ArmCancellation() => Volatile.Write(ref _armed, 1);
            public override int MaximumConcurrencyLevel => 4;
            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
            protected override void QueueTask(Task task)
            {
                if (Interlocked.Exchange(ref _armed, 0) != 0) _cancellation.Cancel();
                ThreadPool.UnsafeQueueUserWorkItem(_ => TryExecuteTask(task), null);
            }
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        private sealed class MultiBucketKeyRouter : FlowtideDotNet.Storage.Tree.Internal.IBPlusTreeKeyRouter<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference>
        {
            private readonly int _bucketCount;
            public MultiBucketKeyRouter(int bucketCount) => _bucketCount = bucketCount;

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
                outputSlices.Clear();
                orderedChildren?.Clear();
                resolvedNodeId = 1;
                depth = 2;
                childCount = _bucketCount;
                missingPageId = -1;
                for (int b = 0; b < _bucketCount; b++)
                {
                    orderedChildren?.Add(100 + b);
                }
                for (int s = 0; s < inputSlices.Length; s++)
                {
                    var slice = inputSlices[s];
                    var idxSpan = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(slice.SortedIndicesBytes.Span);
                    var col0 = slice.BatchRepKey.referenceBatch.Columns[0];
                    int runStart = 0;
                    long curChild = -1;
                    for (int rel = 0; rel < slice.Length; rel++)
                    {
                        long k = col0.GetValueAt(idxSpan[slice.Offset + rel], default).AsLong;
                        long child = 100 + Math.Clamp((int)(k / 100), 0, _bucketCount - 1);
                        if (rel == 0)
                        {
                            curChild = child;
                            runStart = 0;
                        }
                        else if (child != curChild)
                        {
                            outputSlices.Add((s, curChild, -1, runStart, rel - runStart));
                            curChild = child;
                            runStart = rel;
                        }
                    }
                    if (slice.Length > 0)
                    {
                        outputSlices.Add((s, curChild, -1, runStart, slice.Length - runStart));
                    }
                }
                return true;
            }

            public ValueTask WarmRoutingNodeAsync(long pageId) => ValueTask.CompletedTask;

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                TryRouteSingleLevelBatchFromCache(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int childCount, out _);
                return ValueTask.FromResult((resolved, depth, childCount));
            }
        }

        private sealed class CountingColdKeyRouter : FlowtideDotNet.Storage.Tree.Internal.IBPlusTreeKeyRouter<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference>
        {
            private readonly Func<Task> _onDirectWarm;
            private readonly Func<Task>? _onAsyncRoute;
            private bool _warmed = true;
            private int _cacheMissCount;

            public CountingColdKeyRouter(Func<Task> onDirectWarm, Func<Task>? onAsyncRoute = null)
            {
                _onDirectWarm = onDirectWarm;
                _onAsyncRoute = onAsyncRoute;
            }
            public int CacheMissCount => Volatile.Read(ref _cacheMissCount);
            public void SetCold() => Volatile.Write(ref _warmed, false);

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
                outputSlices.Clear();
                orderedChildren?.Clear();
                resolvedNodeId = 1;
                if (!Volatile.Read(ref _warmed))
                {
                    Interlocked.Increment(ref _cacheMissCount);
                    depth = 0;
                    childCount = 0;
                    missingPageId = 1;
                    return false;
                }
                orderedChildren?.Add(10);
                for (int i = 0; i < inputSlices.Length; i++)
                {
                    outputSlices.Add((i, 10, -1, 0, inputSlices[i].Length));
                }
                depth = 2;
                childCount = 1;
                missingPageId = -1;
                return true;
            }

            public async ValueTask WarmRoutingNodeAsync(long pageId)
            {
                await _onDirectWarm();
                Volatile.Write(ref _warmed, true);
            }

            public async ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                if (!Volatile.Read(ref _warmed))
                {
                    if (_onAsyncRoute != null)
                    {
                        await _onAsyncRoute();
                    }
                    Volatile.Write(ref _warmed, true);
                }
                TryRouteSingleLevelBatchFromCache(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int childCount, out _);
                return (resolved, depth, childCount);
            }
        }

        [Fact]
        public async Task UpperLevelLocking_WhenStagedBufferingDisabled_DoesNotInstallGuard()
        {
            var client = _stateManager!.GetOrCreateClient($"op_upper_disabled_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_upper_disabled_{Guid.NewGuid():N}", () => "");

            var router = new UpperGuardHostKeyRouter(bucketCount: 4);
            var defaults = new StagedTreeDefaults { Buffering = false, UpperLevelLocking = true };
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "t_upper_dis") },
                defaults,
                TaskScheduler.Default,
                PassThroughDirect,
                (_, chunk, writer) => writer.WriteAsync(new StreamEventBatch(chunk)).AsTask());
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);

            Assert.Null(router.UpperLevelGuard);
            Assert.Null(coordinator.UpperLevelLockForTests(0));
        }

        [Fact]
        public async Task UpperLevelLocking_OverrideSetters_ThrowWhileDrainIsActive()
        {
            var client = _stateManager!.GetOrCreateClient($"op_upper_override_active_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_upper_override_active_{Guid.NewGuid():N}", () => "");

            var chunkEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var router = new UpperGuardHostKeyRouter(bucketCount: 4);
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "upper_ovr_act") },
                new StagedTreeDefaults { UpperLevelLocking = true },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    chunkEntered.TrySetResult();
                    await releaseChunk.Task;
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                });
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.SetKeyRouter(0, router);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 64;

            var b1 = CreateBatch(Enumerable.Range(0, 32).Select(i => ((long)i, $"v_{i}_" + new string('x', 48), 1)).ToList());
            var totals = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRoute(0, b1, 0, out var r1));
                await Drain(r1!, totals);
                await chunkEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Throws<InvalidOperationException>(() => coordinator.UpperLevelLockingOverride = false);
                Assert.Throws<InvalidOperationException>(() => coordinator.StagedTreeBufferingOverride = false);

                releaseChunk.TrySetResult();
                await Drain(coordinator.FlushAll(), totals);

                // Once idle, override setters work again cleanly.
                coordinator.UpperLevelLockingOverride = false;
                Assert.Null(router.UpperLevelGuard);
            }
            finally
            {
                releaseChunk.TrySetResult();
                b1.Return();
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ProductionConsumer_IncrementalReleaseDropsInFlightMidBucketAndCleansUpOnThrow(bool enableWaveScheduling)
        {
            var client = _stateManager!.GetOrCreateClient($"op_prod_inc_{enableWaveScheduling}_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_prod_inc_{enableWaveScheduling}_{Guid.NewGuid():N}", () => "");

            long firstInFlight = 0;
            bool sawMidBucketDrop = false;
            StagedTreeCoordinator? coordRef = null;
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "prod_inc") },
                new StagedTreeDefaults { BufferPageBytes = 512, EnableWaveScheduling = enableWaveScheduling },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    long inf = coordRef!.InFlightBytesForTests;
                    if (firstInFlight == 0 && inf > 0)
                    {
                        firstInFlight = inf;
                    }
                    else if (firstInFlight > 0 && inf > 0 && inf < firstInFlight)
                    {
                        sawMidBucketDrop = true;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                enableWaveScheduling: enableWaveScheduling);
            coordRef = coordinator;
            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256 * 1024;
            coordinator.StagedTreeDrainPagesOverride = 2;

            var rows = Enumerable.Range(0, 300).Select(i => ((long)i, $"payload_{i}_" + new string('x', 24), 1)).ToList();
            var batch = CreateBatch(rows);
            try
            {
                Assert.True(coordinator.TryRoute(0, batch, 0, out var routed));
                await Drain(routed!, new Dictionary<(long, string, uint), long>());
                await Drain(coordinator.OnWatermark(), new Dictionary<(long, string, uint), long>());

                Assert.True(sawMidBucketDrop, $"Expected production consumer (wave={enableWaveScheduling}) to release InFlightBytes mid-bucket (firstInFlight={firstInFlight}).");
                Assert.Equal(0L, coordinator.InFlightBytesForTests);
            }
            finally
            {
                batch.Return();
            }

            // Consumer throw mid-bucket after partial release must abort cleanly and leave InFlightBytes == 0.
            int chunksSeen = 0;
            await using var throwingCoord = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "prod_inc_throw") },
                new StagedTreeDefaults { BufferPageBytes = 512, EnableWaveScheduling = enableWaveScheduling },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) =>
                {
                    int seen = Interlocked.Increment(ref chunksSeen);
                    if (seen >= 3)
                    {
                        throw new InvalidOperationException("Simulated consumer fault after partial release");
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                enableWaveScheduling: enableWaveScheduling);
            await throwingCoord.InitializeOrRestore(_stateManager.GetOrCreateClient($"op_prod_inc_throw_{Guid.NewGuid():N}"), GlobalMemoryManager.Instance, _streamMetrics!.GetOrCreateVertexMeter($"v_prod_inc_throw_{Guid.NewGuid():N}", () => ""));
            throwingCoord.StagedTreeBufferingOverride = true;
            throwingCoord.StageEveryBatchOverride = true;
            throwingCoord.StagedTreeMinSwapBytesOverride = 256 * 1024;
            throwingCoord.StagedTreeDrainPagesOverride = 2;

            var batch2 = CreateBatch(rows);
            try
            {
                Assert.True(throwingCoord.TryRoute(0, batch2, 0, out var routed2));
                await Drain(routed2!, new Dictionary<(long, string, uint), long>());
                await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(throwingCoord.OnWatermark(), new Dictionary<(long, string, uint), long>()));
                Assert.True(throwingCoord.IsAbortedForTests);
                Assert.Equal(0L, throwingCoord.InFlightBytesForTests);
                Assert.Throws<InvalidOperationException>(() => throwingCoord.EnsureFlushedForCheckpoint());
                Assert.Throws<InvalidOperationException>(() => throwingCoord.OnWatermark());
            }
            finally
            {
                batch2.Return();
            }
        }

        [Fact]
        public async Task FlushStaged_ResidualDataAbortCancelsAbandonCtsAndStopsSiblingDrain()
        {
            var client = _stateManager!.GetOrCreateClient($"op_resid_abort_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_resid_abort_{Guid.NewGuid():N}", () => "");

            var siblingEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSibling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int siblingChunksBeforeAbort = 0;
            int siblingChunksAfterAbort = 0;
            bool aborted = false;

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "resid_0"),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "resid_1")
                },
                new StagedTreeDefaults { BufferPageBytes = 512, MinSwapBytes = 256, L1FlushBytes = 256 },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    if (targetId == 1)
                    {
                        if (Volatile.Read(ref aborted))
                        {
                            Interlocked.Increment(ref siblingChunksAfterAbort);
                        }
                        else if (Interlocked.Increment(ref siblingChunksBeforeAbort) == 1)
                        {
                            siblingEntered.TrySetResult();
                            await releaseSibling.Task;
                        }
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                });

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256;
            coordinator.StagedTreeDrainPagesOverride = 1;

            var rows0 = Enumerable.Range(0, 10).Select(i => ((long)i, $"r0_{i}", 1)).ToList();
            var rows1 = Enumerable.Range(0, 120).Select(i => ((long)i, $"r1_{i}_" + new string('z', 24), 1)).ToList();
            var b0 = CreateBatch(rows0);
            var b1 = CreateBatch(rows1);
            try
            {
                // Stage and completely drain input 0 via OnWatermark BEFORE blocking input 1 on _l1Lock,
                // so input 0 has an initialized BEpsilon stage with zero drainable work (no shared _l1Lock deadlock).
                Assert.True(coordinator.TryRoute(0, b0, 0, out var r0));
                await Drain(r0!, new Dictionary<(long, string, uint), long>());
                await Drain(coordinator.OnWatermark(), new Dictionary<(long, string, uint), long>());

                // Stage input 1 (larger than MinSwapBytes/L1FlushBytes so its background drain starts and blocks on chunk 1).
                Assert.True(coordinator.TryRoute(1, b1, 0, out var r1));
                var r1Task = Drain(r1!, new Dictionary<(long, string, uint), long>());
                await siblingEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await r1Task;

                // Simulate stranded residual state on input 0's BEpsilon stage (HasData=true via an empty bucket in _buckets,
                // HasDrainableWork=false since Pages.Count==0, _totalStagedRows=1) so FlushStaged(0) hits the residual-data abort path
                // without starting a drain or touching _l1Lock.
                var stages = (Array)typeof(StagedTreeCoordinator)
                    .GetField("_bEpsilon", BindingFlags.NonPublic | BindingFlags.Instance)!
                    .GetValue(coordinator)!;
                var stage0 = stages.GetValue(0)!;
                var totalRowsField = stage0.GetType().GetField("_totalStagedRows", BindingFlags.NonPublic | BindingFlags.Instance)!;
                totalRowsField.SetValue(stage0, 1L);
                var buckets0 = stage0.GetType().GetField("_buckets", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(stage0)!;
                var dict0 = (Dictionary<long, BEpsilonBucket>)buckets0.GetType().GetField("_buckets", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(buckets0)!;
                dict0[999] = new BEpsilonBucket { BucketId = 999, HeightAboveLeaves = 1 };

                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    Drain(coordinator.OnWatermark(), new Dictionary<(long, string, uint), long>()));

                Assert.True(coordinator.IsAbortedForTests);
                Assert.True(coordinator.IsAbandonRequestedForTests, "Residual-data abort in FlushStaged must cancel _abandonCts.");

                Volatile.Write(ref aborted, true);
                releaseSibling.TrySetResult();

                // Wait for input 1's drain task to observe cancellation and exit without processing additional chunks.
                var drain1 = coordinator.GetDrainTaskForTests(1);
                if (drain1 != null)
                {
                    try { await drain1.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                }
                Assert.Equal(0, Volatile.Read(ref siblingChunksAfterAbort));
            }
            finally
            {
                releaseSibling.TrySetResult();
                b0.Return();
                b1.Return();
            }
        }

        [Fact]
        public async Task OuterJoinNullableSide_AutoEnablesWaveSchedulingAndDrainIdleSubThreshold()
        {
            var client = _stateManager!.GetOrCreateClient($"op_outer_auto_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_outer_auto_{Guid.NewGuid():N}", () => "");

            // Outer-join coordinator enables outer wave scheduler even when enableWaveScheduling=false,
            // while an inner coordinator with enableWaveScheduling=true stays strictly on baseline inner wave scheduling.
            await using var outerCoord = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "auto_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "auto_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults { EnableWaveScheduling = false, BufferPageBytes = 512, MinSwapBytes = 256, L1FlushBytes = 256 },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)),
                enableWaveScheduling: false);

            await using var innerCoord = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "in_left"),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "in_right")
                },
                new StagedTreeDefaults { EnableWaveScheduling = false, BufferPageBytes = 512, MinSwapBytes = 256, L1FlushBytes = 256 },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)),
                enableWaveScheduling: true);

            Assert.True(outerCoord.IsOuterMode);
            Assert.True(outerCoord.WaveSchedulingEnabledForTests);
            Assert.NotNull(outerCoord.OuterWaveForTests);
            Assert.Equal(new[] { 1, 0 }, outerCoord.OuterPlan!.PreferredOrder);

            Assert.False(innerCoord.IsOuterMode);
            Assert.True(innerCoord.WaveSchedulingEnabledForTests);
            Assert.Null(innerCoord.OuterWaveForTests);

            await outerCoord.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            outerCoord.StagedTreeBufferingOverride = true;
            outerCoord.StageEveryBatchOverride = true;

            var b0 = CreateBatch(new[] { (1L, "l", 1) });
            var b1 = CreateBatch(new[] { (1L, "r", 1) });
            try
            {
                Assert.True(outerCoord.TryRouteOuterSingle(0, b0, 0, useSecondaries: false, out var r0));
                await Drain(r0!, new Dictionary<(long, string, uint), long>());
                Assert.True(outerCoord.TryRouteOuterSingle(1, b1, 0, useSecondaries: false, out var r1));
                await Drain(r1!, new Dictionary<(long, string, uint), long>());
                await Drain(outerCoord.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), new Dictionary<(long, string, uint), long>());
            }
            finally
            {
                b0.Return();
                b1.Return();
            }
        }

        [Fact]
        public async Task OuterJoinWaveScheduler_PreservedYieldsImmediatelyAndNullableDrainsContinuouslyUntilHalfFull()
        {
            var client = _stateManager!.GetOrCreateClient($"op_outer_wave_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_outer_wave_{Guid.NewGuid():N}", () => "");

            var chunkOrder = new List<int>();
            var rightChunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseRightChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var leftChunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseLeftChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int rightChunks = 0;
            int leftChunks = 0;

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "wave_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "wave_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    BufferPageBytes = 512,
                    MinSwapBytes = 256,
                    L1FlushBytes = 256,
                    WaveMinMs = 60_000,
                    WaveMaxMs = 60_000,
                    WaveMaxBytes = 100L * 1024 * 1024,
                    OuterJoinWaveMaxMs = 60_000,
                    OuterJoinWaveMaxBytes = 100L * 1024 * 1024,
                    MaxBytes = 100L * 1024 * 1024,
                    NullableIdleFlushMs = 0
                },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    lock (chunkOrder)
                    {
                        chunkOrder.Add(targetId);
                    }
                    if (targetId == 1 && Interlocked.Increment(ref rightChunks) == 1)
                    {
                        rightChunk1Entered.TrySetResult();
                        await releaseRightChunk1.Task;
                    }
                    else if (targetId == 0 && Interlocked.Increment(ref leftChunks) == 1)
                    {
                        leftChunk1Entered.TrySetResult();
                        await releaseLeftChunk1.Task;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                });

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256;
            coordinator.StagedTreeDrainPagesOverride = 1;

            var rightRows1 = Enumerable.Range(0, 96).Select(i => ((long)i, $"r1_{i}_" + new string('b', 32), 1)).ToList();
            var leftRows1 = Enumerable.Range(0, 96).Select(i => ((long)i, $"l1_{i}_" + new string('a', 32), 1)).ToList();
            var bRight1 = CreateBatch(rightRows1);
            var bLeft1 = CreateBatch(leftRows1);
            try
            {
                // 1. Start preserved drainer 0 -> enters chunk 1 holding owner 0.
                Assert.True(coordinator.TryRouteOuterSingle(0, bLeft1, 0, useSecondaries: false, out var rL1));
                var rL1Task = Drain(rL1!, new Dictionary<(long, string, uint), long>());
                await leftChunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await rL1Task;
                Assert.Equal(0, coordinator.ActiveWaveOwnerForTests);

                // 2. Start nullable drainer 1 -> enters waiting queue while left holds chunk 1.
                Assert.True(coordinator.TryRouteOuterSingle(1, bRight1, 0, useSecondaries: false, out var rR1));
                await Drain(rR1!, new Dictionary<(long, string, uint), long>());
                await WaitUntilAsync(() => coordinator.IsWaveWaitingForTests(1));

                // 3. Release left chunk 1 -> preserved MUST yield immediately (0 ms despite 60s budget) and nullable runs continuously BEFORE any watermark!
                releaseLeftChunk1.TrySetResult();
                await rightChunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                releaseRightChunk1.TrySetResult();

                // Assert streaming handoff and contiguous nullable draining BEFORE calling any watermark/flush!
                await WaitUntilAsync(() => Volatile.Read(ref rightChunks) >= 3 && !coordinator.GetStaged(1).BEpsilon!.HasBufferedData);
                List<int> streamingOrder;
                lock (chunkOrder)
                {
                    streamingOrder = new List<int>(chunkOrder);
                }
                Assert.Equal(0, streamingOrder[0]);
                Assert.Equal(1, streamingOrder[1]);
                int lastStreaming1 = streamingOrder.LastIndexOf(1);
                Assert.True(lastStreaming1 >= 3, $"Expected multiple contiguous streaming nullable chunks before watermark; order=[{string.Join(",", streamingOrder)}]");
                for (int idx = 1; idx <= lastStreaming1; idx++)
                {
                    Assert.Equal(1, streamingOrder[idx]);
                }

                await Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), new Dictionary<(long, string, uint), long>());
            }
            finally
            {
                releaseRightChunk1.TrySetResult();
                releaseLeftChunk1.TrySetResult();
                bRight1.Return();
                bLeft1.Return();
            }
        }

        [Fact]
        public async Task OuterJoinWaveScheduler_MultipleNullablePeersRotateAndBoundedOverdueServesPreserved()
        {
            var client = _stateManager!.GetOrCreateClient($"op_multi_null_wave_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_multi_null_wave_{Guid.NewGuid():N}", () => "");

            var chunkOrder = new List<int>();
            var leftChunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseLeftChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int leftCount = 0;
            int r1Count = 0;
            int r2Count = 0;

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "mn_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "mn_r1", isOuterJoinNullableSide: true),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "mn_r2", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    BufferPageBytes = 512,
                    MinSwapBytes = 256,
                    L1FlushBytes = 256,
                    WaveMinMs = 0,
                    WaveMaxMs = 1,
                    WaveMaxBytes = 1, // tiny budget forces quantum completion every chunk to test 1<->2 rotation and overdue bound
                    OuterJoinWaveMaxMs = 60_000,
                    OuterJoinWaveMaxBytes = 100L * 1024 * 1024,
                    MaxBytes = 100L * 1024 * 1024,
                    NullableIdleFlushMs = 0
                },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    lock (chunkOrder)
                    {
                        chunkOrder.Add(targetId);
                    }
                    if (targetId == 0 && Interlocked.Increment(ref leftCount) == 1)
                    {
                        leftChunk1Entered.TrySetResult();
                        await releaseLeftChunk1.Task;
                    }
                    else if (targetId == 1)
                    {
                        Interlocked.Increment(ref r1Count);
                    }
                    else if (targetId == 2)
                    {
                        Interlocked.Increment(ref r2Count);
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                });

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256;
            coordinator.StagedTreeDrainPagesOverride = 1;

            var b0 = CreateBatch(Enumerable.Range(0, 128).Select(i => ((long)i, $"l0_{i}_" + new string('x', 40), 1)).ToList());
            var b1 = CreateBatch(Enumerable.Range(0, 128).Select(i => ((long)i, $"r1_{i}_" + new string('y', 40), 1)).ToList());
            var b2 = CreateBatch(Enumerable.Range(0, 128).Select(i => ((long)i, $"r2_{i}_" + new string('z', 40), 1)).ToList());
            try
            {
                // 1. Start preserved input 0 -> enters chunk 1 holding owner 0.
                Assert.True(coordinator.TryRouteOuterSingle(0, b0, 0, useSecondaries: false, out var r0));
                var r0Task = Drain(r0!, new Dictionary<(long, string, uint), long>());
                await leftChunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await r0Task;

                // 2. Start both nullable inputs 1 & 2 -> both wait while preserved holds chunk 1.
                Assert.True(coordinator.TryRouteOuterSingle(1, b1, 0, useSecondaries: false, out var r1));
                await Drain(r1!, new Dictionary<(long, string, uint), long>());
                Assert.True(coordinator.TryRouteOuterSingle(2, b2, 0, useSecondaries: false, out var r2));
                await Drain(r2!, new Dictionary<(long, string, uint), long>());
                await WaitUntilAsync(() => coordinator.IsWaveWaitingForTests(1) && coordinator.IsWaveWaitingForTests(2));

                // 3. Release left chunk 1 BEFORE any watermark -> verify 1->2 AND 2->1 streaming rotation AND bounded overdue turn for preserved 0!
                releaseLeftChunk1.TrySetResult();
                await WaitUntilAsync(() => Volatile.Read(ref r1Count) >= 2 && Volatile.Read(ref r2Count) >= 2 && Volatile.Read(ref leftCount) >= 2);

                List<int> streamingOrder;
                lock (chunkOrder)
                {
                    streamingOrder = new List<int>(chunkOrder);
                }
                Assert.Equal(0, streamingOrder[0]);
                bool saw1To2 = false;
                bool saw2To1 = false;
                for (int i = 1; i + 1 < streamingOrder.Count; i++)
                {
                    if (streamingOrder[i] == 1 && streamingOrder[i + 1] == 2) saw1To2 = true;
                    if (streamingOrder[i] == 2 && streamingOrder[i + 1] == 1) saw2To1 = true;
                }
                Assert.True(saw1To2 && saw2To1, $"Expected both 1->2 and 2->1 streaming rotations before watermark; order=[{string.Join(",", streamingOrder)}]");
                int second0 = streamingOrder.IndexOf(0, 1);
                // Bounded overdue guarantee: preserved 0 waited at most 4 completed nonurgent quanta before its overdue turn!
                Assert.True(second0 > 1 && second0 <= 5, $"Expected preserved 0 overdue turn within 4 quanta; order=[{string.Join(",", streamingOrder)}]");

                await Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), new Dictionary<(long, string, uint), long>());
            }
            finally
            {
                releaseLeftChunk1.TrySetResult();
                b0.Return();
                b1.Return();
                b2.Return();
            }
        }

        [Fact]
        public async Task OuterJoinWaveScheduler_PreservedIsHalfFullGetsProtectedReliefWaveWithoutPerChunkPingPong()
        {
            var client = _stateManager!.GetOrCreateClient($"op_half_full_relief_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_half_full_relief_{Guid.NewGuid():N}", () => "");

            var chunkOrder = new List<int>();
            var rightChunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseRightChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int leftCount = 0;
            int rightCount = 0;

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "hf_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "hf_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    BufferPageBytes = 512,
                    MinSwapBytes = 256,
                    L1FlushBytes = 256,
                    WaveMinMs = 60_000,
                    WaveMaxMs = 60_000,
                    WaveMaxBytes = 100L * 1024 * 1024,
                    OuterJoinWaveMaxMs = 60_000,
                    OuterJoinWaveMaxBytes = 100L * 1024 * 1024,
                    MaxBytes = 5000,
                    NullableIdleFlushMs = 0
                },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    lock (chunkOrder)
                    {
                        chunkOrder.Add(targetId);
                    }
                    if (targetId == 0)
                    {
                        Interlocked.Increment(ref leftCount);
                    }
                    else if (targetId == 1 && Interlocked.Increment(ref rightCount) == 1)
                    {
                        rightChunk1Entered.TrySetResult();
                        await releaseRightChunk1.Task;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                });

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256;
            coordinator.StagedTreeDrainPagesOverride = 1;

            // Left has 256 rows (~14 KB >> 2500B IsHalfFull); right has 32 rows (< 2500B).
            var bLeft = CreateBatch(Enumerable.Range(0, 256).Select(i => ((long)i, $"l_{i}_" + new string('a', 40), 1)).ToList());
            var bRight = CreateBatch(Enumerable.Range(0, 32).Select(i => ((long)i, $"r_{i}_" + new string('b', 32), 1)).ToList());
            try
            {
                // 1. Start right (nullable) first -> holds chunk 1 as owner 1.
                Assert.True(coordinator.TryRouteOuterSingle(1, bRight, 0, useSecondaries: false, out var rR));
                var rRTask = Drain(rR!, new Dictionary<(long, string, uint), long>());
                await rightChunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await rRTask;

                // 2. Start IsHalfFull preserved input 0 -> waits while right holds chunk 1.
                Assert.True(coordinator.TryRouteOuterSingle(0, bLeft, 0, useSecondaries: false, out var rL));
                await Drain(rL!, new Dictionary<(long, string, uint), long>());
                await WaitUntilAsync(() => coordinator.IsWaveWaitingForTests(0));

                // 3. Release right chunk 1 -> right hands off to IsHalfFull left (Relief grant), which runs consecutive relief chunks BEFORE watermark!
                releaseRightChunk1.TrySetResult();
                await WaitUntilAsync(() => Volatile.Read(ref leftCount) >= 3);

                List<int> order;
                lock (chunkOrder)
                {
                    order = new List<int>(chunkOrder);
                }
                Assert.Equal(1, order[0]);
                Assert.Equal(0, order[1]);
                Assert.Equal(0, order[2]);
                Assert.Equal(0, order[3]);

                await Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), new Dictionary<(long, string, uint), long>());
            }
            finally
            {
                releaseRightChunk1.TrySetResult();
                bLeft.Return();
                bRight.Return();
            }
        }

        [Fact]
        public async Task OuterWaveScheduler_NonOwnerParksBeforeReselection_DoesNotLeavePhantomOwner()
        {
            var clock = new ManualTimeProvider();
            var scheduler = new OuterWaveScheduler(
                OuterInputPlan.FromMask(new[] { false, true, true }),
                _ => false,
                clock.GetTimestamp,
                start => clock.GetElapsedTime(start).TotalMilliseconds,
                () => 1000, () => 1000, () => 100,
                () => 1000, () => 100, () => 0.0);
            await using var stage1 = new BEpsilonTreeStage(
                _stateManager!.GetOrCreateClient($"ow_nonowner_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance, new List<int> { 0 }, 2, "nonowner",
                false, false, 1024, 1024, 64 * 1024, 1024, TaskScheduler.Default);
            var channel1 = Channel.CreateUnbounded<BEpsilonChunkResult>();
            using var parkedCts = new CancellationTokenSource();
            using var waitingCts = new CancellationTokenSource();
            Task<BEpsilonWorkItem?>? parkedTask = null;
            Task<long>? preservedTask = null;
            try
            {
                long first1 = await scheduler.AcquireWaveGroupAsync(1, CancellationToken.None);
                var secondTask = scheduler.AcquireWaveGroupAsync(2, CancellationToken.None).AsTask();
                preservedTask = scheduler.AcquireWaveGroupAsync(0, waitingCts.Token).AsTask();
                scheduler.CompleteWaveGroup(1, first1, 100);
                long first2 = await secondTask.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(2, scheduler.VolatileOwner);

                scheduler.SetConsumerWaiting(1, true);
                scheduler.TryReleaseIdleOwner(1, stage1, channel1.Reader);
                var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                parkedTask = stage1.BucketsForTests.TakeNextBucketOuterNullableAsync(() =>
                {
                    scheduler.TryReleaseIdleOwner(1, stage1, channel1.Reader);
                    parked.TrySetResult();
                }, parkedCts.Token).AsTask();
                await parked.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(stage1.IsOuterProducerParkedIdle);
                Assert.Equal(2, scheduler.VolatileOwner);

                scheduler.CompleteWaveGroup(2, first2, 1);
                scheduler.ReleaseOnExit(2);

                Assert.Equal(0, scheduler.VolatileOwner);
                long preserved = await preservedTask.WaitAsync(TimeSpan.FromSeconds(5));
                scheduler.CancelWaveGroup(0, preserved);
            }
            finally
            {
                parkedCts.Cancel();
                waitingCts.Cancel();
                if (parkedTask != null) { try { await parkedTask; } catch { } }
                if (preservedTask != null) { try { await preservedTask; } catch { } }
                scheduler.ReleaseOnExit(0);
                scheduler.ReleaseOnExit(1);
                scheduler.ReleaseOnExit(2);
            }
        }

        [Fact]
        public async Task OuterWaveScheduler_Fairness_RenewalsShortTurnsProtectionAndTieBreaking()
        {
            var clock = new ManualTimeProvider();
            var halfFull = new bool[3];
            var plan = OuterInputPlan.FromMask(new[] { false, true, true });
            int waveMaxMs = 1000;
            long waveMaxBytes = 100;
            int outerMaxMs = 250;
            long outerMaxBytes = 1000;

            var scheduler = new OuterWaveScheduler(
                plan,
                i => Volatile.Read(ref halfFull[i]),
                clock.GetTimestamp,
                start => clock.GetElapsedTime(start).TotalMilliseconds,
                () => 0,
                () => waveMaxMs,
                () => waveMaxBytes,
                () => outerMaxMs,
                () => outerMaxBytes,
                () => 0.0);

            // 1. Same-owner renewals increment Q and make waiting preserved input 0 overdue after 4 quanta.
            long tok1 = await scheduler.AcquireWaveGroupAsync(1, CancellationToken.None);
            var wait0 = scheduler.AcquireWaveGroupAsync(0, CancellationToken.None).AsTask();
            Assert.True(scheduler.IsWaitingForTests(0));
            for (int q = 1; q <= 4; q++)
            {
                scheduler.CompleteWaveGroup(1, tok1, accumulatedBytes: 100); // hits budget -> Q increments
                Assert.Equal(q, scheduler.CompletedNonUrgentQuantaForTests);
                if (q < 4)
                {
                    Assert.Equal(1, scheduler.VolatileOwner); // renewed to nullable 1
                    tok1 = await scheduler.AcquireWaveGroupAsync(1, CancellationToken.None);
                }
            }
            // At Q==4, preserved 0 MUST become Overdue and win immediately!
            long tok0 = await wait0.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, scheduler.VolatileOwner);
            Assert.Equal(OuterWaveGrantKind.Overdue, scheduler.CurrentGrantKindForTests);

            // Overdue protection survives nullable peer waiting until Overdue budget is hit.
            var wait1Again = scheduler.AcquireWaveGroupAsync(1, CancellationToken.None).AsTask();
            scheduler.CompleteWaveGroup(0, tok0, accumulatedBytes: 10); // below 1000-byte Overdue budget
            Assert.Equal(0, scheduler.VolatileOwner); // protected Overdue retained!
            Assert.False(wait1Again.IsCompleted);
            tok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            scheduler.CompleteWaveGroup(0, tok0, accumulatedBytes: 1000); // Overdue budget hit -> hands off to nullable 1
            long tok1After = await wait1Again.WaitAsync(TimeSpan.FromSeconds(5));
            scheduler.CompleteWaveGroup(1, tok1After, accumulatedBytes: 10);
            scheduler.ReleaseOnExit(1);
            scheduler.ReleaseOnExit(0);

            // 2. Relief grant protection survives crossing below IsHalfFull!
            scheduler.Reset();
            Volatile.Write(ref halfFull[0], true);
            tok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            Assert.Equal(OuterWaveGrantKind.Relief, scheduler.CurrentGrantKindForTests);
            var waitNullable = scheduler.AcquireWaveGroupAsync(1, CancellationToken.None).AsTask();
            Volatile.Write(ref halfFull[0], false); // drops below half-full mid-grant!
            scheduler.CompleteWaveGroup(0, tok0, accumulatedBytes: 10); // still well under 1000-byte relief budget
            Assert.Equal(0, scheduler.VolatileOwner);
            Assert.Equal(OuterWaveGrantKind.Relief, scheduler.CurrentGrantKindForTests);
            Assert.False(waitNullable.IsCompleted);
            tok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            scheduler.CompleteWaveGroup(0, tok0, accumulatedBytes: 1000); // exhaust relief budget -> hands off to nullable 1
            long tokN = await waitNullable.WaitAsync(TimeSpan.FromSeconds(5));
            scheduler.CompleteWaveGroup(1, tokN, accumulatedBytes: 10);
            scheduler.ReleaseOnExit(0);
            scheduler.ReleaseOnExit(1);

            // 3. Alternating productive sub-budget short turns (park after 1 tiny chunk) MUST increment Q and serve preserved 0 at Q==4!
            scheduler.Reset();
            waveMaxBytes = 100L * 1024 * 1024; // huge budget so turns NEVER hit budget — only productive early departures!
            var stage1 = new BEpsilonTreeStage(_stateManager!.GetOrCreateClient($"ow_s1_{Guid.NewGuid():N}"), GlobalMemoryManager.Instance, new List<int> { 0 }, 2, "s1", false, false, 1024, 1024, 64 * 1024, 1024, TaskScheduler.Default);
            var stage2 = new BEpsilonTreeStage(_stateManager!.GetOrCreateClient($"ow_s2_{Guid.NewGuid():N}"), GlobalMemoryManager.Instance, new List<int> { 0 }, 2, "s2", false, false, 1024, 1024, 64 * 1024, 1024, TaskScheduler.Default);
            var ch1 = Channel.CreateUnbounded<BEpsilonChunkResult>();
            var ch2 = Channel.CreateUnbounded<BEpsilonChunkResult>();
            using var parkCts1 = new CancellationTokenSource();
            using var parkCts2 = new CancellationTokenSource();
            var p1Parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var p2Parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var parkTask1 = stage1.BucketsForTests.TakeNextBucketOuterNullableAsync(() => p1Parked.TrySetResult(), parkCts1.Token).AsTask();
            var parkTask2 = stage2.BucketsForTests.TakeNextBucketOuterNullableAsync(() => p2Parked.TrySetResult(), parkCts2.Token).AsTask();
            await p1Parked.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await p2Parked.Task.WaitAsync(TimeSpan.FromSeconds(5));

            try
            {
                long first1 = await scheduler.AcquireWaveGroupAsync(1, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
                var wait0Short = scheduler.AcquireWaveGroupAsync(0, CancellationToken.None).AsTask();
                // Queue nullable 2 BEFORE nullable 1 parks so handoff goes deterministically 1 -> 2 (never waking 0 early).
                var wait2Turn2 = scheduler.AcquireWaveGroupAsync(2, CancellationToken.None).AsTask();
                Assert.False(wait0Short.IsCompleted);
                Assert.False(wait2Turn2.IsCompleted);

                // Turn 1: input 1 runs 1 tiny productive chunk (10 bytes << 100 MB) and parks idle -> Q becomes 1, hands off to nullable 2.
                scheduler.CompleteWaveGroup(1, first1, accumulatedBytes: 10);
                scheduler.SetConsumerWaiting(1, true);
                scheduler.TryReleaseIdleOwner(1, stage1, ch1.Reader);
                scheduler.SetConsumerWaiting(1, false);
                Assert.Equal(1, scheduler.CompletedNonUrgentQuantaForTests);
                long first2 = await wait2Turn2.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(2, scheduler.VolatileOwner);
                Assert.False(wait0Short.IsCompleted);

                // Turn 2: queue nullable 1, then input 2 runs 1 tiny chunk and parks -> Q becomes 2, hands off to nullable 1.
                var wait1Turn3 = scheduler.AcquireWaveGroupAsync(1, CancellationToken.None).AsTask();
                scheduler.CompleteWaveGroup(2, first2, accumulatedBytes: 10);
                scheduler.SetConsumerWaiting(2, true);
                scheduler.TryReleaseIdleOwner(2, stage2, ch2.Reader);
                scheduler.SetConsumerWaiting(2, false);
                Assert.Equal(2, scheduler.CompletedNonUrgentQuantaForTests);
                long second1 = await wait1Turn3.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, scheduler.VolatileOwner);
                Assert.False(wait0Short.IsCompleted);

                // Turn 3: queue nullable 2, then input 1 runs 1 tiny chunk and parks -> Q becomes 3, hands off to nullable 2.
                var wait2Turn4 = scheduler.AcquireWaveGroupAsync(2, CancellationToken.None).AsTask();
                scheduler.CompleteWaveGroup(1, second1, accumulatedBytes: 10);
                scheduler.SetConsumerWaiting(1, true);
                scheduler.TryReleaseIdleOwner(1, stage1, ch1.Reader);
                scheduler.SetConsumerWaiting(1, false);
                Assert.Equal(3, scheduler.CompletedNonUrgentQuantaForTests);
                long second2 = await wait2Turn4.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(2, scheduler.VolatileOwner);
                Assert.False(wait0Short.IsCompleted);

                // Turn 4: queue nullable 1, then input 2 runs 1 tiny chunk and parks -> Q becomes 4 -> preserved 0 MUST beat ready nullable 1!
                var wait1Turn5 = scheduler.AcquireWaveGroupAsync(1, CancellationToken.None).AsTask();
                scheduler.CompleteWaveGroup(2, second2, accumulatedBytes: 10);
                scheduler.SetConsumerWaiting(2, true);
                scheduler.TryReleaseIdleOwner(2, stage2, ch2.Reader);
                scheduler.SetConsumerWaiting(2, false);
                Assert.Equal(4, scheduler.CompletedNonUrgentQuantaForTests);

                long overdue0 = await wait0Short.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(0, scheduler.VolatileOwner);
                Assert.Equal(OuterWaveGrantKind.Overdue, scheduler.CurrentGrantKindForTests);
                Assert.False(wait1Turn5.IsCompleted);
                scheduler.CompleteWaveGroup(0, overdue0, accumulatedBytes: 10);
                scheduler.ReleaseOnExit(0);

                long afterOverdue1 = await wait1Turn5.WaitAsync(TimeSpan.FromSeconds(5));
                scheduler.CompleteWaveGroup(1, afterOverdue1, accumulatedBytes: 10);
                scheduler.ReleaseOnExit(1);
                scheduler.ReleaseOnExit(2);
            }
            finally
            {
                parkCts1.Cancel();
                parkCts2.Cancel();
                try { await parkTask1; } catch { }
                try { await parkTask2; } catch { }
            }
        }

        [Fact]
        public async Task OuterWaveScheduler_ReservationCancelBusyPreemptionAndBothParkingOrders_ZeroNonOwnerLocks()
        {
            var clock = new ManualTimeProvider();
            var plan = OuterInputPlan.FromMask(new[] { false, true });
            var scheduler = new OuterWaveScheduler(
                plan,
                _ => false,
                clock.GetTimestamp,
                start => clock.GetElapsedTime(start).TotalMilliseconds,
                () => 0,
                () => 60_000,
                () => 100L * 1024 * 1024,
                () => 60_000,
                () => 100L * 1024 * 1024,
                () => 0.0);

            var stage0 = new BEpsilonTreeStage(_stateManager!.GetOrCreateClient($"ow_p0_{Guid.NewGuid():N}"), GlobalMemoryManager.Instance, new List<int> { 0 }, 2, "p0", false, false, 1024, 1024, 64 * 1024, 1024, TaskScheduler.Default);
            var ch0 = Channel.CreateUnbounded<BEpsilonChunkResult>();

            // 1. Single-drainer reservation blocks preemption until group completes or cancels.
            long tok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            var wait1 = scheduler.AcquireWaveGroupAsync(1, CancellationToken.None).AsTask();
            Assert.False(wait1.IsCompleted);
            // Cancellation between reservation and L1 releases reservation and hands off immediately!
            scheduler.CancelWaveGroup(0, tok0);
            long tok1 = await wait1.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, scheduler.VolatileOwner);
            scheduler.CompleteWaveGroup(1, tok1, accumulatedBytes: 10);
            scheduler.ReleaseOnExit(1);

            // 2. Non-owner empty TryRead takes ZERO _waveLock acquisitions!
            scheduler.Reset();
            long ownerTok = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            scheduler.ResetWaveLockAcquisitionsForTests();
            scheduler.SetConsumerWaiting(1, true);
            scheduler.TryReleaseIdleOwner(1, stage0, ch0.Reader); // non-owner 1 -> volatile check skips _waveLock!
            scheduler.SetConsumerWaiting(1, false);
            Assert.Equal(0L, scheduler.WaveLockAcquisitionsForTests);

            // 3. Busy producer (IsOuterProducerParkedIdle == false) with empty channel keeps wave ownership!
            scheduler.CompleteWaveGroup(0, ownerTok, accumulatedBytes: 10);
            Assert.Equal(0, scheduler.VolatileOwner);
            Assert.False(stage0.IsOuterProducerParkedIdle);
            scheduler.SetConsumerWaiting(0, true);
            scheduler.TryReleaseIdleOwner(0, stage0, ch0.Reader);
            Assert.Equal(0, scheduler.VolatileOwner); // retained while producer is busy!
            scheduler.ReleaseOnExit(0);

            // 4. Urgent ready preserved peer preempts unreserved busy-producer nullable owner immediately!
            long nullableTok = await scheduler.AcquireWaveGroupAsync(1, CancellationToken.None);
            scheduler.CompleteWaveGroup(1, nullableTok, accumulatedBytes: 10);
            Assert.Equal(1, scheduler.VolatileOwner);
            var waitUrgent = scheduler.AcquireWaveGroupAsync(0, CancellationToken.None).AsTask();
            Assert.False(waitUrgent.IsCompleted); // ordinary preserved cannot preempt unreserved busy nullable owner
            long urgentScope = scheduler.BeginDrainScope(0);
            long urgentTok = await waitUrgent.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, scheduler.VolatileOwner);
            Assert.Equal(OuterWaveGrantKind.Urgent, scheduler.CurrentGrantKindForTests);
            scheduler.EndDrainScope(urgentScope);
            scheduler.CompleteWaveGroup(0, urgentTok, accumulatedBytes: 10);
            scheduler.ReleaseOnExit(0);
            scheduler.ReleaseOnExit(1);

            // 5. Both parking-publication orders (consumer-first AND producer-first) release ownership cleanly!
            // Order A: consumerWaiting published first, then producer parks.
            scheduler.Reset();
            tok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            scheduler.CompleteWaveGroup(0, tok0, accumulatedBytes: 10);
            scheduler.SetConsumerWaiting(0, true);
            scheduler.TryReleaseIdleOwner(0, stage0, ch0.Reader); // producer not parked yet -> stays owner 0
            Assert.Equal(0, scheduler.VolatileOwner);
            using (var ctsA = new CancellationTokenSource())
            {
                var parkedA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var taskA = stage0.BucketsForTests.TakeNextBucketOuterPreservedAsync(() =>
                {
                    scheduler.TryReleaseIdleOwner(0, stage0, ch0.Reader);
                    parkedA.TrySetResult();
                }, ctsA.Token).AsTask();
                await parkedA.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(-1, scheduler.VolatileOwner); // released when producer callback ran!
                ctsA.Cancel();
                try { await taskA; } catch { }
            }
            scheduler.SetConsumerWaiting(0, false);

            // Order B: producer parks first, then consumer publishes consumerWaiting and checks TryReleaseIdleOwner.
            scheduler.Reset();
            tok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            scheduler.CompleteWaveGroup(0, tok0, accumulatedBytes: 10);
            using (var ctsB = new CancellationTokenSource())
            {
                var parkedB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var taskB = stage0.BucketsForTests.TakeNextBucketOuterPreservedAsync(() =>
                {
                    scheduler.TryReleaseIdleOwner(0, stage0, ch0.Reader); // consumerWaiting is still false -> stays owner 0
                    parkedB.TrySetResult();
                }, ctsB.Token).AsTask();
                await parkedB.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(0, scheduler.VolatileOwner);
                scheduler.SetConsumerWaiting(0, true);
                scheduler.TryReleaseIdleOwner(0, stage0, ch0.Reader); // consumer sees producer already parked -> releases!
                Assert.Equal(-1, scheduler.VolatileOwner);
                ctsB.Cancel();
                try { await taskB; } catch { }
            }
            scheduler.SetConsumerWaiting(0, false);
        }

        [Fact]
        public async Task OnInputWatermark_FlushesTargetOnlyWhileSiblingDrains_PreservesSiblingEscalation()
        {
            var client = _stateManager!.GetOrCreateClient($"op_input_wm_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_input_wm_{Guid.NewGuid():N}", () => "");

            var leftChunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseLeftChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseLeftAfterWm = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var urgentPublished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int leftChunks = 0;
            bool extra1HasData = true;
            int extra1Flushed = 0;
            int extra1Cleared = 0;
            int extra0Flushed = 0;
            int extra0Cleared = 0;
            bool extra1FlushObservedL1LockHeld = false;

            StagedTreeCoordinator? coordRef = null;
            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "iwm_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "iwm_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    BufferPageBytes = 512,
                    MinSwapBytes = 256,
                    L1FlushBytes = 256,
                    WaveMinMs = 60_000,
                    WaveMaxMs = 60_000,
                    WaveMaxBytes = 100L * 1024 * 1024,
                    OuterJoinWaveMaxMs = 60_000,
                    OuterJoinWaveMaxBytes = 100L * 1024 * 1024,
                    NullableIdleFlushMs = 0
                },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    if (targetId == 0)
                    {
                        int n = Interlocked.Increment(ref leftChunks);
                        if (n == 1)
                        {
                            leftChunk1Entered.TrySetResult();
                            await releaseLeftChunk1.Task;
                        }
                        else if (Volatile.Read(ref extra1Flushed) > 0)
                        {
                            await releaseLeftAfterWm.Task;
                        }
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                hasExtraStagedDataForInput: i => i == 1 && Volatile.Read(ref extra1HasData),
                flushExtraStagedDataForInputAsync: (i, _) =>
                {
                    if (i == 1)
                    {
                        extra1FlushObservedL1LockHeld = !coordRef!.L1LockAvailableForTests;
                        Interlocked.Increment(ref extra1Flushed);
                        Volatile.Write(ref extra1HasData, false);
                    }
                    else
                    {
                        Interlocked.Increment(ref extra0Flushed);
                    }
                    return Task.CompletedTask;
                },
                onInputWatermarkClearExtra: i =>
                {
                    if (i == 1) Interlocked.Increment(ref extra1Cleared);
                    else Interlocked.Increment(ref extra0Cleared);
                });
            coordRef = coordinator;
            coordinator.OuterWaveForTests!.OnUrgentPublishedForTests = (input, _) =>
            {
                if (input == 1)
                {
                    urgentPublished.TrySetResult();
                }
            };

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 2048;
            coordinator.StagedTreeDrainPagesOverride = 1;

            coordinator.GetStaged(0).Active = true;
            coordinator.GetStaged(1).Active = true;
            typeof(StagedTreeCoordinator).GetField("_stagedActiveCount", BindingFlags.NonPublic | BindingFlags.Instance)!.SetValue(coordinator, 2);

            var leftRows1 = Enumerable.Range(0, 48).Select(i => ((long)i, $"l_{i}_" + new string('a', 40), 1)).ToList();
            var leftRows2 = Enumerable.Range(48, 48).Select(i => ((long)i, $"l_{i}_" + new string('a', 40), 1)).ToList();
            var rightTail = new[] { (999L, "rtail", 1) };
            var bLeft1 = CreateBatch(leftRows1);
            var bLeft2 = CreateBatch(leftRows2);
            var bRight = CreateBatch(rightTail);
            var output = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRouteOuterSingle(0, bLeft1, 0, useSecondaries: false, out var rL1));
                var rL1Task = Drain(rL1!, output);
                await leftChunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await rL1Task;
                Assert.True(coordinator.IsStagedDraining(0));

                // Queue a second work item on input 0 while chunk 1 holds L1 so input 0 definitely stays draining after input 1's watermark preempts.
                Assert.True(coordinator.TryRouteOuterSingle(0, bLeft2, 0, useSecondaries: false, out var rL2));
                await Drain(rL2!, output);

                Assert.True(coordinator.TryRouteOuterSingle(1, bRight, 0, useSecondaries: false, out var rR));
                await Drain(rR!, output);
                Assert.False(coordinator.IsStagedDraining(1));

                // Deterministic state publication gate: release left chunk 1 only AFTER urgency + watermark drain are published!
                var inputWmTask = Task.Run(() => Drain(coordinator.OnOuterInputWatermark(1), output));
                await urgentPublished.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilAsync(() => coordinator.IsDrainingToWatermarkForTests(1));
                releaseLeftChunk1.TrySetResult();
                await inputWmTask.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.True(output.ContainsKey((999L, "rtail", 0u)));
                Assert.Equal(1, Volatile.Read(ref extra1Flushed));
                Assert.Equal(1, Volatile.Read(ref extra1Cleared));
                Assert.Equal(0, Volatile.Read(ref extra0Flushed));
                Assert.Equal(0, Volatile.Read(ref extra0Cleared));
                Assert.False(coordinator.IsStagedActive(1));
                Assert.True(coordinator.IsStagedActive(0));
                Assert.True(coordinator.IsStagedDraining(0));
                Assert.True(extra1FlushObservedL1LockHeld);

                releaseLeftAfterWm.TrySetResult();
                await Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), output);
                Assert.False(coordinator.HasDeferredRows);
                Assert.Equal(97, output.Count);
            }
            finally
            {
                releaseLeftChunk1.TrySetResult();
                releaseLeftAfterWm.TrySetResult();
                bLeft1.Return();
                bLeft2.Return();
                bRight.Return();
            }
        }

        [Fact]
        public async Task OnOuterInputWatermark_FaultAbortAndAbandonedEnumerationFailClosed()
        {
            var client = _stateManager!.GetOrCreateClient($"op_iwm_fault_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_iwm_fault_{Guid.NewGuid():N}", () => "");

            bool extraFaulted = true;
            await using var coordFaultOnly = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "fl_0", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "fl_1", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults { BufferPageBytes = 512, MinSwapBytes = 64 * 1024, L1FlushBytes = 64 * 1024 },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)),
                hasExtraStagedDataForInput: _ => false,
                flushExtraStagedDataForInputAsync: (_, _) => Task.CompletedTask,
                throwIfExtraFaultedForInput: i =>
                {
                    if (i == 1 && extraFaulted)
                    {
                        throw new InvalidOperationException("secondary fault with zero rows");
                    }
                });
            await coordFaultOnly.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);

            // 1. Fault-only target with 0 buffered rows MUST throw, latch _aborted, and release urgency.
            await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(coordFaultOnly.OnOuterInputWatermark(1), new Dictionary<(long, string, uint), long>()));
            Assert.Equal(-1, coordFaultOnly.OuterWaveForTests!.VolatileUrgentInput);
            Assert.True(coordFaultOnly.L1LockAvailableForTests);
            // 2. Subsequent OnOuterInputWatermark after _aborted MUST fail closed!
            extraFaulted = false;
            await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(coordFaultOnly.OnOuterInputWatermark(0), new Dictionary<(long, string, uint), long>()));

            // 3. Abandoned early enumeration clears urgency and latches _aborted!
            await using var coordAbandon = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "ab_0", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "ab_1", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults { BufferPageBytes = 512, MinSwapBytes = 64 * 1024, L1FlushBytes = 64 * 1024 },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));
            await coordAbandon.InitializeOrRestore(_stateManager!.GetOrCreateClient($"op_ab_{Guid.NewGuid():N}"), GlobalMemoryManager.Instance, metrics);
            coordAbandon.StagedTreeBufferingOverride = true;
            coordAbandon.StageEveryBatchOverride = true;
            var batch = CreateBatch(new[] { (1L, "a", 1), (2L, "b", 1) });
            try
            {
                Assert.True(coordAbandon.TryRouteOuterSingle(1, batch, 0, useSecondaries: false, out var r));
                await Drain(r!, new Dictionary<(long, string, uint), long>());
                await using (var enumerator = coordAbandon.OnOuterInputWatermark(1).GetAsyncEnumerator())
                {
                    Assert.True(await enumerator.MoveNextAsync());
                    enumerator.Current.Rent(1);
                    try
                    {
                        Assert.True(enumerator.Current.Data.Weights.Count > 0);
                    }
                    finally
                    {
                        enumerator.Current.Return();
                    }
                    // Dispose early before completion; producer yield-finally returns its own rent cleanly
                }
                Assert.Equal(-1, coordAbandon.OuterWaveForTests!.VolatileUrgentInput);
                await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(coordAbandon.OnOuterInputWatermark(1), new Dictionary<(long, string, uint), long>()));
            }
            finally
            {
                batch.Return();
            }
        }

        [Fact]
        public async Task FlushAllOuterAsync_OuterJoinFlushesNullableTier3Tier2AndExtraBeforePreserved()
        {
            var client = _stateManager!.GetOrCreateClient($"op_flush_order_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_flush_order_{Guid.NewGuid():N}", () => "");

            var events = new List<string>();
            bool extra1Pending = true;

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "fo_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "fo_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    BufferPageBytes = 512,
                    MinSwapBytes = 64 * 1024,
                    L1FlushBytes = 64 * 1024,
                    NullableIdleFlushMs = 0
                },
                TaskScheduler.Default,
                (targetId, msg, _) =>
                {
                    lock (events)
                    {
                        events.Add($"tier2:{targetId}");
                    }
                    return PassThroughDirect(targetId, msg, 0);
                },
                async (targetId, chunk, writer) =>
                {
                    lock (events)
                    {
                        events.Add($"tier3:{targetId}");
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                hasExtraStagedData: () => Volatile.Read(ref extra1Pending),
                flushExtraStagedDataAsync: _ =>
                {
                    lock (events)
                    {
                        events.Add("extra:all");
                    }
                    return Task.CompletedTask;
                },
                hasExtraStagedDataForInput: i => i == 1 && Volatile.Read(ref extra1Pending),
                flushExtraStagedDataForInputAsync: (i, _) =>
                {
                    lock (events)
                    {
                        events.Add($"extra:{i}");
                    }
                    if (i == 1)
                    {
                        Volatile.Write(ref extra1Pending, false);
                    }
                    return Task.CompletedTask;
                });

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;

            coordinator.StageEveryBatchOverride = true;
            var bLeftT3 = CreateBatch(new[] { (1L, "lt3", 1) });
            var bRightT3 = CreateBatch(new[] { (1L, "rt3", 1) });
            var bLeftT2 = CreateBatch(new[] { (2L, "lt2", 1) });
            var bRightT2 = CreateBatch(new[] { (2L, "rt2", 1) });
            try
            {
                Assert.True(coordinator.TryRouteOuterSingle(0, bLeftT3, 0, useSecondaries: false, out var r0));
                await Drain(r0!, new Dictionary<(long, string, uint), long>());
                Assert.True(coordinator.TryRouteOuterSingle(1, bRightT3, 0, useSecondaries: false, out var r1));
                await Drain(r1!, new Dictionary<(long, string, uint), long>());

                coordinator.StageEveryBatchOverride = false;
                coordinator.DeferEveryBatchOverride = true;
                Assert.True(coordinator.TryRouteOuterSingle(0, bLeftT2, 0, useSecondaries: false, out var d0));
                await Drain(d0!, new Dictionary<(long, string, uint), long>());
                Assert.True(coordinator.TryRouteOuterSingle(1, bRightT2, 0, useSecondaries: false, out var d1));
                await Drain(d1!, new Dictionary<(long, string, uint), long>());

                await Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CheckpointOrLocking), new Dictionary<(long, string, uint), long>());

                int idxRightT3 = events.IndexOf("tier3:1");
                int idxRightT2 = events.IndexOf("tier2:1");
                int idxRightExtra = events.IndexOf("extra:1");
                int idxLeftT3 = events.IndexOf("tier3:0");
                int idxLeftT2 = events.IndexOf("tier2:0");
                Assert.True(idxRightT3 >= 0 && idxRightT2 > idxRightT3 && idxRightExtra > idxRightT2,
                    $"Expected right Tier3->Tier2->Extra order; got [{string.Join(",", events)}]");
                Assert.True(idxLeftT3 > idxRightExtra && idxLeftT2 > idxLeftT3,
                    $"Expected ALL right stages before left Tier3->Tier2; got [{string.Join(",", events)}]");
            }
            finally
            {
                bLeftT3.Return();
                bRightT3.Return();
                bLeftT2.Return();
                bRightT2.Return();
            }
        }

        [Fact]
        public async Task IdleNullableTailFlush_TimestampZeroValid_499msNotExpired_500msExpired_AndUseSecondaries()
        {
            var client = _stateManager!.GetOrCreateClient($"op_idle_tail_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_idle_tail_{Guid.NewGuid():N}", () => "");

            // Start fake clock at EXACTLY 0 ticks to prove timestamp 0 is valid!
            var clock = new ManualTimeProvider(initialTicks: 0);
            var order = new List<string>();
            bool sec1HasData = false;

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "it_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "it_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    BufferPageBytes = 512,
                    MinSwapBytes = 64 * 1024,
                    L1FlushBytes = 64 * 1024,
                    NullableIdleFlushMs = 500
                },
                TaskScheduler.Default,
                (targetId, msg, _) =>
                {
                    lock (order)
                    {
                        order.Add($"direct:{targetId}:{msg.Data.Count}");
                    }
                    return PassThroughDirect(targetId, msg, 0);
                },
                async (targetId, chunk, writer) =>
                {
                    lock (order)
                    {
                        order.Add($"staged:{targetId}:{chunk.Count}");
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                timeProvider: clock,
                hasExtraStagedDataForInput: i => i == 1 && Volatile.Read(ref sec1HasData),
                flushExtraStagedDataForInputAsync: (i, _) =>
                {
                    if (i == 1)
                    {
                        lock (order)
                        {
                            order.Add("sec:1");
                        }
                        Volatile.Write(ref sec1HasData, false);
                    }
                    return Task.CompletedTask;
                });

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;

            coordinator.GetDefer(1).OnBatchApplied(DeferredInsertBuffer.MinRowsForSignal, DeferredInsertBuffer.MinRowsForSignal);
            Assert.True(coordinator.IsBuffering(1));
            var r1 = CreateBatch(new[] { (1L, "r1", 1) });
            var r2 = CreateBatch(new[] { (2L, "r2", 1) });
            var l1 = CreateBatch(new[] { (1L, "l1", 1) });
            var l2 = CreateBatch(new[] { (2L, "l2", 1) });
            var r3 = CreateBatch(new[] { (3L, "r3", 1) });
            var l3 = CreateBatch(new[] { (3L, "l3", 1) });
            try
            {
                // Arrival at timestamp == 0!
                Assert.True(coordinator.TryRouteOuterSingle(1, r1, 0, useSecondaries: true, out var rr1));
                await Drain(rr1!, new Dictionary<(long, string, uint), long>());
                Assert.True(coordinator.GetDefer(1).HasPending);

                // 499ms elapsed -> MUST NOT expire!
                clock.Advance(TimeSpan.FromMilliseconds(499));
                Assert.False(coordinator.IsOuterInputQuietExpired(1, clock.GetTimestamp()));
                Assert.False(coordinator.TryRouteOuterSingle(0, l1, 0, useSecondaries: true, out _));
                Assert.True(coordinator.GetDefer(1).HasPending);

                // Active right burst resets timestamp!
                Assert.True(coordinator.TryRouteOuterSingle(1, r2, 0, useSecondaries: true, out var rr2));
                await Drain(rr2!, new Dictionary<(long, string, uint), long>());
                clock.Advance(TimeSpan.FromMilliseconds(499));
                Assert.False(coordinator.IsOuterInputQuietExpired(1, clock.GetTimestamp()));

                // +1ms -> 500ms since r2 -> MUST expire and flush Tier-2 + secondaries BEFORE preserved input 0 probes!
                Volatile.Write(ref sec1HasData, true);
                clock.Advance(TimeSpan.FromMilliseconds(1));
                Assert.True(coordinator.IsOuterInputQuietExpired(1, clock.GetTimestamp()));
                Assert.True(coordinator.TryRouteOuterSingle(0, l2, 0, useSecondaries: true, out var rl2));
                await Drain(rl2!, new Dictionary<(long, string, uint), long>());
                Assert.False(coordinator.GetDefer(1).HasPending);
                Assert.Equal(new[] { "direct:1:2", "sec:1", "direct:0:1" }, order);

                // Part 2: Tier-3 live-raw tail completes full visibility BEFORE preserved input 0 probes!
                coordinator.GetStaged(1).Active = true;
                typeof(StagedTreeCoordinator).GetField("_stagedActiveCount", BindingFlags.NonPublic | BindingFlags.Instance)!.SetValue(coordinator, 1);
                Assert.True(coordinator.TryRouteOuterSingle(1, r3, 0, useSecondaries: false, out var rr3));
                await Drain(rr3!, new Dictionary<(long, string, uint), long>());
                Assert.True(coordinator.GetStaged(1).BEpsilon!.HasLiveRawBatches);

                clock.Advance(TimeSpan.FromMilliseconds(500));
                Assert.True(coordinator.TryRouteOuterSingle(0, l3, 0, useSecondaries: false, out var rl3));
                await Drain(rl3!, new Dictionary<(long, string, uint), long>());
                // Visible BEFORE direct probe of input 0!
                Assert.False(coordinator.GetStaged(1).BEpsilon!.HasData);
                int idxStaged1 = order.IndexOf("staged:1:1");
                int idxDirect0 = order.LastIndexOf("direct:0:1");
                Assert.True(idxStaged1 >= 0 && idxDirect0 > idxStaged1, $"Expected Tier-3 visibility before peer probe; order=[{string.Join(",", order)}]");

                await Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), new Dictionary<(long, string, uint), long>());
                Assert.False(coordinator.HasDeferredRows);
            }
            finally
            {
                r1.Return();
                r2.Return();
                l1.Return();
                l2.Return();
                r3.Return();
                l3.Return();
            }
        }

        [Fact]
        public async Task WaveScheduler_WatermarkFlushPeerPreemptsImmediatelyAndFinishesUninterrupted()
        {
            var client = _stateManager!.GetOrCreateClient($"op_wm_preempt_{Guid.NewGuid():N}");
            var metrics = _streamMetrics!.GetOrCreateVertexMeter($"v_wm_preempt_{Guid.NewGuid():N}", () => "");

            var chunkOrder = new List<int>();
            var input0Chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseInput0Chunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var urgentPublished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int input0Chunks = 0;

            // Even with huge wave budgets and tiny MaxBytes (input 0 is IsHalfFull Relief!),
            // urgent OnOuterInputWatermark(1) MUST preempt input 0 immediately after chunk 1 and finish uninterrupted.
            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "wmp_0", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "wmp_1", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    BufferPageBytes = 512,
                    MinSwapBytes = 256,
                    L1FlushBytes = 256,
                    WaveMinMs = 60_000,
                    WaveMaxMs = 60_000,
                    WaveMaxBytes = 100L * 1024 * 1024,
                    OuterJoinWaveMaxMs = 60_000,
                    OuterJoinWaveMaxBytes = 100L * 1024 * 1024,
                    MaxBytes = 1024,
                    NullableIdleFlushMs = 0
                },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    lock (chunkOrder)
                    {
                        chunkOrder.Add(targetId);
                    }
                    if (targetId == 0 && Interlocked.Increment(ref input0Chunks) == 1)
                    {
                        input0Chunk1Entered.TrySetResult();
                        await releaseInput0Chunk1.Task;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                });
            coordinator.OuterWaveForTests!.OnUrgentPublishedForTests = (input, _) =>
            {
                if (input == 1)
                {
                    urgentPublished.TrySetResult();
                }
            };

            await coordinator.InitializeOrRestore(client, GlobalMemoryManager.Instance, metrics);
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256;
            coordinator.StagedTreeDrainPagesOverride = 1;

            var b0 = CreateBatch(Enumerable.Range(0, 96).Select(i => ((long)i, $"a_{i}_" + new string('x', 32), 1)).ToList());
            var b1 = CreateBatch(Enumerable.Range(0, 96).Select(i => ((long)i, $"b_{i}_" + new string('y', 32), 1)).ToList());
            var output = new Dictionary<(long, string, uint), long>();
            try
            {
                // 1. Start input 0 -> enters chunk 1 holding IsHalfFull Relief ownership.
                Assert.True(coordinator.TryRouteOuterSingle(0, b0, 0, useSecondaries: false, out var r0));
                var r0Task = Drain(r0!, output);
                await input0Chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await r0Task;
                Assert.Equal(0, coordinator.ActiveWaveOwnerForTests);

                // 2. Start input 1 -> waits while input 0 holds chunk 1.
                Assert.True(coordinator.TryRouteOuterSingle(1, b1, 0, useSecondaries: false, out var r1));
                await Drain(r1!, output);
                await WaitUntilAsync(() => coordinator.IsWaveWaitingForTests(1));

                // 3. Start OnOuterInputWatermark(1) -> wait deterministically for urgent publication BEFORE releasing input 0 chunk 1!
                var wm1Task = Task.Run(() => Drain(coordinator.OnOuterInputWatermark(1), output));
                await urgentPublished.Task.WaitAsync(TimeSpan.FromSeconds(10));
                releaseInput0Chunk1.TrySetResult();
                await wm1Task.WaitAsync(TimeSpan.FromSeconds(10));

                await Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), output);

                List<int> order;
                lock (chunkOrder)
                {
                    order = new List<int>(chunkOrder);
                }
                Assert.Equal(0, order[0]);
                Assert.Equal(1, order[1]); // Immediate urgent preemption of Relief owner after chunk 1!
                int last1 = order.LastIndexOf(1);
                Assert.True(last1 > 1, $"Expected multiple uninterrupted chunks for urgent input 1; order=[{string.Join(",", order)}]");
                for (int idx = 1; idx <= last1; idx++)
                {
                    Assert.Equal(1, order[idx]);
                }
                Assert.Equal(192, output.Count);
            }
            finally
            {
                releaseInput0Chunk1.TrySetResult();
                b0.Return();
                b1.Return();
            }
        }

        [Fact]
        public async Task FullOuterJoin_IdleNullableTailDrainsWhenPeerIsAlsoNullable()
        {
            var clock = new ManualTimeProvider(initialTicks: TimeSpan.FromSeconds(10).Ticks);
            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "full_outer_left", isOuterJoinNullableSide: true),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "full_outer_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    BufferPageBytes = 512,
                    MinSwapBytes = 64 * 1024,
                    L1FlushBytes = 64 * 1024,
                    NullableIdleFlushMs = 500
                },
                TaskScheduler.Default,
                PassThroughDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)),
                timeProvider: clock);
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"full_outer_idle_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"full_outer_idle_{Guid.NewGuid():N}", () => ""));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;

            var right = CreateBatch(new[] { (1L, "right", 1) });
            var left = CreateBatch(new[] { (1L, "left", 1) });
            var output = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRouteOuterSingle(1, right, 0, useSecondaries: false, out var routedRight));
                await Drain(routedRight!, output);
                Assert.True(coordinator.GetStaged(1).BEpsilon!.HasLiveRawBatches);

                clock.Advance(TimeSpan.FromMilliseconds(600));
                Assert.True(coordinator.TryRouteOuterSingle(0, left, 0, useSecondaries: false, out var routedLeft));
                await Drain(routedLeft!, output);

                Assert.False(coordinator.GetStaged(1).BEpsilon!.HasLiveRawBatches,
                    "A FULL OUTER peer is also a preserved side; its arrival must trigger the quiet nullable tail safeguard.");
                Assert.False(coordinator.GetStaged(1).BEpsilon!.HasData);
                await Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), output);
            }
            finally
            {
                right.Return();
                left.Return();
            }
        }

        [Fact]
        public async Task OuterIdleNotifier_SingleSlotHandlerBeforeSendContinuationAndGenerationFaultIsolation()
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var postedEvents = new List<TriggerEvent>();
            var sendStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSend = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            Exception? faultedGen1 = null;
            Exception? faultedGen2 = null;

            using var cts1 = new CancellationTokenSource();
            using var cts2 = new CancellationTokenSource();
            var target1 = new BufferBlock<IStreamEvent>();
            var target2 = new BufferBlock<IStreamEvent>();
            var lease1 = new ControlTargetLease(target1, cts1.Token, new TaskCompletionSource().Task, ex => faultedGen1 = ex);
            var lease2 = new ControlTargetLease(target2, cts2.Token, new TaskCompletionSource().Task, ex => faultedGen2 = ex);

            var notifier = new OuterIdleNotifier(clock, async (_, ev, ct) =>
            {
                lock (postedEvents)
                {
                    postedEvents.Add(ev);
                }
                sendStarted.TrySetResult();
                return await releaseSend.Task.WaitAsync(ct);
            });

            // 1. Handler completes BEFORE SendAsync(true) continuation settles -> slot stays held until BOTH finish!
            notifier.Activate(lease1);
            notifier.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(500).Ticks);
            clock.Advance(TimeSpan.FromMilliseconds(499));
            Assert.False(notifier.HasOutstandingNotificationForTests);
            clock.Advance(TimeSpan.FromMilliseconds(1));
            await sendStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(notifier.HasOutstandingNotificationForTests);

            TriggerEvent posted;
            lock (postedEvents)
            {
                Assert.Single(postedEvents);
                posted = postedEvents[0];
            }
            Assert.True(notifier.TryBeginHandleTrigger(posted.State, out var notif));
            // Duplicate trigger delivery while active MUST be rejected!
            Assert.False(notifier.TryBeginHandleTrigger(posted.State, out _));
            // Handler acknowledges BEFORE SendAsync returns -> slot MUST stay occupied!
            long nextDue = clock.GetTimestamp() + TimeSpan.FromMilliseconds(500).Ticks;
            notifier.AcknowledgeTrigger(notif!, nextDue);
            Assert.True(notifier.HasOutstandingNotificationForTests);

            // Now SendAsync settles accepted=true -> slot clears and rearms for nextDue!
            releaseSend.TrySetResult(true);
            await notif!.SendFinished!.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(notifier.HasOutstandingNotificationForTests);
            Assert.Equal(nextDue, notifier.NextDueTimestampForTests);
            Assert.Null(faultedGen1);

            // 2. Live send rejection faults ONLY the captured generation (verified on lease1 and independently on lease2).
            var send2Started = new TaskCompletionSource<TriggerEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSend2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var notifier2 = new OuterIdleNotifier(clock, async (_, ev, ct) =>
            {
                send2Started.TrySetResult(ev);
                return await releaseSend2.Task.WaitAsync(ct);
            });
            notifier2.Activate(lease1);
            notifier2.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(10).Ticks);
            clock.Advance(TimeSpan.FromMilliseconds(10));
            var ev2 = await send2Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var notif2 = Assert.IsType<OuterIdleNotifier.IdleNotification>(ev2.State);
            releaseSend2.TrySetResult(false);
            await notif2.SendFinished!.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(Volatile.Read(ref faultedGen1));

            // Live rejection on lease2 DOES fault lease2 (proving faultedGen2 is genuinely wired).
            var send2bStarted = new TaskCompletionSource<TriggerEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
            var notifier2b = new OuterIdleNotifier(clock, (_, ev, _) =>
            {
                send2bStarted.TrySetResult(ev);
                return Task.FromResult(false);
            });
            notifier2b.Activate(lease2);
            notifier2b.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(10).Ticks);
            clock.Advance(TimeSpan.FromMilliseconds(10));
            var ev2b = await send2bStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.IsType<OuterIdleNotifier.IdleNotification>(ev2b.State).SendFinished!.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(Volatile.Read(ref faultedGen2));
            Volatile.Write(ref faultedGen2, null);
            await notifier2b.StopAndJoinAllAsync();
            await notifier2.StopAndJoinAllAsync();

            // 3. Stopping cancellation during StopAndJoinAllAsync is harmless (never faults lease2!).
            var send3Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var notifier3 = new OuterIdleNotifier(clock, async (_, _, ct) =>
            {
                send3Started.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                return true;
            });
            notifier3.Activate(lease2);
            notifier3.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(10).Ticks);
            clock.Advance(TimeSpan.FromMilliseconds(10));
            await send3Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await notifier3.StopAndJoinAllAsync();
            Assert.Null(faultedGen2);

            await notifier.StopAndJoinAllAsync();
        }

        [Fact]
        public async Task OuterIdleNotifier_AcceptedSendBeforeAcknowledge_KeepsSlotUntilHandlerAcknowledges()
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var posted = new TaskCompletionSource<TriggerEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSend = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            int sendCount = 0;
            using var cts = new CancellationTokenSource();
            var target = new BufferBlock<IStreamEvent>();
            Exception? faulted = null;
            var lease = new ControlTargetLease(target, cts.Token, new TaskCompletionSource().Task, ex => faulted = ex);
            var notifier = new OuterIdleNotifier(clock, async (_, sent, ct) =>
            {
                int n = Interlocked.Increment(ref sendCount);
                if (n == 1)
                {
                    posted.TrySetResult(sent);
                    return await releaseSend.Task.WaitAsync(ct);
                }
                // Guard against synchronous re-entry recursion if FinishIfAcknowledgedLocked regresses
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                return false;
            });

            notifier.Activate(lease);
            notifier.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(500).Ticks);
            clock.Advance(TimeSpan.FromMilliseconds(500));
            var ev = await posted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var notif = Assert.IsType<OuterIdleNotifier.IdleNotification>(ev.State);
            // Clear pending due time before settling so a regression clearing the slot early fails the assertion cleanly
            notifier.RequestArm(null);
            releaseSend.TrySetResult(true);
            await notif.SendFinished!.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(notif.SendSettled);
            Assert.True(notif.Accepted);
            Assert.Equal(1, Volatile.Read(ref sendCount));

            // Acceptance alone keeps the slot occupied until handler acknowledges
            Assert.True(notifier.HasOutstandingNotificationForTests);

            Assert.True(notifier.TryBeginHandleTrigger(ev.State, out var handled));
            notifier.AcknowledgeTrigger(handled!, null);
            Assert.False(notifier.HasOutstandingNotificationForTests);
            Assert.Null(faulted);
            await notifier.StopAndJoinAllAsync();
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task OuterIdleNotifier_ReplacedGeneration_RejectsLateOldNotificationAndPostsToNewLease(bool oldSendAccepted)
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var oldPosted = new TaskCompletionSource<TriggerEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
            var newPosted = new TaskCompletionSource<ControlTargetLease>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseOld = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var cts1 = new CancellationTokenSource();
            using var cts2 = new CancellationTokenSource();
            var target1 = new BufferBlock<IStreamEvent>();
            var target2 = new BufferBlock<IStreamEvent>();
            Exception? fault1 = null;
            Exception? fault2 = null;
            var lease1 = new ControlTargetLease(target1, cts1.Token, new TaskCompletionSource().Task, ex => fault1 = ex);
            var lease2 = new ControlTargetLease(target2, cts2.Token, new TaskCompletionSource().Task, ex => fault2 = ex);
            var notifier = new OuterIdleNotifier(clock, async (postLease, sent, _) =>
            {
                if (ReferenceEquals(postLease, lease1))
                {
                    oldPosted.TrySetResult(sent);
                    return await releaseOld.Task;
                }
                newPosted.TrySetResult(postLease);
                return true;
            });

            notifier.Activate(lease1);
            notifier.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(500).Ticks);
            clock.Advance(TimeSpan.FromMilliseconds(500));
            var oldEv = await oldPosted.Task.WaitAsync(TimeSpan.FromSeconds(5));

            notifier.InvalidateSynchronously();
            notifier.Activate(lease2);
            Assert.False(notifier.HasOutstandingNotificationForTests);
            Assert.False(notifier.TryBeginHandleTrigger(oldEv.State, out _));

            releaseOld.TrySetResult(oldSendAccepted);
            var oldNotif = Assert.IsType<OuterIdleNotifier.IdleNotification>(oldEv.State);
            await oldNotif.SendFinished!.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(notifier.HasOutstandingNotificationForTests);
            Assert.Null(fault1);
            Assert.Null(fault2);

            long due = clock.GetTimestamp() + TimeSpan.FromMilliseconds(500).Ticks;
            notifier.RequestArm(due);
            Assert.Equal(due, notifier.NextDueTimestampForTests);
            clock.Advance(TimeSpan.FromMilliseconds(500));
            var actualLease = await newPosted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Same(lease2, actualLease);
            Assert.True(notifier.HasOutstandingNotificationForTests);
            Assert.Null(fault1);
            Assert.Null(fault2);
            await notifier.StopAndJoinAllAsync();
        }

        [Fact]
        public async Task OuterIdleNotifier_ThrowingFaultEndpoint_CompletesActualPostTaskSuccessfully()
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            using var cts = new CancellationTokenSource();
            int faultCalls = 0;
            var lease = new ControlTargetLease(
                new BufferBlock<IStreamEvent>(),
                cts.Token,
                new TaskCompletionSource().Task,
                _ =>
                {
                    faultCalls++;
                    throw new AggregateException("throwing fault endpoint");
                });
            var notifier = new OuterIdleNotifier(clock, (_, _, _) => Task.FromResult(false));
            notifier.Activate(lease);
            try
            {
                var generationField = typeof(OuterIdleNotifier).GetField("_current", BindingFlags.NonPublic | BindingFlags.Instance)!;
                var generation = Assert.IsType<OuterIdleNotifier.Generation>(generationField.GetValue(notifier));
                var sendFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var notification = new OuterIdleNotifier.IdleNotification(generation, notificationId: 1)
                {
                    SendFinished = sendFinished.Task
                };
                generation.Outstanding = notification;

                // Observe the actual posting task; SendFinished alone also succeeds when the post task faults
                var postMethod = typeof(OuterIdleNotifier).GetMethod("PostNotificationAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
                var postTask = Assert.IsAssignableFrom<Task>(postMethod.Invoke(notifier, new object[] { notification, sendFinished }));
                await postTask.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.True(postTask.IsCompletedSuccessfully);
                Assert.True(sendFinished.Task.IsCompletedSuccessfully);
                Assert.True(generation.Stopping);
                Assert.Equal(1, faultCalls);
            }
            finally
            {
                await notifier.StopAndJoinAllAsync();
            }
        }

        [Fact]
        public async Task OuterIdleNotifier_StoppingTokenUnexpectedSendExceptionFaultCallbackThrowFailTriggerAndStaleControl()
        {
            var clock = new ManualTimeProvider(initialTicks: 0);

            // 1. Cancelled BlockLifetimeToken while generation is still current suppresses fault on rejected send
            using (var cts = new CancellationTokenSource())
            {
                Exception? stoppingFault = null;
                var sendStarted = new TaskCompletionSource<TriggerEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseSend = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var lease = new ControlTargetLease(new BufferBlock<IStreamEvent>(), cts.Token, new TaskCompletionSource().Task, ex => stoppingFault = ex);
                var notifier = new OuterIdleNotifier(clock, async (_, ev, _) =>
                {
                    sendStarted.TrySetResult(ev);
                    return await releaseSend.Task;
                });
                notifier.Activate(lease);
                notifier.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(10).Ticks);
                clock.Advance(TimeSpan.FromMilliseconds(10));
                var ev = await sendStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                cts.Cancel();
                releaseSend.TrySetResult(false);
                await Assert.IsType<OuterIdleNotifier.IdleNotification>(ev.State).SendFinished!.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Null(stoppingFault);
                await notifier.StopAndJoinAllAsync();
            }

            // 2. Throwing FaultCapturedLifetime callback inside OnSendResult is contained without unobserved task exception
            using (var cts = new CancellationTokenSource())
            {
                int faultCalls = 0;
                var sendEv = new TaskCompletionSource<TriggerEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
                var lease = new ControlTargetLease(
                    new BufferBlock<IStreamEvent>(),
                    cts.Token,
                    new TaskCompletionSource().Task,
                    _ =>
                    {
                        Interlocked.Increment(ref faultCalls);
                        throw new AggregateException("throwing cancellation callback");
                    });
                var notifier = new OuterIdleNotifier(clock, (_, ev, _) =>
                {
                    sendEv.TrySetResult(ev);
                    return Task.FromResult(false);
                });
                notifier.Activate(lease);
                notifier.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(10).Ticks);
                clock.Advance(TimeSpan.FromMilliseconds(10));
                var ev = await sendEv.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var sendFinished = Assert.IsType<OuterIdleNotifier.IdleNotification>(ev.State).SendFinished!;
                await sendFinished.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(sendFinished.IsCompletedSuccessfully);
                Assert.Equal(1, Volatile.Read(ref faultCalls));
                await notifier.StopAndJoinAllAsync();
            }

            // 3. Unexpected non-OCE send exception faults live generation
            using (var cts = new CancellationTokenSource())
            {
                Exception? observedEx = null;
                var sendEv = new TaskCompletionSource<TriggerEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
                var lease = new ControlTargetLease(new BufferBlock<IStreamEvent>(), cts.Token, new TaskCompletionSource().Task, ex => observedEx = ex);
                var notifier = new OuterIdleNotifier(clock, (_, ev, _) =>
                {
                    sendEv.TrySetResult(ev);
                    return Task.FromException<bool>(new IOException("send failed unexpectedly"));
                });
                notifier.Activate(lease);
                notifier.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(10).Ticks);
                clock.Advance(TimeSpan.FromMilliseconds(10));
                var ev = await sendEv.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await Assert.IsType<OuterIdleNotifier.IdleNotification>(ev.State).SendFinished!.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.IsType<IOException>(observedEx);
                await notifier.StopAndJoinAllAsync();
            }

            // 4. FailTrigger clears outstanding slot without rearming and rejects stale/non-IdleNotification controls
            using (var cts = new CancellationTokenSource())
            {
                var sendEv = new TaskCompletionSource<TriggerEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
                var lease = new ControlTargetLease(new BufferBlock<IStreamEvent>(), cts.Token, new TaskCompletionSource().Task, _ => { });
                var notifier = new OuterIdleNotifier(clock, (_, ev, _) =>
                {
                    sendEv.TrySetResult(ev);
                    return Task.FromResult(true);
                });
                notifier.Activate(lease);
                Assert.False(notifier.TryBeginHandleTrigger(null, out _));
                Assert.False(notifier.TryBeginHandleTrigger("stale-string", out _));

                notifier.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(10).Ticks);
                clock.Advance(TimeSpan.FromMilliseconds(10));
                var ev = await sendEv.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var notif = Assert.IsType<OuterIdleNotifier.IdleNotification>(ev.State);
                await notif.SendFinished!.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(notifier.TryBeginHandleTrigger(ev.State, out var handled));
                notifier.FailTrigger(handled!);
                Assert.Null(notifier.NextDueTimestampForTests);
                Assert.False(notifier.TryBeginHandleTrigger(ev.State, out _));
                notifier.RequestArm(clock.GetTimestamp() + TimeSpan.FromMilliseconds(10).Ticks);
                Assert.Null(notifier.NextDueTimestampForTests);
                await notifier.StopAndJoinAllAsync();
                Assert.False(notifier.HasOutstandingNotificationForTests);
            }

            // 5. Delayed old-generation timer callback firing after Invalidate + Activate(lease2) is ignored completely
            using (var cts1 = new CancellationTokenSource())
            using (var cts2 = new CancellationTokenSource())
            {
                var capturedCallbacks = new List<(TimerCallback Callback, object? State)>();
                var capProvider = new CapturingCallbackTimeProvider(capturedCallbacks);
                int sendCalls = 0;
                var lease1 = new ControlTargetLease(new BufferBlock<IStreamEvent>(), cts1.Token, new TaskCompletionSource().Task, _ => { });
                var lease2 = new ControlTargetLease(new BufferBlock<IStreamEvent>(), cts2.Token, new TaskCompletionSource().Task, _ => { });
                var notifier = new OuterIdleNotifier(capProvider, (_, _, _) =>
                {
                    Interlocked.Increment(ref sendCalls);
                    return Task.FromResult(true);
                });
                notifier.Activate(lease1);
                notifier.RequestArm(capProvider.GetTimestamp() + TimeSpan.FromMilliseconds(500).Ticks);
                Assert.Single(capturedCallbacks);
                var oldTimer = capturedCallbacks[0];

                notifier.InvalidateSynchronously();
                notifier.Activate(lease2);
                notifier.RequestArm(capProvider.GetTimestamp() + TimeSpan.FromMilliseconds(500).Ticks);

                // Simulate delayed ThreadPool invocation of the old generation's timer callback
                oldTimer.Callback(oldTimer.State);
                Assert.Equal(0, Volatile.Read(ref sendCalls));
                Assert.False(notifier.HasOutstandingNotificationForTests);
                await notifier.StopAndJoinAllAsync();
            }
        }

        private sealed class CapturingCallbackTimeProvider : TimeProvider
        {
            private readonly List<(TimerCallback Callback, object? State)> _captured;

            public CapturingCallbackTimeProvider(List<(TimerCallback Callback, object? State)> captured) => _captured = captured;

            public override long TimestampFrequency => TimeSpan.TicksPerSecond;
            public override long GetTimestamp() => 0;

            public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            {
                _captured.Add((callback, state));
                return new NoOpTimer();
            }

            private sealed class NoOpTimer : ITimer
            {
                public bool Change(TimeSpan dueTime, TimeSpan period) => true;
                public void Dispose() { }
                public ValueTask DisposeAsync() => ValueTask.CompletedTask;
            }
        }

        [Fact]
        public async Task OuterWaveScheduler_PreemptedConsumerWaitingOwner_MustNotBecomeZombieOwnerWhenProducerParks()
        {
            var clock = new ManualTimeProvider();
            var plan = OuterInputPlan.FromMask(new[] { false, true });
            bool input0HalfFull = false;
            var scheduler = new OuterWaveScheduler(
                plan,
                id => id == 0 && input0HalfFull,
                clock.GetTimestamp,
                start => clock.GetElapsedTime(start).TotalMilliseconds,
                () => 0,
                () => 100,
                () => 100L * 1024 * 1024,
                () => 100,
                () => 100L * 1024 * 1024,
                () => 0.0);

            await using var stage1 = new BEpsilonTreeStage(_stateManager!.GetOrCreateClient($"ow_zombie_{Guid.NewGuid():N}"), GlobalMemoryManager.Instance, new List<int> { 0 }, 2, "p1", false, false, 1024, 1024, 64 * 1024, 1024, TaskScheduler.Default);
            var ch1 = Channel.CreateUnbounded<BEpsilonChunkResult>();

            // Input 1 (nullable) owns the wave, finishes a group, and hits empty TryRead while producer 1 is busy.
            long tok1 = await scheduler.AcquireWaveGroupAsync(1, CancellationToken.None);
            scheduler.CompleteWaveGroup(1, tok1, accumulatedBytes: 10);
            Assert.Equal(1, scheduler.VolatileOwner);
            scheduler.SetConsumerWaiting(1, true);
            scheduler.TryReleaseIdleOwner(1, stage1, ch1.Reader);
            Assert.Equal(1, scheduler.VolatileOwner);

            // Input 0 (preserved) becomes half-full and preempts unreserved owner 1 into a Relief grant.
            input0HalfFull = true;
            long tok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            Assert.Equal(0, scheduler.VolatileOwner);
            Assert.Equal(OuterWaveGrantKind.Relief, scheduler.CurrentGrantKindForTests);

            // While input 0 owns the wave, producer 1 parks idle (VolatileOwner != 1 so callback skips TryReleaseIdleOwner).
            using var cts1 = new CancellationTokenSource();
            var parked1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var producer1Task = stage1.BucketsForTests.TakeNextBucketOuterNullableAsync(() =>
            {
                if (scheduler.VolatileOwner == 1)
                {
                    scheduler.TryReleaseIdleOwner(1, stage1, ch1.Reader);
                }
                parked1.TrySetResult();
            }, cts1.Token).AsTask();
            await parked1.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(stage1.IsOuterProducerParkedIdle);

            try
            {
                // Input 0 drops below half-full and finishes its Relief grant at budget.
                input0HalfFull = false;
                clock.Advance(TimeSpan.FromMilliseconds(150));
                scheduler.CompleteWaveGroup(0, tok0, accumulatedBytes: 10);

                // Input 1's consumer is parked in WaitToReadAsync and its producer is parked idle;
                // input 0 must not deadlock waiting behind a zombie owner 1.
                long nextTok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(2));
                Assert.Equal(0, scheduler.VolatileOwner);
                scheduler.CompleteWaveGroup(0, nextTok0, accumulatedBytes: 10);
                scheduler.ReleaseOnExit(0);
            }
            finally
            {
                cts1.Cancel();
                try { await producer1Task; } catch { }
            }
        }

        [Fact]
        public async Task OuterWaveScheduler_MultiGroupGrant_DoesNotCreditOwnQuantumTowardOverdueAge()
        {
            var clock = new ManualTimeProvider();
            var plan = OuterInputPlan.FromMask(new[] { false, true, true });
            var scheduler = new OuterWaveScheduler(
                plan,
                _ => false,
                clock.GetTimestamp,
                start => clock.GetElapsedTime(start).TotalMilliseconds,
                () => 0,
                () => 100,
                () => 100L * 1024 * 1024,
                () => 100,
                () => 100L * 1024 * 1024,
                () => 0.0);

            // At Q = 0, preserved input 0 runs a 2-group grant (Group 1 below budget, Group 2 hits budget -> Q = 1).
            long tok0a = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            scheduler.CompleteWaveGroup(0, tok0a, accumulatedBytes: 10);
            long tok0b = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            var wait1 = scheduler.AcquireWaveGroupAsync(1, CancellationToken.None).AsTask();
            var wait2 = scheduler.AcquireWaveGroupAsync(2, CancellationToken.None).AsTask();
            clock.Advance(TimeSpan.FromMilliseconds(100));
            scheduler.CompleteWaveGroup(0, tok0b, accumulatedBytes: 10);
            Assert.Equal(1L, scheduler.CompletedNonUrgentQuantaForTests);

            // Input 0 becomes ready again right after its grant ended at Q = 1.
            var wait0 = scheduler.AcquireWaveGroupAsync(0, CancellationToken.None).AsTask();

            // Run 3 nullable quanta (Q: 1->2, 2->3, 3->4). Input 0 has waited only 3 quanta (< 4), so it must NOT be Overdue yet.
            long tok1 = await wait1.WaitAsync(TimeSpan.FromSeconds(5));
            clock.Advance(TimeSpan.FromMilliseconds(100));
            scheduler.CompleteWaveGroup(1, tok1, accumulatedBytes: 10);
            Assert.Equal(2L, scheduler.CompletedNonUrgentQuantaForTests);

            long tok2 = await wait2.WaitAsync(TimeSpan.FromSeconds(5));
            wait1 = scheduler.AcquireWaveGroupAsync(1, CancellationToken.None).AsTask();
            clock.Advance(TimeSpan.FromMilliseconds(100));
            scheduler.CompleteWaveGroup(2, tok2, accumulatedBytes: 10);
            Assert.Equal(3L, scheduler.CompletedNonUrgentQuantaForTests);

            tok1 = await wait1.WaitAsync(TimeSpan.FromSeconds(5));
            wait2 = scheduler.AcquireWaveGroupAsync(2, CancellationToken.None).AsTask();
            clock.Advance(TimeSpan.FromMilliseconds(100));
            scheduler.CompleteWaveGroup(1, tok1, accumulatedBytes: 10);
            Assert.Equal(4L, scheduler.CompletedNonUrgentQuantaForTests);

            // At Q = 4 (only 3 quanta since Q = 1), nullable input 2 must run, NOT Overdue input 0.
            Assert.False(wait0.IsCompleted, "Input 0 should not be Overdue after only 3 peer quanta (its own grant at Q=0->1 must not count).");
            Assert.Equal(2, scheduler.VolatileOwner);
            Assert.Equal(OuterWaveGrantKind.Nullable, scheduler.CurrentGrantKindForTests);

            // Cleanup
            tok2 = await wait2.WaitAsync(TimeSpan.FromSeconds(5));
            clock.Advance(TimeSpan.FromMilliseconds(100));
            scheduler.CompleteWaveGroup(2, tok2, accumulatedBytes: 10);
            long tok0Next = await wait0.WaitAsync(TimeSpan.FromSeconds(5));
            scheduler.CompleteWaveGroup(0, tok0Next, accumulatedBytes: 10);
            scheduler.ReleaseOnExit(0);
            scheduler.ReleaseOnExit(1);
            scheduler.ReleaseOnExit(2);
        }

        [Fact]
        public async Task OuterIdleNotifier_RejectedCompletedEndpoint_WithLiveActor_MustFaultCapturedLifetime()
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var endpoint = new BufferBlock<IStreamEvent>();
            endpoint.Complete();
            await endpoint.Completion;
            var actorCompletion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var lifetime = new CancellationTokenSource();
            Exception? observedFault = null;
            var lease = new ControlTargetLease(
                endpoint,
                lifetime.Token,
                actorCompletion.Task,
                ex => observedFault = ex);
            int sendCount = 0;
            var notifier = new OuterIdleNotifier(clock, (_, _, _) =>
            {
                sendCount++;
                return Task.FromResult(false);
            });
            notifier.Activate(lease);
            try
            {
                notifier.RequestArm(TimeSpan.FromMilliseconds(500).Ticks);
                clock.Advance(TimeSpan.FromMilliseconds(500));

                Assert.Equal(1, sendCount);
                Assert.False(actorCompletion.Task.IsCompleted);
                Assert.False(lifetime.IsCancellationRequested);
                Assert.NotNull(observedFault);
            }
            finally
            {
                await notifier.StopAndJoinAllAsync();
            }
        }

        [Fact]
        public async Task OuterIterationFallback_WithOnlyTier2Pending_UsesPreferredOrder()
        {
            var order = new List<int>();
            async IAsyncEnumerable<StreamEventBatch> RecordDirect(int targetId, StreamEventBatch msg, long time)
            {
                order.Add(targetId);
                yield return msg;
                await Task.CompletedTask;
            }
            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "outer_iteration_left"),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "outer_iteration_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults { NullableIdleFlushMs = 0 },
                TaskScheduler.Default,
                RecordDirect,
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)));
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"outer_iteration_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"outer_iteration_{Guid.NewGuid():N}", () => ""));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.DeferEveryBatchOverride = true;
            var left = CreateBatch(new[] { (1L, "left", 1) });
            var right = CreateBatch(new[] { (1L, "right", 1) });
            var feedback = CreateBatch(new[] { (2L, "feedback", 1) }, iteration: 1);
            var output = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRouteOuterSingle(0, left, 0, false, out var l));
                await Drain(l!, output);
                Assert.True(coordinator.TryRouteOuterSingle(1, right, 0, false, out var r));
                await Drain(r!, output);
                Assert.True(coordinator.GetDefer(0).HasPending);
                Assert.True(coordinator.GetDefer(1).HasPending);
                Assert.Empty(order);

                coordinator.StageEveryBatchOverride = true;
                Assert.True(coordinator.TryRouteOuterSingle(1, feedback, 1, false, out var f));
                await Drain(f!, output);
                Assert.Equal(new[] { 1, 0, 1 }, order);
            }
            finally
            {
                left.Return();
                right.Return();
                feedback.Return();
            }
        }

        [Fact]
        public async Task OuterWaveScheduler_AcquireCancelledOnPreCancelledToken_HandsOffUnreservedOwner()
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var plan = OuterInputPlan.FromMask(new[] { false, true }, new[] { 1, 0 });
            var scheduler = new OuterWaveScheduler(
                plan,
                _ => false,
                () => clock.GetTimestamp(),
                start => clock.GetElapsedTime(start, clock.GetTimestamp()).TotalMilliseconds,
                () => 100,
                () => 100,
                () => long.MaxValue,
                () => 100,
                () => long.MaxValue,
                () => 0);

            long tok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None);
            scheduler.CompleteWaveGroup(0, tok0, accumulatedBytes: 10);
            Assert.Equal(0, scheduler.VolatileOwner);

            using var cts = new CancellationTokenSource();
            cts.Cancel();
            await Assert.ThrowsAsync<OperationCanceledException>(() => scheduler.AcquireWaveGroupAsync(0, cts.Token).AsTask());
            Assert.Equal(-1, scheduler.VolatileOwner);
        }

        [Fact]
        public async Task DrainBEpsilonOuter_FaultDuringActiveRootSpill_DoesNotClearStoresBeforeSpillJoins()
        {
            int chunkCount = 0;
            var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var chunk2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var failChunk2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var spillAfterWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var plan = OuterInputPlan.FromMask(new[] { false, true }, new[] { 1, 0 });
            var clock = new ManualTimeProvider(initialTicks: 0);
            var specs = new[]
            {
                new StagedTreeInputSpec(new List<int> { 0 }, 2, "outer_spill_fault_left", isOuterJoinNullableSide: false),
                new StagedTreeInputSpec(new List<int> { 0 }, 2, "outer_spill_fault_right", isOuterJoinNullableSide: true)
            };
            await using var coordinator = new StagedTreeCoordinator(
                specs,
                new StagedTreeDefaults { NullableIdleFlushMs = 0, BufferPageBytes = 4 * 1024, L1FlushBytes = 1024, MaxGroupFlushBytes = 2048, RootFlushL1WaitMs = 5000 },
                TaskScheduler.Default,
                PassThroughDirect,
                async (inputId, chunk, writer) =>
                {
                    if (inputId == 1)
                    {
                        int n = Interlocked.Increment(ref chunkCount);
                        if (n == 1)
                        {
                            chunk1Entered.TrySetResult();
                            await releaseChunk1.Task.WaitAsync(TimeSpan.FromSeconds(10));
                            await writer.WriteAsync(new StreamEventBatch(chunk));
                            return;
                        }
                        if (n == 2)
                        {
                            chunk2Entered.TrySetResult();
                            await failChunk2.Task.WaitAsync(TimeSpan.FromSeconds(10));
                            throw new InvalidOperationException("Simulated outer drainer chunk fault");
                        }
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                outerInputPlan: plan,
                timeProvider: clock);
            int gateSpill = 0;
            using var releaseSpill = new ManualResetEventSlim(false);
            var l1WaitQueued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            coordinator.SpillWorkerBudgetForTests = new BEpsilonTreeStage.SpillWorkerBudget(4);
            coordinator.OnRootFlushL1WaitQueuedForTests = () => l1WaitQueued.TrySetResult();
            coordinator.OnSpillWorkItemAfterWriteForTests = _ =>
            {
                if (Volatile.Read(ref gateSpill) != 0 && spillAfterWrite.TrySetResult())
                {
                    releaseSpill.Wait(TimeSpan.FromSeconds(10));
                }
            };
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"outer_spill_fault_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"outer_spill_fault_{Guid.NewGuid():N}", () => ""));
            coordinator.SetKeyRouter(1, new MultiBucketKeyRouter(bucketCount: 8));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 20 * 1024;

            var pad = new string('p', 256);
            var initBatches = new List<StreamEventBatch>();
            for (int b = 0; b < 3; b++)
            {
                initBatches.Add(CreateBatch(Enumerable.Range(0, 32).Select(i => ((long)((i * 100 + b) % 1200), pad, 1)).ToArray()));
            }
            var spillBatches = new List<StreamEventBatch>();
            for (int b = 0; b < 3; b++)
            {
                spillBatches.Add(CreateBatch(Enumerable.Range(0, 28).Select(i => ((long)((i * 100 + 10 + b) % 1200), pad, 1)).ToArray()));
            }
            var output = new Dictionary<(long, string, uint), long>();
            Task? secondStageTask = null;
            try
            {
                for (int b = 0; b < initBatches.Count; b++)
                {
                    Assert.True(coordinator.TryRouteOuterSingle(1, initBatches[b], b + 1, false, out var rb));
                    await Drain(rb!, output);
                }
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var bepsArr = (BEpsilonTreeStage?[])typeof(StagedTreeCoordinator)
                    .GetField("_bEpsilon", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .GetValue(coordinator)!;
                var beps = bepsArr[1]!;

                // Append spillBatches[0..1] (< 20KB, no root flush yet), then enqueue spillBatches[2] onto _l1Lock BEFORE releasing chunk 1 so it wins _l1Lock FIFO and enters SpillWorkInlineAsync.
                for (int b = 0; b < 2; b++)
                {
                    Assert.True(coordinator.TryRouteOuterSingle(1, spillBatches[b], 10 + b, false, out var rs));
                    await Drain(rs!, output);
                }
                Volatile.Write(ref gateSpill, 1);
                secondStageTask = Task.Run(async () =>
                {
                    Assert.True(coordinator.TryRouteOuterSingle(1, spillBatches[2], 12, false, out var rs));
                    await Drain(rs!, output);
                });
                await l1WaitQueued.Task.WaitAsync(TimeSpan.FromSeconds(10));
                releaseChunk1.TrySetResult();
                await spillAfterWrite.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await chunk2Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // The producer still emits: read the count once quiet
                long rowsBeforeFault = beps.TotalStagedRows;
                for (int quiet = 0, waited = 0; quiet < 3 && waited < 100; waited++)
                {
                    await Task.Delay(50);
                    long rowsNow = beps.TotalStagedRows;
                    quiet = rowsNow == rowsBeforeFault ? quiet + 1 : 0;
                    rowsBeforeFault = rowsNow;
                }
                Assert.True(rowsBeforeFault > 0);

                var drainTask = coordinator.GetDrainTaskForTests(1)!;
                failChunk2.TrySetResult();
                await Assert.ThrowsAsync<InvalidOperationException>(() => drainTask.WaitAsync(TimeSpan.FromSeconds(10)));

                // General catch must NOT clear stores or subtract TotalStagedRows while spill is still unjoined.
                Assert.True(beps.TotalStagedRows >= rowsBeforeFault,
                    $"Expected TotalStagedRows >= {rowsBeforeFault} while root spill is unjoined, got {beps.TotalStagedRows}.");
                Assert.True(beps.HasData, "Expected staging buckets/stores to remain intact until spill joins.");

                // Faulted drainer must fail closed on subsequent per-input and combined flush markers.
                await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(coordinator.OnOuterInputWatermark(1), output));
                await Assert.ThrowsAsync<InvalidOperationException>(() => Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), output));

                // Re-initializing while spill is gated must join the active root spill before resetting outer state.
                bool resetBeforeSpillReleased = false;
                var resetRan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                coordinator.OnResetOuterStateForTests = () =>
                {
                    if (!releaseSpill.IsSet)
                    {
                        resetBeforeSpillReleased = true;
                    }
                    resetRan.TrySetResult();
                };
                var restoreTask = coordinator.InitializeOrRestore(
                    _stateManager!.GetOrCreateClient($"outer_spill_fault_restore_{Guid.NewGuid():N}"),
                    GlobalMemoryManager.Instance,
                    _streamMetrics!.GetOrCreateVertexMeter($"outer_spill_fault_restore_{Guid.NewGuid():N}", () => ""));
                Assert.False(resetRan.Task.IsCompleted, "InitializeOrRestore must not reset outer state before the active root spill joins.");
                Assert.False(restoreTask.IsCompleted, "InitializeOrRestore must join the active root spill before completing.");
                releaseSpill.Set();
                await restoreTask.WaitAsync(TimeSpan.FromSeconds(10));
                await resetRan.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(resetBeforeSpillReleased, "ResetOuterState must run only after the active root spill joins.");
                Assert.False(coordinator.HasDeferredRows);
            }
            finally
            {
                releaseChunk1.TrySetResult();
                failChunk2.TrySetResult();
                releaseSpill.Set();
                if (secondStageTask != null)
                {
                    try { await secondStageTask.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                }
                foreach (var ib in initBatches) ib.Return();
                foreach (var sb in spillBatches) sb.Return();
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

        private sealed class ClearingCountChannelReader : ChannelReader<BEpsilonChunkResult>
        {
            private readonly Action _onCountRead;

            public ClearingCountChannelReader(Action onCountRead) => _onCountRead = onCountRead;

            public override bool CanCount => true;
            public override int Count
            {
                get
                {
                    _onCountRead();
                    return 0;
                }
            }
            public override bool TryRead(out BEpsilonChunkResult item)
            {
                item = default;
                return false;
            }
            public override ValueTask<bool> WaitToReadAsync(CancellationToken cancellationToken = default)
                => new ValueTask<bool>(false);
        }

        [Fact]
        public async Task OuterWaveScheduler_ReleaseReadOrder_AndUrgentReservedReclassification()
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var plan = OuterInputPlan.FromMask(new[] { false, true }, new[] { 1, 0 });
            var scheduler = new OuterWaveScheduler(
                plan,
                _ => false,
                clock.GetTimestamp,
                start => clock.GetElapsedTime(start).TotalMilliseconds,
                () => 100,
                () => 100,
                () => 1000,
                () => 100,
                () => 1000,
                () => 0);

            // 1. TryReleaseIdleOwner reads parked + Count BEFORE consumerWaiting so a consumer waking up to take a chunk keeps ownership
            await using var stage = new BEpsilonTreeStage(
                _stateManager!.GetOrCreateClient($"ow_order_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                new List<int> { 0 },
                2,
                "ow_order",
                false,
                false,
                1024,
                1024,
                64 * 1024,
                1024,
                TaskScheduler.Default);
            using var parkCts = new CancellationTokenSource();
            var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var parkTask = stage.BucketsForTests.TakeNextBucketOuterNullableAsync(() => parked.TrySetResult(), parkCts.Token).AsTask();
            await parked.Task.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                long tok1 = await scheduler.AcquireWaveGroupAsync(1, CancellationToken.None);
                scheduler.CompleteWaveGroup(1, tok1, accumulatedBytes: 10);
                scheduler.SetConsumerWaiting(1, true);
                var racingReader = new ClearingCountChannelReader(() => scheduler.SetConsumerWaiting(1, false));
                scheduler.TryReleaseIdleOwner(1, stage, racingReader);
                Assert.Equal(1, scheduler.VolatileOwner);
                Assert.Equal(0L, scheduler.CompletedNonUrgentQuantaForTests);
                scheduler.ReleaseOnExit(1);
            }
            finally
            {
                parkCts.Cancel();
                try { await parkTask; } catch { }
            }

            // 2. An already-owning input whose scope becomes urgent reclassifies to Urgent at group boundary without counting a non-urgent quantum
            scheduler.Reset();
            long tok = await scheduler.AcquireWaveGroupAsync(1, CancellationToken.None);
            Assert.Equal(OuterWaveGrantKind.Nullable, scheduler.CurrentGrantKindForTests);
            long scope = scheduler.BeginDrainScope(1);
            scheduler.CompleteWaveGroup(1, tok, accumulatedBytes: 5000);
            Assert.Equal(1, scheduler.VolatileOwner);
            Assert.Equal(OuterWaveGrantKind.Urgent, scheduler.CurrentGrantKindForTests);
            Assert.Equal(0L, scheduler.CompletedNonUrgentQuantaForTests);
            scheduler.EndDrainScope(scope);
            scheduler.ReleaseOnExit(1);
        }

        [Fact]
        public async Task ConsumeDrainChunksOuter_ContinuationByteAccumulationAndReleaseOnlyTerminator_TriggersHandoffAndOneQuantum()
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var plan = OuterInputPlan.FromMask(new[] { false, true, true }, new[] { 1, 2, 0 });
            using var l1Lock = new SemaphoreSlim(1, 1);
            var processedCount = 0;
            bool l1WasHeldAcrossAllContinuations = true;
            var chunk3Processed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "cont_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "cont_right1", isOuterJoinNullableSide: true),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "cont_right2", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    WaveMinMs = 60_000,
                    WaveMaxMs = 60_000,
                    WaveMaxBytes = 250,
                    OuterJoinWaveMaxMs = 60_000,
                    OuterJoinWaveMaxBytes = 250,
                    NullableIdleFlushMs = 0
                },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    if (l1Lock.CurrentCount != 0)
                    {
                        l1WasHeldAcrossAllContinuations = false;
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                    if (Interlocked.Increment(ref processedCount) == 3)
                    {
                        chunk3Processed.TrySetResult();
                    }
                },
                outerInputPlan: plan,
                timeProvider: clock);
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"cont_acc_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"cont_acc_{Guid.NewGuid():N}", () => ""));

            await using var beps = new BEpsilonTreeStage(
                _stateManager!.GetOrCreateClient($"cont_beps_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                new List<int> { 0 },
                2,
                "cont_beps",
                false,
                false,
                4096,
                4096,
                64 * 1024,
                4096,
                TaskScheduler.Default);
            var chunkChannel = Channel.CreateUnbounded<BEpsilonChunkResult>();
            var outputChannel = Channel.CreateUnbounded<StreamEventBatch>();
            var scheduler = coordinator.OuterWaveForTests!;

            // 3 continuation chunks each ~100 bytes (< 250 budget individually, sum ~300 >= 250 budget), then release-only terminator
            var pad = new string('c', 80);
            var c1 = CreateBatch(new[] { (1L, pad, 1) }).Data;
            var c2 = CreateBatch(new[] { (2L, pad, 1) }).Data;
            var c3 = CreateBatch(new[] { (3L, pad, 1) }).Data;
            long c1Bytes = c1.EventBatchData.GetByteSize() + (long)c1.Count * sizeof(int);
            Assert.True(c1Bytes > 80 && c1Bytes < 200, $"Expected single continuation chunk between 80 and 200 bytes, got {c1Bytes}.");
            Assert.True(c1Bytes * 3 >= 250, $"Expected 3 chunks sum >= 250, got {c1Bytes * 3}.");

            var consumerTask = coordinator.ConsumeDrainChunksOuterForTestsAsync(1, beps, chunkChannel, outputChannel.Writer, l1Lock, CancellationToken.None);
            try
            {
                await chunkChannel.Writer.WriteAsync(new BEpsilonChunkResult(c1, 0, lastGroupContinues: true, releaseBytes: 0));
                await chunkChannel.Writer.WriteAsync(new BEpsilonChunkResult(c2, 0, lastGroupContinues: true, releaseBytes: 0));
                await chunkChannel.Writer.WriteAsync(new BEpsilonChunkResult(c3, 0, lastGroupContinues: true, releaseBytes: 0));
                await chunk3Processed.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // L1 lock must still be held and ready nullable peer 2 must wait until the release-only terminator completes the group
                Assert.Equal(0, l1Lock.CurrentCount);
                Assert.Equal(1, scheduler.VolatileOwner);
                var peer2Acquire = scheduler.AcquireWaveGroupAsync(2, CancellationToken.None).AsTask();
                Assert.False(peer2Acquire.IsCompleted);
                Assert.False(beps.IsOuterProducerParkedIdle);

                // Release-only group terminator triggers CompleteWaveGroup with accumulated continuation bytes (>= 250) -> releases L1, hands off to nullable peer 2, and records exactly 1 quantum
                await chunkChannel.Writer.WriteAsync(new BEpsilonChunkResult(null, 0, lastGroupContinues: false, releaseBytes: 0));
                long peer2Tok = await peer2Acquire.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, l1Lock.CurrentCount);
                Assert.True(l1WasHeldAcrossAllContinuations);
                Assert.Equal(2, scheduler.VolatileOwner);
                Assert.Equal(1L, scheduler.CompletedNonUrgentQuantaForTests);

                scheduler.CompleteWaveGroup(2, peer2Tok, accumulatedBytes: 10);
                scheduler.ReleaseOnExit(2);
                chunkChannel.Writer.Complete();
                await consumerTask.WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                chunkChannel.Writer.TryComplete();
                while (outputChannel.Reader.TryRead(out var outBatch))
                {
                    outBatch.Return();
                }
            }
        }

        [Fact]
        public async Task DrainOuterInput_OutputPressureDeadlock_PumpsFullSiblingChannelHoldingL1Lock()
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var plan = OuterInputPlan.FromMask(new[] { false, true }, new[] { 1, 0 });
            var siblingBlockedOnWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var siblingChunkEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSiblingWrites = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "op_deadlock_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "op_deadlock_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults
                {
                    BufferPageBytes = 512,
                    MinSwapBytes = 1024,
                    L1FlushBytes = 256,
                    NullableIdleFlushMs = 0,
                    RootFlushL1WaitMs = 5000
                },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    if (targetId == 0)
                    {
                        siblingChunkEntered.TrySetResult();
                        await releaseSiblingWrites.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        // Hold L1 while filling the four-entry drain channel and blocking on another write.
                        for (int i = 0; i < 6; i++)
                        {
                            var b = CreateBatch(new[] { ((long)i, $"s{i}", 1) });
                            try
                            {
                                await writer.WriteAsync(b);
                            }
                            finally
                            {
                                b.Return();
                            }
                        }
                    }
                    else
                    {
                        await writer.WriteAsync(new StreamEventBatch(chunk));
                    }
                },
                outerInputPlan: plan,
                timeProvider: clock);
            coordinator.ChannelWriteBlockedHookForTests = () => siblingBlockedOnWrite.TrySetResult();

            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"op_deadlock_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"op_deadlock_{Guid.NewGuid():N}", () => ""));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 1024;
            coordinator.StagedTreeDrainPagesOverride = 1;

            coordinator.SetKeyRouter(1, new MultiBucketKeyRouter(bucketCount: 8));
            bool rootWaitObserved = false;
            coordinator.OnRootFlushL1WaitQueuedForTests = () =>
            {
                rootWaitObserved = true;
                Assert.Equal(1, coordinator.OuterWaveForTests!.VolatileUrgentInput);
                Assert.Equal(4, coordinator.GetStaged(0).DrainChannel!.Reader.Count);
                Assert.False(coordinator.L1LockAvailableForTests);
            };

            var left = CreateBatch(Enumerable.Range(0, 32).Select(i => ((long)i, $"l_{i}_" + new string('x', 64), 1)).ToList());
            var right = CreateBatch(new[] { (999L, "r_wm", 1) });
            var output = new Dictionary<(long, string, uint), long>();
            try
            {
                // Stage the target (< MinSwapBytes so it stays in live raw batches) before any sibling output can be pumped by StageBatch.
                Assert.True(coordinator.TryRouteOuterSingle(1, right, 2, false, out var r1));
                await Drain(r1!, output);
                Assert.True(coordinator.GetStaged(1).BEpsilon!.HasLiveRawBatches);
                Assert.False(coordinator.IsStagedDraining(1));
                Assert.True(coordinator.TryRouteOuterSingle(0, left, 1, false, out var r0));
                await Drain(r0!, output);
                await siblingChunkEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                releaseSiblingWrites.TrySetResult();
                await siblingBlockedOnWrite.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(4, coordinator.GetStaged(0).DrainChannel!.Reader.Count);
                Assert.False(coordinator.L1LockAvailableForTests);
                Assert.Empty(output);

                // The marker must pump sibling output to acquire L1 and finish the target without falling back.
                long fallbacksBefore = coordinator.StagedDirectFallbacksCountForTests;
                await Drain(coordinator.OnOuterInputWatermark(1), output).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(rootWaitObserved);
                Assert.True(coordinator.RoutingTimeoutPumpedOutputsForTests > 0,
                    "Expected timed root L1 wait to pump sibling output rather than escaping via timeout fallback.");
                Assert.Equal(fallbacksBefore, coordinator.StagedDirectFallbacksCountForTests);
                Assert.True(output.ContainsKey((999L, "r_wm", 0u)));
                Assert.True(output.ContainsKey((0L, "s0", 0u)));

                await Drain(coordinator.FlushAllOuterAsync(OuterDrainReason.CombinedWatermark), output).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(coordinator.HasDeferredRows);
            }
            finally
            {
                releaseSiblingWrites.TrySetResult();
                left.Return();
                right.Return();
            }
        }

        [Fact]
        public async Task OuterWaveScheduler_UrgentPublishedBeforeRootWait_UnavailableUrgentProducer_AndBucketOrInFlightScopedCompletion()
        {
            // 1. Unavailable urgent producer does not block ready peer, and urgency is published before root/L1 wait
            var clock = new ManualTimeProvider(initialTicks: 0);
            var plan = OuterInputPlan.FromMask(new[] { false, true }, new[] { 1, 0 });
            var scheduler = new OuterWaveScheduler(
                plan,
                _ => false,
                clock.GetTimestamp,
                start => clock.GetElapsedTime(start).TotalMilliseconds,
                () => 100,
                () => 100,
                () => 1000,
                () => 100,
                () => 1000,
                () => 0);

            long scope = scheduler.BeginDrainScope(1);
            // Urgent input 1 has no chunk ready yet -> ready peer 0 can still acquire without deadlocking
            long tok0 = await scheduler.AcquireWaveGroupAsync(0, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(0, scheduler.VolatileOwner);
            // Once urgent input 1 becomes ready, completing peer 0's group hands off immediately to urgent input 1
            var urgentWait = scheduler.AcquireWaveGroupAsync(1, CancellationToken.None).AsTask();
            scheduler.CompleteWaveGroup(0, tok0, accumulatedBytes: 10);
            long tok1 = await urgentWait.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(1, scheduler.VolatileOwner);
            Assert.Equal(OuterWaveGrantKind.Urgent, scheduler.CurrentGrantKindForTests);
            scheduler.EndDrainScope(scope);
            scheduler.CompleteWaveGroup(1, tok1, accumulatedBytes: 10);
            scheduler.ReleaseOnExit(0);
            scheduler.ReleaseOnExit(1);

            // 2. Bucket-only (no live raw batches) and in-flight-only scoped completion under OnOuterInputWatermark(1)
            var inFlightEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var urgentPublishedDuringInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int rightChunks = 0;

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "scoped_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "scoped_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults { BufferPageBytes = 512, MinSwapBytes = 256, L1FlushBytes = 256, NullableIdleFlushMs = 0 },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    if (targetId == 1 && Interlocked.Increment(ref rightChunks) == 1)
                    {
                        inFlightEntered.TrySetResult();
                        await releaseInFlight.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                outerInputPlan: plan,
                timeProvider: clock);
            coordinator.OuterWaveForTests!.OnUrgentPublishedForTests = (id, _) =>
            {
                if (id == 1) urgentPublishedDuringInFlight.TrySetResult();
            };

            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"scoped_comp_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"scoped_comp_{Guid.NewGuid():N}", () => ""));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256;
            coordinator.StagedTreeDrainPagesOverride = 1;

            var b1 = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)i, $"r_{i}_" + new string('z', 32), 1)).ToList());
            var output = new Dictionary<(long, string, uint), long>();
            try
            {
                // Stage enough rows to flush root into bucket (so _liveRawBatches is empty, only bucket/in-flight remains)
                Assert.True(coordinator.TryRouteOuterSingle(1, b1, 1, false, out var r1));
                await Drain(r1!, output);
                await inFlightEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var beps = coordinator.GetStaged(1).BEpsilon!;
                Assert.False(beps.HasLiveRawBatches);
                Assert.True(coordinator.IsStagedDraining(1));

                var wmTask = Task.Run(() => Drain(coordinator.OnOuterInputWatermark(1), output));
                await urgentPublishedDuringInFlight.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(wmTask.IsCompleted, "OnOuterInputWatermark must wait for in-flight chunk completion before returning.");
                releaseInFlight.TrySetResult();
                await wmTask.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(16, output.Count);
                Assert.False(coordinator.HasPrimaryStagedOrBufferedDataForTests(1));
            }
            finally
            {
                releaseInFlight.TrySetResult();
                b1.Return();
            }
        }

        [Fact]
        public async Task OnOuterInputWatermark_EmptyTargetClearCallback_WaitsForSiblingL1Writer()
        {
            var chunkEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var lockContended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var clearEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int drainerHoldingL1 = 0;
            bool clearRanWhileSiblingHeldL1 = false;
            int clearCalls = 0;

            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "empty_clear_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "empty_clear_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults { BufferPageBytes = 512, MinSwapBytes = 256, L1FlushBytes = 256, NullableIdleFlushMs = 0 },
                TaskScheduler.Default,
                PassThroughDirect,
                async (targetId, chunk, writer) =>
                {
                    if (targetId == 1)
                    {
                        Volatile.Write(ref drainerHoldingL1, 1);
                        try
                        {
                            chunkEntered.TrySetResult();
                            await releaseChunk.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        }
                        finally
                        {
                            Volatile.Write(ref drainerHoldingL1, 0);
                        }
                    }
                    await writer.WriteAsync(new StreamEventBatch(chunk));
                },
                outerInputPlan: OuterInputPlan.FromMask(new[] { false, true }, new[] { 1, 0 }),
                onInputWatermarkClearExtra: input =>
                {
                    if (input == 0)
                    {
                        Interlocked.Increment(ref clearCalls);
                        if (Volatile.Read(ref drainerHoldingL1) != 0)
                        {
                            clearRanWhileSiblingHeldL1 = true;
                        }
                        clearEntered.TrySetResult();
                    }
                });
            coordinator.L1LockContendedHookForTests = () => lockContended.TrySetResult();
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"empty_clear_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"empty_clear_{Guid.NewGuid():N}", () => ""));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.StageEveryBatchOverride = true;
            coordinator.StagedTreeMinSwapBytesOverride = 256;

            var batch = CreateBatch(Enumerable.Range(0, 16).Select(i => ((long)i, new string('x', 64), 1)).ToList());
            var output = new Dictionary<(long, string, uint), long>();
            Task? markerTask = null;
            try
            {
                Assert.True(coordinator.TryRouteOuterSingle(1, batch, 1, false, out var routed));
                await Drain(routed!, output);
                await chunkEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(coordinator.L1LockAvailableForTests);
                Assert.False(coordinator.HasUnfinishedOuterWork(0));

                markerTask = Task.Run(() => Drain(coordinator.OnOuterInputWatermark(0), output));

                // Escalation clearing scans sibling secondary state and must serialize with its L1 writer.
                var first = await Task.WhenAny(markerTask, lockContended.Task).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Same(lockContended.Task, first);
                Assert.False(clearEntered.Task.IsCompleted);
                Assert.False(clearRanWhileSiblingHeldL1);
                releaseChunk.TrySetResult();
                await markerTask.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(clearEntered.Task.IsCompletedSuccessfully);
                Assert.Equal(1, Volatile.Read(ref clearCalls));
                Assert.False(clearRanWhileSiblingHeldL1);
            }
            finally
            {
                releaseChunk.TrySetResult();
                if (markerTask != null)
                {
                    try { await markerTask.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                }
                batch.Return();
            }
        }

        [Fact]
        public async Task OuterBufferBatch_SeparateTier2Iterations_OldIterationFlushInvokesProcessDirectReceipt()
        {
            var directApplied = new List<(int targetId, uint iteration)>();
            await using var coordinator = new StagedTreeCoordinator(
                new[]
                {
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "old_iter_left", isOuterJoinNullableSide: false),
                    new StagedTreeInputSpec(new List<int> { 0 }, 2, "old_iter_right", isOuterJoinNullableSide: true)
                },
                new StagedTreeDefaults { BufferPageBytes = 512, MinSwapBytes = 64 * 1024, NullableIdleFlushMs = 0 },
                TaskScheduler.Default,
                (targetId, msg, time) =>
                {
                    if (msg.Data.Weights.Count > 0)
                    {
                        directApplied.Add((targetId, msg.Data.Iterations[0]));
                    }
                    return PassThroughDirect(targetId, msg, time);
                },
                async (_, chunk, writer) => await writer.WriteAsync(new StreamEventBatch(chunk)),
                separateTier2Iterations: true,
                outerInputPlan: OuterInputPlan.FromMask(new[] { false, true }, new[] { 1, 0 }));
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"old_iter_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"old_iter_{Guid.NewGuid():N}", () => ""));
            coordinator.StagedTreeBufferingOverride = true;
            coordinator.DeferEveryBatchOverride = true;

            var oldIter = CreateBatch(new[] { (1L, "old", 1) }, iteration: 2);
            var newIter = CreateBatch(new[] { (2L, "new", 1) }, iteration: 0);
            var output = new Dictionary<(long, string, uint), long>();
            try
            {
                Assert.True(coordinator.TryRouteOuterAdmittedCore(1, oldIter, 1, useSecondaries: true, out var rOld));
                await Drain(rOld!, output);
                Assert.True(coordinator.GetDefer(1).HasPending);
                Assert.Empty(directApplied);

                // Incoming iteration=0 triggers separateTier2Iterations flush of old iteration=2 through _processDirect while buffering iteration=0
                Assert.True(coordinator.TryRouteOuterAdmittedCore(1, newIter, 2, useSecondaries: true, out var rNew));
                await Drain(rNew!, output);
                Assert.Single(directApplied);
                Assert.Equal((1, 2u), directApplied[0]);
                Assert.True(coordinator.GetDefer(1).HasPending);
                Assert.True(output.ContainsKey((1L, "old", 2u)));
                Assert.False(output.ContainsKey((2L, "new", 0u)));
            }
            finally
            {
                oldIter.Return();
                newIter.Return();
            }
        }
    }
}
