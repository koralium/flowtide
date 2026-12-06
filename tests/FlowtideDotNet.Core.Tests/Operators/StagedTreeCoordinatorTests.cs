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

using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Queue;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Channels;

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

            // Restore clears the aborted latch so checkpointing is permitted again
            await coordinator.InitializeOrRestore(
                _stateManager!.GetOrCreateClient($"op_{Guid.NewGuid():N}"),
                GlobalMemoryManager.Instance,
                _streamMetrics!.GetOrCreateVertexMeter($"v_{Guid.NewGuid():N}", () => ""));
            coordinator.EnsureFlushedForCheckpoint();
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
                Assert.True(activeBytes <= expectedSliceBytes * 2L,
                    $"Expected ActiveBytes ({activeBytes}) within 2x of 100-row slice ({expectedSliceBytes}), not inflated full inner ({inflatedFullBytes})");
            }
            finally
            {
                batch.Return();
            }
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
                long copiedBytes = (long)keyView.GetByteSize(0, selectedRows - 1)
                    + payloadView.GetByteSize(0, selectedRows - 1)
                    + selectedRows * sizeof(int);
                var batch = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { keyView, payloadView }));
                batch.Rent(1);
                try
                {
                    Assert.True(averageEstimate < pageSize,
                        $"Average estimate ({averageEstimate}) must stay below the {pageSize}-byte split guard to exercise skew");
                    Assert.True(copiedBytes > pageSize * 10L,
                        $"Selected rows must copy substantially more than one page: {copiedBytes} bytes");
                    await staged.AddBatch(batch.EventBatchData, batch.Weights, batch.Count, allocator);

                    var writer = await FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinInputState.CreateWriter(
                        client, "skewed_0", order, 2, allocator, ephemeral: true);
                    int pages = 0;
                    int rows = 0;
                    int largestLeafBytes = 0;
                    using (var iterator = writer.Tree.CreateIterator())
                    {
                        await iterator.SeekFirst();
                        await foreach (var page in iterator)
                        {
                            pages++;
                            rows += page.Keys.Count;
                            largestLeafBytes = Math.Max(largestLeafBytes, page.Keys.GetByteSize() + page.Keys.Count * sizeof(int));
                        }
                    }

                    Assert.Equal(selectedRows, rows);
                    Assert.True(pages > 1,
                        $"Skewed selected payload bypassed leaf splitting: {pages} leaf, {largestLeafBytes} bytes, " +
                        $"ActiveBytes={staged.ActiveBytes}, average estimate={averageEstimate}, copied bytes={copiedBytes}");
                    Assert.True(staged.ActiveBytes >= copiedBytes,
                        $"ActiveBytes ({staged.ActiveBytes}) must reflect exact copied bytes ({copiedBytes})");
                }
                finally
                {
                    batch.Return();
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
            var previous = new StagedTree(order, 2, "historical");
            await previous.InitializeAsync(client, allocator);
            Assert.False(client.StateExists("historical_0"));
            Assert.False(client.StateExists("historical_1"));
            var batch = CreateBatch(new[] { (1L, "survivor", 1) });
            try
            {
                await previous.AddBatch(batch.Data.EventBatchData, batch.Data.Weights, batch.Data.Count, allocator);
                var (first, _) = previous.SwapForDrain();
                await previous.AddBatch(batch.Data.EventBatchData, batch.Data.Weights, batch.Data.Count, allocator);
                var second = await FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinInputState.CreateWriter(
                    client, "historical_1", order, 2, allocator, ephemeral: true);
                var key = new FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference
                {
                    referenceBatch = batch.Data.EventBatchData,
                    RowIndex = 0
                };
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
            public Func<string, Task>? SeekFirstGate;

            public FaultingClearStateManagerClient(IStateManagerClient inner) => _inner = inner;

            public IStateManagerClient GetChildManager(string name) => new FaultingClearStateManagerClient(_inner.GetChildManager(name)) { SeekFirstGate = SeekFirstGate };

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

        private sealed class FaultingClearTree<K, V, TKeyContainer, TValueContainer> : IBPlusTree<K, V, TKeyContainer, TValueContainer>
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
            public ValueTask<(bool found, V? value)> GetValue(in K key) => _inner.GetValue(in key);
            public ValueTask<(bool found, K? key)> GetKey(in K key) => _inner.GetKey(in key);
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
    }
}
