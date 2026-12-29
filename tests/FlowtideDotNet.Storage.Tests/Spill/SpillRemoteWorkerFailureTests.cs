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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using System.Reflection;

namespace FlowtideDotNet.Storage.Tests.Spill;

public sealed class SpillRemoteWorkerFailureTests
{
    [Fact]
    public async Task AsyncFailureCallback_CanResetAfterRecoveryWithoutWaitingForItself()
    {
        using var memory = new StreamMemoryManager("spill_async_callback_self_recovery");
        var recoveryEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var callbackFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        SpillStore? store = null;
        store = new SpillStore(
            memory.CreateOperatorMemoryManager("spill"),
            new SpillStoreOptions(),
            spillFilePath: null,
            transportOverride: new InMemoryFaultRawFileTransport(4096),
            onTerminalFailure: _ =>
            {
                try
                {
                    store!.ResetAfterRecovery();
                    callbackFinished.TrySetResult();
                }
                catch (Exception ex)
                {
                    callbackFinished.TrySetException(ex);
                }
            });
        store.OnBeforeRecoveryDrainForTests = () => recoveryEntered.TrySetResult();
        bool completedWithoutDisposal = false;
        try
        {
            store.TriggerTerminalFailure(new InvalidDataException("Simulated worker fault."), expectedEpoch: 0, dispatchCallbackAsync: true);
            await recoveryEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            try
            {
                await callbackFinished.Task.WaitAsync(TimeSpan.FromSeconds(1));
                completedWithoutDisposal = true;
            }
            catch (TimeoutException)
            {
                // Disposal releases a self-wait so a regression fails without stranding the test process.
            }
        }
        finally
        {
            store.Dispose();
            await callbackFinished.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        Assert.True(completedWithoutDisposal, "The failure callback's recovery must complete before disposal releases its callback-drain wait.");
        Assert.Equal(0L, memory.GetAllocatedMemory());
    }

    [Fact]
    public async Task AsyncFailureCallback_CanResetWhileConcurrentRecoveryDrainsCallbacks()
    {
        using var memory = new StreamMemoryManager("spill_async_callback_concurrent_recovery");
        var callbackStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var recoveryEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCallback = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var callbackFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        SpillStore? store = null;
        store = new SpillStore(
            memory.CreateOperatorMemoryManager("spill"),
            new SpillStoreOptions(),
            spillFilePath: null,
            transportOverride: new InMemoryFaultRawFileTransport(4096),
            onTerminalFailure: _ =>
            {
                try
                {
                    callbackStarted.TrySetResult();
                    releaseCallback.Task.GetAwaiter().GetResult();
                    store!.ResetAfterRecovery();
                    callbackFinished.TrySetResult();
                }
                catch (Exception ex)
                {
                    callbackFinished.TrySetException(ex);
                }
            });
        store.OnBeforeRecoveryDrainForTests = () => recoveryEntered.TrySetResult();
        Task? recoveryTask = null;
        bool completedWithoutDisposal = false;
        try
        {
            store.TriggerTerminalFailure(new InvalidDataException("Simulated worker fault."), expectedEpoch: 0, dispatchCallbackAsync: true);
            await callbackStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            recoveryTask = Task.Run(store.ResetAfterRecovery);
            await recoveryEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            releaseCallback.TrySetResult();
            try
            {
                await Task.WhenAll(recoveryTask, callbackFinished.Task).WaitAsync(TimeSpan.FromSeconds(1));
                completedWithoutDisposal = true;
            }
            catch (TimeoutException)
            {
                // Disposal releases callback drain before acquiring the recovery lock.
            }
        }
        finally
        {
            releaseCallback.TrySetResult();
            store.Dispose();
            if (recoveryTask != null)
            {
                await recoveryTask.WaitAsync(TimeSpan.FromSeconds(5));
            }
            await callbackFinished.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        Assert.True(completedWithoutDisposal, "Recovery must not hold its serialization lock while waiting for a callback that also needs recovery.");
        Assert.Equal(0L, memory.GetAllocatedMemory());
    }

    [Fact]
    public async Task CorruptLocalVictim_FailureCallbackCanDisposeWithoutJoiningItsOwnWorker()
    {
        using var memory = new StreamMemoryManager("spill_worker_failure_dispose");
        using var provider = new MemoryFileProvider();
        var transport = new InMemoryFaultRawFileTransport(4096);
        var callbackFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        string? selfJoinStack = null;
        SpillStore? store = null;
        store = new SpillStore(memory.CreateOperatorMemoryManager("spill"), new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            DisableProactiveRemoteOffloadForTests = true
        }, spillFilePath: null, transportOverride: transport, onTerminalFailure: _ =>
        {
            try { store!.Dispose(); }
            finally { callbackFinished.TrySetResult(); }
        });
        using (store)
        {
            var serializer = new SpillTestPayloadSerializer();
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 64 * 1024)), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await store.InitializeRemoteAsync();
                var worker = (Task)typeof(SpillRemoteTier).GetField("_workerTask", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(store.RemoteTier)!;
                store.RemoteTier!.OnBeforeDrainWaitForTests = () =>
                {
                    string stack = Environment.StackTrace;
                    if (stack.Contains("RunRemoteOffloadPassAsync", StringComparison.Ordinal))
                    {
                        selfJoinStack = stack;
                        // Break a self-join before it strands cleanup.
                        throw new InvalidOperationException("Synchronous disposal is joining its own remote worker.");
                    }
                };

                var corrupted = new byte[4096];
                Array.Fill(corrupted, (byte)0xFF);
                RawTransferHelper.WriteExact(transport, 0, corrupted);
                store.RemoteTier.RequestEmergencyOffloadAndCheckProgress(1, null, out _, out _);
                await callbackFinished.Task.WaitAsync(TimeSpan.FromSeconds(10));
                try { await worker.WaitAsync(TimeSpan.FromSeconds(10)); }
                catch (ObjectDisposedException) when (selfJoinStack != null) { }
            }
        }
        Assert.Equal(0L, memory.GetAllocatedMemory());
        Assert.Null(selfJoinStack);
    }

    [Fact]
    public async Task CorruptRemoteCompactionBlob_FailureCallbackCanDisposeWithoutJoiningItsOwnWorker()
    {
        using var memory = new StreamMemoryManager("spill_compaction_failure_dispose");
        using var provider = new MemoryFileProvider();
        var transport = new InMemoryFaultRawFileTransport(4096);
        var callbackFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        string? selfJoinStack = null;
        int payloadLen = 64 * 1024 - SpillLayout.RecordHeaderSize;
        int targetBytes = 256 * 1024;

        SpillStore? store = null;
        store = new SpillStore(memory.CreateOperatorMemoryManager("spill"), new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxRemoteBytes = 2 * targetBytes,
            RemoteBlobTargetBytesForTests = targetBytes,
            DisableProactiveRemoteOffloadForTests = true
        }, spillFilePath: null, transportOverride: transport, onTerminalFailure: _ =>
        {
            try { store!.Dispose(); }
            finally { callbackFinished.TrySetResult(); }
        });

        using (store)
        {
            var serializer = new SpillTestPayloadSerializer();
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                for (long k = 1; k <= 4; k++)
                {
                    tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, payloadLen)), serializer));
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(RemoteWorkPassOutcome.Progressed,
                    await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));

                // Free one record so remote blob 1 is sparse and eligible for emergency compaction at the ordinary ceiling.
                tree.Free(1);
                var ids = (await provider.GetStoredDataFileIdsAsync()).ToList();
                Assert.Single(ids);

                // Corrupt payload length in record header to -1 so StreamCompactionCandidateAsync throws InvalidDataException.
                var corruptHeader = new byte[targetBytes];
                Array.Fill(corruptHeader, (byte)0xFF);
                await provider.WriteDataFileAsync(ids[0], 0, corruptHeader.Length, false, new SequencePipeReader(corruptHeader));

                // Write a local tile and request emergency offload at the ordinary ceiling so the real worker runs compaction.
                tree.Write(10, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(10, 1, 64 * 1024)), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                var worker = (Task)typeof(SpillRemoteTier).GetField("_workerTask", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(store.RemoteTier)!;
                store.RemoteTier!.OnBeforeDrainWaitForTests = () =>
                {
                    string stack = Environment.StackTrace;
                    if (stack.Contains("RunRemoteCompactionPassAsync", StringComparison.Ordinal))
                    {
                        selfJoinStack = stack;
                        throw new InvalidOperationException("Synchronous disposal is joining its own remote worker.");
                    }
                };

                store.RemoteTier.RequestEmergencyOffloadAndCheckProgress(1, null, out _, out _);
                await callbackFinished.Task.WaitAsync(TimeSpan.FromSeconds(10));
                try { await worker.WaitAsync(TimeSpan.FromSeconds(10)); }
                catch (ObjectDisposedException) when (selfJoinStack != null) { }
            }
        }

        Assert.Equal(0L, memory.GetAllocatedMemory());
        Assert.Null(selfJoinStack);
    }

    [Fact]
    public async Task AsyncFailureCallback_ResetAfterRecoveryDrainsInFlightCallbackAndFencesStaleEpoch()
    {
        using var memory = new StreamMemoryManager("spill_async_callback_fencing");
        var callbackStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var drainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCallback = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int callbackCount = 0;

        using (var store = new SpillStore(
            memory.CreateOperatorMemoryManager("spill"),
            new SpillStoreOptions(),
            spillFilePath: null,
            transportOverride: new InMemoryFaultRawFileTransport(4096),
            onTerminalFailure: _ =>
            {
                Interlocked.Increment(ref callbackCount);
                callbackStarted.TrySetResult();
                releaseCallback.Task.GetAwaiter().GetResult();
            }))
        {
            store.OnBeforeAsyncCallbackDrainForTests = () => drainEntered.TrySetResult();
            store.TriggerTerminalFailure(new InvalidDataException("Simulated epoch-0 fault."), expectedEpoch: 0, dispatchCallbackAsync: true);
            try
            {
                await callbackStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

                var recoveryTask = Task.Run(store.ResetAfterRecovery);
                await drainEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.NotSame(recoveryTask, await Task.WhenAny(recoveryTask, Task.Delay(50)));
                Assert.False(recoveryTask.IsCompleted);

                releaseCallback.TrySetResult();
                await recoveryTask.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1, Volatile.Read(ref callbackCount));

                // Stale epoch-0 trigger after recovery must be rejected without invoking the callback again.
                store.TriggerTerminalFailure(new InvalidDataException("Late stale epoch-0 fault."), expectedEpoch: 0, dispatchCallbackAsync: true);
                Assert.Null(store.TerminalFailure);
                Assert.Equal(1, Volatile.Read(ref callbackCount));
            }
            finally
            {
                releaseCallback.TrySetResult();
            }
        }

        Assert.Equal(0L, memory.GetAllocatedMemory());
    }

    [Fact]
    public async Task AsyncFailureCallback_QueuedBeforeRecovery_SkippedByEpochFence()
    {
        using var memory = new StreamMemoryManager("spill_async_callback_fence_skip");
        var fenceHookEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var drainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFenceHook = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int callbackCount = 0;

        using (var store = new SpillStore(
            memory.CreateOperatorMemoryManager("spill"),
            new SpillStoreOptions(),
            spillFilePath: null,
            transportOverride: new InMemoryFaultRawFileTransport(4096),
            onTerminalFailure: _ => Interlocked.Increment(ref callbackCount)))
        {
            store.OnBeforeAsyncFailureCallbackFenceForTests = () =>
            {
                fenceHookEntered.TrySetResult();
                releaseFenceHook.Task.GetAwaiter().GetResult();
            };
            store.OnBeforeAsyncCallbackDrainForTests = () => drainEntered.TrySetResult();

            store.TriggerTerminalFailure(new InvalidDataException("Simulated epoch-0 fault."), expectedEpoch: 0, dispatchCallbackAsync: true);
            try
            {
                await fenceHookEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // Recovery advances _recoveryEpoch while the queued work item is parked right before its epoch fence.
                var recoveryTask = Task.Run(store.ResetAfterRecovery);
                await drainEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.NotSame(recoveryTask, await Task.WhenAny(recoveryTask, Task.Delay(50)));
                Assert.False(recoveryTask.IsCompleted);

                releaseFenceHook.TrySetResult();
                await recoveryTask.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Equal(0, Volatile.Read(ref callbackCount));
                Assert.Null(store.TerminalFailure);
            }
            finally
            {
                releaseFenceHook.TrySetResult();
            }
        }

        Assert.Equal(0L, memory.GetAllocatedMemory());
    }
}
