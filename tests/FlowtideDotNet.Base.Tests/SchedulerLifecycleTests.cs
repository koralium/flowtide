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

using System.Collections;
using System.Reflection;
using System.Threading.Tasks.Dataflow;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Time.Testing;

namespace FlowtideDotNet.Base.Tests;

public class SchedulerLifecycleTests
{
    private sealed class DispatchGate(IStreamTriggerCaller inner) : IStreamTriggerCaller
    {
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task CallTrigger(string triggerName, object? state) => inner.CallTrigger(triggerName, state);
        public async Task CallTrigger(string operatorName, string triggerName, object? state)
        {
            Entered.TrySetResult();
            await Release.Task;
            await inner.CallTrigger(operatorName, triggerName, state);
        }
    }

    private sealed class Source(DefaultStreamScheduler scheduler) : IngressVertex<string>(new DataflowBlockOptions())
    {
        private int _starts;
        public readonly TaskCompletionSource FirstRegistration = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource OldCallbackEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseOldCallback = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int SuccessorCalls;
        public override string DisplayName => "scheduler lifecycle source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
            Interlocked.Increment(ref _starts);
            await RegisterTrigger("poll", TimeSpan.FromHours(1));
            FirstRegistration.TrySetResult();
        }
        public override Task OnTrigger(string triggerName, object? state)
        {
            if (Volatile.Read(ref _starts) == 1)
            {
                OldCallbackEntered.TrySetResult();
                return ReleaseOldCallback.Task;
            }
            Interlocked.Increment(ref SuccessorCalls);
            return scheduler.RemoveSchedule("poll", "source");
        }
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class Sink() : EgressVertex<string>(new ExecutionDataflowBlockOptions())
    {
        public override string DisplayName => "scheduler lifecycle sink";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task OnRecieve(string message, long time) => Task.CompletedTask;
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class AsyncTrackingScheduler : IStreamScheduler
    {
        private readonly object _lock = new();
        private readonly HashSet<(string OperatorName, string TriggerName)> _active = new();
        public TaskCompletionSource? ScheduleEntered;
        public TaskCompletionSource? ReleaseSchedule;
        public bool FailNextSchedule;
        public int ScheduleCalls;
        public int RemoveCalls;

        public void Initialize(IStreamTriggerCaller streamTriggerCaller) { }

        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            Interlocked.Increment(ref ScheduleCalls);
            if (FailNextSchedule)
            {
                FailNextSchedule = false;
                await Task.Yield();
                throw new InvalidOperationException("schedule failed");
            }
            ScheduleEntered?.TrySetResult();
            if (ReleaseSchedule != null)
            {
                await ReleaseSchedule.Task;
            }
            lock (_lock)
            {
                _active.Add((operatorName, triggerName));
            }
        }

        public Task RemoveSchedule(string triggerName, string operatorName)
        {
            Interlocked.Increment(ref RemoveCalls);
            lock (_lock)
            {
                _active.Remove((operatorName, triggerName));
            }
            return Task.CompletedTask;
        }

        public int ActiveCount
        {
            get
            {
                lock (_lock)
                {
                    return _active.Count;
                }
            }
        }
    }

    private sealed class DynamicTriggerSource(Func<Func<string, TimeSpan?, Task>, Task> onStart)
        : IngressVertex<string>(new DataflowBlockOptions())
    {
        public override string DisplayName => "dynamic trigger source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
            => onStart((name, interval) => RegisterTrigger(name, interval));
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    [Fact]
    public async Task SupersededRunLoopCannotDispatchTheSuccessorsSchedules()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new Source(scheduler);
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("scheduler-lifecycle-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        var oldRun = stream.RunAsync();
        try
        {
            await source.FirstRegistration.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(10));
            time.Advance(TimeSpan.FromHours(1));
            await source.OldCallbackEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            time.Advance(TimeSpan.FromHours(1));

            source.ReleaseOldCallback.TrySetResult();
            await oldRun.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(0, Volatile.Read(ref source.SuccessorCalls));
        }
        finally
        {
            source.ReleaseOldCallback.TrySetResult();
            await stream.DisposeAsync();
            await oldRun.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [Fact]
    public async Task SelectedOldRegistrationCannotDispatchIntoItsSuccessor()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new Source(scheduler);
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("scheduler-dispatch-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        var caller = (IStreamTriggerCaller)typeof(DefaultStreamScheduler)
            .GetField("_streamTriggerCaller", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(scheduler)!;
        var dispatch = new DispatchGate(caller);
        scheduler.Initialize(dispatch);
        Task? oldTick = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            time.Advance(TimeSpan.FromHours(1));
            oldTick = scheduler.Tick();
            await dispatch.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));

            dispatch.Release.TrySetResult();
            await oldTick.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(0, Volatile.Read(ref source.SuccessorCalls));
        }
        finally
        {
            source.ReleaseOldCallback.TrySetResult();
            dispatch.Release.TrySetResult();
            if (oldTick != null) await oldTick.WaitAsync(TimeSpan.FromSeconds(10));
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task ScheduleRacingTeardownCleansUpOrphanedRegistrationAndAwaitsScheduler()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new AsyncTrackingScheduler
        {
            ScheduleEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            ReleaseSchedule = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        };
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("scheduler-teardown-race-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? registerTask = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Trigger RegisterTrigger("poll", 1m) outside InitializeOrRestore (not holding _inFlightStartInitGate)
            // so StopAsync completes ClearTriggers while Schedule is suspended outside locks, hitting if (invalidated).
            registerTask = stream.CallTrigger("arm", null);
            await scheduler.ScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            var removesBeforeRelease = Volatile.Read(ref scheduler.RemoveCalls);

            scheduler.ReleaseSchedule.TrySetResult();
            await registerTask.WaitAsync(TimeSpan.FromSeconds(10));

            // The invalidated cleanup path must have removed the orphaned schedule added after ClearTriggers.
            Assert.True(Volatile.Read(ref scheduler.RemoveCalls) > removesBeforeRelease,
                "Expected RegisterScheduledTriggerAsync invalidated branch to remove the orphaned schedule.");
            Assert.Equal(0, scheduler.ActiveCount);
        }
        finally
        {
            scheduler.ReleaseSchedule.TrySetResult();
            if (registerTask != null)
            {
                try { await registerTask.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task FailedScheduleRollsBackTriggerRegistrationSoRetrySucceeds()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new AsyncTrackingScheduler { FailNextSchedule = true };
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("scheduler-rollback-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // First registration fails asynchronously inside Schedule; StreamContext must roll back _triggers.
            await Assert.ThrowsAsync<InvalidOperationException>(() => stream.CallTrigger("arm", null));
            Assert.Equal(0, scheduler.ActiveCount);

            // Retrying the same trigger succeeds because the failed registration was rolled back.
            await stream.CallTrigger("arm", null).WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, scheduler.ActiveCount);
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    private sealed class ThrowingStateHandler : IStateHandler
    {
        public Task<StreamState?> LoadLatestState(string stateName) =>
            Task.FromException<StreamState?>(new InvalidOperationException("state load failed"));
    }

    private sealed class GatedScheduleDefaultScheduler(TimeProvider timeProvider) : DefaultStreamScheduler(timeProvider)
    {
        public TaskCompletionSource? FirstScheduleEntered;
        public TaskCompletionSource? ReleaseFirstSchedule;
        private int _gated;

        public override async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            await base.Schedule(triggerName, operatorName, interval);
            if (triggerName == "poll" && Interlocked.Exchange(ref _gated, 1) == 0)
            {
                FirstScheduleEntered?.TrySetResult();
                if (ReleaseFirstSchedule != null)
                {
                    await ReleaseFirstSchedule.Task;
                }
            }
        }
    }

    private sealed class OnTriggerRegisterSource : IngressVertex<string>
    {
        private int _starts;
        public int Run2PollCalls;
        public readonly TaskCompletionSource Run1TriggerReady = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Gen2BeforeRegister = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public OnTriggerRegisterSource() : base(new DataflowBlockOptions()) { }
        public override string DisplayName => "on trigger register source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());

        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
            var start = Interlocked.Increment(ref _starts);
            if (start == 1)
            {
                await RegisterTrigger("arm", null);
                Run1TriggerReady.TrySetResult();
            }
            else
            {
                if (start == 2)
                {
                    Gen2BeforeRegister.TrySetResult();
                }
                await RegisterTrigger("poll", TimeSpan.FromMinutes(1));
            }
        }

        public override Task OnTrigger(string triggerName, object? state)
        {
            if (triggerName == "arm")
            {
                return RegisterTrigger("poll", TimeSpan.FromMinutes(1));
            }
            if (triggerName == "poll" && Volatile.Read(ref _starts) >= 2)
            {
                Interlocked.Increment(ref Run2PollCalls);
            }
            return Task.CompletedTask;
        }

        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    [Fact]
    public async Task RunAsyncAfterFailedStartExitsCleanlyOnDispose()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("failed-start-session-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateHandler(new ThrowingStateHandler())
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        // First RunAsync fails inside StartStreamState.Initialize.
        await Assert.ThrowsAsync<InvalidOperationException>(() => stream.RunAsync());

        // Second RunAsync must exit immediately when disposed.
        var run2 = stream.RunAsync();
        try
        {
            await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await stream.DisposeAsync();
        }

        await run2.WaitAsync(TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task LateScheduleFromStoppedRunCannotDeleteSuccessorsLiveSchedule()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new GatedScheduleDefaultScheduler(time)
        {
            FirstScheduleEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            ReleaseFirstSchedule = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        };
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("late-schedule-removes-successor-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? run1Register = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Run 1 calls RegisterTrigger("poll", 1m) and suspends inside Schedule after base.Schedule returns.
            run1Register = stream.CallTrigger("arm", null);
            await scheduler.FirstScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Run 1 stops cleanly and Run 2 starts and registers its own live ("source", "poll") schedule.
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));

            // Release Run 1's late RegisterScheduledTriggerAsync; its invalidated cleanup must NOT remove Run 2's schedule.
            scheduler.ReleaseFirstSchedule.TrySetResult();
            await run1Register.WaitAsync(TimeSpan.FromSeconds(10));

            time.Advance(TimeSpan.FromMinutes(1));
            await scheduler.Tick();

            Assert.Equal(1, Volatile.Read(ref source.Run2PollCalls));
        }
        finally
        {
            scheduler.ReleaseFirstSchedule.TrySetResult();
            if (run1Register != null)
            {
                try { await run1Register.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    private sealed class RestartOnNotStartedListener(Func<Task> onNotStarted) : IStreamStateChangeListener
    {
        private int _triggered;
        public Task? RestartTask { get; private set; }

        public void OnStreamStateChange(StreamStateChangeNotification notification)
        {
            if (notification.State == StreamStateValue.NotStarted && Interlocked.Exchange(ref _triggered, 1) == 0)
            {
                RestartTask = onNotStarted();
                RestartTask.GetAwaiter().GetResult();
            }
        }
    }

    private sealed class GatedRemoveScheduler(TimeProvider timeProvider) : IStreamScheduler
    {
        private readonly DefaultStreamScheduler _inner = new(timeProvider);
        private int _scheduled;
        private int _removed;
        public volatile bool FailNextPollSchedule;
        public readonly TaskCompletionSource FirstScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseFirstSchedule = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource OldCleanupEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseOldCleanup = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Initialize(IStreamTriggerCaller caller) => _inner.Initialize(caller);

        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            if (triggerName == "poll" && FailNextPollSchedule)
            {
                FailNextPollSchedule = false;
                throw new InvalidOperationException("transient custom schedule failure");
            }
            await _inner.Schedule(triggerName, operatorName, interval);
            if (triggerName == "poll" && Interlocked.Increment(ref _scheduled) == 1)
            {
                FirstScheduleEntered.TrySetResult();
                await ReleaseFirstSchedule.Task;
            }
        }

        public async Task RemoveSchedule(string triggerName, string operatorName)
        {
            if (triggerName == "poll" && Interlocked.Increment(ref _removed) == 1)
            {
                OldCleanupEntered.TrySetResult();
                await ReleaseOldCleanup.Task;
            }
            await _inner.RemoveSchedule(triggerName, operatorName);
        }

        public Task Tick() => _inner.Tick();
    }

    [Fact]
    public async Task StopAsyncOnDisposedRunningStreamDoesNotHang()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("stop-after-dispose-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
        using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
        {
            while (stream.State != StreamStateValue.Running)
            {
                await Task.Delay(10, timeout.Token);
            }
        }

        await stream.DisposeAsync();
        try
        {
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(2));
        }
        catch (ObjectDisposedException)
        {
        }
    }

    [Fact]
    public async Task ImmediateRestartOnNotStartedNotificationDoesNotLeaveRunningStreamWithStoppedStatus()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        FlowtideDotNet.Base.Engine.DataflowStream? stream = null;
        var listener = new RestartOnNotStartedListener(async () =>
        {
            await stream!.StartAsync();
            using var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (stream.State != StreamStateValue.Running)
            {
                await Task.Delay(10, waitRunning.Token);
            }
        });

        stream = new DataflowStreamBuilder("restart-on-notstarted-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .AddStateChangeListener(listener)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, waitRunning.Token);
                }
            }

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            Assert.NotNull(listener.RestartTask);
            Assert.Equal(StreamStateValue.Running, stream.State);
            Assert.Equal(StreamStatus.Running, stream.Status);
            Assert.Equal(FlowtideHealth.Healthy, stream.Health);
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task LateCustomSchedulerCleanupCannotDeleteRegistrationStartedDuringRemoval()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new GatedRemoveScheduler(time);
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("late-custom-remove-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? oldRegistration = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));
            oldRegistration = stream.CallTrigger("arm", null);
            await scheduler.FirstScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));

            scheduler.ReleaseFirstSchedule.TrySetResult();
            await scheduler.OldCleanupEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Per-key serialization chains Gen 2's Schedule behind Gen 1's in-flight custom RemoveSchedule
            // so the stale removal cannot delete the successor's registration.
            var gen2Start = stream.StartAsync();
            await source.Gen2BeforeRegister.Task.WaitAsync(TimeSpan.FromSeconds(10));
            scheduler.ReleaseOldCleanup.TrySetResult();
            await oldRegistration.WaitAsync(TimeSpan.FromSeconds(10));
            await gen2Start.WaitAsync(TimeSpan.FromSeconds(10));
            time.Advance(TimeSpan.FromMinutes(1));
            await scheduler.Tick();

            Assert.Equal(1, Volatile.Read(ref source.Run2PollCalls));
        }
        finally
        {
            scheduler.ReleaseFirstSchedule.TrySetResult();
            scheduler.ReleaseOldCleanup.TrySetResult();
            if (oldRegistration != null)
            {
                try { await oldRegistration.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    private sealed class GatedCheckpointSink : EgressVertex<string>
    {
        public volatile bool HoldCheckpoint;
        public readonly TaskCompletionSource CheckpointEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseCheckpoint = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public GatedCheckpointSink() : base(new ExecutionDataflowBlockOptions()) { }
        public override string DisplayName => "gated checkpoint sink";
        protected override Task OnRecieve(string message, long time) => Task.CompletedTask;
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;

        protected override async Task OnCheckpoint(long checkpointTime)
        {
            if (HoldCheckpoint)
            {
                CheckpointEntered.TrySetResult();
                await ReleaseCheckpoint.Task;
            }
        }
    }

    private sealed class RunAwaitOnNotStartedListener(Func<Task> getRunTask) : IStreamStateChangeListener
    {
        private int _triggered;
        public bool RunExitedDuringNotStarted { get; private set; }

        public void OnStreamStateChange(StreamStateChangeNotification notification)
        {
            if (notification.State == StreamStateValue.NotStarted && Interlocked.Exchange(ref _triggered, 1) == 0)
            {
                RunExitedDuringNotStarted = getRunTask().Wait(TimeSpan.FromSeconds(2));
            }
        }
    }

    private sealed class RemoveOverrideRestoreCollisionScheduler(TimeProvider timeProvider) : DefaultStreamScheduler(timeProvider)
    {
        private int _scheduleCall;
        private int _removeCall;
        public readonly TaskCompletionSource FirstScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseFirstSchedule = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource OldCleanupEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseOldCleanup = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Gen3ScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseGen3Schedule = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int PollScheduleCalls => Volatile.Read(ref _scheduleCall);
        public Exception? Gen3ScheduleException { get; private set; }

        public override async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            if (triggerName == "poll")
            {
                var call = Interlocked.Increment(ref _scheduleCall);
                if (call == 1)
                {
                    await base.Schedule(triggerName, operatorName, interval);
                    FirstScheduleEntered.TrySetResult();
                    await ReleaseFirstSchedule.Task;
                    return;
                }
                if (call == 3)
                {
                    Gen3ScheduleEntered.TrySetResult();
                    await ReleaseGen3Schedule.Task;
                    try
                    {
                        await base.Schedule(triggerName, operatorName, interval);
                    }
                    catch (Exception ex)
                    {
                        Gen3ScheduleException = ex;
                        throw;
                    }
                    return;
                }
            }
            await base.Schedule(triggerName, operatorName, interval);
        }

        public override async Task RemoveSchedule(string triggerName, string operatorName)
        {
            if (triggerName == "poll" && Interlocked.Increment(ref _removeCall) == 1)
            {
                OldCleanupEntered.TrySetResult();
                await ReleaseOldCleanup.Task;
            }
            await base.RemoveSchedule(triggerName, operatorName);
        }
    }

    private sealed class StrictDictionaryCustomScheduler : IStreamScheduler
    {
        private readonly object _lock = new();
        private readonly Dictionary<(string OperatorName, string TriggerName), TimeSpan> _active = new();
        private int _scheduleCall;
        public readonly TaskCompletionSource Gen1BeforeInsertEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseGen1BeforeInsert = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Gen1AfterInsertEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseGen1AfterInsert = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Gen2BeforeInsertEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseGen2BeforeInsert = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Exception? Gen2ScheduleException { get; private set; }

        public void Initialize(IStreamTriggerCaller streamTriggerCaller) { }

        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            var isGen2 = false;
            if (triggerName == "poll")
            {
                var call = Interlocked.Increment(ref _scheduleCall);
                if (call == 1)
                {
                    Gen1BeforeInsertEntered.TrySetResult();
                    await ReleaseGen1BeforeInsert.Task;
                    lock (_lock)
                    {
                        _active.Add((operatorName, triggerName), interval);
                    }
                    Gen1AfterInsertEntered.TrySetResult();
                    await ReleaseGen1AfterInsert.Task;
                    return;
                }
                if (call == 2)
                {
                    isGen2 = true;
                    Gen2BeforeInsertEntered.TrySetResult();
                    await ReleaseGen2BeforeInsert.Task;
                }
            }
            try
            {
                lock (_lock)
                {
                    _active.Add((operatorName, triggerName), interval);
                }
            }
            catch (Exception ex) when (isGen2)
            {
                Gen2ScheduleException = ex;
                throw;
            }
        }

        public Task RemoveSchedule(string triggerName, string operatorName)
        {
            lock (_lock)
            {
                _active.Remove((operatorName, triggerName));
            }
            return Task.CompletedTask;
        }
    }

    private sealed class EagerRemoveListScheduler(FakeTimeProvider time) : IStreamScheduler
    {
        private sealed class Registration(string trigger, string op, TimeSpan interval, DateTimeOffset due)
        {
            public string Trigger { get; } = trigger;
            public string Operator { get; } = op;
            public TimeSpan Interval { get; } = interval;
            public DateTimeOffset Due { get; set; } = due;
        }

        private readonly object _lock = new();
        private readonly List<Registration> _registrations = new();
        private IStreamTriggerCaller? _caller;
        private int _pollSchedules;
        private int _pollRemoves;
        public readonly TaskCompletionSource FirstScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseFirstSchedule = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource OldCleanupEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseOldCleanup = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Initialize(IStreamTriggerCaller streamTriggerCaller) => _caller = streamTriggerCaller;

        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            lock (_lock)
            {
                _registrations.Add(new Registration(triggerName, operatorName, interval, time.GetUtcNow() + interval));
            }
            if (triggerName == "poll" && Interlocked.Increment(ref _pollSchedules) == 1)
            {
                FirstScheduleEntered.TrySetResult();
                await ReleaseFirstSchedule.Task;
            }
        }

        public async Task RemoveSchedule(string triggerName, string operatorName)
        {
            lock (_lock)
            {
                _registrations.RemoveAll(r => r.Trigger == triggerName && r.Operator == operatorName);
            }
            if (triggerName == "poll" && Interlocked.Increment(ref _pollRemoves) == 1)
            {
                OldCleanupEntered.TrySetResult();
                await ReleaseOldCleanup.Task;
            }
        }

        public int PollRegistrations
        {
            get
            {
                lock (_lock)
                {
                    return _registrations.Count(r => r.Trigger == "poll");
                }
            }
        }

        public async Task Tick()
        {
            List<Registration> due;
            var now = time.GetUtcNow();
            lock (_lock)
            {
                due = _registrations.Where(r => r.Due <= now).ToList();
                foreach (var registration in due)
                {
                    registration.Due = now + registration.Interval;
                }
            }
            foreach (var registration in due)
            {
                await _caller!.CallTrigger(registration.Operator, registration.Trigger, null);
            }
        }
    }

    private sealed class UniqueKeyScheduler : IStreamScheduler
    {
        private readonly object _lock = new();
        private readonly HashSet<(string Trigger, string Operator)> _keys = new();
        private int _pollSchedules;
        private int _pollRemoves;
        public readonly TaskCompletionSource FirstScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseFirstSchedule = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource SecondScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseSecondSchedule = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource OldCleanupEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseOldCleanup = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Initialize(IStreamTriggerCaller streamTriggerCaller) { }

        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            lock (_lock)
            {
                if (!_keys.Add((triggerName, operatorName)))
                {
                    throw new InvalidOperationException($"Schedule {operatorName}.{triggerName} already exists.");
                }
            }
            if (triggerName == "poll")
            {
                var call = Interlocked.Increment(ref _pollSchedules);
                if (call == 1)
                {
                    FirstScheduleEntered.TrySetResult();
                    await ReleaseFirstSchedule.Task;
                }
                else if (call == 2)
                {
                    SecondScheduleEntered.TrySetResult();
                    await ReleaseSecondSchedule.Task;
                }
            }
        }

        public async Task RemoveSchedule(string triggerName, string operatorName)
        {
            lock (_lock)
            {
                _keys.Remove((triggerName, operatorName));
            }
            if (triggerName == "poll" && Interlocked.Increment(ref _pollRemoves) == 1)
            {
                OldCleanupEntered.TrySetResult();
                await ReleaseOldCleanup.Task;
            }
        }

        public bool HasPoll
        {
            get
            {
                lock (_lock)
                {
                    return _keys.Contains(("poll", "source"));
                }
            }
        }
    }

    private sealed class FailureRecorder : IStreamStateChangeListener
    {
        public int Failures;
        public void OnStreamStateChange(StreamStateChangeNotification notification)
        {
            if (notification.State == StreamStateValue.Failure)
            {
                Interlocked.Increment(ref Failures);
            }
        }
    }

    [Fact]
    public async Task RestartOnNotStartedWithPendingDeleteDoesNotHangDeleteAsync()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new GatedCheckpointSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        FlowtideDotNet.Base.Engine.DataflowStream? stream = null;
        var listener = new RestartOnNotStartedListener(async () =>
        {
            try
            {
                await stream!.StartAsync();
            }
            catch (NotSupportedException)
            {
            }
        });

        stream = new DataflowStreamBuilder("restart-pending-delete-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .AddStateChangeListener(listener)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, waitRunning.Token);
                }
            }

            sink.HoldCheckpoint = true;
            var stopTask = stream.StopAsync();
            await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(StreamStateValue.Stopping, stream.State);

            var deleteTask = stream.DeleteAsync();
            sink.ReleaseCheckpoint.TrySetResult();

            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
            await deleteTask.WaitAsync(TimeSpan.FromSeconds(3));
            Assert.Equal(StreamStateValue.Deleted, stream.State);
        }
        finally
        {
            sink.ReleaseCheckpoint.TrySetResult();
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task NotStartedListenerAwaitingRunAsyncDoesNotDeadlockStop()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        Task? runTask = null;
        var listener = new RunAwaitOnNotStartedListener(() => runTask!);
        var stream = new DataflowStreamBuilder("notstarted-await-run-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .AddStateChangeListener(listener)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        runTask = stream.RunAsync();
        try
        {
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, waitRunning.Token);
                }
            }

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(listener.RunExitedDuringNotStarted,
                "cancelledSession.Cancel() was deferred past NotifyStateChange(NotStarted), deadlocking a listener waiting for RunAsync() to finish.");
        }
        finally
        {
            await stream.DisposeAsync();
            await runTask.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    [Fact]
    public async Task RestoreSupersededCustomScheduleDoesNotCollideWithInFlightSuccessorSchedule()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new RemoveOverrideRestoreCollisionScheduler(time);
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("restore-collision-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? gen1Registration = null;
        Task? gen2Start = null;
        Task? gen3Start = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));

            gen1Registration = stream.CallTrigger("arm", null);
            await scheduler.FirstScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));

            scheduler.ReleaseFirstSchedule.TrySetResult();
            await scheduler.OldCleanupEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Gen 2 starts while Gen 1's RemoveSchedule override is in flight; per-key serialization
            // finishes Gen 1 cleanup before Gen 2 calls Schedule (no extra restore Schedule calls).
            gen2Start = stream.StartAsync();
            await source.Gen2BeforeRegister.Task.WaitAsync(TimeSpan.FromSeconds(10));
            scheduler.ReleaseOldCleanup.TrySetResult();
            await gen1Registration.WaitAsync(TimeSpan.FromSeconds(10));
            await gen2Start.WaitAsync(TimeSpan.FromSeconds(10));

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            gen3Start = stream.StartAsync();
            await scheduler.Gen3ScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            scheduler.ReleaseGen3Schedule.TrySetResult();
            await gen3Start.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Null(scheduler.Gen3ScheduleException);
            Assert.Equal(3, scheduler.PollScheduleCalls);
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    Assert.NotEqual(StreamStateValue.Failure, stream.State);
                    await Task.Delay(10, waitRunning.Token);
                }
            }
            Assert.Equal(StreamStatus.Running, stream.Status);
            time.Advance(TimeSpan.FromMinutes(1));
            await scheduler.Tick();
            Assert.True(Volatile.Read(ref source.Run2PollCalls) >= 1,
                "Gen 3's scheduled trigger was rolled back or never fired.");
        }
        finally
        {
            scheduler.ReleaseFirstSchedule.TrySetResult();
            scheduler.ReleaseOldCleanup.TrySetResult();
            scheduler.ReleaseGen3Schedule.TrySetResult();
            if (gen1Registration != null)
            {
                try { await gen1Registration.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            if (gen2Start != null)
            {
                try { await gen2Start.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            if (gen3Start != null)
            {
                try { await gen3Start.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task LateCustomScheduleCompletingBeforeSuccessorCallsScheduleDoesNotFailSuccessor()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new StrictDictionaryCustomScheduler();
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("late-custom-schedule-before-gen2-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? gen1Registration = null;
        Task? gen2Start = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));

            gen1Registration = stream.CallTrigger("arm", null);
            await scheduler.Gen1BeforeInsertEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            scheduler.ReleaseGen1BeforeInsert.TrySetResult();
            await scheduler.Gen1AfterInsertEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Gen 2 starts while Gen 1 is still finishing Schedule + invalidated RemoveSchedule;
            // per-key serialization prevents Gen 2 from calling Schedule until Gen 1 removes its stale key.
            gen2Start = stream.StartAsync();
            await source.Gen2BeforeRegister.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(50);
            Assert.False(scheduler.Gen2BeforeInsertEntered.Task.IsCompleted);

            scheduler.ReleaseGen1AfterInsert.TrySetResult();
            await gen1Registration.WaitAsync(TimeSpan.FromSeconds(10));

            await scheduler.Gen2BeforeInsertEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            scheduler.ReleaseGen2BeforeInsert.TrySetResult();
            await gen2Start.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Null(scheduler.Gen2ScheduleException);
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    Assert.NotEqual(StreamStateValue.Failure, stream.State);
                    await Task.Delay(10, waitRunning.Token);
                }
            }
            Assert.Equal(StreamStatus.Running, stream.Status);
        }
        finally
        {
            scheduler.ReleaseGen1BeforeInsert.TrySetResult();
            scheduler.ReleaseGen1AfterInsert.TrySetResult();
            scheduler.ReleaseGen2BeforeInsert.TrySetResult();
            if (gen1Registration != null)
            {
                try { await gen1Registration.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            if (gen2Start != null)
            {
                try { await gen2Start.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task FailedCustomRepairCannotLeaveSuccessorWithUnretryableTriggerRegistration()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new GatedRemoveScheduler(time);
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("failed-custom-repair-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? oldRegistration = null;
        Task? gen2Start = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));
            oldRegistration = stream.CallTrigger("arm", null);
            await scheduler.FirstScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            scheduler.ReleaseFirstSchedule.TrySetResult();
            await scheduler.OldCleanupEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Inject a transient Schedule failure for Gen 2 while Gen 1's removal is in flight.
            // Per-key serialization completes Gen 1's removal first, then Gen 2's transient failure
            // rolls back its _triggers entry so recovery/retry succeeds and registers the schedule cleanly.
            scheduler.FailNextPollSchedule = true;
            gen2Start = stream.StartAsync();
            await source.Gen2BeforeRegister.Task.WaitAsync(TimeSpan.FromSeconds(10));
            scheduler.ReleaseOldCleanup.TrySetResult();
            await oldRegistration.WaitAsync(TimeSpan.FromSeconds(10));
            await gen2Start.WaitAsync(TimeSpan.FromSeconds(10));

            using (var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, timeout.Token);
                }
            }
            time.Advance(TimeSpan.FromMinutes(1));
            await scheduler.Tick();
            Assert.Equal(1, Volatile.Read(ref source.Run2PollCalls));
        }
        finally
        {
            scheduler.ReleaseFirstSchedule.TrySetResult();
            scheduler.ReleaseOldCleanup.TrySetResult();
            if (oldRegistration != null)
            {
                try { await oldRegistration.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            if (gen2Start != null)
            {
                try { await gen2Start.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task StaleCustomRemovalThatAlreadyTookEffectDoesNotDuplicateTheSuccessorsSchedule()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new EagerRemoveListScheduler(time);
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("eager-custom-remove-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? oldRegistration = null;
        Task? gen2Start = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));

            oldRegistration = stream.CallTrigger("arm", null);
            await scheduler.FirstScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));

            scheduler.ReleaseFirstSchedule.TrySetResult();
            await scheduler.OldCleanupEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            gen2Start = stream.StartAsync();
            await source.Gen2BeforeRegister.Task.WaitAsync(TimeSpan.FromSeconds(10));
            scheduler.ReleaseOldCleanup.TrySetResult();
            await oldRegistration.WaitAsync(TimeSpan.FromSeconds(10));
            await gen2Start.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(1, scheduler.PollRegistrations);

            time.Advance(TimeSpan.FromMinutes(1));
            await scheduler.Tick();
            Assert.Equal(1, Volatile.Read(ref source.Run2PollCalls));
        }
        finally
        {
            scheduler.ReleaseFirstSchedule.TrySetResult();
            scheduler.ReleaseOldCleanup.TrySetResult();
            if (oldRegistration != null)
            {
                try { await oldRegistration.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            if (gen2Start != null)
            {
                try { await gen2Start.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task RestoreAfterStaleCustomRemovalDoesNotFailAnIntactSuccessorRegistration()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new UniqueKeyScheduler();
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        var failures = new FailureRecorder();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("unique-key-custom-remove-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .AddStateChangeListener(failures)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? oldRegistration = null;
        Task? start2 = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));

            oldRegistration = stream.CallTrigger("arm", null);
            await scheduler.FirstScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));

            scheduler.ReleaseFirstSchedule.TrySetResult();
            await scheduler.OldCleanupEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var failuresAfterStop = Volatile.Read(ref failures.Failures);
            start2 = stream.StartAsync();
            await source.Gen2BeforeRegister.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(50);
            Assert.False(scheduler.SecondScheduleEntered.Task.IsCompleted);
            var failuresBeforeRelease = Volatile.Read(ref failures.Failures);

            scheduler.ReleaseOldCleanup.TrySetResult();
            await oldRegistration.WaitAsync(TimeSpan.FromSeconds(10));
            await scheduler.SecondScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            scheduler.ReleaseSecondSchedule.TrySetResult();
            await start2.WaitAsync(TimeSpan.FromSeconds(10));

            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, waitRunning.Token);
                }
            }

            var hasPoll = scheduler.HasPoll;
            var failureCount = Volatile.Read(ref failures.Failures);
            var state = stream.State;
            Assert.True(hasPoll && failureCount == failuresBeforeRelease && state == StreamStateValue.Running,
                $"HasPoll={hasPoll}, Failures after stop={failuresAfterStop}, before release={failuresBeforeRelease}, at end={failureCount}, State={state}");
        }
        finally
        {
            scheduler.ReleaseFirstSchedule.TrySetResult();
            scheduler.ReleaseSecondSchedule.TrySetResult();
            scheduler.ReleaseOldCleanup.TrySetResult();
            if (oldRegistration != null)
            {
                try { await oldRegistration.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            if (start2 != null)
            {
                try { await start2.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    private sealed class CountingGatedCheckpointSink : EgressVertex<string>
    {
        public volatile bool HoldCheckpoint;
        public int DeleteCalls;
        public readonly TaskCompletionSource CheckpointEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseCheckpoint = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public CountingGatedCheckpointSink() : base(new ExecutionDataflowBlockOptions()) { }
        public override string DisplayName => "counting gated checkpoint sink";
        protected override Task OnRecieve(string message, long time) => Task.CompletedTask;
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;

        public override Task DeleteAsync()
        {
            Interlocked.Increment(ref DeleteCalls);
            return Task.CompletedTask;
        }

        protected override async Task OnCheckpoint(long checkpointTime)
        {
            if (HoldCheckpoint)
            {
                CheckpointEntered.TrySetResult();
                await ReleaseCheckpoint.Task;
            }
        }
    }

    private sealed class DeleteOnDeletingListener(Func<Task> onDeleting) : IStreamStateChangeListener
    {
        private int _triggered;

        public void OnStreamStateChange(StreamStateChangeNotification notification)
        {
            if (notification.State == StreamStateValue.Deleting && Interlocked.Exchange(ref _triggered, 1) == 0)
            {
                onDeleting().GetAwaiter().GetResult();
            }
        }
    }

    [Fact]
    public async Task DeletingListenerCompletingDeleteDuringStopHandoffDoesNotDoubleDeleteOrClobberStatus()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new CountingGatedCheckpointSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        FlowtideDotNet.Base.Engine.DataflowStream? stream = null;
        var listener = new DeleteOnDeletingListener(() => stream!.DeleteAsync());

        stream = new DataflowStreamBuilder("stop-to-delete-double-init-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .AddStateChangeListener(listener)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, waitRunning.Token);
                }
            }

            sink.HoldCheckpoint = true;
            var stopTask = stream.StopAsync();
            await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var deleteTask = stream.DeleteAsync();
            sink.ReleaseCheckpoint.TrySetResult();

            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
            await deleteTask.WaitAsync(TimeSpan.FromSeconds(10));

            await Task.Delay(150);

            Assert.Equal(StreamStateValue.Deleted, stream.State);
            Assert.Equal(StreamStatus.Deleted, stream.Status);
            Assert.Equal(1, Volatile.Read(ref sink.DeleteCalls));
        }
        finally
        {
            sink.ReleaseCheckpoint.TrySetResult();
            await stream.DisposeAsync();
        }
    }

    private sealed class CancellableOptionsIngress(DataflowBlockOptions options, CancellationTokenSource? cancelOnDispose = null)
        : IngressVertex<string>(options)
    {
        public volatile bool CancelOptionsOnDispose;
        public override string DisplayName => "cancellable options ingress";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;

        public override ValueTask DisposeAsync()
        {
            if (CancelOptionsOnDispose)
            {
                cancelOnDispose?.Cancel();
            }
            return base.DisposeAsync();
        }
    }

    [Fact]
    public async Task CreateBlockThrowingDuringStopToDeleteTransitionDoesNotHangStopOrRunAsync()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        using var blockCts = new CancellationTokenSource();
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new CancellableOptionsIngress(new DataflowBlockOptions { CancellationToken = blockCts.Token });
        var sink = new GatedCheckpointSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("createblock-throw-stop-delete-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        var runTask = stream.RunAsync();
        Task? deleteTask = null;
        try
        {
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, waitRunning.Token);
                }
            }

            sink.HoldCheckpoint = true;
            var stopTask = stream.StopAsync();
            await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            deleteTask = stream.DeleteAsync();
            blockCts.Cancel();
            sink.ReleaseCheckpoint.TrySetResult();

            var stopFinished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
            var runFinished = await Task.WhenAny(runTask, Task.Delay(TimeSpan.FromSeconds(2)));
            var deleteFinished = await Task.WhenAny(deleteTask, Task.Delay(TimeSpan.FromSeconds(2)));

            Assert.True(stopFinished == stopTask, "StopAsync hung forever after CreateBlock threw in TransitionToNotStartedAndCompleteStop.");
            Assert.True(runFinished == runTask, "RunAsync hung forever after CreateBlock threw in TransitionToNotStartedAndCompleteStop.");
            Assert.True(deleteFinished == deleteTask, "DeleteAsync hung forever after CreateBlock threw in TransitionToNotStartedAndCompleteStop.");
        }
        finally
        {
            sink.ReleaseCheckpoint.TrySetResult();
            await stream.DisposeAsync();
            if (deleteTask != null && deleteTask.IsCompleted)
            {
                try { await deleteTask; } catch { }
            }
        }
    }

    private sealed class RecreateFailureSource() : IngressVertex<string>(new DataflowBlockOptions()), IStreamVertex
    {
        public bool FailNextCreate;
        public readonly TaskCompletionSource CreateFailed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public override string DisplayName => "recreate failure source";

        void IStreamVertex.CreateBlock()
        {
            if (FailNextCreate)
            {
                FailNextCreate = false;
                CreateFailed.TrySetResult();
                throw new InvalidOperationException("Transient failure recreating the delete blocks");
            }
            base.CreateBlock();
        }

        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    [Fact]
    public async Task RecreateFailureDuringPendingDeleteCannotOrphanStopTask()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var source = new RecreateFailureSource();
        var sink = new GatedCheckpointSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("delete-recreate-failure-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        Task? stop = null;
        Task? delete = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var running = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                    await Task.Delay(10, running.Token);
            }
            sink.HoldCheckpoint = true;
            stop = stream.StopAsync();
            await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            delete = stream.DeleteAsync();
            source.FailNextCreate = true;
            sink.ReleaseCheckpoint.TrySetResult();
            await source.CreateFailed.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.WhenAny(stop, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.True(stop.IsCompleted, "The stop task was detached before block recreation threw and is never completed.");
        }
        finally
        {
            sink.ReleaseCheckpoint.TrySetResult();
            await stream.DisposeAsync();
            if (stop?.IsCompleted == true) { try { await stop; } catch { } }
            if (delete?.IsCompleted == true) { try { await delete; } catch { } }
        }
    }

    [Fact]
    public async Task BlockRecreationFailureOnStopToDeleteStillCompletesStopAndEndsRunAsync()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        using var optionsCancellation = new CancellationTokenSource();
        var source = new CancellableOptionsIngress(new DataflowBlockOptions { CancellationToken = optionsCancellation.Token }, optionsCancellation);
        var sink = new GatedCheckpointSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("stop-delete-recreate-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        var runTask = stream.RunAsync();
        Task? deleteTask = null;
        bool stopCompleted;
        bool runExitedBeforeDispose;
        StreamStateValue stateAfterStop;
        try
        {
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, waitRunning.Token);
                }
            }

            sink.HoldCheckpoint = true;
            var stopTask = stream.StopAsync();
            await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(StreamStateValue.Stopping, stream.State);

            deleteTask = stream.DeleteAsync();
            source.CancelOptionsOnDispose = true;
            sink.ReleaseCheckpoint.TrySetResult();

            stopCompleted = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(5))) == stopTask;
            runExitedBeforeDispose = await Task.WhenAny(runTask, Task.Delay(TimeSpan.FromSeconds(1))) == runTask;
            stateAfterStop = stream.State;
        }
        finally
        {
            sink.ReleaseCheckpoint.TrySetResult();
            await stream.DisposeAsync();
        }

        var runExitedAfterDispose = await Task.WhenAny(runTask, Task.Delay(TimeSpan.FromSeconds(5))) == runTask;
        if (deleteTask != null)
        {
            _ = deleteTask.ContinueWith(t => _ = t.Exception, TaskScheduler.Default);
        }

        Assert.True(stopCompleted && runExitedAfterDispose,
            $"StopAsync completed: {stopCompleted}, RunAsync exited before dispose: {runExitedBeforeDispose}, " +
            $"RunAsync exited after dispose: {runExitedAfterDispose}, State after stop: {stateAfterStop}");
    }

    private sealed class Gen2BarrierSource : IngressVertex<string>
    {
        private int _starts;
        public readonly TaskCompletionSource Run1Ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Gen2BeforeRegister = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Gen2BarrierSource() : base(new DataflowBlockOptions()) { }
        public override string DisplayName => "gen2 barrier source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());

        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
            if (Interlocked.Increment(ref _starts) == 1)
            {
                await RegisterTrigger("arm", null);
                Run1Ready.TrySetResult();
            }
            else
            {
                Gen2BeforeRegister.TrySetResult();
                await RegisterTrigger("poll", TimeSpan.FromMinutes(1));
            }
        }

        public override Task OnTrigger(string triggerName, object? state)
        {
            if (triggerName == "arm")
            {
                return RegisterTrigger("poll", TimeSpan.FromMinutes(1));
            }
            return Task.CompletedTask;
        }

        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class CountingCustomKeyGateScheduler : IStreamScheduler
    {
        private int _pollSchedules;
        private int _concurrentOverlapDetected;
        private int _inOperation;
        public int PollScheduleCalls => Volatile.Read(ref _pollSchedules);
        public int RemoveCalls;
        public bool ConcurrentOverlapDetected => Volatile.Read(ref _concurrentOverlapDetected) != 0;
        public readonly TaskCompletionSource FirstScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseFirstSchedule = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Initialize(IStreamTriggerCaller streamTriggerCaller) { }

        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            if (Interlocked.Increment(ref _inOperation) > 1)
            {
                Interlocked.Exchange(ref _concurrentOverlapDetected, 1);
            }
            try
            {
                if (triggerName == "poll" && Interlocked.Increment(ref _pollSchedules) == 1)
                {
                    FirstScheduleEntered.TrySetResult();
                    await ReleaseFirstSchedule.Task;
                }
            }
            finally
            {
                Interlocked.Decrement(ref _inOperation);
            }
        }

        public Task RemoveSchedule(string triggerName, string operatorName)
        {
            if (Interlocked.Increment(ref _inOperation) > 1)
            {
                Interlocked.Exchange(ref _concurrentOverlapDetected, 1);
            }
            try
            {
                Interlocked.Increment(ref RemoveCalls);
                return Task.CompletedTask;
            }
            finally
            {
                Interlocked.Decrement(ref _inOperation);
            }
        }
    }

    [Fact]
    public async Task StopDuringRestartBlockedOnCustomScheduleKeyGateDoesNotHangOrScheduleAfterAbort()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new CountingCustomKeyGateScheduler();
        var source = new Gen2BarrierSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("stop-blocked-keygate-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? gen1Registration = null;
        Task? gen2Start = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1Ready.Task.WaitAsync(TimeSpan.FromSeconds(10));

            gen1Registration = stream.CallTrigger("arm", null);
            await scheduler.FirstScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));

            gen2Start = stream.StartAsync();
            await source.Gen2BeforeRegister.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(50);

            var stop2 = stream.StopAsync();
            using (var waitFailure = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
            {
                while (stream.State != StreamStateValue.Failure && stream.State != StreamStateValue.NotStarted)
                {
                    await Task.Delay(10, waitFailure.Token);
                }
            }

            // Allow FailureStreamState.RecoveryRestartDelay (500 ms) while Gen 1 remains blocked on ReleaseFirstSchedule.
            var stop2CompletedBeforeGen1Release = await Task.WhenAny(stop2, Task.Delay(TimeSpan.FromSeconds(2))) == stop2;
            scheduler.ReleaseFirstSchedule.TrySetResult();
            await gen1Registration.WaitAsync(TimeSpan.FromSeconds(10));
            await stop2.WaitAsync(TimeSpan.FromSeconds(10));
            await gen2Start.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.True(stop2CompletedBeforeGen1Release,
                "StopAsync hung behind Gen 1's blocked Schedule because keyGate.WaitAsync only observes _disposeCancellation.");
            Assert.Equal(1, scheduler.PollScheduleCalls);
            Assert.False(scheduler.ConcurrentOverlapDetected,
                "ClearTriggers invoked RemoveSchedule concurrently with an in-flight Schedule for the same key.");
        }
        finally
        {
            scheduler.ReleaseFirstSchedule.TrySetResult();
            if (gen1Registration != null)
            {
                try { await gen1Registration.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            if (gen2Start != null)
            {
                try { await gen2Start.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    private sealed class ExplicitInterfaceScheduleScheduler(TimeProvider timeProvider) : DefaultStreamScheduler(timeProvider), IStreamScheduler
    {
        public int ExplicitScheduleCalls;

        Task IStreamScheduler.Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            Interlocked.Increment(ref ExplicitScheduleCalls);
            return base.Schedule(triggerName, operatorName, interval);
        }
    }

    [Fact]
    public async Task ExplicitInterfaceScheduleOnDefaultSchedulerSubclassIsNotBypassed()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new ExplicitInterfaceScheduleScheduler(time);
        var source = new DynamicTriggerSource(register => register("poll", TimeSpan.FromMinutes(1)));
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("explicit-schedule-sub-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, Volatile.Read(ref scheduler.ExplicitScheduleCalls));
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    private sealed class TrackingCustomScheduler : IStreamScheduler
    {
        private readonly HashSet<(string, string)> _entries = new();
        public int Count => _entries.Count;
        public void Initialize(IStreamTriggerCaller caller) { }
        public Task Schedule(string trigger, string op, TimeSpan interval)
        {
            _entries.Add((trigger, op));
            return Task.CompletedTask;
        }
        public Task RemoveSchedule(string trigger, string op)
        {
            _entries.Remove((trigger, op));
            return Task.CompletedTask;
        }
    }

    private sealed class FreshNamesPerRestartSource : IngressVertex<string>
    {
        private int _generation;
        public FreshNamesPerRestartSource() : base(new DataflowBlockOptions()) { }
        public override string DisplayName => "fresh trigger names after restart";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
        {
            int generation = Interlocked.Increment(ref _generation);
            for (int i = 0; i < 8; i++)
            {
                await RegisterTrigger($"partition-{generation}-{i}", TimeSpan.FromHours(1));
            }
        }
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    [Fact]
    public async Task CompletedCustomKeysDoNotAccumulateAcrossRestarts()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new TrackingCustomScheduler();
        var source = new FreshNamesPerRestartSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("custom-key-retention-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        try
        {
            for (int generation = 0; generation < 8; generation++)
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(1, timeout.Token);
                }
                Assert.Equal(8, scheduler.Count);
                await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(0, scheduler.Count);
            }
            var context = typeof(FlowtideDotNet.Base.Engine.DataflowStream).GetField("streamContext", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;
            var historicalGates = (IDictionary)context.GetType().GetField("_customScheduleKeyGates", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(context)!;
            Assert.Empty(historicalGates);
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task FailedRuntimeCustomScheduleRollsBackTriggerEntryForImmediateRetry()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new AsyncTrackingScheduler { FailNextSchedule = true };
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("runtime-custom-rollback-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await Assert.ThrowsAsync<InvalidOperationException>(() => stream.CallTrigger("arm", null));
            Assert.Equal(0, scheduler.ActiveCount);

            // Because RollbackTriggerRegistration removed the failed entry without restarting the stream,
            // an immediate retry succeeds and registers the scheduled trigger cleanly.
            await stream.CallTrigger("arm", null).WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, scheduler.ActiveCount);
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    private sealed class DeleteOnNotStartedListener(Func<Task> delete) : IStreamStateChangeListener
    {
        private int _triggered;
        public volatile bool Ran;
        public volatile bool DeleteCompletedInsideListener;
        public Task? DeleteTask;

        public void OnStreamStateChange(StreamStateChangeNotification notification)
        {
            if (notification.State == StreamStateValue.NotStarted && Interlocked.Exchange(ref _triggered, 1) == 0)
            {
                Ran = true;
                DeleteTask = delete();
                try
                {
                    DeleteCompletedInsideListener = DeleteTask.Wait(TimeSpan.FromSeconds(3));
                }
                catch
                {
                    DeleteCompletedInsideListener = true;
                }
            }
        }
    }

    [Fact]
    public async Task NotStartedListenerCanFinishDeleteBeforeReturningFromNotification()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new CountingGatedCheckpointSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        FlowtideDotNet.Base.Engine.DataflowStream? stream = null;
        var listener = new DeleteOnNotStartedListener(() => stream!.DeleteAsync());
        stream = new DataflowStreamBuilder("notstarted-delete-callback-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .AddStateChangeListener(listener)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var running = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, running.Token);
                }
            }

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(15));
            Assert.NotNull(listener.DeleteTask);
            await listener.DeleteTask!.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.True(listener.Ran, "The NotStarted listener never ran.");
            Assert.Equal(StreamStateValue.Deleted, stream.State);
            Assert.Equal(1, Volatile.Read(ref sink.DeleteCalls));
            Assert.True(listener.DeleteCompletedInsideListener,
                "NotStarted notification holds _blockTeardownGate while DeleteEntireStream waits for that gate; an unbounded listener wait permanently deadlocks StopAsync and DeleteAsync.");
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    private sealed class AwaitHostOnNotStartedListener(Func<Task?> getHost) : IStreamStateChangeListener
    {
        private int _triggered;
        public volatile bool Ran;
        public volatile bool HostCompletedInsideListener;

        public void OnStreamStateChange(StreamStateChangeNotification notification)
        {
            if (notification.State == StreamStateValue.NotStarted && Interlocked.Exchange(ref _triggered, 1) == 0)
            {
                Ran = true;
                var host = getHost();
                try
                {
                    HostCompletedInsideListener = host != null && host.Wait(TimeSpan.FromSeconds(3));
                }
                catch
                {
                    HostCompletedInsideListener = true;
                }
            }
        }
    }

    [Fact]
    public async Task NotStartedListenerAwaitingRunThenDisposeHostDoesNotDeadlockStop()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        FlowtideDotNet.Base.Engine.DataflowStream? stream = null;
        Task? host = null;
        var listener = new AwaitHostOnNotStartedListener(() => Volatile.Read(ref host));
        stream = new DataflowStreamBuilder("notstarted-listener-host-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .AddStateChangeListener(listener)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        try
        {
            Volatile.Write(ref host, Task.Run(async () =>
            {
                await stream.RunAsync();
                await stream.DisposeAsync();
            }));
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, waitRunning.Token);
                }
            }

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(15));
            await host!.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.True(listener.Ran, "The NotStarted listener never ran.");
            Assert.True(listener.HostCompletedInsideListener,
                "A RunAsync-then-DisposeAsync host awaited from a NotStarted listener could not finish because _blockTeardownGate was still held across NotifyStateChange(NotStarted).");
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    private sealed class StopOnDeletingListener(Func<Task> stop) : IStreamStateChangeListener
    {
        private int _triggered;
        public volatile bool Ran;
        public volatile bool StopCompletedInsideListener;

        public void OnStreamStateChange(StreamStateChangeNotification notification)
        {
            if (notification.State == StreamStateValue.Deleting && Interlocked.Exchange(ref _triggered, 1) == 0)
            {
                Ran = true;
                try
                {
                    StopCompletedInsideListener = stop().Wait(TimeSpan.FromSeconds(3));
                }
                catch
                {
                    StopCompletedInsideListener = true;
                }
            }
        }
    }

    [Fact]
    public async Task DeletingListenerBlockingOnStopDoesNotDeadlockDelete()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var time = new FakeTimeProvider();
        var scheduler = new DefaultStreamScheduler(time);
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new CountingGatedCheckpointSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        FlowtideDotNet.Base.Engine.DataflowStream? stream = null;
        var listener = new StopOnDeletingListener(() => stream!.StopAsync());
        stream = new DataflowStreamBuilder("deleting-listener-stop-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .AddStateChangeListener(listener)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, waitRunning.Token);
                }
            }
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));

            await stream.DeleteAsync().WaitAsync(TimeSpan.FromSeconds(15));

            Assert.True(listener.Ran, "The Deleting listener never ran.");
            Assert.True(listener.StopCompletedInsideListener,
                "StopAsync issued from a Deleting listener could not finish while the listener waited before DeletingStreamState.Initialize started the delete.");
            Assert.Equal(StreamStateValue.Deleted, stream.State);
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    private sealed class PartiallyRegisteringThrowingCustomScheduler : IStreamScheduler
    {
        private readonly object _lock = new();
        private readonly HashSet<(string OperatorName, string TriggerName)> _active = new();
        private int _scheduleCalls;
        private int _removeCalls;
        public readonly TaskCompletionSource FirstScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseFirstSchedule = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int RemoveCalls => Volatile.Read(ref _removeCalls);
        public int ActiveCount
        {
            get
            {
                lock (_lock)
                {
                    return _active.Count;
                }
            }
        }

        public void Initialize(IStreamTriggerCaller streamTriggerCaller) { }

        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            lock (_lock)
            {
                if (!_active.Add((operatorName, triggerName)))
                {
                    throw new InvalidOperationException($"Duplicate schedule for {operatorName}.{triggerName}.");
                }
            }

            if (triggerName == "poll" && Interlocked.Increment(ref _scheduleCalls) == 1)
            {
                FirstScheduleEntered.TrySetResult();
                await ReleaseFirstSchedule.Task;
                throw new InvalidOperationException("Simulated async confirmation failure after registering key.");
            }
        }

        public Task RemoveSchedule(string triggerName, string operatorName)
        {
            Interlocked.Increment(ref _removeCalls);
            lock (_lock)
            {
                _active.Remove((operatorName, triggerName));
            }
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task FailedAsyncCustomScheduleStillExecutesDeferredClearRemovalOnStop()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new PartiallyRegisteringThrowingCustomScheduler();
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("deferred-clear-on-failed-schedule-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? gen1Registration = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));

            gen1Registration = stream.CallTrigger("arm", null);
            await scheduler.FirstScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));

            scheduler.ReleaseFirstSchedule.TrySetResult();
            await Assert.ThrowsAsync<InvalidOperationException>(() => gen1Registration.WaitAsync(TimeSpan.FromSeconds(10)));

            Assert.Equal(1, scheduler.RemoveCalls);
            Assert.Equal(0, scheduler.ActiveCount);
        }
        finally
        {
            scheduler.ReleaseFirstSchedule.TrySetResult();
            if (gen1Registration != null)
            {
                try { await gen1Registration.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    private sealed class GatedDisposeSource : IngressVertex<string>
    {
        public bool HoldDispose;
        public readonly TaskCompletionSource DisposeEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseDispose = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public GatedDisposeSource() : base(new DataflowBlockOptions()) { }
        public override string DisplayName => "gated dispose source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;

        public override async ValueTask DisposeAsync()
        {
            if (HoldDispose)
            {
                HoldDispose = false;
                DisposeEntered.TrySetResult();
                await ReleaseDispose.Task;
            }
            await base.DisposeAsync();
        }
    }

    [Fact]
    public async Task DisposedStreamDoesNotReportLastStopWasCleanAfterConcurrentStopCompletes()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var source = new GatedDisposeSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

        var stream = new DataflowStreamBuilder("disposed-last-stop-clean-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? stopTask = null;
        Task? disposeTask = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var running = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, running.Token);
                }
            }

            source.HoldDispose = true;
            stopTask = stream.StopAsync();
            await source.DisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            disposeTask = stream.DisposeAsync().AsTask();

            source.ReleaseDispose.TrySetResult();
            await Task.WhenAll(stopTask, disposeTask).WaitAsync(TimeSpan.FromSeconds(10));

            Assert.False(stream.LastStopWasClean,
                "DataflowStream.LastStopWasClean must remain false on a disposed stream even when a concurrent clean stop completes into NotStarted.");
        }
        finally
        {
            source.ReleaseDispose.TrySetResult();
            if (stopTask != null) { try { await stopTask.WaitAsync(TimeSpan.FromSeconds(5)); } catch { } }
            if (disposeTask != null) { try { await disposeTask.WaitAsync(TimeSpan.FromSeconds(5)); } catch { } }
            await stream.DisposeAsync();
        }
    }

    private sealed class GatedDisposeSink() : EgressVertex<string>(new ExecutionDataflowBlockOptions())
    {
        public readonly TaskCompletionSource DisposeEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseDispose = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public override string DisplayName => "stop outcome sink";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task OnRecieve(string message, long time) => Task.CompletedTask;
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        public override async ValueTask DisposeAsync()
        {
            DisposeEntered.TrySetResult();
            await ReleaseDispose.Task;
            await base.DisposeAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GracefulStopCannotOverwriteFailureOrDisposeOutcomeDuringTeardown(bool disposeConcurrently)
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var source = new DynamicTriggerSource(_ => Task.CompletedTask);
        var sink = new GatedDisposeSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("late-stop-outcome-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        Task? concurrentDispose = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var running = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(1, running.Token);
                }
            }
            var stop = stream.StopAsync();
            await sink.DisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            if (disposeConcurrently)
            {
                concurrentDispose = stream.DisposeAsync().AsTask();
            }
            else
            {
                await stream.InjectFailureForTests(new InvalidOperationException("late stop failure"));
            }
            sink.ReleaseDispose.TrySetResult();
            await stop.WaitAsync(TimeSpan.FromSeconds(10));
            if (concurrentDispose != null)
            {
                await concurrentDispose.WaitAsync(TimeSpan.FromSeconds(10));
            }

            Assert.False(stream.LastStopWasClean,
                "A late failure/dispose was overwritten by the graceful decision taken before the teardown awaited block disposal.");
        }
        finally
        {
            sink.ReleaseDispose.TrySetResult();
            await stream.DisposeAsync();
            if (concurrentDispose != null)
            {
                await concurrentDispose.WaitAsync(TimeSpan.FromSeconds(10));
            }
        }
    }

    private sealed class PostDisposeCallbackSink() : EgressVertex<string>(new ExecutionDataflowBlockOptions())
    {
        public Action? AfterDispose;
        public override string DisplayName => "post dispose callback sink";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task OnRecieve(string message, long time) => Task.CompletedTask;
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        public override async ValueTask DisposeAsync()
        {
            await base.DisposeAsync();
            AfterDispose?.Invoke();
        }
    }

    private sealed class PausedFinalReadStoppingState : StoppingStreamState
    {
        public bool Arm;
        public readonly TaskCompletionSource FinalReadEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly ManualResetEventSlim ReleaseFinalRead = new();
        internal override bool AllowsPublication
        {
            get
            {
                bool result = base.AllowsPublication;
                if (Arm)
                {
                    Arm = false;
                    FinalReadEntered.TrySetResult();
                    if (!ReleaseFinalRead.Wait(TimeSpan.FromSeconds(10)))
                    {
                        throw new TimeoutException("final publication read release");
                    }
                }
                return result;
            }
        }
    }

    [Fact]
    public async Task FailureAfterFinalPublicationReadCannotPublishCleanStop()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var source = new OnTriggerRegisterSource();
        var sink = new PostDisposeCallbackSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("final-stop-read-race-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        var state = new PausedFinalReadStoppingState();
        Task? teardown = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));
            using (var running = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(1, running.Token);
                }
            }

            var context = (StreamContext)typeof(FlowtideDotNet.Base.Engine.DataflowStream).GetField("streamContext", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;
            var contextLock = typeof(StreamContext).GetField("_contextLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(context)!;
            lock (contextLock)
            {
                state.SetContext(context);
                typeof(StreamContext).GetField("_state", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(context, state);
                context.currentState = StreamStateValue.Stopping;
                typeof(StoppingStreamState).GetField("_stopAllStarted", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(state, 1);
            }
            sink.AfterDispose = () => state.Arm = true;
            var method = typeof(StoppingStreamState).GetMethod("StopAllClaimed", BindingFlags.Instance | BindingFlags.NonPublic)!;
            teardown = Task.Run(() => (Task)method.Invoke(state, new object[] { false })!);
            await state.FinalReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await stream.InjectFailureForTests(new InvalidOperationException("failure after final clean-stop read"));
            Assert.False(state.AllowsPublication, "Failure admission did not update the current stop state.");
            state.ReleaseFinalRead.Set();
            await teardown.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.False(stream.LastStopWasClean,
                "A failure admitted after the final AllowsPublication read was overwritten by its cached cleanStop argument.");
        }
        finally
        {
            state.ReleaseFinalRead.Set();
            if (teardown != null)
            {
                try { await teardown.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
            }
            sink.AfterDispose = null;
            await stream.DisposeAsync();
            state.ReleaseFinalRead.Dispose();
        }
    }

    private sealed class PartialRegisterBeforeFailureScheduler : IStreamScheduler
    {
        public bool Active;
        public void Initialize(IStreamTriggerCaller streamTriggerCaller) { }
        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            if (Active)
            {
                throw new InvalidOperationException("duplicate schedule");
            }
            Active = true;
            await Task.Yield();
            throw new InvalidOperationException("confirmation failed after registration");
        }
        public Task RemoveSchedule(string triggerName, string operatorName)
        {
            Active = false;
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task PartialCustomScheduleFailureBeforeStopStillRemovesSchedule()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new PartialRegisterBeforeFailureScheduler();
        var source = new OnTriggerRegisterSource();
        var sink = new Sink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("failed-schedule-before-stop-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => stream.CallTrigger("arm", null));
            Assert.Equal("confirmation failed after registration", failure.Message);
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            Assert.False(scheduler.Active, "Rollback removed the only trigger metadata before stop could request scheduler cleanup.");
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    private sealed class PartialCleanupGatedSource() : IngressVertex<string>(new DataflowBlockOptions()), IStreamVertex
    {
        public volatile bool ArmOnNextCreate;
        private int _gateNextDispose;
        public readonly TaskCompletionSource CleanupDisposeEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseCleanupDispose = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public override string DisplayName => "partial cleanup gated source";

        void IStreamVertex.CreateBlock()
        {
            if (ArmOnNextCreate)
            {
                ArmOnNextCreate = false;
                Volatile.Write(ref _gateNextDispose, 1);
            }
            base.CreateBlock();
        }

        public override async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _gateNextDispose, 0) == 1)
            {
                CleanupDisposeEntered.TrySetResult();
                await ReleaseCleanupDispose.Task;
            }
            await base.DisposeAsync();
        }

        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class HeldCheckpointFailingRecreateSink() : EgressVertex<string>(new ExecutionDataflowBlockOptions()), IStreamVertex
    {
        public volatile bool HoldCheckpoint;
        public volatile bool FailNextCreate;
        public int DeleteCalls;
        public readonly TaskCompletionSource CheckpointEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseCheckpoint = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public override string DisplayName => "held checkpoint failing recreate sink";

        void IStreamVertex.CreateBlock()
        {
            if (FailNextCreate)
            {
                FailNextCreate = false;
                throw new InvalidOperationException("Transient failure recreating the sink for the pending delete");
            }
            base.CreateBlock();
        }

        protected override async Task OnCheckpoint(long checkpointTime)
        {
            if (HoldCheckpoint)
            {
                CheckpointEntered.TrySetResult();
                await ReleaseCheckpoint.Task;
            }
        }

        protected override Task OnRecieve(string message, long time) => Task.CompletedTask;
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;

        public override Task DeleteAsync()
        {
            Interlocked.Increment(ref DeleteCalls);
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task DeleteRetryIssuedAfterRecreateGiveUpIsNotFailedWithTheStaleRecreateError()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var source = new PartialCleanupGatedSource();
        var sink = new HeldCheckpointFailingRecreateSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("delete-retry-after-recreate-giveup-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? stop = null;
        Task? firstDelete = null;
        Task? retryDelete = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var running = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(10, running.Token);
                }
            }

            sink.HoldCheckpoint = true;
            stop = stream.StopAsync();
            await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            firstDelete = stream.DeleteAsync();
            source.ArmOnNextCreate = true;
            sink.FailNextCreate = true;
            sink.ReleaseCheckpoint.TrySetResult();

            await source.CleanupDisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(StreamStateValue.Deleting, stream.State);

            retryDelete = stream.DeleteAsync();
            source.ReleaseCleanupDispose.TrySetResult();

            await stop.WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.ThrowsAsync<InvalidOperationException>(() => firstDelete.WaitAsync(TimeSpan.FromSeconds(10)));

            await retryDelete.WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(StreamStateValue.Deleted, stream.State);
            Assert.Equal(1, Volatile.Read(ref sink.DeleteCalls));
        }
        finally
        {
            sink.ReleaseCheckpoint.TrySetResult();
            source.ReleaseCleanupDispose.TrySetResult();
            await stream.DisposeAsync();
            foreach (var t in new[] { stop, firstDelete, retryDelete })
            {
                if (t != null)
                {
                    try { await t.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                }
            }
        }
    }

    private sealed class StrictNonIdempotentRemoveScheduler : IStreamScheduler
    {
        private readonly HashSet<(string OperatorName, string TriggerName)> _active = new();
        private readonly object _lock = new();
        public int RemoveCalls;
        public readonly TaskCompletionSource ScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseSchedule = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource FirstRemoveEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseFirstRemove = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Initialize(IStreamTriggerCaller streamTriggerCaller) { }

        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            if (triggerName == "poll")
            {
                ScheduleEntered.TrySetResult();
                await ReleaseSchedule.Task;
            }
            lock (_lock)
            {
                _active.Add((operatorName, triggerName));
            }
        }

        public async Task RemoveSchedule(string triggerName, string operatorName)
        {
            var call = Interlocked.Increment(ref RemoveCalls);
            if (call == 1)
            {
                FirstRemoveEntered.TrySetResult();
                await ReleaseFirstRemove.Task;
            }
            lock (_lock)
            {
                if (!_active.Remove((operatorName, triggerName)))
                {
                    throw new KeyNotFoundException($"Schedule ({operatorName}, {triggerName}) was already removed.");
                }
            }
        }
    }

    [Fact]
    public async Task InvalidatedCustomScheduleRemovalSuccessWithConcurrentClearDoesNotDoubleRemoveOrThrow()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new StrictNonIdempotentRemoveScheduler();
        var source = new OnTriggerRegisterSource();
        var sink = new HeldCheckpointFailingRecreateSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("invalidated-custom-remove-double-clear-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? armTask = null;
        Task? stopTask = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));
            using (var running = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(1, running.Token);
                }
            }

            // Start custom Schedule("poll") and pause inside it while holding keyGate.Semaphore.
            armTask = stream.CallTrigger("arm", null);
            await scheduler.ScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // StopAsync calls CancelTriggerRegistration() in StoppingStreamState.Initialize(), then parks in stop checkpoint before ClearTriggers().
            sink.HoldCheckpoint = true;
            stopTask = stream.StopAsync();
            await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Release Schedule: it completes normally, sees invalidated == true, and enters RemoveSchedule while still holding keyGate.Semaphore.
            scheduler.ReleaseSchedule.TrySetResult();
            await scheduler.FirstRemoveEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Release stop checkpoint so ClearTriggers() runs while keyGate.Semaphore is held by invalidated RemoveSchedule, setting DeferredClearRemoval = true.
            sink.ReleaseCheckpoint.TrySetResult();
            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));

            // Release the first RemoveSchedule: it succeeds cleanly. The finally block must not invoke RemoveSchedule a second time or throw KeyNotFoundException.
            scheduler.ReleaseFirstRemove.TrySetResult();
            await armTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, Volatile.Read(ref scheduler.RemoveCalls));
        }
        finally
        {
            scheduler.ReleaseSchedule.TrySetResult();
            scheduler.ReleaseFirstRemove.TrySetResult();
            sink.ReleaseCheckpoint.TrySetResult();
            await stream.DisposeAsync();
            foreach (var t in new[] { armTask, stopTask })
            {
                if (t != null)
                {
                    try { await t.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                }
            }
        }
    }

    // Inherits RemoveSchedule unchanged so StreamContext routes through RegisterDefaultScheduledTriggerAsync.
    private sealed class PartialDefaultScheduler(bool asynchronousFailure) : DefaultStreamScheduler
    {
        protected override bool UsesAdaptiveTicking => true;
        public override Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            base.Schedule(triggerName, operatorName, interval).GetAwaiter().GetResult();
            if (asynchronousFailure) return FailAsync();
            throw new InvalidOperationException("confirmation failed after default registration");
        }
        private static async Task FailAsync()
        {
            await Task.Yield();
            throw new InvalidOperationException("confirmation failed after default registration");
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PartialDefaultScheduleFailureBeforeStopStillRemovesSchedule(bool asynchronousFailure)
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new PartialDefaultScheduler(asynchronousFailure);
        var source = new OnTriggerRegisterSource();
        var sink = new HeldCheckpointFailingRecreateSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("partial-default-schedule-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => stream.CallTrigger("arm", null));
            Assert.Equal("confirmation failed after default registration", failure.Message);
            Assert.Equal(0, scheduler.QueueCountForTests);
            await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(0, scheduler.QueueCountForTests);
            Assert.Equal(Timeout.InfiniteTimeSpan, scheduler.TimeToNextTick());
        }
        finally
        {
            await stream.DisposeAsync();
        }
    }

    [Fact]
    public async Task FailureStopTransitionWaitsForBlockTeardownGate()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var source = new OnTriggerRegisterSource();
        var sink = new HeldCheckpointFailingRecreateSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("failure-stop-gate-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();
        var context = (StreamContext)typeof(FlowtideDotNet.Base.Engine.DataflowStream).GetField("streamContext", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;
        bool gateHeld = false;
        Task? stop = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            using (var running = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(5, running.Token);
                }
            }

            await stream.InjectFailureForTests(new InvalidOperationException("failure before stop"));
            using (var failing = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Failure)
                {
                    await Task.Delay(1, failing.Token);
                }
            }
            stop = stream.StopAsync();

            // RawStatus becomes Failing only after StopAndDispose released the gate and before
            // Transition's first RecoveryRestartDelay slice elapses.
            using (var disposed = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (context.RawStatus != StreamStatus.Failing)
                {
                    await Task.Delay(1, disposed.Token);
                }
            }
            await context._blockTeardownGate.WaitAsync().WaitAsync(TimeSpan.FromSeconds(10));
            gateHeld = true;

            // Well past one RecoveryRestartDelay slice: the stop wish is honored after the first slice.
            await Task.Delay(FailureStreamState.RecoveryRestartDelay + TimeSpan.FromMilliseconds(1000));
            Assert.Equal(StreamStateValue.Failure, stream.State);
            Assert.False(stop.IsCompleted, "The failure path completed its stop transition while another teardown held _blockTeardownGate.");
            Assert.True(context._stateManager.Initialized, "FailureStreamState disposed _stateManager before acquiring _blockTeardownGate.");

            context._blockTeardownGate.Release();
            gateHeld = false;
            await stop.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(StreamStateValue.NotStarted, stream.State);
            Assert.False(context._stateManager.Initialized);
        }
        finally
        {
            if (gateHeld)
            {
                try { context._blockTeardownGate.Release(); } catch (SemaphoreFullException) { }
            }
            if (stop != null)
            {
                try { await stop.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
            }
            await stream.DisposeAsync();
        }
    }

    private sealed class PartialFailStrictRemoveScheduler : IStreamScheduler
    {
        private readonly HashSet<(string OperatorName, string TriggerName)> _active = new();
        private readonly object _lock = new();
        public int RemoveCalls;
        public readonly TaskCompletionSource ScheduleEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseSchedule = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource FirstRemoveEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseFirstRemove = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Initialize(IStreamTriggerCaller streamTriggerCaller) { }

        public async Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            if (triggerName == "poll")
            {
                ScheduleEntered.TrySetResult();
                await ReleaseSchedule.Task;
                lock (_lock)
                {
                    _active.Add((operatorName, triggerName));
                }
                throw new InvalidOperationException("partial custom schedule failure");
            }
            lock (_lock)
            {
                _active.Add((operatorName, triggerName));
            }
        }

        public async Task RemoveSchedule(string triggerName, string operatorName)
        {
            var call = Interlocked.Increment(ref RemoveCalls);
            if (call == 1)
            {
                FirstRemoveEntered.TrySetResult();
                await ReleaseFirstRemove.Task;
            }
            lock (_lock)
            {
                if (!_active.Remove((operatorName, triggerName)))
                {
                    throw new KeyNotFoundException($"Schedule ({operatorName}, {triggerName}) was already removed.");
                }
            }
        }
    }

    [Fact]
    public async Task DeferredCustomScheduleRemovalSuccessWithConcurrentClearDoesNotDoubleRemove()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var scheduler = new PartialFailStrictRemoveScheduler();
        var source = new OnTriggerRegisterSource();
        var sink = new HeldCheckpointFailingRecreateSink();
        source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
        var stream = new DataflowStreamBuilder("deferred-custom-remove-double-clear-" + Guid.NewGuid().ToString("N"))
            .AddIngressBlock("source", source)
            .AddEgressBlock("sink", sink)
            .WithStreamScheduler(scheduler)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        Task? armTask = null;
        Task? stopTask = null;
        try
        {
            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await source.Run1TriggerReady.Task.WaitAsync(TimeSpan.FromSeconds(10));
            using (var running = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (stream.State != StreamStateValue.Running)
                {
                    await Task.Delay(1, running.Token);
                }
            }

            // Start custom Schedule("poll") and pause inside it while holding keyGate.Semaphore.
            armTask = stream.CallTrigger("arm", null);
            await scheduler.ScheduleEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // StopAsync calls CancelTriggerRegistration() (bumping _triggerGeneration while keeping "poll" in _triggers)
            // and parks in the stop checkpoint before ClearTriggers().
            sink.HoldCheckpoint = true;
            stopTask = stream.StopAsync();
            await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Release Schedule: it registers "poll" then throws; catch sets DeferredClearRemoval = true while
            // RollbackTriggerRegistration is a no-op (generation already bumped); finally enters RemoveSchedule #1.
            scheduler.ReleaseSchedule.TrySetResult();
            await scheduler.FirstRemoveEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Release stop checkpoint so ClearTriggers() runs while keyGate.Semaphore is held by RemoveSchedule #1,
            // re-setting DeferredClearRemoval = true.
            sink.ReleaseCheckpoint.TrySetResult();
            await stopTask.WaitAsync(TimeSpan.FromSeconds(10));

            // Release RemoveSchedule #1: it succeeds cleanly while holding keyGate.Semaphore exclusively.
            // ReleaseCustomScheduleKeyGateHoldingSemaphoreAsync must not loop and call RemoveSchedule a second time.
            scheduler.ReleaseFirstRemove.TrySetResult();
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => armTask.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal("partial custom schedule failure", ex.Message);
            Assert.Equal(1, Volatile.Read(ref scheduler.RemoveCalls));
        }
        finally
        {
            scheduler.ReleaseSchedule.TrySetResult();
            scheduler.ReleaseFirstRemove.TrySetResult();
            sink.ReleaseCheckpoint.TrySetResult();
            await stream.DisposeAsync();
            foreach (var t in new[] { armTask, stopTask })
            {
                if (t != null)
                {
                    try { await t.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                }
            }
        }
    }
}
