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

using FlowtideDotNet.Core.Operators.Exchange;
using FlowtideDotNet.Cluster.Orleans.Grains;
using FlowtideDotNet.Cluster.Orleans.Interfaces;
using FlowtideDotNet.Cluster.Orleans.Internal;
using FlowtideDotNet.Cluster.Orleans.Messages;
using Microsoft.Extensions.Logging.Abstractions;
using Orleans.Runtime;

namespace FlowtideDotNet.Cluster.Orleans.Tests
{
    /// <summary>
    /// The substream grain wraps the communication point's handshake response into the wire
    /// message. Every field must survive that mapping - the local hub passes the response by
    /// reference, so a dropped field only shows up as rare cross-grain misbehavior. NotStarted
    /// mapped to a plain failure makes the requestor fail over instead of retrying, rolling
    /// back both substreams during what should be a clean handoff.
    /// </summary>
    public class SubStreamGrainHandshakeMappingTests
    {
        private sealed class StubPersistentState : IPersistentState<SubStreamGrainStorage>
        {
            public SubStreamGrainStorage State { get; set; } = new SubStreamGrainStorage();
            public string Etag => string.Empty;
            public bool RecordExists { get; set; }
            public Task ClearStateAsync() => Task.CompletedTask;
            public Task WriteStateAsync() => Task.CompletedTask;
            public Task ReadStateAsync() => Task.CompletedTask;
        }

        /// <summary>
        /// The communication handler resolves its peer grain reference at construction; the
        /// stub satisfies that, no outbound call is ever made in these tests.
        /// </summary>
        private sealed class StubSubStreamGrain : ISubStreamGrain
        {
            public Task<InitSubstreamResponse> InitializeSubstreamRequest(InitSubstreamRequest request) => throw new NotImplementedException();
            public Task<FetchDataResponse> FetchDataAsync(FetchDataRequest request) => throw new NotImplementedException();
            public Task StartStreamAsync(StartStreamMessage startStreamMessage) => throw new NotImplementedException();
            public Task<GetEventsResponse> GetEventsAsync(GetEventsRequest request) => throw new NotImplementedException();
            public Task FailAndRecoverAsync(FailAndRecoverRequest request) => throw new NotImplementedException();
            public Task CheckpointDone(CheckpointDoneRequest request) => throw new NotImplementedException();
            public Task DurabilityClaim(DurabilityClaimRequest request) => throw new NotImplementedException();
            public Task StopStreamAsync() => throw new NotImplementedException();
            public Task DeleteStreamAsync() => throw new NotImplementedException();
            public Task MigrateAsync() => throw new NotImplementedException();
            public Task<SubstreamStatus> GetStatusAsync() => throw new NotImplementedException();
        }

        private sealed class StubGrainFactory : IGrainFactory
        {
            public TGrainInterface GetGrain<TGrainInterface>(string primaryKey, string? grainClassNamePrefix = null) where TGrainInterface : IGrainWithStringKey => (TGrainInterface)(object)new StubSubStreamGrain();
            public TGrainInterface GetGrain<TGrainInterface>(Guid primaryKey, string? grainClassNamePrefix = null) where TGrainInterface : IGrainWithGuidKey => throw new NotImplementedException();
            public TGrainInterface GetGrain<TGrainInterface>(long primaryKey, string? grainClassNamePrefix = null) where TGrainInterface : IGrainWithIntegerKey => throw new NotImplementedException();
            public TGrainInterface GetGrain<TGrainInterface>(Guid primaryKey, string keyExtension, string? grainClassNamePrefix = null) where TGrainInterface : IGrainWithGuidCompoundKey => throw new NotImplementedException();
            public TGrainInterface GetGrain<TGrainInterface>(long primaryKey, string keyExtension, string? grainClassNamePrefix = null) where TGrainInterface : IGrainWithIntegerCompoundKey => throw new NotImplementedException();
            public TGrainObserverInterface CreateObjectReference<TGrainObserverInterface>(IGrainObserver obj) where TGrainObserverInterface : IGrainObserver => throw new NotImplementedException();
            public void DeleteObjectReference<TGrainObserverInterface>(IGrainObserver obj) where TGrainObserverInterface : IGrainObserver => throw new NotImplementedException();
            public IGrain GetGrain(Type grainInterfaceType, Guid grainPrimaryKey) => throw new NotImplementedException();
            public IGrain GetGrain(Type grainInterfaceType, long grainPrimaryKey) => throw new NotImplementedException();
            public IGrain GetGrain(Type grainInterfaceType, string grainPrimaryKey) => throw new NotImplementedException();
            public IGrain GetGrain(Type grainInterfaceType, Guid grainPrimaryKey, string keyExtension) => throw new NotImplementedException();
            public IGrain GetGrain(Type grainInterfaceType, long grainPrimaryKey, string keyExtension) => throw new NotImplementedException();
            public TGrainInterface GetGrain<TGrainInterface>(GrainId grainId) where TGrainInterface : IAddressable => throw new NotImplementedException();
            public IAddressable GetGrain(GrainId grainId) => throw new NotImplementedException();
            public IAddressable GetGrain(GrainId grainId, GrainInterfaceType interfaceType) => throw new NotImplementedException();
        }

        private static SubStreamGrain CreateGrain()
        {
            return new SubStreamGrain(
                new StubPersistentState(),
                new ConnectorManagerFactory((_, _) => { }),
                NullLoggerFactory.Instance,
                new StubGrainFactory(),
                (_, _, _) => { },
                new FlowtideOrleansOptions());
        }

        /// <summary>
        /// Wires a handler whose target-initialize callback returns the given point response,
        /// recording what the callback received from the grain.
        /// </summary>
        private static SubStreamGrain CreateGrainWithPointResponse(
            SubstreamInitializeResponse pointResponse,
            Action<long, long, bool>? onTargetInitialize = null)
        {
            var grain = CreateGrain();
            var factory = new OrleansCommunicationFactory("stream", new StubGrainFactory());
            var handler = factory.GetCommunicationHandler("peer", "self");
            handler.Initialize(
                (targets, count, ct) => Task.FromResult<IReadOnlyList<SubstreamEventData>>(Array.Empty<SubstreamEventData>()),
                _ => Task.CompletedTask,
                (restoreVersion, checkpointEpoch, cleanHandoff, wave) =>
                {
                    onTargetInitialize?.Invoke(restoreVersion, checkpointEpoch, cleanHandoff);
                    return Task.FromResult(pointResponse);
                },
                (_, _, _) => Task.CompletedTask);
            grain.SetCommunicationFactoryForTests(factory);
            return grain;
        }

        [Fact]
        public async Task NotStartedFromThePointSurvivesTheWireMapping()
        {
            // The point answers not started for transient states (a fail over in progress, a
            // clean handoff whose stop barrier is still being consumed); the requestor must
            // see it and retry with backoff instead of failing over.
            var grain = CreateGrainWithPointResponse(
                new SubstreamInitializeResponse(notStarted: true, success: false, restoreVersion: 4));

            var response = await grain.InitializeSubstreamRequest(
                new InitSubstreamRequest("peer", restorePoint: 4, fetchEpoch: 1, checkpointEpoch: 0, cleanHandoff: true));

            Assert.True(response.NotStarted,
                "The point answered NotStarted but the grain mapped it away; the requestor fails over instead of retrying.");
            Assert.False(response.Success);
        }

        [Fact]
        public async Task PeerDrainingFromThePointSurvivesTheWireMapping()
        {
            var grain = CreateGrainWithPointResponse(
                new SubstreamInitializeResponse(notStarted: true, success: false, restoreVersion: 4, peerDraining: true));

            var response = await grain.InitializeSubstreamRequest(
                new InitSubstreamRequest("peer", restorePoint: 4, fetchEpoch: 1, checkpointEpoch: 0, cleanHandoff: true));

            // Mapped away, the requestor burns its start budget draining.
            Assert.True(response.NotStarted);
            Assert.True(response.PeerDraining, "The point answered draining but the grain mapped it away.");
        }

        [Fact]
        public async Task AcceptedCleanReconnectSurvivesTheWireMappingWithAllFields()
        {
            bool? receivedCleanHandoff = null;
            long receivedRestore = -1;
            var grain = CreateGrainWithPointResponse(
                new SubstreamInitializeResponse(notStarted: false, success: true, restoreVersion: 4, checkpointEpoch: 7, recordedCheckpointEpoch: 9, cleanReconnect: true),
                (restoreVersion, checkpointEpoch, cleanHandoff) =>
                {
                    receivedRestore = restoreVersion;
                    receivedCleanHandoff = cleanHandoff;
                });

            var response = await grain.InitializeSubstreamRequest(
                new InitSubstreamRequest("peer", restorePoint: 4, fetchEpoch: 17, checkpointEpoch: 3, cleanHandoff: true));

            // The clean handoff flag must reach the point and every response field must
            // reach the requestor.
            Assert.True(receivedCleanHandoff, "The clean handoff announcement did not reach the communication point.");
            Assert.Equal(4, receivedRestore);
            Assert.False(response.NotStarted);
            Assert.True(response.Success);
            Assert.Equal(4, response.RestoreVersion);
            Assert.Equal(7, response.CheckpointEpoch);
            Assert.Equal(9, response.RecordedCheckpointEpoch);
            Assert.Equal(17, response.RecordedFetchEpoch);
            Assert.True(response.CleanReconnect,
                "The accepted clean reconnect did not survive the mapping; the requestor's readers would wait for an init watermarks event that never comes.");
        }

        private sealed class RecordingDehydrationContext : IDehydrationContext
        {
            public readonly Dictionary<string, object?> Values = new();
            public IEnumerable<string> Keys => Values.Keys;
            public void AddBytes(string key, ReadOnlySpan<byte> value) => Values[key] = value.ToArray();
            public void AddBytes<T>(string key, Action<T, System.Buffers.IBufferWriter<byte>> valueWriter, T value)
            {
                var buffer = new System.Buffers.ArrayBufferWriter<byte>();
                valueWriter(value, buffer);
                Values[key] = buffer.WrittenSpan.ToArray();
            }
            public bool TryAddValue<T>(string key, T? value)
            {
                Values[key] = value;
                return true;
            }
        }

        private sealed class MinimalIngress : FlowtideDotNet.Base.Vertices.IngressVertex<string>
        {
            public MinimalIngress() : base(new System.Threading.Tasks.Dataflow.DataflowBlockOptions()) { }
            public override string DisplayName => "minimal ingress";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task SendInitial(FlowtideDotNet.Base.Vertices.IngressOutput<string> output) => Task.CompletedTask;
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
            protected override Task InitializeOrRestore(long restoreTime, FlowtideDotNet.Storage.StateManager.IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class MinimalEgress : FlowtideDotNet.Base.Vertices.EgressVertex<string>
        {
            public MinimalEgress() : base(new System.Threading.Tasks.Dataflow.ExecutionDataflowBlockOptions()) { }
            public override string DisplayName => "minimal egress";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task OnRecieve(string message, long time) => Task.CompletedTask;
            protected override Task InitializeOrRestore(long restoreTime, FlowtideDotNet.Storage.StateManager.IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        [Fact]
        public async Task MigrateAsyncOnFailureSubstreamDoesNotClaimCleanHandoff()
        {
            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("migrate-failure-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();

            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                await stream.InjectFailureForTests(new InvalidOperationException("simulated failure"));
                using (var waitFailure = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Failure)
                    {
                        await Task.Delay(10, waitFailure.Token);
                    }
                }

                var grain = CreateGrain();
                AttachGrainContext(grain, "s|sub0");
                typeof(SubStreamGrain)
                    .GetField("_stream", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(grain, stream);

                await grain.MigrateAsync().WaitAsync(TimeSpan.FromSeconds(10));

                var dehydration = new RecordingDehydrationContext();
                ((IGrainMigrationParticipant)grain).OnDehydrate(dehydration);
                Assert.True(dehydration.Values.TryGetValue("flowtide.cleanHandoff", out var cleanObj));
                Assert.False((bool)cleanObj!,
                    "MigrateAsync claimed _handoffCompletedCleanly = true on a Failure-state substream that never drained a final stop barrier.");
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        private class StubGrainContextProxy : System.Reflection.DispatchProxy
        {
            public GrainId Id { get; set; }
            public IServiceProvider? Services { get; set; }
            public Action<string>? OnInvoke { get; set; }

            protected override object? Invoke(System.Reflection.MethodInfo? targetMethod, object?[]? args)
            {
                if (targetMethod == null)
                {
                    return null;
                }
                OnInvoke?.Invoke(targetMethod.Name);
                if (targetMethod.Name == "get_GrainId")
                {
                    return Id;
                }
                if (targetMethod.Name == "get_ActivationId")
                {
                    return ActivationId.NewId();
                }
                if (targetMethod.Name == "get_ActivationServices")
                {
                    return Services;
                }
                if (targetMethod.ReturnType == typeof(void))
                {
                    return null;
                }
                if (targetMethod.ReturnType == typeof(Task))
                {
                    return Task.CompletedTask;
                }
                if (targetMethod.ReturnType.IsGenericType &&
                    targetMethod.ReturnType.GetGenericTypeDefinition() == typeof(Task<>))
                {
                    var resultType = targetMethod.ReturnType.GetGenericArguments()[0];
                    var defaultValue = resultType.IsValueType ? Activator.CreateInstance(resultType) : null;
                    return typeof(Task).GetMethod(nameof(Task.FromResult))!.MakeGenericMethod(resultType).Invoke(null, new[] { defaultValue });
                }
                return targetMethod.ReturnType.IsValueType
                    ? Activator.CreateInstance(targetMethod.ReturnType)
                    : null;
            }
        }

        private sealed class GatedAsyncDisposable : IAsyncDisposable
        {
            public readonly TaskCompletionSource DisposeEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource ReleaseDispose = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public async ValueTask DisposeAsync()
            {
                DisposeEntered.TrySetResult();
                await ReleaseDispose.Task;
            }
        }

        private sealed class CallbackFailureListener : FlowtideDotNet.Base.Engine.IFailureListener
        {
            private readonly Action _callback;
            public CallbackFailureListener(Action callback) => _callback = callback;
            public void OnFailure(FlowtideDotNet.Base.Engine.StreamFailureNotification notification) => _callback();
        }

        private sealed class SingleServiceProvider(Type serviceType, object instance) : IServiceProvider
        {
            public object? GetService(Type t) => t == serviceType ? instance : null;
        }

        private static void AttachGrainContext(Grain grain, string primaryKey, Action<string>? onContextOrRuntimeInvoke = null)
        {
            var reminderRegistry = System.Reflection.DispatchProxy.Create<global::Orleans.Timers.IReminderRegistry, StubGrainContextProxy>();
            var context = System.Reflection.DispatchProxy.Create<IGrainContext, StubGrainContextProxy>();
            ((StubGrainContextProxy)(object)context).Id = GrainId.Create("substream", primaryKey);
            ((StubGrainContextProxy)(object)context).Services = new SingleServiceProvider(typeof(global::Orleans.Timers.IReminderRegistry), reminderRegistry);
            ((StubGrainContextProxy)(object)context).OnInvoke = onContextOrRuntimeInvoke;

            var runtime = System.Reflection.DispatchProxy.Create<IGrainRuntime, StubGrainContextProxy>();
            ((StubGrainContextProxy)(object)runtime).OnInvoke = onContextOrRuntimeInvoke;
            var runtimeProp = typeof(Grain).GetProperty("Runtime",
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic);
            if (runtimeProp?.SetMethod != null)
            {
                runtimeProp.SetValue(grain, runtime);
            }
            else
            {
                foreach (var field in typeof(Grain).GetFields(
                    System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public))
                {
                    if (typeof(IGrainRuntime).IsAssignableFrom(field.FieldType))
                    {
                        field.SetValue(grain, runtime);
                        break;
                    }
                }
            }

            var prop = typeof(Grain).GetProperty("GrainContext",
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic);
            if (prop?.SetMethod != null)
            {
                prop.SetValue(grain, context);
                return;
            }

            foreach (var field in typeof(Grain).GetFields(
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public))
            {
                if (typeof(IGrainContext).IsAssignableFrom(field.FieldType))
                {
                    field.SetValue(grain, context);
                    return;
                }
            }

            throw new InvalidOperationException("Unable to attach stub IGrainContext to Grain instance.");
        }

        [Fact]
        public async Task MigrateAsyncDoesNotAllowReentrantStartWhileDisposingSettledStream()
        {
            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var gatedOwnedResource = new GatedAsyncDisposable();
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("migrate-dispose-reentrancy-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .AddOwnedResource(gatedOwnedResource)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();

            int concurrentBuildCount = 0;
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                await stream.InjectFailureForTests(new InvalidOperationException("simulated failure"));
                using (var waitFailure = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Failure)
                    {
                        await Task.Delay(10, waitFailure.Token);
                    }
                }

                var persistentState = new StubPersistentState
                {
                    RecordExists = true,
                    State = new SubStreamGrainStorage
                    {
                        StreamName = "s",
                        SubstreamName = "sub0",
                        PlanJson = "{}"
                    }
                };
                var grain = new SubStreamGrain(
                    persistentState,
                    new ConnectorManagerFactory((_, _) => { }),
                    NullLoggerFactory.Instance,
                    new StubGrainFactory(),
                    (_, _, _) =>
                    {
                        Interlocked.Increment(ref concurrentBuildCount);
                        throw new InvalidOperationException("reentrant BuildStream entered while old stream DisposeAsync is still in flight");
                    },
                    new FlowtideOrleansOptions());
                AttachGrainContext(grain, "s|sub0");
                typeof(SubStreamGrain)
                    .GetField("_stream", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(grain, stream);

                var migrateTask = grain.MigrateAsync();
                await gatedOwnedResource.DisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                try
                {
                    await grain.ReceiveReminder("keepalive", default);
                    await grain.StartStreamAsync(new StartStreamMessage("s", "{}", "sub0"));
                }
                catch (InvalidOperationException)
                {
                }
                finally
                {
                    gatedOwnedResource.ReleaseDispose.TrySetResult();
                }

                await migrateTask.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Equal(0, Volatile.Read(ref concurrentBuildCount));
            }
            finally
            {
                gatedOwnedResource.ReleaseDispose.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task MigrationDuringFailureNotificationDoesNotClaimCleanHandoff()
        {
            var grain = CreateGrain();
            AttachGrainContext(grain, "s|sub0");
            var flags = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic;
            var failureCountField = typeof(SubStreamGrain).GetField("_failureCount", flags)!;
            using var failureNotified = new ManualResetEventSlim();
            using var releaseFailure = new ManualResetEventSlim();
            var snapshotsRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var tickCancellation = new CancellationTokenSource();
            using var cancellationRegistration = tickCancellation.Token.Register(() => snapshotsRead.TrySetResult());
            typeof(SubStreamGrain).GetField("_tickCancellation", flags)!.SetValue(grain, tickCancellation);

            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("migrate-notification-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .AddFailureListener(new CallbackFailureListener(() =>
                {
                    failureCountField.SetValue(grain, (int)failureCountField.GetValue(grain)! + 1);
                    failureNotified.Set();
                    Assert.True(releaseFailure.Wait(TimeSpan.FromSeconds(10)));
                }))
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();
            typeof(SubStreamGrain).GetField("_stream", flags)!.SetValue(grain, stream);
            Task? failure = null;
            Task? migrate = null;
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                        await Task.Delay(10, waitRunning.Token);
                }
                Assert.Equal(FlowtideDotNet.Base.Engine.StreamStateValue.Running, stream.State);
                failure = Task.Run(() => stream.InjectFailureForTests(new InvalidOperationException("simulated failure")));
                Assert.True(failureNotified.Wait(TimeSpan.FromSeconds(10)));
                Assert.Equal(FlowtideDotNet.Base.Engine.StreamStateValue.Running, stream.State);
                migrate = Task.Run(() => grain.MigrateAsync());
                await snapshotsRead.Task.WaitAsync(TimeSpan.FromSeconds(10));
                var context = (FlowtideDotNet.Base.Engine.Internal.StateMachine.StreamContext)
                    typeof(FlowtideDotNet.Base.Engine.DataflowStream).GetField("streamContext", flags)!.GetValue(stream)!;
                using (var waitStop = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (true)
                    {
                        lock (context._checkpointLock)
                        {
                            if (context._stopTask != null) break;
                        }
                        await Task.Delay(1, waitStop.Token);
                    }
                }
                releaseFailure.Set();
                await failure.WaitAsync(TimeSpan.FromSeconds(10));
                await migrate.WaitAsync(TimeSpan.FromSeconds(10));
                var dehydration = new RecordingDehydrationContext();
                ((IGrainMigrationParticipant)grain).OnDehydrate(dehydration);
                Assert.False((bool)dehydration.Values["flowtide.cleanHandoff"]!,
                    "Migration accepted an already-counted failure before its state changed; no final stop barrier was drained.");
            }
            finally
            {
                releaseFailure.Set();
                if (failure != null) await failure.WaitAsync(TimeSpan.FromSeconds(10));
                if (migrate != null) await migrate.WaitAsync(TimeSpan.FromSeconds(10));
                await stream.DisposeAsync();
            }
        }

        private sealed class StatefulStubPersistentState : IPersistentState<SubStreamGrainStorage>
        {
            public SubStreamGrainStorage State { get; set; } = new SubStreamGrainStorage();
            public string Etag => string.Empty;
            public bool RecordExists { get; set; }
            public Task ClearStateAsync()
            {
                RecordExists = false;
                State = new SubStreamGrainStorage();
                return Task.CompletedTask;
            }
            public Task WriteStateAsync()
            {
                RecordExists = true;
                return Task.CompletedTask;
            }
            public Task ReadStateAsync() => Task.CompletedTask;
        }

        [Fact]
        public async Task DeleteStreamAsyncDuringMigrateDisposalAwaitsMigrationThenRebuildsForStorageDelete()
        {
            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var gatedOwnedResource = new GatedAsyncDisposable();
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("migrate-delete-reentrancy-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .AddOwnedResource(gatedOwnedResource)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();

            int buildAttempts = 0;
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                var persistentState = new StatefulStubPersistentState
                {
                    RecordExists = true,
                    State = new SubStreamGrainStorage
                    {
                        StreamName = "s",
                        SubstreamName = "sub0",
                        PlanJson = "{}"
                    }
                };
                var grain = new SubStreamGrain(
                    persistentState,
                    new ConnectorManagerFactory((_, _) => { }),
                    NullLoggerFactory.Instance,
                    new StubGrainFactory(),
                    (_, _, _) =>
                    {
                        Interlocked.Increment(ref buildAttempts);
                        throw new InvalidOperationException("sentinel: BuildStream entered for delete after migration");
                    },
                    new FlowtideOrleansOptions());
                AttachGrainContext(grain, "s|sub0");
                typeof(SubStreamGrain)
                    .GetField("_stream", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(grain, stream);

                var migrateTask = grain.MigrateAsync();
                await gatedOwnedResource.DisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // DeleteStreamAsync must await the active migration rather than skipping storage deletion
                // or immediately failing StreamGrain with an unretried exception while DisposeAsync is in flight.
                var deleteTask = grain.DeleteStreamAsync();
                await Task.Delay(50);
                Assert.False(deleteTask.IsCompleted);
                Assert.Equal(0, Volatile.Read(ref buildAttempts));

                gatedOwnedResource.ReleaseDispose.TrySetResult();
                await migrateTask.WaitAsync(TimeSpan.FromSeconds(10));

                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => deleteTask.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Contains("sentinel: BuildStream entered for delete after migration", ex.Message);
                Assert.Equal(1, Volatile.Read(ref buildAttempts));
            }
            finally
            {
                gatedOwnedResource.ReleaseDispose.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task StopStreamAsyncDuringMigrateDisposalAwaitsMigrationAndSucceedsCleanly()
        {
            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var gatedOwnedResource = new GatedAsyncDisposable();
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("migrate-stop-reentrancy-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .AddOwnedResource(gatedOwnedResource)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();

            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                var persistentState = new StatefulStubPersistentState
                {
                    RecordExists = true,
                    State = new SubStreamGrainStorage
                    {
                        StreamName = "s",
                        SubstreamName = "sub0",
                        PlanJson = "{}"
                    }
                };
                var grain = new SubStreamGrain(
                    persistentState,
                    new ConnectorManagerFactory((_, _) => { }),
                    NullLoggerFactory.Instance,
                    new StubGrainFactory(),
                    (_, _, _) => { },
                    new FlowtideOrleansOptions());
                AttachGrainContext(grain, "s|sub0");
                typeof(SubStreamGrain)
                    .GetField("_stream", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(grain, stream);

                var migrateTask = grain.MigrateAsync();
                await gatedOwnedResource.DisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var stopTask = grain.StopStreamAsync();
                await Task.Delay(50);
                Assert.False(stopTask.IsCompleted);

                gatedOwnedResource.ReleaseDispose.TrySetResult();
                await migrateTask.WaitAsync(TimeSpan.FromSeconds(10));
                await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(persistentState.RecordExists);
            }
            finally
            {
                gatedOwnedResource.ReleaseDispose.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task StopStreamAsyncAfterSettledCleanMigrationAllowsImmediateRestartWithoutCleanHandoff()
        {
            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("migrate-stop-restart-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();

            int buildAttempts = 0;
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                var persistentState = new StatefulStubPersistentState
                {
                    RecordExists = true,
                    State = new SubStreamGrainStorage
                    {
                        StreamName = "s",
                        SubstreamName = "sub0",
                        PlanJson = "{}"
                    }
                };
                var grain = new SubStreamGrain(
                    persistentState,
                    new ConnectorManagerFactory((_, _) => { }),
                    NullLoggerFactory.Instance,
                    new StubGrainFactory(),
                    (_, _, _) =>
                    {
                        Interlocked.Increment(ref buildAttempts);
                        throw new InvalidOperationException("sentinel: BuildStream entered");
                    },
                    new FlowtideOrleansOptions());
                AttachGrainContext(grain, "s|sub0");
                typeof(SubStreamGrain)
                    .GetField("_stream", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(grain, stream);

                await grain.MigrateAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await grain.StopStreamAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(persistentState.RecordExists);

                var dehydration = new RecordingDehydrationContext();
                ((IGrainMigrationParticipant)grain).OnDehydrate(dehydration);
                bool cleanHandoffAfterStop = (bool)dehydration.Values["flowtide.cleanHandoff"]!;

                try
                {
                    await grain.StartStreamAsync(new StartStreamMessage("s", "{}", "sub0"));
                }
                catch (InvalidOperationException ex) when (ex.Message.Contains("sentinel: BuildStream entered"))
                {
                }

                Assert.True(!cleanHandoffAfterStop && Volatile.Read(ref buildAttempts) == 1,
                    $"StopStreamAsync after a settled clean migration left cleanHandoff={cleanHandoffAfterStop} and blocked immediate StartStreamAsync (buildAttempts={Volatile.Read(ref buildAttempts)}).");
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task StopStreamAsyncDuringMigrateAsync_SuppressesMigrateOnIdleSoStoppedGrainDoesNotMigrate()
        {
            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var gatedOwnedResource = new GatedAsyncDisposable();
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("migrate-stop-no-migrate-on-idle-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .AddOwnedResource(gatedOwnedResource)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();

            int migrateCalls = 0;
            int migrateCallsDuringDispose = 0;
            Task? migrateTask = null;
            Task? secondMigrateTask = null;
            Task? stopTask = null;
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                var persistentState = new StatefulStubPersistentState
                {
                    RecordExists = true,
                    State = new SubStreamGrainStorage
                    {
                        StreamName = "s",
                        SubstreamName = "sub0",
                        PlanJson = "{}"
                    }
                };
                var grain = new SubStreamGrain(
                    persistentState,
                    new ConnectorManagerFactory((_, _) => { }),
                    NullLoggerFactory.Instance,
                    new StubGrainFactory(),
                    (_, _, _) => { },
                    new FlowtideOrleansOptions());
                AttachGrainContext(grain, "s|sub0", methodName =>
                {
                    if (methodName.Contains("Migrate", StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref migrateCalls);
                    }
                });
                typeof(SubStreamGrain)
                    .GetField("_stream", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(grain, stream);

                migrateTask = grain.MigrateAsync();
                await gatedOwnedResource.DisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // A concurrent MigrateAsync() must not bypass the active migration and invoke MigrateOnIdle() mid-teardown.
                secondMigrateTask = grain.MigrateAsync();
                migrateCallsDuringDispose = Volatile.Read(ref migrateCalls);

                // StopStreamAsync() awaits the active migration and supersedes it with DeactivateOnIdle().
                stopTask = grain.StopStreamAsync();
                gatedOwnedResource.ReleaseDispose.TrySetResult();

                await Task.WhenAll(migrateTask, secondMigrateTask, stopTask).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(persistentState.RecordExists);
                Assert.True(migrateCallsDuringDispose == 0 && Volatile.Read(ref migrateCalls) == 0,
                    $"MigrateOnIdle() was invoked despite concurrent teardown/migration (duringDispose={migrateCallsDuringDispose}, total={Volatile.Read(ref migrateCalls)}).");
            }
            finally
            {
                gatedOwnedResource.ReleaseDispose.TrySetResult();
                foreach (var t in new[] { migrateTask, secondMigrateTask, stopTask })
                {
                    if (t != null)
                    {
                        try { await t.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                    }
                }
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task DeleteStreamAsyncQueuedBehindStopStreamAsyncDuringMigration_DoesNotSkipStorageDeletion()
        {
            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var gatedOwnedResource = new GatedAsyncDisposable();
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("migrate-stop-then-delete-skip-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .AddOwnedResource(gatedOwnedResource)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();

            int buildAttempts = 0;
            Task? migrateTask = null;
            Task? stopTask = null;
            Task? deleteTask = null;
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                var persistentState = new StatefulStubPersistentState
                {
                    RecordExists = true,
                    State = new SubStreamGrainStorage
                    {
                        StreamName = "s",
                        SubstreamName = "sub0",
                        PlanJson = "{}"
                    }
                };
                var grain = new SubStreamGrain(
                    persistentState,
                    new ConnectorManagerFactory((_, _) => { }),
                    NullLoggerFactory.Instance,
                    new StubGrainFactory(),
                    (_, _, _) =>
                    {
                        Interlocked.Increment(ref buildAttempts);
                        throw new InvalidOperationException("sentinel: BuildStream entered for storage deletion");
                    },
                    new FlowtideOrleansOptions());
                AttachGrainContext(grain, "s|sub0");
                typeof(SubStreamGrain)
                    .GetField("_stream", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(grain, stream);

                migrateTask = grain.MigrateAsync();
                await gatedOwnedResource.DisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Both StopStreamAsync (e.g., timed out at StreamGrain) and a fallback DeleteStreamAsync park on await migration.
                stopTask = grain.StopStreamAsync();
                deleteTask = grain.DeleteStreamAsync();
                gatedOwnedResource.ReleaseDispose.TrySetResult();

                await migrateTask.WaitAsync(TimeSpan.FromSeconds(10));
                try { await stopTask.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }

                Exception? deleteError = null;
                try
                {
                    await deleteTask.WaitAsync(TimeSpan.FromSeconds(10));
                }
                catch (Exception ex)
                {
                    deleteError = ex;
                }

                Assert.True(Volatile.Read(ref buildAttempts) == 1 &&
                            deleteError is InvalidOperationException &&
                            deleteError.Message.Contains("sentinel: BuildStream entered for storage deletion"),
                    $"DeleteStreamAsync silently joined StopStreamCore() and returned without rebuilding for storage deletion (buildAttempts={Volatile.Read(ref buildAttempts)}, recordExists={persistentState.RecordExists}, deleteError={deleteError}).");
            }
            finally
            {
                gatedOwnedResource.ReleaseDispose.TrySetResult();
                foreach (var t in new[] { migrateTask, stopTask, deleteTask })
                {
                    if (t != null)
                    {
                        try { await t.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                    }
                }
                await stream.DisposeAsync();
            }
        }

        private sealed class GatedClearStatefulStubPersistentState : IPersistentState<SubStreamGrainStorage>
        {
            public readonly TaskCompletionSource ClearEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource ReleaseClear = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private int _clearGateOnce = 1;
            public SubStreamGrainStorage State { get; set; } = new SubStreamGrainStorage();
            public string Etag => string.Empty;
            public bool RecordExists { get; set; }

            public async Task ClearStateAsync()
            {
                if (Interlocked.Exchange(ref _clearGateOnce, 0) == 1)
                {
                    ClearEntered.TrySetResult();
                    await ReleaseClear.Task;
                }
                RecordExists = false;
                State = new SubStreamGrainStorage();
            }

            public Task WriteStateAsync()
            {
                RecordExists = true;
                return Task.CompletedTask;
            }

            public Task ReadStateAsync() => Task.CompletedTask;
        }

        [Fact]
        public async Task DeleteStreamAsyncDuringStopStreamCoreClearStateAsync_StillRebuildsForStorageDeletion()
        {
            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("stop-clear-then-delete-skip-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();

            int buildAttempts = 0;
            Task? stopTask = null;
            Task? deleteTask = null;
            var persistentState = new GatedClearStatefulStubPersistentState
            {
                RecordExists = true,
                State = new SubStreamGrainStorage
                {
                    StreamName = "s",
                    SubstreamName = "sub0",
                    PlanJson = "{}"
                }
            };
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                var grain = new SubStreamGrain(
                    persistentState,
                    new ConnectorManagerFactory((_, _) => { }),
                    NullLoggerFactory.Instance,
                    new StubGrainFactory(),
                    (_, _, _) =>
                    {
                        Interlocked.Increment(ref buildAttempts);
                        throw new InvalidOperationException("sentinel: BuildStream entered after ClearStateAsync");
                    },
                    new FlowtideOrleansOptions());
                AttachGrainContext(grain, "s|sub0");
                typeof(SubStreamGrain)
                    .GetField("_stream", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(grain, stream);

                stopTask = grain.StopStreamAsync();
                await persistentState.ClearEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // DeleteStreamAsync arrives while StopStreamCore is awaiting _state.ClearStateAsync().
                deleteTask = grain.DeleteStreamAsync();
                persistentState.ReleaseClear.TrySetResult();

                await stopTask.WaitAsync(TimeSpan.FromSeconds(10));
                Exception? deleteError = null;
                try
                {
                    await deleteTask.WaitAsync(TimeSpan.FromSeconds(10));
                }
                catch (Exception ex)
                {
                    deleteError = ex;
                }

                Assert.True(Volatile.Read(ref buildAttempts) == 1 &&
                            deleteError is InvalidOperationException &&
                            deleteError.Message.Contains("sentinel: BuildStream entered after ClearStateAsync"),
                    $"DeleteStreamAsync arriving during StopStreamCore.ClearStateAsync() saw wiped _state.State, skipped BuildStream/DeleteAsync, and returned success (buildAttempts={Volatile.Read(ref buildAttempts)}, recordExists={persistentState.RecordExists}, deleteError={deleteError}).");
            }
            finally
            {
                persistentState.ReleaseClear.TrySetResult();
                foreach (var t in new[] { stopTask, deleteTask })
                {
                    if (t != null)
                    {
                        try { await t.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                    }
                }
                await stream.DisposeAsync();
            }
        }

        private sealed class SingleThreadedFifoSyncContext : SynchronizationContext
        {
            private readonly System.Collections.Concurrent.BlockingCollection<(SendOrPostCallback Callback, object? State)> _queue = new();

            public override void Post(SendOrPostCallback d, object? state) => _queue.Add((d, state));

            public void Complete() => _queue.CompleteAdding();

            public void RunLoop()
            {
                SetSynchronizationContext(this);
                foreach (var (cb, state) in _queue.GetConsumingEnumerable())
                {
                    cb(state);
                }
            }
        }

        [Fact]
        public async Task SecondMigrateAsyncAfterQueuedDeleteStreamAsync_DoesNotCallMigrateOnIdleOnBuildFailure()
        {
            using var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var gatedOwnedResource = new GatedAsyncDisposable();
            var source = new MinimalIngress();
            var sink = new MinimalEgress();
            source.LinkTo(sink, new System.Threading.Tasks.Dataflow.DataflowLinkOptions { PropagateCompletion = true });
            var stream = new FlowtideDotNet.Base.Engine.DataflowStreamBuilder("second-migrate-after-delete-fail-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .AddOwnedResource(gatedOwnedResource)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions { PersistentStorage = storage })
                .Build();

            int migrateCalls = 0;
            Task? firstMigrateTask = null;
            Task? deleteTask = null;
            Task? secondMigrateTask = null;
            var grainSyncContext = new SingleThreadedFifoSyncContext();
            var grainTurnThread = new Thread(grainSyncContext.RunLoop) { IsBackground = true };
            grainTurnThread.Start();
            Task<T> OnGrainTurn<T>(Func<T> action)
            {
                var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
                grainSyncContext.Post(_ =>
                {
                    try { tcs.SetResult(action()); }
                    catch (Exception ex) { tcs.SetException(ex); }
                }, null);
                return tcs.Task;
            }

            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                var persistentState = new StatefulStubPersistentState
                {
                    RecordExists = true,
                    State = new SubStreamGrainStorage
                    {
                        StreamName = "s",
                        SubstreamName = "sub0",
                        PlanJson = "{}"
                    }
                };
                var grain = new SubStreamGrain(
                    persistentState,
                    new ConnectorManagerFactory((_, _) => { }),
                    NullLoggerFactory.Instance,
                    new StubGrainFactory(),
                    (_, _, _) => throw new InvalidOperationException("transient BuildStream failure during delete"),
                    new FlowtideOrleansOptions());
                AttachGrainContext(grain, "s|sub0", methodName =>
                {
                    if (methodName.Contains("Migrate", StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref migrateCalls);
                    }
                });
                typeof(SubStreamGrain)
                    .GetField("_stream", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .SetValue(grain, stream);

                // Run grain methods on a single-threaded FIFO turn scheduler matching Orleans ActivationData.
                firstMigrateTask = await OnGrainTurn(() => grain.MigrateAsync()).WaitAsync(TimeSpan.FromSeconds(10));
                await gatedOwnedResource.DisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // DeleteStreamAsync increments _teardownGeneration FIRST and queues on _migrationTask.
                deleteTask = await OnGrainTurn(() => grain.DeleteStreamAsync()).WaitAsync(TimeSpan.FromSeconds(10));
                // A second MigrateAsync arrives while DeleteStreamAsync is queued and captures the post-delete _teardownGeneration.
                secondMigrateTask = await OnGrainTurn(() => grain.MigrateAsync()).WaitAsync(TimeSpan.FromSeconds(10));

                gatedOwnedResource.ReleaseDispose.TrySetResult();
                await firstMigrateTask.WaitAsync(TimeSpan.FromSeconds(10));
                await Assert.ThrowsAsync<InvalidOperationException>(() => deleteTask.WaitAsync(TimeSpan.FromSeconds(10)));
                await secondMigrateTask.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Equal(0, Volatile.Read(ref migrateCalls));
            }
            finally
            {
                gatedOwnedResource.ReleaseDispose.TrySetResult();
                foreach (var t in new[] { firstMigrateTask, deleteTask, secondMigrateTask })
                {
                    if (t != null)
                    {
                        try { await t.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                    }
                }
                grainSyncContext.Complete();
                grainTurnThread.Join(TimeSpan.FromSeconds(5));
                await stream.DisposeAsync();
            }
        }
    }
}
