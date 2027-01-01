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

using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using System.Diagnostics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class IngressInitialTaskCancellationTests
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

        // Same shape as VertexLostErrorsTests.SimpleIngress, except that SendInitial is gated so the
        // test can land source.Complete() while RunningStreamState's InitializationCompleted task is in flight.
        private sealed class GatedInitialIngress : IngressVertex<string>
        {
            public readonly TaskCompletionSource InitialEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource ReleaseInitial = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public GatedInitialIngress() : base(new DataflowBlockOptions()) { }
            public override string DisplayName => "gated-initial-ingress";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override async Task SendInitial(IngressOutput<string> output)
            {
                InitialEntered.TrySetResult();
                await ReleaseInitial.Task.ConfigureAwait(false);
            }
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class SimpleEgress : EgressVertex<string>
        {
            public SimpleEgress() : base(new ExecutionDataflowBlockOptions()) { }
            public override string DisplayName => "simple-egress";
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task OnRecieve(string msg, long time) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        // Deterministic replay of the interleaving that made
        // VertexLostErrorsTests.StreamContext_MixedAggregateWithBlockStopException_IsNotIgnoredAndWatcherSurvivesNonFaultedCompletion
        // fail in a full-suite run (TaskCanceledException from IngressVertex.cs:551 at VertexLostErrorsTests.cs:762).
        // RunningStreamState starts InitializationCompleted asynchronously after the state becomes Running
        // (RunningStreamState.cs:589-600), so "State == Running" does not mean the initial task has finished.
        // If source.Complete() lands first, the in-flight SendEvent(InitialDataDoneEvent) observes the cancelled
        // ingress token, the running task ends Canceled, and IngressVertex.Completion (Task.WhenAll over the block
        // and running tasks, IngressVertex.cs:189-210) ends Canceled. The original test then throws at
        // "await source.Completion" instead of reaching its watcher assertions.
        // This test pins that outcome (it passes at e2a15343); it shows the original test's assumption is racy.
        [Fact]
        public async Task IngressCompleteWhileInitialTaskInFlight_SourceCompletionEndsCanceled()
        {
            var source = new GatedInitialIngress();
            var sink = new SimpleEgress();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = false });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("r6-initial-race-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            try
            {
                await stream.StartAsync().WaitAsync(Timeout);
                await source.InitialEntered.Task.WaitAsync(Timeout);

                // Same call sequence as the original test: Complete(), then read source.Completion.
                source.Complete();
                var completion = source.Completion;
                source.ReleaseInitial.TrySetResult();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => completion.WaitAsync(Timeout));
                Assert.True(completion.IsCanceled, $"Expected Canceled but got {completion.Status}.");
            }
            finally
            {
                source.ReleaseInitial.TrySetResult();
                await stream.DisposeAsync();
            }
        }
    }
}
