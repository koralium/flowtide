using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Storage.Memory;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

public class TargetCoreConcurrentDropOwnershipTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task CancellationAndFaultRacingFinalCleanupReturnEachQueuedRentOnce()
    {
        // The extra cancellation registration holds the ordinary cleanup callback back after
        // cancellation becomes visible. The active action can therefore enter final cleanup first.
        for (int iteration = 0; iteration < 5; iteration++)
        {
            using var cts = new CancellationTokenSource();
            using var cancelGate = new ManualResetEventSlim();
            using var finalDropGate = new ManualResetEventSlim();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cancelEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var finalDropEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var faultStarting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var queued = Enumerable.Range(0, 100_000).Select(_ => new Payload()).ToArray();
            int dropStarted = 0;
            var actor = new DropAwareActionBlock<int>(
                async _ => { entered.TrySetResult(); await release.Task; },
                new ExecutionDataflowBlockOptions { CancellationToken = cts.Token },
                index =>
                {
                    if (Interlocked.CompareExchange(ref dropStarted, 1, 0) == 0)
                    {
                        finalDropEntered.TrySetResult();
                        finalDropGate.Wait();
                    }
                    queued[index].Return();
                });
            using var lateRegistration = cts.Token.Register(() =>
            {
                cancelEntered.TrySetResult();
                cancelGate.Wait();
            });
            Assert.True(actor.Post(-1));
            await entered.Task.WaitAsync(Timeout);
            for (int i = 0; i < queued.Length; i++)
            {
                queued[i].Rent(1);
                Assert.True(actor.Post(i));
            }
            var cancelling = Task.Factory.StartNew(() => cts.Cancel(), CancellationToken.None,
                TaskCreationOptions.LongRunning, TaskScheduler.Default);
            Task faulting = Task.CompletedTask;
            try
            {
                await cancelEntered.Task.WaitAsync(Timeout);
                release.TrySetResult();
                await finalDropEntered.Task.WaitAsync(Timeout);
                faulting = Task.Factory.StartNew(() =>
                {
                    faultStarting.TrySetResult();
                    actor.Fault(new InvalidOperationException("fault during terminal cleanup"));
                }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
                await faultStarting.Task.WaitAsync(Timeout);
                finalDropGate.Set();
            }
            finally
            {
                release.TrySetResult();
                finalDropGate.Set();
                cancelGate.Set();
                await Task.WhenAll(cancelling, faulting).WaitAsync(Timeout);
                await actor.Completion.ContinueWith(_ => { }).WaitAsync(Timeout);
            }
            int duplicateReturns = queued.Count(payload => payload.Returns > 1);
            int missingReturns = queued.Count(payload => payload.Returns == 0);
            Assert.True(queued.All(payload => payload.Outstanding == 0 && payload.Returns == 1),
                $"Terminal drops must return once: duplicates={duplicateReturns}, missing={missingReturns}.");
        }
    }

    private sealed class Payload : IRentable
    {
        public int Outstanding;
        public int Returns;
        public void Rent(int count) => Interlocked.Add(ref Outstanding, count);
        public void Return()
        {
            Interlocked.Decrement(ref Outstanding);
            Interlocked.Increment(ref Returns);
        }
    }
}
