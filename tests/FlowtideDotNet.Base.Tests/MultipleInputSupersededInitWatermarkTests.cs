using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Metrics.Internal;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

public class MultipleInputSupersededInitWatermarkTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    private sealed class Handler : IVertexHandler
    {
        public string OperatorId => "op";
        public string StreamName => "stream";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("target-round5"), new TagList(), () => "test");
        public IStateManagerClient StateClient => null!;
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception = null, long? restoreVersion = null) => Task.CompletedTask;
    }

    private sealed class Vertex : MultipleInputVertex<string>
    {
        public Vertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 8, MaxDegreeOfParallelism = 1 }) { }
        public override string DisplayName => "target-round5";
        public override Task OnCheckpoint() => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => EmptyAsyncEnumerable<string>.Instance;
    }

    private sealed class RoundVertex : MultipleInputRoundVertex<string>
    {
        public RoundVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 8, MaxDegreeOfParallelism = 1 }) { }
        public override string DisplayName => "target-round5-round";
        public override Task OnCheckpoint() => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => EmptyAsyncEnumerable<string>.Instance;
    }

    private sealed class GatedNames : IReadOnlySet<string>, IDisposable
    {
        private readonly HashSet<string> _names = new() { "old" };
        private readonly ManualResetEventSlim _release = new();
        private int _entered;
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int Count => _names.Count;
        public bool Contains(string item) => _names.Contains(item);
        public bool IsProperSubsetOf(IEnumerable<string> other) => _names.IsProperSubsetOf(other);
        public bool IsProperSupersetOf(IEnumerable<string> other) => _names.IsProperSupersetOf(other);
        public bool IsSubsetOf(IEnumerable<string> other) => _names.IsSubsetOf(other);
        public bool IsSupersetOf(IEnumerable<string> other) => _names.IsSupersetOf(other);
        public bool Overlaps(IEnumerable<string> other) => _names.Overlaps(other);
        public bool SetEquals(IEnumerable<string> other) => _names.SetEquals(other);
        public IEnumerator<string> GetEnumerator()
        {
            if (Interlocked.Exchange(ref _entered, 1) == 0)
            {
                Entered.TrySetResult();
                _release.Wait();
            }
            return _names.GetEnumerator();
        }
        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
        public void Release() => _release.Set();
        public void Dispose() => _release.Dispose();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SupersededInitWatermarksMustNotOverwriteSuccessorWatermarkState(bool useRound)
    {
        IStreamVertex vertex = useRound ? new RoundVertex() : new Vertex();
        var source = (ISourceBlock<IStreamEvent>)vertex;
        var type = useRound ? typeof(MultipleInputRoundVertex<string>) : typeof(MultipleInputVertex<string>);
        MultipleInputTargetHolder[] GetTargets() => useRound ? ((RoundVertex)vertex).Targets : ((Vertex)vertex).Targets;
        var collector = new BufferBlock<IStreamEvent>();
        using var oldNames = new GatedNames();
        vertex.Setup("stream", "op");
        source.LinkTo(collector, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
        var oldActor = useRound
            ? ((RoundVertex)vertex).CurrentForegroundLifetime.ActorCompletion
            : ((Vertex)vertex).CurrentForegroundLifetime.ActorCompletion;
        try
        {
            foreach (var target in GetTargets())
            {
                Assert.True(await target.SendAsync(new InitWatermarksEvent(oldNames)));
            }
            // The real old actor has aligned both init events and entered HandleCheckpoint.
            // Its name enumeration is paused immediately before writing watermark state.
            await oldNames.Entered.Task.WaitAsync(Timeout);
            vertex.CreateBlock();
            vertex.Link();
            foreach (var target in GetTargets())
            {
                Assert.True(await target.SendAsync(new InitWatermarksEvent(new HashSet<string> { "new" })));
            }
            var init = Assert.IsType<InitWatermarksEvent>(await collector.ReceiveAsync(Timeout));
            Assert.True(init.WatermarkNames.SetEquals(new[] { "new" }));

            oldNames.Release();
            try { await oldActor.WaitAsync(Timeout); } catch (OperationCanceledException) { }

            var current = (Watermark)type.GetField("_currentWatermark", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
            Assert.True(current.Watermarks.Keys.ToHashSet().SetEquals(new[] { "new" }),
                $"Superseded init changed successor watermark names to: {string.Join(", ", current.Watermarks.Keys)}");
            var targetNames = (IReadOnlySet<string>[])type.GetField("_targetWatermarkNames", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
            Assert.All(targetNames, names => Assert.True(names.SetEquals(new[] { "new" })));
        }
        finally
        {
            oldNames.Release();
            vertex.Fault(new InvalidOperationException("cleanup"));
            try { await vertex.Completion.WaitAsync(Timeout); } catch { }
            try { await oldActor.WaitAsync(Timeout); } catch { }
            await vertex.DisposeAsync();
        }
    }
}
