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
using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Engine.Distributed;
using FlowtideDotNet.Core.Operators.Exchange;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Channels;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Exchange;

public class SubstreamReadCoveredCheckpointTests
{
    [Theory]
    [InlineData(0L, 0L)]
    [InlineData(0L, 5L)]
    [InlineData(3L, 4L)]
    public async Task SubstreamReadSeedsNextBarrierVersionFromNewTime(long restoreTime, long newTime)
    {
        var hub = new LocalSubstreamCommunicationHub();
        var point = new SubstreamCommunicationPoint(NullLogger.Instance, "a", "b", hub.CreateFactory("a").GetCommunicationHandler("b", "a"));
        _ = new SubstreamCommunicationPoint(NullLogger.Instance, "b", "a", hub.CreateFactory("b").GetCommunicationHandler("a", "b"));
        var reader = new SubstreamReadOperator(point, new SubstreamExchangeReferenceRelation { SubStreamName = "b", ExchangeTargetId = 1 }, new DataflowBlockOptions());
        using var meter = new Meter("test");
        var streamMemory = new StreamMemoryManager("a");
        using var stateManager = new StateManagerSync<object>(new StateManagerOptions(), NullLoggerFactory.Instance, meter, "a", streamMemory);
        await stateManager.InitializeAsync();
        var stateClient = stateManager.GetOrCreateClient("reader");
        var metrics = new StreamMetrics("a");
        var handler = new VertexHandler(
            "a",
            "reader",
            (_, _) => { },
            (_, _, _) => Task.CompletedTask,
            metrics.GetOrCreateVertexMeter("reader", () => "reader"),
            stateClient,
            NullLoggerFactory.Instance,
            new OperatorMemoryManager("a", "reader", meter, streamMemory),
            (_, _) => Task.CompletedTask);
        reader.CreateBlock();
        await reader.Initialize("reader", restoreTime, newTime, handler, null);
        try
        {
            var nextVersion = (long)typeof(SubstreamReadOperator)
                .GetField("_nextBarrierVersion", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(reader)!;
            Assert.Equal(newTime, nextVersion);
        }
        finally
        {
            reader.Complete();
            await reader.DisposeAsync();
        }
    }

    [Fact]
    public async Task SubstreamReadPreAndPostBarrierWatermarksRequestCoveringAndNextVersions()
    {
        var hub = new LocalSubstreamCommunicationHub();
        var point = new SubstreamCommunicationPoint(NullLogger.Instance, "a", "b", hub.CreateFactory("a").GetCommunicationHandler("b", "a"));
        _ = new SubstreamCommunicationPoint(NullLogger.Instance, "b", "a", hub.CreateFactory("b").GetCommunicationHandler("a", "b"));
        var reader = new SubstreamReadOperator(point, new SubstreamExchangeReferenceRelation { SubStreamName = "b", ExchangeTargetId = 1 }, new DataflowBlockOptions());
        var scheduled = new ConcurrentQueue<(TimeSpan Delay, long? Version)>();
        var preBarrierScheduled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var postBarrierScheduled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var forwardedBarrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var meter = new Meter("test");
        var streamMemory = new StreamMemoryManager("a");
        using var stateManager = new StateManagerSync<object>(new StateManagerOptions(), NullLoggerFactory.Instance, meter, "a", streamMemory);
        await stateManager.InitializeAsync();
        var stateClient = stateManager.GetOrCreateClient("reader");
        var metrics = new StreamMetrics("a");
        var handler = new VertexHandler(
            "a",
            "reader",
            (delay, version) =>
            {
                scheduled.Enqueue((delay, version));
                if (version == 3L) preBarrierScheduled.TrySetResult();
                if (version == 4L) postBarrierScheduled.TrySetResult();
            },
            (_, _, _) => Task.CompletedTask,
            metrics.GetOrCreateVertexMeter("reader", () => "reader"),
            stateClient,
            NullLoggerFactory.Instance,
            new OperatorMemoryManager("a", "reader", meter, streamMemory),
            (_, _) => Task.CompletedTask);
        var downstream = new ActionBlock<IStreamEvent>(ev =>
        {
            if (ev is ICheckpointEvent cp && cp.CheckpointVersion == 3L)
            {
                forwardedBarrier.TrySetResult();
            }
        });
        reader.LinkTo(downstream, new DataflowLinkOptions { PropagateCompletion = true });
        reader.CreateBlock();
        reader.Link();
        ((IStreamIngressVertex)reader).SetDependenciesDoneFunction(_ => { });
        await reader.Initialize("reader", restoreTime: 2, newTime: 3, handler, null);
        var channel = (Channel<IStreamEvent>)typeof(SubstreamReadOperator)
            .GetField("_channel", BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(reader)!;
        try
        {
            // Deliver local checkpoint version 3 (starts FetchData and stores _currentCheckpoint).
            reader.DoLockingEvent(new Checkpoint(2, 3, 3));

            // Init watermarks, then a pre-barrier watermark -> must request version 3 (covered by running cycle 3).
            await channel.Writer.WriteAsync(new InitWatermarksEvent(new HashSet<string> { "src" }));
            await channel.Writer.WriteAsync(new Watermark("src", LongWatermarkValue.Create(10)));
            await preBarrierScheduled.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Pair peer barrier 3 with local checkpoint 3 -> advances _nextBarrierVersion to 4.
            await channel.Writer.WriteAsync(new Checkpoint(2, 3, 3));
            await forwardedBarrier.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Post-barrier watermark while cycle 3 could still be committing -> must request version 4.
            await channel.Writer.WriteAsync(new Watermark("src", LongWatermarkValue.Create(20)));
            await postBarrierScheduled.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var calls = scheduled.ToArray();
            Assert.Equal(2, calls.Length);
            Assert.Equal(3L, calls[0].Version);
            Assert.Equal(4L, calls[1].Version);
        }
        finally
        {
            channel.Writer.TryComplete();
            reader.Complete();
            await reader.DisposeAsync();
        }
    }

    [Fact]
    public async Task SubstreamReadPeerBarrierWithoutLocalCheckpointRequestsNextBarrierVersion()
    {
        var hub = new LocalSubstreamCommunicationHub();
        var point = new SubstreamCommunicationPoint(NullLogger.Instance, "a", "b", hub.CreateFactory("a").GetCommunicationHandler("b", "a"));
        _ = new SubstreamCommunicationPoint(NullLogger.Instance, "b", "a", hub.CreateFactory("b").GetCommunicationHandler("a", "b"));
        var reader = new SubstreamReadOperator(point, new SubstreamExchangeReferenceRelation { SubStreamName = "b", ExchangeTargetId = 1 }, new DataflowBlockOptions());
        var scheduled = new ConcurrentQueue<(TimeSpan Delay, long? Version)>();
        var barrierScheduled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var meter = new Meter("test");
        var streamMemory = new StreamMemoryManager("a");
        using var stateManager = new StateManagerSync<object>(new StateManagerOptions(), NullLoggerFactory.Instance, meter, "a", streamMemory);
        await stateManager.InitializeAsync();
        var stateClient = stateManager.GetOrCreateClient("reader");
        var metrics = new StreamMetrics("a");
        var handler = new VertexHandler(
            "a",
            "reader",
            (delay, version) =>
            {
                scheduled.Enqueue((delay, version));
                barrierScheduled.TrySetResult();
            },
            (_, _, _) => Task.CompletedTask,
            metrics.GetOrCreateVertexMeter("reader", () => "reader"),
            stateClient,
            NullLoggerFactory.Instance,
            new OperatorMemoryManager("a", "reader", meter, streamMemory),
            (_, _) => Task.CompletedTask);
        var downstream = new ActionBlock<IStreamEvent>(_ => { });
        reader.LinkTo(downstream, new DataflowLinkOptions { PropagateCompletion = true });
        reader.CreateBlock();
        reader.Link();
        ((IStreamIngressVertex)reader).SetDependenciesDoneFunction(_ => { });
        await reader.Initialize("reader", restoreTime: 2, newTime: 3, handler, null);
        var channel = (Channel<IStreamEvent>)typeof(SubstreamReadOperator)
            .GetField("_channel", BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(reader)!;
        try
        {
            // Start FetchData without delivering a local Checkpoint yet.
            reader.DoLockingEvent(new InitWatermarksEvent(new HashSet<string> { "src" }));
            await channel.Writer.WriteAsync(new InitWatermarksEvent(new HashSet<string> { "src" }));

            // Peer barrier with drifted version 2 arrives before local checkpoint while _nextBarrierVersion == 3 ->
            // reader must request version 3 (_nextBarrierVersion), not checkpointEvent.CheckpointVersion (2).
            await channel.Writer.WriteAsync(new Checkpoint(1, 2, 2));
            await barrierScheduled.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var calls = scheduled.ToArray();
            Assert.Single(calls);
            Assert.Equal(3L, calls[0].Version);
        }
        finally
        {
            channel.Writer.TryComplete();
            reader.Complete();
            await reader.DisposeAsync();
        }
    }
}
