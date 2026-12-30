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

using FlowtideDotNet.AcceptanceTests.Entities;
using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Operators.Read;
using FlowtideDotNet.Core.Sources.Generic;
using FlowtideDotNet.Core.Sources.Generic.Internal;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators.Read
{
    public class DeltaLoadWatermarkTests : OperatorTestBase
    {
        private sealed class Source : ColumnBatchReadBaseOperator
        {
            private readonly DeltaReadEvent[] _events;

            public Source(params DeltaReadEvent[] events) : base(new ReadRelation
            {
                NamedTable = new NamedTable { Names = ["t"] },
                BaseSchema = new NamedStruct
                {
                    Names = ["key"],
                    Struct = new Struct { Types = [new AnyType()] }
                }
            }, new FunctionsRegister(), new DataflowBlockOptions())
            {
                _events = events;
            }

            public override string DisplayName => "delta watermark test";

            public override Task Compact() => Task.CompletedTask;

            protected override Task Checkpoint(long checkpointTime) => Task.CompletedTask;

            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string> { "t" });

            protected override ValueTask<List<int>> GetPrimaryKeyColumns() => ValueTask.FromResult(new List<int> { 0 });

            public Task RunDelta(IngressOutput<StreamEventBatch> output) => DoDeltaLoad(output);

            protected override async IAsyncEnumerable<ColumnReadEvent> FullLoad(CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
            {
                await Task.CompletedTask;
                yield break;
            }

            protected override async IAsyncEnumerable<DeltaReadEvent> DeltaLoad(Func<Task> EnterCheckpointLock, Action ExitCheckpointLock, CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
            {
                await EnterCheckpointLock();
                foreach (var e in _events)
                {
                    yield return e;
                }
                ExitCheckpointLock();
            }
        }

        private sealed class FullBatchesSource : GenericDataSource<User>
        {
            private readonly SemaphoreSlim _checkpointLock;

            public Task? Checkpointing { get; private set; }

            public FullBatchesSource(SemaphoreSlim checkpointLock)
            {
                _checkpointLock = checkpointLock;
            }

            public override TimeSpan? DeltaLoadInterval => default;

            protected override IEnumerable<FlowtideGenericObject<User>> FullLoad() => [];

            protected override IEnumerable<FlowtideGenericObject<User>> DeltaLoad(long lastWatermark)
            {
                // The load holds the lock here, so this gets it as soon as the load releases it
                Checkpointing = _checkpointLock.WaitAsync();
                return Enumerable.Range(1, 200).Select(i => new FlowtideGenericObject<User>(i.ToString(), new User { UserKey = i }, 1, false));
            }
        }

        private sealed class FailingTransactionSource : GenericDataSourceAsync<User>
        {
            public override bool IsPushBased => true;

            public override TimeSpan? DeltaLoadInterval => default;

            public override IAsyncEnumerable<FlowtideGenericObject<User>> FullLoadAsync() => Array.Empty<FlowtideGenericObject<User>>().ToAsyncEnumerable();

            public override async Task RunDeltaLoad(IDeltaLoadContext<User> context, CancellationToken cancellationToken)
            {
                var transaction = await context.BeginTransactionAsync(cancellationToken);
                // Without a token, only the reader can end the wait for a row
                for (int i = 1; i <= 100; i++)
                {
                    await transaction.SubmitAsync(new FlowtideGenericObject<User>(i.ToString(), new User { UserKey = i }, 1, false));
                }
                // Its value is missing, so the reader fails with the first batch already sent
                await transaction.SubmitAsync(new FlowtideGenericObject<User>("101", null, 1, false));
            }
        }

        private sealed class TransactionBegunAtTheEndSource : GenericDataSourceAsync<User>
        {
            public TaskCompletionSource<IDeltaLoadContext<User>> Returned { get; } = new TaskCompletionSource<IDeltaLoadContext<User>>(TaskCreationOptions.RunContinuationsAsynchronously);

            public override bool IsPushBased => true;

            public override TimeSpan? DeltaLoadInterval => default;

            public override IAsyncEnumerable<FlowtideGenericObject<User>> FullLoadAsync() => Array.Empty<FlowtideGenericObject<User>>().ToAsyncEnumerable();

            public override Task RunDeltaLoad(IDeltaLoadContext<User> context, CancellationToken cancellationToken)
            {
                // Begun but not awaited, so the load ends before the reader has the lock for it
                _ = context.BeginTransactionAsync(CancellationToken.None).AsTask();
                Returned.SetResult(context);
                return Task.CompletedTask;
            }
        }

        // Completes once the load has ended and the reader has taken its last command
        private static Task ReaderCompletion(IDeltaLoadContext<User> context)
        {
            var channel = context.GetType().GetField("_channel", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(context)!;
            var reader = channel.GetType().GetProperty("Reader")!.GetValue(channel)!;
            return (Task)reader.GetType().GetProperty("Completion")!.GetValue(reader)!;
        }

        private sealed class GenericOperator : GenericReadOperator<User>
        {
            public GenericOperator(GenericDataSourceAsync<User> source) : base(source, new ReadRelation
            {
                NamedTable = new NamedTable { Names = ["users"] },
                BaseSchema = new NamedStruct
                {
                    Names = ["UserKey", "__key"],
                    Struct = new Struct { Types = [new AnyType(), new AnyType()] }
                }
            }, new FunctionsRegister(), new ExecutionDataflowBlockOptions())
            {
            }

            public Task RunDelta(IngressOutput<StreamEventBatch> output) => DoDeltaLoad(output);
        }

        private static IngressOutput<StreamEventBatch> CreateOutput(ColumnBatchReadBaseOperator source, SemaphoreSlim checkpointLock, BufferBlock<IStreamEvent> received)
        {
            var initialized = (IngressState<StreamEventBatch>)typeof(IngressVertex<StreamEventBatch>).GetField("_ingressState", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(source)!;
            return new IngressOutput<StreamEventBatch>(new IngressState<StreamEventBatch>
            {
                _linkCount = 1,
                _tokenSource = new CancellationTokenSource(),
                _checkpointLock = checkpointLock,
                _vertexHandler = initialized._vertexHandler
            }, received);
        }

        private static DeltaReadEvent Event(long value, bool hasMore)
        {
            return new DeltaReadEvent(null, new Watermark("t", LongWatermarkValue.Create(value))) { HasMore = hasMore };
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task LastWatermarkIsSentAlsoWhenTheSourceSaysThereIsMore(bool lastHasMore)
        {
            await using var source = new Source(Event(1, true), Event(2, lastHasMore));
            await InitializeOperator(source);
            var received = new BufferBlock<IStreamEvent>();
            using var checkpointLock = new SemaphoreSlim(1, 1);
            using var output = CreateOutput(source, checkpointLock, received);

            await source.RunDelta(output);

            Assert.True(received.TryReceiveAll(out var events));
            var watermark = Assert.IsType<Watermark>(Assert.Single(events));
            Assert.Equal(2, ((LongWatermarkValue)watermark.Watermarks["t"]).Value);
            Assert.Equal(1, checkpointLock.CurrentCount);
        }

        [Fact]
        public async Task WatermarkOfFullBatchesIsSentBeforeTheLockIsReleased()
        {
            using var checkpointLock = new SemaphoreSlim(1, 1);
            var data = new FullBatchesSource(checkpointLock);
            await using var source = new GenericOperator(data);
            await InitializeOperator(source);
            var received = new BufferBlock<IStreamEvent>();
            using var output = CreateOutput(source, checkpointLock, received);

            var load = source.RunDelta(output);
            await data.Checkpointing!.WaitAsync(TimeSpan.FromSeconds(30));
            received.TryReceiveAll(out var events);
            checkpointLock.Release();
            await load;

            Assert.Single(events!.OfType<Watermark>());
            Assert.IsType<Watermark>(events!.Last());
        }

        [Fact]
        public async Task FailedTransactionKeepsTheLockForTheRollback()
        {
            using var checkpointLock = new SemaphoreSlim(1, 1);
            await using var source = new GenericOperator(new FailingTransactionSource());
            await InitializeOperator(source);
            var received = new BufferBlock<IStreamEvent>();
            using var output = CreateOutput(source, checkpointLock, received);

            await Assert.ThrowsAsync<InvalidOperationException>(() => source.RunDelta(output).WaitAsync(TimeSpan.FromSeconds(30)));

            // A checkpoint that got the lock now would save the first batch of the failed transaction
            Assert.Equal(0, checkpointLock.CurrentCount);
        }

        [Fact]
        public async Task TransactionBegunAsTheLoadEndsLeavesTheLockFree()
        {
            using var checkpointLock = new SemaphoreSlim(1, 1);
            var data = new TransactionBegunAtTheEndSource();
            await using var source = new GenericOperator(data);
            await InitializeOperator(source);
            var received = new BufferBlock<IStreamEvent>();
            using var output = CreateOutput(source, checkpointLock, received);

            // A checkpoint has the lock, so the reader waits for it with the begin in hand
            await checkpointLock.WaitAsync();
            var load = source.RunDelta(output);
            var context = await data.Returned.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await ReaderCompletion(context).WaitAsync(TimeSpan.FromSeconds(30));
            checkpointLock.Release();
            await load.WaitAsync(TimeSpan.FromSeconds(30));

            // The load ended without a failure, so nothing rolls back and frees the lock
            Assert.Equal(1, checkpointLock.CurrentCount);
        }
    }
}
