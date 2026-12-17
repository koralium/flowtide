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

using FlowtideDotNet.Base.Vertices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class CheckpointTargetPostponementTests
    {
        private sealed class CountingTaskScheduler : TaskScheduler
        {
            private int _consumeTaskCount;

            public int ConsumeTaskCount => Volatile.Read(ref _consumeTaskCount);

            protected override IEnumerable<Task>? GetScheduledTasks() => null;

            protected override void QueueTask(Task task)
            {
                if (task.AsyncState is MultipleInputTarget<IStreamEvent> or ParallelUnaryTarget<IStreamEvent>)
                {
                    Interlocked.Increment(ref _consumeTaskCount);
                }
                ThreadPool.UnsafeQueueUserWorkItem(static state =>
                {
                    var (scheduler, t) = ((CountingTaskScheduler, Task))state!;
                    scheduler.TryExecuteTask(t);
                }, (this, task));
            }

            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        [Fact]
        public async Task MultipleInputTarget_BoundedCheckpointWithPostponedMessage_DoesNotSpinConsumeTasks()
        {
            var scheduler = new CountingTaskScheduler();
            var target = new MultipleInputTarget<IStreamEvent>(0, new DataflowBlockOptions
            {
                BoundedCapacity = 2,
                TaskScheduler = scheduler
            });

            var preMsg = new StreamMessage<int>(1, 0);
            var cp = new Checkpoint(0, 1, 1);
            var postMsg = new StreamMessage<int>(2, 1);

            Assert.True(await target.SendAsync(preMsg));
            Assert.True(await target.SendAsync(cp));

            // Bound is full and target is checkpoint-aligned, so postMsg must postpone.
            var postSend = target.SendAsync(postMsg);
            Assert.False(postSend.IsCompleted);

            // Draining queued items synchronously drops CurrentCount below bound while _inCheckpoint remains true without scheduling SourceCore delivery tasks.
            Assert.True(target.TryReceive(out var first));
            Assert.Equal(0, first.Key);
            Assert.Same(preMsg, first.Value);

            Assert.True(target.TryReceive(out var second));
            Assert.Equal(0, second.Key);
            Assert.Same(cp, second.Value);

            await Task.Delay(50);
            Assert.Equal(0, scheduler.ConsumeTaskCount);
            Assert.False(postSend.IsCompleted);

            target.ReleaseCheckpoint();
            Assert.True(await postSend.WaitAsync(TimeSpan.FromSeconds(5)));

            var third = await target.ReceiveAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, third.Key);
            Assert.Same(postMsg, third.Value);
            Assert.Equal(1, scheduler.ConsumeTaskCount);

            target.Complete();
            await target.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        }

        [Fact]
        public async Task MultipleInputTarget_PostponedCheckpointConsumedByLoop_DoesNotSpinForFollowingPostponedMessage()
        {
            var scheduler = new CountingTaskScheduler();
            var target = new MultipleInputTarget<IStreamEvent>(0, new DataflowBlockOptions
            {
                BoundedCapacity = 1,
                TaskScheduler = scheduler
            });

            var preMsg = new StreamMessage<int>(1, 0);
            var cp = new Checkpoint(0, 1, 1);
            var postMsg = new StreamMessage<int>(2, 1);

            Assert.True(await target.SendAsync(preMsg));
            var cpSend = target.SendAsync(cp);
            var postSend = target.SendAsync(postMsg);
            Assert.False(cpSend.IsCompleted);
            Assert.False(postSend.IsCompleted);

            Assert.True(target.TryReceive(out var first));
            Assert.Same(preMsg, first.Value);
            Assert.True(await cpSend.WaitAsync(TimeSpan.FromSeconds(5)));

            KeyValuePair<int, IStreamEvent> second;
            while (!target.TryReceive(out second))
            {
                await Task.Yield();
            }
            Assert.Same(cp, second.Value);

            // Wait briefly for the single consume task that accepted cp to exit, then verify no spin tasks are scheduled while checkpoint-aligned.
            await Task.Delay(50);
            Assert.Equal(1, scheduler.ConsumeTaskCount);
            Assert.False(postSend.IsCompleted);

            target.ReleaseCheckpoint();
            Assert.True(await postSend.WaitAsync(TimeSpan.FromSeconds(5)));

            KeyValuePair<int, IStreamEvent> third;
            while (!target.TryReceive(out third))
            {
                await Task.Yield();
            }
            Assert.Same(postMsg, third.Value);
            Assert.Equal(2, scheduler.ConsumeTaskCount);

            target.Complete();
            await target.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        }

        [Fact]
        public async Task ParallelUnaryTarget_BoundedCheckpointWithPostponedMessage_DoesNotSpinConsumeTasks()
        {
            var scheduler = new CountingTaskScheduler();
            var target = new ParallelUnaryTarget<IStreamEvent>(new DataflowBlockOptions
            {
                BoundedCapacity = 2,
                TaskScheduler = scheduler
            });

            var preMsg = new StreamMessage<int>(1, 0);
            var cp = new Checkpoint(0, 1, 1);
            var postMsg = new StreamMessage<int>(2, 1);

            Assert.True(await target.SendAsync(preMsg));
            Assert.True(await target.SendAsync(cp));

            var postSend = target.SendAsync(postMsg);
            Assert.False(postSend.IsCompleted);

            Assert.True(target.TryReceive(out var first));
            Assert.Same(preMsg, first);
            Assert.True(target.TryReceive(out var second));
            Assert.Same(cp, second);

            await Task.Delay(50);
            Assert.Equal(0, scheduler.ConsumeTaskCount);
            Assert.False(postSend.IsCompleted);

            target.ReleaseCheckpoint();
            Assert.True(await postSend.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(postMsg, await target.ReceiveAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, scheduler.ConsumeTaskCount);

            target.Complete();
            await target.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        }

        [Fact]
        public async Task ParallelUnaryTarget_PostponedCheckpointConsumedByLoop_DoesNotSpinForFollowingPostponedMessage()
        {
            var scheduler = new CountingTaskScheduler();
            var target = new ParallelUnaryTarget<IStreamEvent>(new DataflowBlockOptions
            {
                BoundedCapacity = 1,
                TaskScheduler = scheduler
            });

            var preMsg = new StreamMessage<int>(1, 0);
            var cp = new Checkpoint(0, 1, 1);
            var postMsg = new StreamMessage<int>(2, 1);

            Assert.True(await target.SendAsync(preMsg));
            var cpSend = target.SendAsync(cp);
            var postSend = target.SendAsync(postMsg);
            Assert.False(cpSend.IsCompleted);
            Assert.False(postSend.IsCompleted);

            Assert.True(target.TryReceive(out var first));
            Assert.Same(preMsg, first);
            Assert.True(await cpSend.WaitAsync(TimeSpan.FromSeconds(5)));

            IStreamEvent? second;
            while (!target.TryReceive(out second))
            {
                await Task.Yield();
            }
            Assert.Same(cp, second);

            await Task.Delay(50);
            Assert.Equal(1, scheduler.ConsumeTaskCount);
            Assert.False(postSend.IsCompleted);

            target.ReleaseCheckpoint();
            Assert.True(await postSend.WaitAsync(TimeSpan.FromSeconds(5)));

            IStreamEvent? third;
            while (!target.TryReceive(out third))
            {
                await Task.Yield();
            }
            Assert.Same(postMsg, third);
            Assert.Equal(2, scheduler.ConsumeTaskCount);

            target.Complete();
            await target.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        }

        [Fact]
        public async Task UnboundedTargets_ReleaseCheckpoint_DoesNotThrow()
        {
            var multiTarget = new MultipleInputTarget<IStreamEvent>(0, new DataflowBlockOptions
            {
                BoundedCapacity = DataflowBlockOptions.Unbounded
            });
            var unaryTarget = new ParallelUnaryTarget<IStreamEvent>(new DataflowBlockOptions
            {
                BoundedCapacity = DataflowBlockOptions.Unbounded
            });

            var cp = new Checkpoint(0, 1, 1);
            var after = new StreamMessage<int>(42, 1);

            Assert.True(await multiTarget.SendAsync(cp));
            Assert.Same(cp, (await multiTarget.ReceiveAsync(TimeSpan.FromSeconds(5))).Value);
            multiTarget.ReleaseCheckpoint();
            Assert.True(await multiTarget.SendAsync(after));
            Assert.Same(after, (await multiTarget.ReceiveAsync(TimeSpan.FromSeconds(5))).Value);
            multiTarget.Complete();
            await multiTarget.Completion.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(await unaryTarget.SendAsync(cp));
            Assert.Same(cp, await unaryTarget.ReceiveAsync(TimeSpan.FromSeconds(5)));
            unaryTarget.ReleaseCheckpoint();
            Assert.True(await unaryTarget.SendAsync(after));
            Assert.Same(after, await unaryTarget.ReceiveAsync(TimeSpan.FromSeconds(5)));
            unaryTarget.Complete();
            await unaryTarget.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        }

        [Fact]
        public async Task BoundedTargets_CompleteWhileInCheckpointWithPostponedMessage_DeclinesPostponedAndCompletes()
        {
            var multiTarget = new MultipleInputTarget<IStreamEvent>(0, new DataflowBlockOptions { BoundedCapacity = 1 });
            var unaryTarget = new ParallelUnaryTarget<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });

            var cp = new Checkpoint(0, 1, 1);
            var post = new StreamMessage<int>(99, 1);

            Assert.True(await multiTarget.SendAsync(cp));
            var multiPostSend = multiTarget.SendAsync(post);
            Assert.Same(cp, (await multiTarget.ReceiveAsync(TimeSpan.FromSeconds(5))).Value);
            multiTarget.Complete();
            Assert.False(await multiPostSend.WaitAsync(TimeSpan.FromSeconds(5)));
            await multiTarget.Completion.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(await unaryTarget.SendAsync(cp));
            var unaryPostSend = unaryTarget.SendAsync(post);
            Assert.Same(cp, await unaryTarget.ReceiveAsync(TimeSpan.FromSeconds(5)));
            unaryTarget.Complete();
            Assert.False(await unaryPostSend.WaitAsync(TimeSpan.FromSeconds(5)));
            await unaryTarget.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        }
    }
}
