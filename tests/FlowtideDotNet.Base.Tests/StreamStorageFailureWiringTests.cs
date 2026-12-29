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
using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using System.Reflection;

namespace FlowtideDotNet.Base.Tests
{
    public class StreamStorageFailureWiringTests
    {
        private sealed class RecordingFailureListener : IFailureListener
        {
            private readonly TaskCompletionSource<Exception?> _received =
                new(TaskCreationOptions.RunContinuationsAsynchronously);
            public int Count;

            public Task<Exception?> Received => _received.Task;

            public void OnFailure(StreamFailureNotification notification)
            {
                Interlocked.Increment(ref Count);
                _received.TrySetResult(notification.Exception);
            }
        }

        [Fact]
        public async Task StreamBuildDoesNotMutateOrOverwriteUserOnStorageFailure()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });

            var userReceived = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
            int userCalls = 0;
            Func<Exception, Task> userCallback = error =>
            {
                Interlocked.Increment(ref userCalls);
                userReceived.TrySetResult(error);
                return Task.CompletedTask;
            };
            var options = new StateManagerOptions
            {
                PersistentStorage = storage,
                OnStorageFailure = userCallback
            };

            var listenerA = new RecordingFailureListener();
            var listenerB = new RecordingFailureListener();

            var streamA = new DataflowStreamBuilder("failure-wiring-a-" + Guid.NewGuid().ToString("N"))
                .WithStateOptions(options)
                .AddFailureListener(listenerA)
                .Build();
            var streamB = new DataflowStreamBuilder("failure-wiring-b-" + Guid.NewGuid().ToString("N"))
                .WithStateOptions(options)
                .AddFailureListener(listenerB)
                .Build();
            try
            {
                // StreamContext must never overwrite or replace the caller's options.OnStorageFailure reference.
                Assert.Same(userCallback, options.OnStorageFailure);

                var contextField = streamA.GetType().GetField("streamContext", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var contextA = (StreamContext)contextField.GetValue(streamA)!;
                var stateManagerField = typeof(StreamContext).GetField("_stateManager", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var stateManagerA = (StateManagerSync)stateManagerField.GetValue(contextA)!;
                var failStorage = typeof(StateManagerSync).GetMethod("FailStorage", BindingFlags.Instance | BindingFlags.NonPublic)!;

                var storageError = new SpillCapacityException("CodecPoolBytes", 1024, 512);
                failStorage.Invoke(stateManagerA, new object[] { storageError });

                var engineErrorA = await listenerA.Received.WaitAsync(TimeSpan.FromSeconds(5));
                var userError = await userReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Same(storageError, engineErrorA);
                Assert.Same(storageError, userError);
                Assert.Equal(1, Volatile.Read(ref listenerA.Count));
                Assert.Equal(1, Volatile.Read(ref userCalls));
                // Per-stream isolation: failing streamA must not route to streamB.
                Assert.Equal(0, Volatile.Read(ref listenerB.Count));
            }
            finally
            {
                await streamA.DisposeAsync();
                await streamB.DisposeAsync();
            }
        }
    }
}
