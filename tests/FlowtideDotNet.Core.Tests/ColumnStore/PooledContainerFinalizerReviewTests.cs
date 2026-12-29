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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;
using System.Buffers;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    [CollectionDefinition(nameof(FinalizerGateCollection), DisableParallelization = true)]
    public sealed class FinalizerGateCollection
    {
    }

    // Blocks the finalizer thread, so nothing else may run alongside
    [Collection(nameof(FinalizerGateCollection))]
    public class PooledContainerFinalizerReviewTests
    {
        private sealed class TrackingAllocator : IMemoryAllocator
        {
            private long _outstandingBytes;

            public bool SupportsSlab => true;
            public long OutstandingBytes => Interlocked.Read(ref _outstandingBytes);

            public IMemoryOwner<byte> Allocate(int size, int alignment) => GlobalMemoryManager.Instance.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => GlobalMemoryManager.Instance.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => Interlocked.Add(ref _outstandingBytes, size);
            public void RegisterFreeToMetrics(int size) => Interlocked.Add(ref _outstandingBytes, -size);
        }

        private sealed class FinalizerGate
        {
            private readonly ManualResetEventSlim _entered;
            private readonly ManualResetEventSlim _release;

            public FinalizerGate(ManualResetEventSlim entered, ManualResetEventSlim release)
            {
                _entered = entered;
                _release = release;
            }

            ~FinalizerGate()
            {
                _entered.Set();
                _release.Wait(TimeSpan.FromSeconds(30));
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void ArmGate(ManualResetEventSlim entered, ManualResetEventSlim release)
        {
            _ = new FinalizerGate(entered, release);
        }

        // Leases a container and drops it, the way a page that was never disposed is dropped
        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference LeaseAndDrop(ColumnStoreSerializer serializer)
        {
            var container = serializer.CreateEmpty();
            for (int i = 0; i < 16; i++)
            {
                container.Data.Columns[0].Add(new Int64Value(i));
            }
            return new WeakReference(container, trackResurrection: true);
        }

        [Fact]
        public void ContainerDisposedWhileItsFinalizerIsPending_SurvivesReuse()
        {
            var tracker = new TrackingAllocator();
            var serializer = new ColumnStoreSerializer(1, tracker);
            var entered = new ManualResetEventSlim();
            var release = new ManualResetEventSlim();
            ColumnKeyStorageContainer reused;

            ArmGate(entered, release);
            try
            {
                GC.Collect();
                Assert.True(entered.Wait(TimeSpan.FromSeconds(30)), "The finalizer thread never reached the gate");

                var weak = LeaseAndDrop(serializer);
                GC.Collect();

                // The container now waits in the finalization queue, as it does when its page is dropped
                var pending = Assert.IsType<ColumnKeyStorageContainer>(weak.Target);
                var pendingCol0 = pending.Data.Columns[0];

                // ~BaseNode disposes its keys from the finalizer thread before the keys' own finalizer runs
                pending.Dispose();
                Assert.Null(pending.Data.Columns[0]);

                reused = serializer.CreateEmpty();
                Assert.NotSame(pending, reused);
                Assert.NotSame(pending.Data, reused.Data);
                Assert.Same(pendingCol0, reused.Data.Columns[0]);
                for (int i = 0; i < 100; i++)
                {
                    reused.Data.Columns[0].Add(new Int64Value(i));
                }
            }
            finally
            {
                release.Set();
            }
            GC.WaitForPendingFinalizers();

            // The stale finalizer entry must not free a container that is leased again
            Assert.Equal(100, reused.Data.Columns[0].Count);
            Assert.True(tracker.OutstandingBytes > 0);

            reused.Dispose();
            Assert.Equal(0L, tracker.OutstandingBytes);
        }
    }
}
