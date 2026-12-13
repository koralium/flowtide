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
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;
using System.Buffers;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ReviewerCPoolOwnershipTests
    {
        private sealed class CountingAllocator : IMemoryAllocator
        {
            public long OutstandingBytes;

            public IMemoryOwner<byte> Allocate(int size, int alignment) =>
                GlobalMemoryManager.Instance.Allocate(size, alignment);

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) =>
                GlobalMemoryManager.Instance.Realloc(memory, size, alignment);

            public void RegisterAllocationToMetrics(int size) => Interlocked.Add(ref OutstandingBytes, size);

            public void RegisterFreeToMetrics(int size) => Interlocked.Add(ref OutstandingBytes, -size);
        }

        [Fact]
        public void ContainerDisposePreservesOneExternalColumnRent()
        {
            var allocator = new CountingAllocator();
            var serializer = new ColumnStoreSerializer(1, allocator);
            var container = serializer.CreateEmpty();
            var held = container.Data.Columns[0];
            held.Add(new Int64Value(42));
            held.Rent(1);
            long rentedBytes = allocator.OutstandingBytes;
            Assert.True(rentedBytes > 0);

            try
            {
                container.Dispose();
                Assert.Equal(rentedBytes, allocator.OutstandingBytes);
                Assert.Equal(42, held.GetValueAt(0, default).AsLong);
            }
            finally
            {
                held.Return();
                container.Dispose();
            }

            Assert.Equal(0, allocator.OutstandingBytes);
        }

        [Fact]
        public void ContainerDisposePreservesTwoExternalColumnRents()
        {
            var allocator = new CountingAllocator();
            var serializer = new ColumnStoreSerializer(1, allocator);
            var container = serializer.CreateEmpty();
            var held = container.Data.Columns[0];
            held.Add(new Int64Value(99));
            held.Rent(2);
            long rentedBytes = allocator.OutstandingBytes;
            Assert.True(rentedBytes > 0);

            container.Dispose();
            Assert.Equal(rentedBytes, allocator.OutstandingBytes);
            Assert.Equal(99, held.GetValueAt(0, default).AsLong);

            held.Return();
            Assert.Equal(rentedBytes, allocator.OutstandingBytes);
            Assert.Equal(99, held.GetValueAt(0, default).AsLong);

            held.Return();
            Assert.Equal(0, allocator.OutstandingBytes);
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
        private static IColumn CreateDropContainerAndReturnRentedColumn(ColumnStoreSerializer serializer)
        {
            var container = serializer.CreateEmpty();
            var held = container.Data.Columns[0];
            held.Add(new Int64Value(777));
            held.Rent(1);
            return held;
        }

        [Fact]
        public void ContainerFinalizerPreservesExternalColumnRent()
        {
            var allocator = new CountingAllocator();
            var serializer = new ColumnStoreSerializer(1, allocator);
            var held = CreateDropContainerAndReturnRentedColumn(serializer);
            long rentedBytes = allocator.OutstandingBytes;
            Assert.True(rentedBytes > 0);

            for (int i = 0; i < 3; i++)
            {
                GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
                GC.WaitForPendingFinalizers();
            }

            Assert.Equal(rentedBytes, allocator.OutstandingBytes);
            Assert.Equal(777, held.GetValueAt(0, default).AsLong);

            held.Return();
            Assert.Equal(0, allocator.OutstandingBytes);
        }
    }
}
