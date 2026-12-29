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
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorPageOwnershipTests
{
    [Fact]
    public void AFailedLengthsAllocationGivesBackItsMemoryAtOnce()
    {
        var sourceSerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
        var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2);
        sourceSerializer.UseSeparators(SeparatorMode.Lengths, comparer);
        using var keys = sourceSerializer.CreateEmptyInternal();
        using var rows = new EventBatchData(new IColumn[]
        {
            new Column(GlobalMemoryManager.Instance),
            new Column(GlobalMemoryManager.Instance)
        });
        for (int i = 0; i < 200; i++)
        {
            rows.Columns[0].Add(new Int64Value(i));
            rows.Columns[1].Add(new Int64Value(i));
            keys.Add(new ColumnRowReference { referenceBatch = rows, RowIndex = i });
        }

        var plainWriter = new ArrayBufferWriter<byte>();
        sourceSerializer.Serialize(plainWriter, keys);
        var counting = new TrackingAllocator();
        var plainReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(plainWriter.WrittenMemory));
        new ColumnStoreSerializer(2, counting).Deserialize(ref plainReader).Dispose();
        Assert.Equal(0, counting.ActiveBytes);

        var typeFourWriter = new ArrayBufferWriter<byte>();
        sourceSerializer.SerializeInternal(typeFourWriter, keys, sourceSerializer.InternalPageType);
        // The lengths are attached after the columns are read
        int refused = 0;
        for (int after = 1; after <= 2; after++)
        {
            var failing = new TrackingAllocator { FailAt = counting.Calls + after };
            var serializer = new ColumnSeparatorStoreSerializer(2, failing);
            serializer.UseSeparators(SeparatorMode.Lengths, comparer);
            try
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(typeFourWriter.WrittenMemory));
                serializer.DeserializeInternal(ref reader, 4).Dispose();
            }
            catch (InsufficientMemoryException error)
            {
                refused++;
                Assert.Contains(nameof(ColumnSeparatorLengths), error.StackTrace);
            }
            // Given back at once, not by a finalizer
            Assert.Equal(0, failing.ActiveBytes);
        }
        Assert.True(refused > 0);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
    }

    private sealed class TrackingAllocator : IMemoryAllocator
    {
        private long _activeBytes;
        public long ActiveBytes => Interlocked.Read(ref _activeBytes);
        public int Calls;
        public int FailAt = -1;

        private void Called()
        {
            if (++Calls == FailAt)
            {
                throw new InsufficientMemoryException("Injected.");
            }
        }

        public IMemoryOwner<byte> Allocate(int size, int alignment)
        {
            Called();
            return GlobalMemoryManager.Instance.Allocate(size, alignment);
        }

        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
        {
            Called();
            return GlobalMemoryManager.Instance.Realloc(memory, size, alignment);
        }

        public void RegisterAllocationToMetrics(int size) => Interlocked.Add(ref _activeBytes, size);
        public void RegisterFreeToMetrics(int size) => Interlocked.Add(ref _activeBytes, -size);

        public FlowtideMemory AllocateMemory(int size)
        {
            Called();
            var memory = ((IMemoryAllocator)GlobalMemoryManager.Instance).AllocateMemory(size);
            Interlocked.Add(ref _activeBytes, memory.Length);
            return memory;
        }

        public void Realloc(ref FlowtideMemory memory, int size)
        {
            Called();
            int before = memory.Length;
            ((IMemoryAllocator)GlobalMemoryManager.Instance).Realloc(ref memory, size);
            Interlocked.Add(ref _activeBytes, memory.Length - before);
        }

        public void Free(ref FlowtideMemory memory)
        {
            int before = memory.Length;
            ((IMemoryAllocator)GlobalMemoryManager.Instance).Free(ref memory);
            Interlocked.Add(ref _activeBytes, -before);
        }
    }
}
