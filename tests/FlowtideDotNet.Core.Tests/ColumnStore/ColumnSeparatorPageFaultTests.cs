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
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;
using Pages = FlowtideDotNet.Storage.Tree.Internal.BPlusTreeSerializer<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using Node = FlowtideDotNet.Storage.Tree.Internal.InternalNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // A page with lengths under failures and split input
    public class ColumnSeparatorPageFaultTests
    {
        private static ColumnSeparatorStoreSerializer Serializer(IMemoryAllocator allocator)
        {
            var serializer = new ColumnSeparatorStoreSerializer(3, allocator);
            serializer.UseSeparators(SeparatorMode.Truncated, new MergeJoinInsertComparer(new List<int> { 1 }, 3));
            return serializer;
        }

        private static ColumnSeparatorKeyContainer Keys(ColumnSeparatorStoreSerializer serializer, params int[] lengths)
        {
            var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            for (int i = 0; i < lengths.Length; i++)
            {
                var columns = new IColumn[3];
                for (int c = 0; c < 3; c++)
                {
                    columns[c] = new Column(GlobalMemoryManager.Instance);
                }
                columns[0].Add(new Int64Value(i * 10));
                columns[1].Add(new Int64Value(i));
                columns[2].Add(new StringValue($"text {i}"));
                using var row = new EventBatchData(columns);
                keys.InsertShortened(i, new ColumnRowReference() { referenceBatch = row, RowIndex = 0 }, lengths[i]);
            }
            return keys;
        }

        private static byte[] Write(ColumnSeparatorStoreSerializer serializer, params int[] lengths)
        {
            using var keys = Keys(serializer, lengths);
            var writer = new ArrayBufferWriter<byte>();
            serializer.SerializeInternal(writer, keys, serializer.InternalPageType);
            return writer.WrittenSpan.ToArray();
        }

        // Each failed allocation leaves nothing allocated
        [Theory]
        [InlineData(new int[] { 1, 2, 1, 2 })]
        [InlineData(new int[] { 1, 1, 1 })]
        [InlineData(new int[] { 3, 1, 2 })]
        public void AFailedReadOfAPageWithLengthsGivesBackWhatItTook(int[] lengths)
        {
            var bytes = Write(Serializer(GlobalMemoryManager.Instance), lengths);

            var counting = new TrackingAllocator();
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
            Serializer(counting).DeserializeInternal(ref reader, 4).Dispose();
            Assert.Equal(0, counting.ActiveBytes);
            int calls = counting.Calls;
            Assert.True(calls > 0);

            var leaks = new List<string>();
            for (int failAt = 1; failAt <= calls; failAt++)
            {
                var failing = new TrackingAllocator() { FailAt = failAt };
                var serializer = Serializer(failing);
                bool thrown = false;
                try
                {
                    var failingReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
                    serializer.DeserializeInternal(ref failingReader, 4).Dispose();
                }
                catch (InsufficientMemoryException)
                {
                    thrown = true;
                }
                Assert.True(thrown, $"call {failAt} of {calls} did not fail the read");
                if (failing.ActiveBytes != 0)
                {
                    leaks.Add($"call {failAt}: {failing.ActiveBytes} bytes");
                }
            }
            Assert.True(leaks.Count == 0, $"Left allocated after a failed read of {calls} calls: {string.Join("; ", leaks)}");
        }

        // Every stored column must hold one cell per separator
        [Fact]
        public void AStoredColumnShorterThanTheCountIsRefused()
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            // One cell where the page counts two
            columns[0].Add(NullValue.Instance);
            columns[1].Add(new Int64Value(1));
            columns[1].Add(new Int64Value(2));
            columns[2].Add(new StringValue("a"));
            columns[2].Add(new StringValue("b"));
            using var batch = new EventBatchData(columns);

            var writer = new ArrayBufferWriter<byte>();
            var head = writer.GetSpan(6);
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(head, 2);
            head[4] = 0;
            head[5] = 0;
            writer.Advance(6);
            new FlowtideDotNet.Core.ColumnStore.Serialization.EventBatchBPlusTreeSerializer().Serialize(writer, batch, 2);
            var bytes = writer.WrittenSpan.ToArray();

            var serializer = Serializer(GlobalMemoryManager.Instance);
            ColumnKeyStorageContainer? read = null;
            try
            {
                Assert.Throws<InvalidOperationException>(() =>
                {
                    var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
                    read = serializer.DeserializeInternal(ref reader, 4);
                });
            }
            finally
            {
                if (read != null)
                {
                    // Accepted: the page counts more cells than its column holds
                    var message = $"Read a page of {read.Count} separators whose first column holds {read._data.Columns[0].Count}";
                    read.Dispose();
                    Assert.Fail(message);
                }
            }
        }

        // A page read in many segments, trailing data in the last
        [Fact]
        public void APageWithLengthsIsReadFromManySegments()
        {
            var keySerializer = Serializer(GlobalMemoryManager.Instance);
            var pages = new Pages(keySerializer, new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance), GlobalMemoryManager.Instance);
            var keys = Keys(keySerializer, 1, 2, 3, 1);
            using var node = new Node(9, keys, GlobalMemoryManager.Instance);
            for (int i = 0; i < 5; i++)
            {
                node.children.Add(100 + i);
            }
            var writer = new ArrayBufferWriter<byte>();
            IBPlusTreeNode written = node;
            pages.Serialize(writer, in written);
            var bytes = writer.WrittenSpan.ToArray();
            Assert.Equal(4, bytes[0]);

            using (var read = (Node)pages.Deserialize(Segments(bytes, 3), bytes.Length))
            {
                Assert.Equal(4, read.keys.Count);
                Assert.Equal(5, read.children.Count);
                Assert.Equal(1, read.keys.SeparatorLengths!.GetRaw(0));
            }

            // One byte more, in a later segment than the children
            var longer = bytes.Concat(new byte[] { 0 }).ToArray();
            Assert.ThrowsAny<Exception>(() => pages.Deserialize(Segments(longer, 3), longer.Length));
        }

        private static ReadOnlySequence<byte> Segments(byte[] bytes, int size)
        {
            Segment? first = null;
            Segment? last = null;
            for (int at = 0; at < bytes.Length; at += size)
            {
                var part = bytes.AsMemory(at, Math.Min(size, bytes.Length - at));
                if (first == null)
                {
                    first = last = new Segment(part, 0);
                }
                else
                {
                    last = last!.Append(part);
                }
            }
            return new ReadOnlySequence<byte>(first!, 0, last!, last!.Memory.Length);
        }

        private sealed class Segment : ReadOnlySequenceSegment<byte>
        {
            public Segment(ReadOnlyMemory<byte> memory, long runningIndex)
            {
                Memory = memory;
                RunningIndex = runningIndex;
            }

            public Segment Append(ReadOnlyMemory<byte> memory)
            {
                var next = new Segment(memory, RunningIndex + Memory.Length);
                Next = next;
                return next;
            }
        }

        // Counts native bytes; can fail one chosen call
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
}
