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
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;
using System.Buffers;
using System.Buffers.Binary;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class SlabCatchPathReviewTests
    {
        private sealed class SlabTracker : IMemoryAllocator
        {
            private sealed class DefaultSlabDelegate(SlabTracker parent) : IMemoryAllocator
            {
                public bool SupportsSlab => true;
                public IMemoryOwner<byte> Allocate(int size, int alignment) => GlobalMemoryManager.Instance.Allocate(size, alignment);
                public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => GlobalMemoryManager.Instance.Realloc(memory, size, alignment);
                public void RegisterAllocationToMetrics(int size) => parent.RegisterAllocationToMetrics(size);
                public void RegisterFreeToMetrics(int size) => parent.RegisterFreeToMetrics(size);
            }

            private readonly IMemoryAllocator _slabDelegate;
            private long _allocatedBytes;
            private long _freedBytes;
            private int _allocationEvents;
            private int _freeEvents;
            private int _slabAllocations;

            public SlabTracker()
            {
                _slabDelegate = new DefaultSlabDelegate(this);
            }

            public bool SupportsSlab => true;
            public long OutstandingBytes => Interlocked.Read(ref _allocatedBytes) - Interlocked.Read(ref _freedBytes);
            public int AllocationEvents => Volatile.Read(ref _allocationEvents);
            public int FreeEvents => Volatile.Read(ref _freeEvents);
            public int SlabAllocations => Volatile.Read(ref _slabAllocations);

            public FlowtideMemorySlab AllocateSlab(int bodyLength)
            {
                Interlocked.Increment(ref _slabAllocations);
                return _slabDelegate.AllocateSlab(bodyLength);
            }

            public IMemoryOwner<byte> Allocate(int size, int alignment) => GlobalMemoryManager.Instance.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => GlobalMemoryManager.Instance.Realloc(memory, size, alignment);

            public void RegisterAllocationToMetrics(int size)
            {
                Interlocked.Add(ref _allocatedBytes, size);
                Interlocked.Increment(ref _allocationEvents);
            }

            public void RegisterFreeToMetrics(int size)
            {
                Interlocked.Add(ref _freedBytes, size);
                Interlocked.Increment(ref _freeEvents);
            }
        }

        private sealed class ThrowOnColumnDecompressor(int throwAt) : IBatchDecompressor
        {
            public void ColumnChange(int columnIndex)
            {
                if (columnIndex == throwAt)
                {
                    throw new InvalidOperationException("injected");
                }
            }

            public int Unwrap(ReadOnlySpan<byte> input, Span<byte> output) => throw new NotSupportedException();
        }

        private const int Rows = 32;

        private static byte[] SerializeIntAndRowRef()
        {
            var cols = new IColumn[] { Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance) };
            for (int r = 0; r < Rows; r++)
            {
                cols[0].Add(new Int64Value(r));
                cols[1].Add(new RowRefValue((ulong)(r + 1) * 17));
            }
            using var batch = new EventBatchData(cols);
            var writer = new ArrayBufferWriter<byte>();
            new EventBatchBPlusTreeSerializer().Serialize(writer, batch, Rows);
            return writer.WrittenSpan.ToArray();
        }

        // Shrinks the rowref values buffer so the rowref length check throws after the slab is carved
        private static byte[] CorruptRowRefLength(byte[] valid)
        {
            int schemaMetaLen = BinaryPrimitives.ReadInt32LittleEndian(valid.AsSpan(4, 4));
            int rbStart = 8 + schemaMetaLen;
            int rbMetaLen = BinaryPrimitives.ReadInt32LittleEndian(valid.AsSpan(rbStart + 4, 4));
            int rbMetaStart = rbStart + 8;
            int bodyLength = valid.Length - (rbMetaStart + rbMetaLen);

            int lastMatch = -1;
            for (int pos = rbMetaStart; pos <= rbMetaStart + rbMetaLen - 16; pos += 4)
            {
                long off = BinaryPrimitives.ReadInt64LittleEndian(valid.AsSpan(pos, 8));
                long len = BinaryPrimitives.ReadInt64LittleEndian(valid.AsSpan(pos + 8, 8));
                if (len == Rows * sizeof(ulong) && off >= 0 && off % 8 == 0 && off + len <= bodyLength)
                {
                    lastMatch = pos;
                }
            }
            Assert.True(lastMatch >= 0, "The rowref buffer descriptor was not found");
            var corrupt = (byte[])valid.Clone();
            BinaryPrimitives.WriteInt64LittleEndian(corrupt.AsSpan(lastMatch + 8, 8), 8);
            return corrupt;
        }

        [Fact]
        public void PooledDeserializeThrowingAfterSlabCarve_FreesSlabAndKeepsPoolUsable()
        {
            var valid = SerializeIntAndRowRef();
            var corrupt = CorruptRowRefLength(valid);
            var tracker = new SlabTracker();
            var serializer = new ColumnStoreSerializer(2, tracker);

            var ex = Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(corrupt));
                serializer.Deserialize(ref reader);
            });
            Assert.Contains("flowtide.rowref", ex.Message);

            // One slab and nothing else proves the slab path ran, then the catch must free it
            Assert.Equal(1, tracker.AllocationEvents);
            Assert.Equal(1, tracker.FreeEvents);
            Assert.Equal(0L, tracker.OutstandingBytes);

            var validReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(valid));
            using (var container = serializer.Deserialize(ref validReader))
            {
                var dv = new DataValueContainer();
                for (int r = 0; r < Rows; r++)
                {
                    container.Data.Columns[0].GetValueAt(r, dv, default);
                    Assert.Equal((long)r, dv.AsLong);
                    container.Data.Columns[1].GetValueAt(r, dv, default);
                    Assert.Equal((long)((ulong)(r + 1) * 17), dv.AsLong);
                }
            }
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void BatchDeserializeThrowingAfterSlabCarve_FreesBuiltColumnsAndSlab()
        {
            var valid = SerializeIntAndRowRef();
            var tracker = new SlabTracker();

            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(valid));
                var deserializer = new EventBatchDeserializer(tracker, new ThrowOnColumnDecompressor(1));
                deserializer.DeserializeBatch(ref reader);
            });

            Assert.Equal(1, tracker.SlabAllocations);
            Assert.Equal(1, tracker.AllocationEvents);
            Assert.Equal(1, tracker.FreeEvents);
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void PooledDeserializeThrowing_ReturnsItsShellsToThePool()
        {
            var valid = SerializeIntAndRowRef();
            var corrupt = CorruptRowRefLength(valid);
            var tracker = new SlabTracker();
            var serializer = new ColumnStoreSerializer(2, tracker);

            // Warm the pool and capture the pooled shell identity.
            IColumn warmedCol0;
            {
                var rWarm = new SequenceReader<byte>(new ReadOnlySequence<byte>(valid));
                using var cWarm = serializer.Deserialize(ref rWarm);
                warmedCol0 = cWarm.Data.Columns[0];
            }

            // A failing deserialize must return the same shell back to the pool.
            Assert.Throws<InvalidOperationException>(() =>
            {
                var rBad = new SequenceReader<byte>(new ReadOnlySequence<byte>(corrupt));
                serializer.Deserialize(ref rBad);
            });
            Assert.Equal(0L, tracker.OutstandingBytes);

            var rNext = new SequenceReader<byte>(new ReadOnlySequence<byte>(valid));
            using (var cNext = serializer.Deserialize(ref rNext))
            {
                Assert.Same(warmedCol0, cNext.Data.Columns[0]);
            }
            Assert.Equal(0L, tracker.OutstandingBytes);
        }
    }
}
