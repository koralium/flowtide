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
using FlowtideDotNet.Core.ColumnStore.DataColumns;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using System.Buffers;
using System.Buffers.Binary;
using System.Reflection;
using System.Runtime.CompilerServices;
using ZstdSharp;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class SingleSlabAndLeafPoolTests
    {
        private sealed class WrappedSlabTracker : IMemoryAllocator
        {
            private sealed class DefaultSlabDelegate(WrappedSlabTracker parent, bool supportsSlab) : IMemoryAllocator
            {
                public bool SupportsSlab => supportsSlab;
                public IMemoryOwner<byte> Allocate(int size, int alignment) => GlobalMemoryManager.Instance.Allocate(size, alignment);
                public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => GlobalMemoryManager.Instance.Realloc(memory, size, alignment);
                public void RegisterAllocationToMetrics(int size) => parent.RegisterAllocationToMetrics(size);
                public void RegisterFreeToMetrics(int size) => parent.RegisterFreeToMetrics(size);
            }

            private readonly IMemoryAllocator _slabDelegate;
            private readonly bool _supportsSlab;
            private readonly bool _poisonSlabs;
            private long _allocatedBytes;
            private long _freedBytes;
            private int _allocationEvents;
            private int _freeEvents;
            private int _slabAllocations;

            public WrappedSlabTracker(bool supportsSlab = true, bool poisonSlabs = false)
            {
                _supportsSlab = supportsSlab;
                _poisonSlabs = poisonSlabs;
                _slabDelegate = new DefaultSlabDelegate(this, supportsSlab);
            }

            public bool SupportsSlab => _supportsSlab;
            public long AllocatedBytes => Interlocked.Read(ref _allocatedBytes);
            public long FreedBytes => Interlocked.Read(ref _freedBytes);
            public long OutstandingBytes => AllocatedBytes - FreedBytes;
            public int AllocationEvents => Volatile.Read(ref _allocationEvents);
            public int FreeEvents => Volatile.Read(ref _freeEvents);
            public int SlabAllocations => Volatile.Read(ref _slabAllocations);

            public void ResetEventCounts()
            {
                Interlocked.Exchange(ref _allocationEvents, 0);
                Interlocked.Exchange(ref _freeEvents, 0);
                Interlocked.Exchange(ref _slabAllocations, 0);
            }

            public FlowtideMemorySlab AllocateSlab(int bodyLength)
            {
                Interlocked.Increment(ref _slabAllocations);
                var slab = _slabDelegate.AllocateSlab(bodyLength);
                if (_poisonSlabs)
                {
                    slab.DataSpan.Fill(0xFF);
                }
                return slab;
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

        private sealed class MultiSegmentSequence : ReadOnlySequenceSegment<byte>
        {
            public MultiSegmentSequence(ReadOnlyMemory<byte> memory, ReadOnlySequenceSegment<byte>? prev = null)
            {
                Memory = memory;
                if (prev != null)
                {
                    RunningIndex = prev.RunningIndex + prev.Memory.Length;
                }
            }

            public MultiSegmentSequence Append(ReadOnlyMemory<byte> memory)
            {
                var next = new MultiSegmentSequence(memory, this);
                Next = next;
                return next;
            }
        }

        private static byte[] SerializeAllEightLeafTypes(int rowCount, IMemoryAllocator alloc)
        {
            var cols = new IColumn[8];
            for (int i = 0; i < 8; i++)
            {
                cols[i] = Column.Create(alloc);
            }

            var baseTime = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
            for (int r = 0; r < rowCount; r++)
            {
                if (r % 11 == 0)
                {
                    for (int c = 0; c < 8; c++)
                    {
                        cols[c].Add(NullValue.Instance);
                    }
                    continue;
                }
                cols[0].Add(new Int64Value(r * 100L - 500));
                cols[1].Add(new StringValue(r % 5 == 0 ? string.Empty : $"row_{r}_payload"));
                cols[2].Add(new DoubleValue(r * 1.25));
                cols[3].Add(new DecimalValue(r * 3.5m));
                cols[4].Add(new TimestampTzValue(baseTime.AddSeconds(r)));
                cols[5].Add(new BinaryValue(new byte[] { (byte)(r & 0xFF), (byte)((r >> 8) & 0xFF), 0xAB }));
                cols[6].Add(new BoolValue((r & 1) == 0));
                cols[7].Add(new RowRefValue((ulong)(r + 1) * 17));
            }

            using var batch = new EventBatchData(cols);
            var writer = new ArrayBufferWriter<byte>();
            var serializer = new EventBatchBPlusTreeSerializer();
            serializer.Serialize(writer, batch, rowCount);
            return writer.WrittenSpan.ToArray();
        }

        private static void AssertAllEightLeafTypesMatch(EventBatchData batch, int rowCount)
        {
            var baseTime = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
            var dv = new DataValueContainer();
            for (int r = 0; r < rowCount; r++)
            {
                if (r % 11 == 0)
                {
                    for (int c = 0; c < 8; c++)
                    {
                        batch.Columns[c].GetValueAt(r, dv, default);
                        Assert.True(dv.IsNull);
                    }
                    continue;
                }
                batch.Columns[0].GetValueAt(r, dv, default);
                Assert.Equal(r * 100L - 500, dv.AsLong);
                batch.Columns[1].GetValueAt(r, dv, default);
                Assert.Equal(r % 5 == 0 ? string.Empty : $"row_{r}_payload", dv.AsString.ToString());
                batch.Columns[2].GetValueAt(r, dv, default);
                Assert.Equal(r * 1.25, dv.AsDouble);
                batch.Columns[3].GetValueAt(r, dv, default);
                Assert.Equal(r * 3.5m, dv.AsDecimal);
                batch.Columns[4].GetValueAt(r, dv, default);
                Assert.Equal(new TimestampTzValue(baseTime.AddSeconds(r)), dv.AsTimestamp);
                batch.Columns[5].GetValueAt(r, dv, default);
                Assert.Equal(new byte[] { (byte)(r & 0xFF), (byte)((r >> 8) & 0xFF), 0xAB }, dv.AsBinary.ToArray());
                batch.Columns[6].GetValueAt(r, dv, default);
                Assert.Equal((r & 1) == 0, dv.AsBool);
                batch.Columns[7].GetValueAt(r, dv, default);
                Assert.Equal(ArrowTypeId.RowRef, dv.Type);
                Assert.Equal((long)((ulong)(r + 1) * 17), dv.AsLong);
            }
        }

        private static (int rbStart, int rbMetaStart, int rbMetaLen, int rbBodyStart) LocateRecordBatchMessage(byte[] payload)
        {
            Assert.Equal(-1, BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(0, 4)));
            int schemaMetaLen = BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(4, 4));
            int rbStart = 8 + schemaMetaLen;
            Assert.Equal(-1, BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(rbStart, 4)));
            int rbMetaLen = BinaryPrimitives.ReadInt32LittleEndian(payload.AsSpan(rbStart + 4, 4));
            int rbMetaStart = rbStart + 8;
            int rbBodyStart = rbMetaStart + rbMetaLen;
            return (rbStart, rbMetaStart, rbMetaLen, rbBodyStart);
        }

        [Fact]
        public void EventBatchDeserializer_DeserializeBatch_UsesTightSlab_WhileColumnStoreSerializer_UsesPaddedSlab()
        {
            byte[] payload = SerializeAllEightLeafTypes(120, GlobalMemoryManager.Instance);

            // Standalone EventBatchDeserializer.DeserializeBatch uses a tight 64B-aligned single slab (no mutation headroom bloat).
            var tightTracker = new WrappedSlabTracker(supportsSlab: true);
            long tightBytes;
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
                var result = new EventBatchDeserializer(tightTracker).DeserializeBatch(ref reader);
                try
                {
                    Assert.Equal(1, tightTracker.SlabAllocations);
                    Assert.Equal(1, tightTracker.AllocationEvents);
                    Assert.Equal(0, tightTracker.FreeEvents);
                    tightBytes = tightTracker.AllocatedBytes;
                    AssertAllEightLeafTypesMatch(result.EventBatch, 120);
                }
                finally
                {
                    result.EventBatch.Dispose();
                }
                Assert.Equal(0L, tightTracker.OutstandingBytes);
            }

            // EventBatchBPlusTreeSerializer.Deserialize defaults to padded headroom for mutable B+ tree serializers,
            // while padForMutation: false (used by Exchange/Wire) stays tight.
            var treeDefaultTracker = new WrappedSlabTracker(supportsSlab: true);
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
                var serializer = new EventBatchBPlusTreeSerializer();
                var result = serializer.Deserialize(ref reader, treeDefaultTracker);
                try
                {
                    Assert.Equal(1, treeDefaultTracker.SlabAllocations);
                    Assert.Equal(1, treeDefaultTracker.AllocationEvents);
                    Assert.True(treeDefaultTracker.AllocatedBytes > tightBytes,
                        $"Expected B+ tree serializer padded slab ({treeDefaultTracker.AllocatedBytes}B) to exceed tight slab ({tightBytes}B).");
                    for (int extra = 0; extra < 4; extra++)
                    {
                        result.EventBatch.Columns[0].Add(new Int64Value(1000 + extra));
                    }
                    Assert.Equal(1, treeDefaultTracker.AllocationEvents);
                }
                finally
                {
                    result.EventBatch.Dispose();
                }
                Assert.Equal(0L, treeDefaultTracker.OutstandingBytes);
            }

            var exchangeTightTracker = new WrappedSlabTracker(supportsSlab: true);
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
                var serializer = new EventBatchBPlusTreeSerializer();
                var result = serializer.Deserialize(ref reader, exchangeTightTracker, padForMutation: false);
                try
                {
                    Assert.Equal(1, exchangeTightTracker.SlabAllocations);
                    Assert.Equal(tightBytes, exchangeTightTracker.AllocatedBytes);
                }
                finally
                {
                    result.EventBatch.Dispose();
                }
                Assert.Equal(0L, exchangeTightTracker.OutstandingBytes);
            }

            // Mutable B+ tree ColumnStoreSerializer.Deserialize uses a fullness-scaled padded slab
            // that absorbs in-place inserts with zero extra allocations and detaches cleanly past headroom.
            var paddedTracker = new WrappedSlabTracker(supportsSlab: true);
            var colSerializer = new ColumnStoreSerializer(8, paddedTracker);
            var rPadded = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            using (var container = colSerializer.Deserialize(ref rPadded))
            {
                Assert.Equal(1, paddedTracker.SlabAllocations);
                Assert.Equal(1, paddedTracker.AllocationEvents);
                Assert.True(paddedTracker.AllocatedBytes > tightBytes,
                    $"Expected padded mutable leaf slab ({paddedTracker.AllocatedBytes}B) to exceed tight slab ({tightBytes}B).");
                AssertAllEightLeafTypesMatch(container.Data, 120);

                var dv = new DataValueContainer();
                for (int extra = 0; extra < 4; extra++)
                {
                    container.Data.Columns[0].Add(new Int64Value(9000 + extra));
                    container.Data.Columns[1].Add(new StringValue("a"));
                    container.Data.Columns[2].Add(new DoubleValue(1.5));
                    container.Data.Columns[3].Add(new DecimalValue(2.5m));
                    container.Data.Columns[4].Add(new TimestampTzValue(DateTimeOffset.UnixEpoch));
                    container.Data.Columns[5].Add(new BinaryValue(new byte[] { 1 }));
                    container.Data.Columns[6].Add(new BoolValue(false));
                    container.Data.Columns[7].Add(new RowRefValue(99));
                }
                Assert.Equal(1, paddedTracker.AllocationEvents);

                // Heavy mutation past padded headroom triggers CoW detach cleanly with exact data.
                for (int extra = 0; extra < 500; extra++)
                {
                    container.Data.Columns[0].Add(new Int64Value(50_000 + extra));
                    container.Data.Columns[1].Add(new StringValue($"detached_string_{extra}_0123456789"));
                }
                Assert.True(paddedTracker.AllocationEvents > 1);
                container.Data.Columns[0].GetValueAt(623, dv, default);
                Assert.Equal(50_499L, dv.AsLong);
                container.Data.Columns[1].GetValueAt(623, dv, default);
                Assert.Equal("detached_string_499_0123456789", dv.AsString.ToString());
            }
            Assert.Equal(0L, paddedTracker.OutstandingBytes);
        }

        [Fact]
        public void EventBatchDeserializer_PoisonedSlab_ClearsAllTrailingBitmapPaddingBytesOnValidityAndBoolColumns()
        {
            const int rows = 13;
            var cols = new IColumn[]
            {
                Column.Create(GlobalMemoryManager.Instance),
                Column.Create(GlobalMemoryManager.Instance)
            };
            for (int r = 0; r < rows; r++)
            {
                if (r % 3 == 0) cols[0].Add(NullValue.Instance);
                else cols[0].Add(new Int64Value(r));

                if (r % 4 == 0) cols[1].Add(NullValue.Instance);
                else cols[1].Add(new BoolValue((r & 1) == 0));
            }
            byte[] payload;
            using (var batch = new EventBatchData(cols))
            {
                var w = new ArrayBufferWriter<byte>();
                new EventBatchBPlusTreeSerializer().Serialize(w, batch, rows);
                payload = w.WrittenSpan.ToArray();
            }

            var validityField = typeof(Column).GetField("_validityList", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var dataColField = typeof(Column).GetField("_dataColumn", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var boolDataField = typeof(BoolColumn).GetField("_data", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var bitmapMemField = typeof(BitmapList).GetField("_memory", BindingFlags.Instance | BindingFlags.NonPublic)!;

            // Arrow serializes bitmaps as 64-byte-padded (or word-aligned) byte buffers; with 13 rows the serialized
            // bitmap payload is 4 bytes (BitmapList int-word aligned) while slab slices are >= 64 bytes (padded >= 128 bytes).
            static void AssertTrailingBitmapBytesZeroed(FlowtideMemory mem, int serializedByteCount)
            {
                Assert.True(mem.Length > serializedByteCount,
                    $"Expected backing memory ({mem.Length}B) to exceed serialized bitmap ({serializedByteCount}B).");
                var trailing = mem.Span.Slice(serializedByteCount);
                for (int i = 0; i < trailing.Length; i++)
                {
                    Assert.Equal((byte)0, trailing[i]);
                }
            }

            // 1. Padded slab path (ColumnStoreSerializer.Deserialize)
            var paddedTracker = new WrappedSlabTracker(supportsSlab: true, poisonSlabs: true);
            var colSerializer = new ColumnStoreSerializer(2, paddedTracker);
            var r1 = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            using (var c = colSerializer.Deserialize(ref r1))
            {
                Assert.Equal(1, paddedTracker.SlabAllocations);
                var intCol = (Column)c.Data.Columns[0];
                var boolCol = (Column)c.Data.Columns[1];
                var intValMem = (FlowtideMemory)bitmapMemField.GetValue(validityField.GetValue(intCol))!;
                var boolValMem = (FlowtideMemory)bitmapMemField.GetValue(validityField.GetValue(boolCol))!;
                var boolDataCol = (BoolColumn)dataColField.GetValue(boolCol)!;
                var boolDataMem = (FlowtideMemory)bitmapMemField.GetValue(boolDataField.GetValue(boolDataCol))!;

                int serializedBitmapBytes = ((rows + 31) / 32) * sizeof(int);
                AssertTrailingBitmapBytesZeroed(intValMem, serializedBitmapBytes);
                AssertTrailingBitmapBytesZeroed(boolValMem, serializedBitmapBytes);
                AssertTrailingBitmapBytesZeroed(boolDataMem, serializedBitmapBytes);

                // Appending false/non-null rows into the cleared headroom reads cleanly without phantom set bits.
                for (int extra = 0; extra < 40; extra++)
                {
                    boolCol.Add(new BoolValue(false));
                }
                var dv = new DataValueContainer();
                for (int r = rows; r < rows + 40; r++)
                {
                    boolCol.GetValueAt(r, dv, default);
                    Assert.False(dv.IsNull);
                    Assert.False(dv.AsBool);
                }
            }
            Assert.Equal(0L, paddedTracker.OutstandingBytes);

            // 2. Tight slab path (EventBatchDeserializer.DeserializeBatch)
            var tightTracker = new WrappedSlabTracker(supportsSlab: true, poisonSlabs: true);
            var r2 = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            var res = new EventBatchDeserializer(tightTracker).DeserializeBatch(ref r2);
            try
            {
                Assert.Equal(1, tightTracker.SlabAllocations);
                var boolCol = (Column)res.EventBatch.Columns[1];
                var boolValMem = (FlowtideMemory)bitmapMemField.GetValue(validityField.GetValue(boolCol))!;
                var boolDataCol = (BoolColumn)dataColField.GetValue(boolCol)!;
                var boolDataMem = (FlowtideMemory)bitmapMemField.GetValue(boolDataField.GetValue(boolDataCol))!;

                int serializedBitmapBytes = ((rows + 31) / 32) * sizeof(int);
                AssertTrailingBitmapBytesZeroed(boolValMem, serializedBitmapBytes);
                AssertTrailingBitmapBytesZeroed(boolDataMem, serializedBitmapBytes);
            }
            finally
            {
                res.EventBatch.Dispose();
            }
            Assert.Equal(0L, tightTracker.OutstandingBytes);
        }

        [Fact]
        public void EventBatchDeserializer_NonSlabFallbacks_NoSlabSupport_Projection_MultiSegment_AndCompressed_HaveZeroSlabAllocsAndZeroLeak()
        {
            byte[] payload = SerializeAllEightLeafTypes(64, GlobalMemoryManager.Instance);
            var (_, _, _, rbBodyStart) = LocateRecordBatchMessage(payload);

            // 1. SupportsSlab == false allocator falls back to per-buffer standalone allocations.
            var noSlabTracker = new WrappedSlabTracker(supportsSlab: false);
            var serializer = new EventBatchBPlusTreeSerializer();
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
                var res = serializer.Deserialize(ref reader, noSlabTracker);
                Assert.Equal(0, noSlabTracker.SlabAllocations);
                Assert.True(noSlabTracker.AllocationEvents > 1);
                AssertAllEightLeafTypesMatch(res.EventBatch, 64);
                res.EventBatch.Dispose();
                Assert.Equal(0L, noSlabTracker.OutstandingBytes);
            }

            // 2. Column projection (includeColumns != null) falls back cleanly with zero slab allocations.
            var projTracker = new WrappedSlabTracker(supportsSlab: true);
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
                var deserializer = new EventBatchDeserializer(projTracker);
                var res = deserializer.DeserializeBatch(ref reader, includeColumns: [0, 1]);
                Assert.Equal(0, projTracker.SlabAllocations);
                Assert.Equal(64, res.Count);
                var dv = new DataValueContainer();
                res.EventBatch.Columns[0].GetValueAt(1, dv, default);
                Assert.Equal(-400L, dv.AsLong);
                res.EventBatch.Dispose();
                Assert.Equal(0L, projTracker.OutstandingBytes);
            }

            // 3. Multi-segment ReadOnlySequence split strictly inside the RecordBatch body falls back cleanly.
            var multiSegTracker = new WrappedSlabTracker(supportsSlab: true);
            {
                int bodyMid = rbBodyStart + ((payload.Length - rbBodyStart) / 2);
                Assert.True(bodyMid > rbBodyStart && bodyMid < payload.Length);
                var first = new MultiSegmentSequence(payload.AsMemory(0, bodyMid));
                var last = first.Append(payload.AsMemory(bodyMid));
                var seq = new ReadOnlySequence<byte>(first, 0, last, last.Memory.Length);
                var reader = new SequenceReader<byte>(seq);
                var res = serializer.Deserialize(ref reader, multiSegTracker);
                Assert.Equal(0, multiSegTracker.SlabAllocations);
                AssertAllEightLeafTypesMatch(res.EventBatch, 64);
                res.EventBatch.Dispose();
                Assert.Equal(0L, multiSegTracker.OutstandingBytes);
            }

            // 4. Compressed batch falls back cleanly with zero slab allocations and exact decompressed values.
            var compTracker = new WrappedSlabTracker(supportsSlab: true);
            {
                byte[] compPayload;
                using (var comp = new Compressor())
                {
                    var cols = new IColumn[] { Column.Create(GlobalMemoryManager.Instance) };
                    for (int i = 0; i < 64; i++) cols[0].Add(new Int64Value(i * 13 - 7));
                    using var b = new EventBatchData(cols);
                    var w = new ArrayBufferWriter<byte>();
                    var s = new EventBatchSerializer();
                    s.SerializeEventBatch(w, b, 64, new ZstdBatchCompressor(comp));
                    compPayload = w.WrittenSpan.ToArray();
                }
                using var decomp = new Decompressor();
                var des = new EventBatchDeserializer(compTracker, new ZstdBatchDecompressor(decomp));
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(compPayload));
                var res = des.DeserializeBatch(ref r);
                Assert.Equal(0, compTracker.SlabAllocations);
                Assert.Equal(64, res.Count);
                var dv = new DataValueContainer();
                for (int i = 0; i < 64; i++)
                {
                    res.EventBatch.Columns[0].GetValueAt(i, dv, default);
                    Assert.Equal(i * 13L - 7L, dv.AsLong);
                }
                res.EventBatch.Dispose();
                Assert.Equal(0L, compTracker.OutstandingBytes);
            }

            // 5. Out-of-order / overlapping non-empty buffer descriptors reject the slab path cleanly.
            var overlapTracker = new WrappedSlabTracker(supportsSlab: true);
            {
                byte[] overlapPayload = (byte[])payload.Clone();
                var (_, rbMetaStart, rbMetaLen, _) = LocateRecordBatchMessage(overlapPayload);
                ReadOnlySpan<byte> rbSpan = overlapPayload.AsSpan(rbMetaStart, rbMetaLen);
                var rbMsg = MessageStruct.GetRootAsMessage(ref rbSpan, 0);
                var rbHdr = new RecordBatchStruct(rbSpan, rbMsg.HeaderPosition());
                int bufStart = rbMetaStart + rbHdr.BuffersStartIndex;
                Assert.True(rbHdr.BuffersLength >= 2);
                // Buffer 0 is non-empty validity bitmap (off=0, len>0); set Buffer 1's offset to 0 to overlap Buffer 0.
                Assert.True(BinaryPrimitives.ReadInt64LittleEndian(overlapPayload.AsSpan(bufStart + 8, 8)) > 0);
                Assert.True(BinaryPrimitives.ReadInt64LittleEndian(overlapPayload.AsSpan(bufStart + 16, 8)) > 0);
                Assert.True(BinaryPrimitives.ReadInt64LittleEndian(overlapPayload.AsSpan(bufStart + 24, 8)) > 0);
                BinaryPrimitives.WriteInt64LittleEndian(overlapPayload.AsSpan(bufStart + 16, 8), 0);
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(overlapPayload));
                try
                {
                    var res = new EventBatchDeserializer(overlapTracker).DeserializeBatch(ref r);
                    res.EventBatch.Dispose();
                }
                catch
                {
                }
                Assert.Equal(0, overlapTracker.SlabAllocations);
                Assert.Equal(0L, overlapTracker.OutstandingBytes);
            }
        }

        private sealed class ZstdBatchCompressor(Compressor compressor) : IBatchCompressor
        {
            public void ColumnChange(int columnIndex) { }
            public int Wrap(ReadOnlySpan<byte> input, Span<byte> output) => compressor.Wrap(input, output);
        }

        private sealed class ZstdBatchDecompressor(Decompressor decompressor) : IBatchDecompressor
        {
            public void ColumnChange(int columnIndex) { }
            public int Unwrap(ReadOnlySpan<byte> input, Span<byte> output) => decompressor.Unwrap(input, output);
        }

        [Fact]
        public void ColumnStoreSerializer_PoolReusesColumnAndDataColumnShells_WithFreshEventBatchDataIdentityAndFailFastStaleBatch()
        {
            byte[] payload = SerializeAllEightLeafTypes(80, GlobalMemoryManager.Instance);
            var tracker = new WrappedSlabTracker(supportsSlab: true);
            var colSerializer = new ColumnStoreSerializer(8, tracker);
            var dataColField = typeof(Column).GetField("_dataColumn", BindingFlags.Instance | BindingFlags.NonPublic)!;

            var r1 = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            var c1 = colSerializer.Deserialize(ref r1);
            Assert.Equal(1, tracker.SlabAllocations);
            Assert.Equal(1, tracker.AllocationEvents);
            AssertAllEightLeafTypesMatch(c1.Data, 80);

            var staleBatch = c1.Data;
            var cols1 = c1.Data.Columns.ToArray();
            var dataCols1 = cols1.Select(c => dataColField.GetValue(c)).ToArray();

            // Double dispose must be idempotent and only enqueue shells once; stale EventBatchData fails fast.
            c1.Dispose();
            c1.Dispose();
            Assert.Equal(0L, tracker.OutstandingBytes);
            Assert.Throws<NullReferenceException>(() => _ = staleBatch.Columns[0].Count);

            tracker.ResetEventCounts();
            var r2 = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            var c2 = colSerializer.Deserialize(ref r2);
            try
            {
                Assert.Equal(1, tracker.SlabAllocations);
                Assert.Equal(1, tracker.AllocationEvents);
                // Fresh container & EventBatchData identity (prevents BEpsilonPageMerger ReferenceEquals sizer UAF & finalizer resurrection).
                Assert.NotSame(c1, c2);
                Assert.NotSame(staleBatch, c2.Data);
                for (int i = 0; i < 8; i++)
                {
                    Assert.Same(cols1[i], c2.Data.Columns[i]);
                    Assert.Same(dataCols1[i], dataColField.GetValue(c2.Data.Columns[i]));
                }
                AssertAllEightLeafTypesMatch(c2.Data, 80);

                // Renting a second container concurrently must NOT alias c2's columns (proves double-dispose didn't enqueue twice).
                var r3 = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
                using var c3 = colSerializer.Deserialize(ref r3);
                Assert.NotSame(c2.Data.Columns[0], c3.Data.Columns[0]);
                AssertAllEightLeafTypesMatch(c3.Data, 80);
            }
            finally
            {
                c2.Dispose();
            }
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void ColumnStoreSerializer_PoolGuards_FieldCountMismatch_ExternalDispose_ExternalRent_AndExactPoolCap()
        {
            byte[] payload8 = SerializeAllEightLeafTypes(32, GlobalMemoryManager.Instance);
            var tracker = new WrappedSlabTracker(supportsSlab: true);

            // 1. Field count mismatch falls back cleanly and preserves pool hygiene.
            var serializer4 = new ColumnStoreSerializer(4, tracker);
            var rMismatch = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload8));
            using (var mismatched = serializer4.Deserialize(ref rMismatch))
            {
                Assert.Equal(8, mismatched.Data.Columns.Count);
                AssertAllEightLeafTypesMatch(mismatched.Data, 32);
            }
            Assert.Equal(0L, tracker.OutstandingBytes);

            // 2. External EventBatchData.Dispose() prevents returning shells to the pool.
            var serializer8 = new ColumnStoreSerializer(8, tracker);
            var rExt = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload8));
            var corrupted = serializer8.Deserialize(ref rExt);
            var corruptedCol0 = corrupted.Data.Columns[0];
            corrupted.Data.Dispose();
            corrupted.Dispose();
            Assert.Equal(0L, tracker.OutstandingBytes);
            using (var fresh = serializer8.CreateEmpty())
            {
                Assert.NotSame(corruptedCol0, fresh.Data.Columns[0]);
                Assert.Equal(8, fresh.Data.Columns.Count);
                Assert.All(fresh.Data.Columns, c => Assert.NotNull(c));
            }
            Assert.Equal(0L, tracker.OutstandingBytes);

            // 3. Direct external Column.Dispose() before container.Dispose() prevents returning stale shells to pool.
            var serializerDirect = new ColumnStoreSerializer(8, tracker);
            var rDirect = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload8));
            var directDisposed = serializerDirect.Deserialize(ref rDirect);
            var directCol0 = directDisposed.Data.Columns[0];
            directCol0.Dispose();
            directDisposed.Dispose();
            Assert.Equal(0L, tracker.OutstandingBytes);
            using (var afterDirect = serializerDirect.CreateEmpty())
            {
                Assert.NotSame(directCol0, afterDirect.Data.Columns[0]);
            }
            Assert.Equal(0L, tracker.OutstandingBytes);

            // 4. Externally rented column (Rent(1)) stays alive past container.Dispose(); Return() frees native memory and shells are not pooled.
            var serializerRent = new ColumnStoreSerializer(8, tracker);
            var rRent = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload8));
            var rentedContainer = serializerRent.Deserialize(ref rRent);
            var heldCol = (Column)rentedContainer.Data.Columns[0];
            heldCol.Rent(1);
            rentedContainer.Dispose();
            Assert.True(tracker.OutstandingBytes > 0);
            Assert.Equal(32, heldCol.Count);
            heldCol.Return();
            Assert.Equal(0L, tracker.OutstandingBytes);
            using (var next = serializerRent.CreateEmpty())
            {
                Assert.NotSame(heldCol, next.Data.Columns[0]);
            }
            Assert.Equal(0L, tracker.OutstandingBytes);

            // 5. Rent(1) + Return() before container.Dispose() frees once and does not return shells to pool.
            var serializerPreReturn = new ColumnStoreSerializer(8, tracker);
            var rPre = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload8));
            var preContainer = serializerPreReturn.Deserialize(ref rPre);
            var preCol = (Column)preContainer.Data.Columns[0];
            preCol.Rent(1);
            preCol.Return();
            preContainer.Dispose();
            Assert.Equal(0L, tracker.OutstandingBytes);
            using (var afterPre = serializerPreReturn.CreateEmpty())
            {
                Assert.NotSame(preCol, afterPre.Data.Columns[0]);
            }
            Assert.Equal(0L, tracker.OutstandingBytes);

            // 6. Pool cap (MaxPoolSize = 512) retains exactly 512 shell sets and drops excess cleanly with zero leaks.
            var capSerializer = new ColumnStoreSerializer(2, tracker);
            const int total = ColumnShellPool.MaxPoolSize + 28;
            var initialBatch = new List<ColumnKeyStorageContainer>(total);
            var originalCol0Set = new HashSet<IColumn>(ReferenceEqualityComparer.Instance);
            for (int i = 0; i < total; i++)
            {
                var c = capSerializer.CreateEmpty();
                c.Data.Columns[0].Add(new Int64Value(i));
                originalCol0Set.Add(c.Data.Columns[0]);
                initialBatch.Add(c);
            }
            Assert.True(tracker.OutstandingBytes > 0);
            foreach (var c in initialBatch)
            {
                c.Dispose();
            }
            Assert.Equal(0L, tracker.OutstandingBytes);

            var secondBatch = new List<ColumnKeyStorageContainer>(total);
            var seenInSecond = new HashSet<IColumn>(ReferenceEqualityComparer.Instance);
            int reusedCount = 0;
            for (int i = 0; i < total; i++)
            {
                var c = capSerializer.CreateEmpty();
                Assert.True(seenInSecond.Add(c.Data.Columns[0]), "Pool returned aliased Column shell");
                if (originalCol0Set.Contains(c.Data.Columns[0]))
                {
                    reusedCount++;
                }
                secondBatch.Add(c);
            }
            Assert.Equal(ColumnShellPool.MaxPoolSize, reusedCount);
            foreach (var c in secondBatch)
            {
                c.Dispose();
            }
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void ColumnStoreSerializer_NestedColumns_ResetEmpty_TypeTransitions_AndTwoBatchSequence()
        {
            var tracker = new WrappedSlabTracker(supportsSlab: true);
            var dataColField = typeof(Column).GetField("_dataColumn", BindingFlags.Instance | BindingFlags.NonPublic)!;

            // 1. Nested columns (List, Map, Struct) round-trip through single-slab + pool and drop non-leaf shells on dispose.
            var nestedCols = new IColumn[3];
            for (int i = 0; i < 3; i++) nestedCols[i] = Column.Create(GlobalMemoryManager.Instance);
            // List
            nestedCols[0].Add(new ListValue(new List<IDataValue> { new Int64Value(1), new Int64Value(2) }));
            nestedCols[0].Add(NullValue.Instance);
            nestedCols[0].Add(new ListValue(new List<IDataValue> { new Int64Value(3) }));
            // Map
            nestedCols[1].Add(new MapValue(new Dictionary<IDataValue, IDataValue> { { new StringValue("k"), new Int64Value(42) } }));
            nestedCols[1].Add(NullValue.Instance);
            nestedCols[1].Add(new MapValue(new Dictionary<IDataValue, IDataValue> { { new StringValue("k"), new Int64Value(99) } }));
            // Struct
            var structHeader = StructHeader.Create("a", "b");
            nestedCols[2].Add(new StructValue(structHeader, new Int64Value(7), new StringValue("x")));
            nestedCols[2].Add(NullValue.Instance);
            nestedCols[2].Add(new StructValue(structHeader, new Int64Value(8), new StringValue("y")));

            byte[] nestedPayload;
            using (var nb = new EventBatchData(nestedCols))
            {
                var w = new ArrayBufferWriter<byte>();
                new EventBatchBPlusTreeSerializer().Serialize(w, nb, 3);
                nestedPayload = w.WrittenSpan.ToArray();
            }

            var nestedSerializer = new ColumnStoreSerializer(3, tracker);
            IColumn origNested0;
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(nestedPayload));
                using var c = nestedSerializer.Deserialize(ref r);
                Assert.Equal(1, tracker.SlabAllocations);
                origNested0 = c.Data.Columns[0];
                var dv = new DataValueContainer();
                c.Data.Columns[0].GetValueAt(0, dv, default); Assert.Equal(2, dv.AsList.Count);
                c.Data.Columns[0].GetValueAt(1, dv, default); Assert.True(dv.IsNull);
                c.Data.Columns[1].GetValueAt(0, dv, default); Assert.Equal(42L, dv.AsMap.GetValueAt(0).AsLong);
                c.Data.Columns[2].GetValueAt(0, dv, default); Assert.Equal("x", dv.AsStruct.GetAt(1).AsString.ToString());
            }
            Assert.Equal(0L, tracker.OutstandingBytes);
            // Non-leaf _dataColumn must have been cleared on DisposeForPool.
            Assert.Null(dataColField.GetValue(origNested0));

            // Union column round-trips cleanly through pooled ColumnStoreSerializer and drops UnionColumn on dispose.
            var unionCol = Column.Create(GlobalMemoryManager.Instance);
            unionCol.Add(new Int64Value(10));
            unionCol.Add(new StringValue("mixed"));
            unionCol.Add(NullValue.Instance);
            byte[] unionPayload;
            using (var ub = new EventBatchData([unionCol]))
            {
                var w = new ArrayBufferWriter<byte>();
                new EventBatchBPlusTreeSerializer().Serialize(w, ub, 3);
                unionPayload = w.WrittenSpan.ToArray();
            }
            var unionSerializer = new ColumnStoreSerializer(1, tracker);
            IColumn origUnionCol;
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(unionPayload));
                using var c = unionSerializer.Deserialize(ref r);
                origUnionCol = c.Data.Columns[0];
                var dv = new DataValueContainer();
                c.Data.Columns[0].GetValueAt(0, dv, default); Assert.Equal(10L, dv.AsLong);
                c.Data.Columns[0].GetValueAt(1, dv, default); Assert.Equal("mixed", dv.AsString.ToString());
                c.Data.Columns[0].GetValueAt(2, dv, default); Assert.True(dv.IsNull);
            }
            Assert.Equal(0L, tracker.OutstandingBytes);
            Assert.Null(dataColField.GetValue(origUnionCol));

            // 2. Typed empty-buffer batch (0 rows after Clear -> ResetEmpty across all 8 leaf types) reuses pooled Column + IDataColumn shells cleanly.
            byte[] populated8 = SerializeAllEightLeafTypes(24, GlobalMemoryManager.Instance);
            byte[] emptyTyped8;
            {
                var rInit = new SequenceReader<byte>(new ReadOnlySequence<byte>(populated8));
                var initRes = new EventBatchBPlusTreeSerializer().Deserialize(ref rInit, GlobalMemoryManager.Instance);
                using (initRes.EventBatch)
                {
                    for (int i = 0; i < 8; i++)
                    {
                        ((Column)initRes.EventBatch.Columns[i]).Clear();
                    }
                    var w = new ArrayBufferWriter<byte>();
                    new EventBatchBPlusTreeSerializer().Serialize(w, initRes.EventBatch, 0);
                    emptyTyped8 = w.WrittenSpan.ToArray();
                }
            }
            var emptySerializer = new ColumnStoreSerializer(8, tracker);
            object?[] prevDataCols;
            IColumn[] prevCols;
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(populated8));
                using var c = emptySerializer.Deserialize(ref r);
                prevCols = c.Data.Columns.ToArray();
                prevDataCols = prevCols.Select(col => dataColField.GetValue(col)).ToArray();
            }
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(emptyTyped8));
                using var c = emptySerializer.Deserialize(ref r);
                Assert.Equal(0, c.Count);
                for (int i = 0; i < 8; i++)
                {
                    Assert.Same(prevCols[i], c.Data.Columns[i]);
                    Assert.Same(prevDataCols[i], dataColField.GetValue(c.Data.Columns[i]));
                }
                c.Data.Columns[0].Add(new Int64Value(1234));
                c.Data.Columns[1].Add(new StringValue("after_empty"));
                var dv = new DataValueContainer();
                c.Data.Columns[0].GetValueAt(0, dv, default); Assert.Equal(1234L, dv.AsLong);
                c.Data.Columns[1].GetValueAt(0, dv, default); Assert.Equal("after_empty", dv.AsString.ToString());
            }
            Assert.Equal(0L, tracker.OutstandingBytes);

            // 3. Column type transitions on a pooled shell: Int64 -> Null -> String -> Int64.
            static byte[] SerializeSingleColumn(Action<IColumn> fill, int count)
            {
                var col = Column.Create(GlobalMemoryManager.Instance);
                fill(col);
                using var b = new EventBatchData([col]);
                var w = new ArrayBufferWriter<byte>();
                new EventBatchBPlusTreeSerializer().Serialize(w, b, count);
                return w.WrittenSpan.ToArray();
            }

            byte[] intPayload = SerializeSingleColumn(c => { c.Add(new Int64Value(5)); c.Add(new Int64Value(6)); }, 2);
            byte[] nullPayload = SerializeSingleColumn(c => { c.Add(NullValue.Instance); c.Add(NullValue.Instance); }, 2);
            byte[] strPayload = SerializeSingleColumn(c => { c.Add(new StringValue("hi")); c.Add(new StringValue("yo")); }, 2);
            var transSerializer = new ColumnStoreSerializer(1, tracker);
            IColumn sharedShell;
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(intPayload));
                using var c = transSerializer.Deserialize(ref r);
                sharedShell = c.Data.Columns[0];
            }
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(nullPayload));
                using var c = transSerializer.Deserialize(ref r);
                Assert.Same(sharedShell, c.Data.Columns[0]);
                Assert.Equal(2, c.Data.Columns[0].Count);
                Assert.True(c.Data.Columns[0].GetValueAt(0, default).IsNull);
            }
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(strPayload));
                using var c = transSerializer.Deserialize(ref r);
                Assert.Same(sharedShell, c.Data.Columns[0]);
                Assert.Equal("yo", c.Data.Columns[0].GetValueAt(1, default).AsString.ToString());
            }
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(intPayload));
                using var c = transSerializer.Deserialize(ref r);
                Assert.Same(sharedShell, c.Data.Columns[0]);
                Assert.Equal(6L, c.Data.Columns[0].GetValueAt(1, default).AsLong);
            }
            Assert.Equal(0L, tracker.OutstandingBytes);

            // 4. Two concatenated batches in a single buffer advance SequenceReader accurately.
            byte[] combined = new byte[intPayload.Length + strPayload.Length];
            intPayload.CopyTo(combined, 0);
            strPayload.CopyTo(combined, intPayload.Length);
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(combined));
                using var first = transSerializer.Deserialize(ref reader);
                Assert.Equal(intPayload.Length, reader.Consumed);
                Assert.Equal(5L, first.Data.Columns[0].GetValueAt(0, default).AsLong);

                using var second = transSerializer.Deserialize(ref reader);
                Assert.Equal(combined.Length, reader.Consumed);
                Assert.Equal("hi", second.Data.Columns[0].GetValueAt(0, default).AsString.ToString());
            }
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void ColumnStoreSerializer_ConcurrentPoolRentAndReturn_MaintainsZeroLeaksAndExactData()
        {
            byte[] payload = SerializeAllEightLeafTypes(32, GlobalMemoryManager.Instance);
            var tracker = new WrappedSlabTracker(supportsSlab: true);
            var serializer = new ColumnStoreSerializer(8, tracker);

            Parallel.For(0, 8, worker =>
            {
                for (int i = 0; i < 100; i++)
                {
                    if ((i & 1) == 0)
                    {
                        var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
                        using var c = serializer.Deserialize(ref reader);
                        c.Data.Columns[0].Add(new Int64Value(worker * 1000 + i));
                        Assert.Equal(33, c.Data.Columns[0].Count);
                    }
                    else
                    {
                        using var c = serializer.CreateEmpty();
                        c.Data.Columns[0].Add(new Int64Value(i));
                        c.Data.Columns[1].Add(new StringValue($"w{worker}_{i}"));
                    }
                }
            });

            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void WarmPool(ColumnStoreSerializer serializer, byte[] payload)
        {
            var warmReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            serializer.Deserialize(ref warmReader).Dispose();
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference DeserializeAndDropWithoutDispose(ColumnStoreSerializer serializer, byte[] payload, WrappedSlabTracker tracker)
        {
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            var dropped = serializer.Deserialize(ref reader);
            Assert.True(tracker.OutstandingBytes > 0);
            var weak = new WeakReference(dropped);
            GC.KeepAlive(dropped);
            return weak;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference CreateEmptyPopulateAndDropWithoutDispose(ColumnStoreSerializer serializer, WrappedSlabTracker tracker)
        {
            var dropped = serializer.CreateEmpty();
            for (int i = 0; i < 64; i++)
            {
                dropped.Data.Columns[0].Add(new Int64Value(i));
                dropped.Data.Columns[1].Add(new StringValue($"dropped_{i}"));
            }
            Assert.True(tracker.OutstandingBytes > 0);
            var weak = new WeakReference(dropped);
            GC.KeepAlive(dropped);
            return weak;
        }

        [Fact]
        public void DroppedPooledColumnKeyStorageContainer_ReclaimsNativeMemoryViaFinalizer()
        {
            byte[] payload = SerializeAllEightLeafTypes(40, GlobalMemoryManager.Instance);
            var tracker = new WrappedSlabTracker(supportsSlab: true);
            var serializer = new ColumnStoreSerializer(8, tracker);

            WarmPool(serializer, payload);
            Assert.Equal(0L, tracker.OutstandingBytes);

            var weakDeser = DeserializeAndDropWithoutDispose(serializer, payload, tracker);
            var weakEmpty = CreateEmptyPopulateAndDropWithoutDispose(serializer, tracker);

            for (int i = 0; i < 3; i++)
            {
                GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
                GC.WaitForPendingFinalizers();
            }

            Assert.False(weakDeser.IsAlive);
            Assert.False(weakEmpty.IsAlive);
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void CorruptArrowRecordBatch_WithSlabAndPool_DoesNotLeakSlabOrCorruptPool()
        {
            byte[] validPayload = SerializeAllEightLeafTypes(32, GlobalMemoryManager.Instance);
            var tracker = new WrappedSlabTracker(supportsSlab: true);
            var colSerializer = new ColumnStoreSerializer(8, tracker);
            var (_, rbMetaStart, rbMetaLen, rbBodyStart) = LocateRecordBatchMessage(validPayload);

            // 1. Truncated body mid-batch: fails cleanly with 0 leaked bytes and pool remains usable.
            byte[] truncated = validPayload.AsSpan(0, rbBodyStart + 4).ToArray();
            Assert.ThrowsAny<Exception>(() =>
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(truncated));
                colSerializer.Deserialize(ref r);
            });
            Assert.Equal(0L, tracker.OutstandingBytes);

            // 2. Crafted signed-overflow buffer offset (bOff = long.MaxValue - 8, bLen = 16) inside RecordBatch header.
            byte[] overflowPayload = (byte[])validPayload.Clone();
            bool patched = false;
            for (int pos = rbMetaStart; pos <= rbMetaStart + rbMetaLen - 16; pos += 4)
            {
                long off = BinaryPrimitives.ReadInt64LittleEndian(overflowPayload.AsSpan(pos, 8));
                long len = BinaryPrimitives.ReadInt64LittleEndian(overflowPayload.AsSpan(pos + 8, 8));
                if (off == 0 && len > 0 && len < validPayload.Length - rbBodyStart)
                {
                    BinaryPrimitives.WriteInt64LittleEndian(overflowPayload.AsSpan(pos, 8), long.MaxValue - 8);
                    BinaryPrimitives.WriteInt64LittleEndian(overflowPayload.AsSpan(pos + 8, 8), 16);
                    patched = true;
                    break;
                }
            }
            Assert.True(patched, "Expected to locate first RecordBatch buffer descriptor");

            Assert.ThrowsAny<Exception>(() =>
            {
                var r = new SequenceReader<byte>(new ReadOnlySequence<byte>(overflowPayload));
                var des = new EventBatchDeserializer(tracker);
                des.DeserializeBatch(ref r);
            });
            Assert.Equal(0L, tracker.OutstandingBytes);

            // 3. Subsequent valid deserialize on the same pooled ColumnStoreSerializer succeeds with 0 leaks.
            var rValid = new SequenceReader<byte>(new ReadOnlySequence<byte>(validPayload));
            using (var recovered = colSerializer.Deserialize(ref rValid))
            {
                AssertAllEightLeafTypesMatch(recovered.Data, 32);
            }
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void RentPooledColumnDisposeContainerAndDropColumn(ColumnStoreSerializer serializer, byte[] payload, WrappedSlabTracker tracker)
        {
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            var container = serializer.Deserialize(ref reader);
            var rentedCol = (Column)container.Data.Columns[0];
            rentedCol.Rent(1);
            container.Dispose();
            Assert.True(tracker.OutstandingBytes > 0);
            GC.KeepAlive(rentedCol);
        }

        [Fact]
        public void ExternallyRentedPooledColumn_DroppedAfterContainerDispose_ReclaimsNativeMemoryViaFinalizer()
        {
            byte[] payload = SerializeAllEightLeafTypes(40, GlobalMemoryManager.Instance);
            var tracker = new WrappedSlabTracker(supportsSlab: true);
            var serializer = new ColumnStoreSerializer(8, tracker);

            RentPooledColumnDisposeContainerAndDropColumn(serializer, payload, tracker);

            for (int i = 0; i < 3; i++)
            {
                GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
                GC.WaitForPendingFinalizers();
            }

            Assert.Equal(0L, tracker.OutstandingBytes);
        }
    }
}
