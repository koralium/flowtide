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
using FlowtideDotNet.Core.ColumnStore.Utils;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public sealed class ColumnAppendGatheredTests
    {
        private sealed class TrackingAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner = GlobalMemoryManager.Instance;
            private long _bytes;
            public long AllocatedBytes => Volatile.Read(ref _bytes);

            public System.Buffers.IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public System.Buffers.IMemoryOwner<byte> Realloc(System.Buffers.IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
            public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);

            public FlowtideMemory AllocateMemory(int size)
            {
                var mem = _inner.AllocateMemory(size);
                Interlocked.Add(ref _bytes, mem.Length);
                return mem;
            }

            public void Free(ref FlowtideMemory memory)
            {
                int len = memory.Length;
                _inner.Free(ref memory);
                Interlocked.Add(ref _bytes, -len);
            }

            public void Realloc(ref FlowtideMemory memory, int size)
            {
                int oldLen = memory.Length;
                _inner.Realloc(ref memory, size);
                Interlocked.Add(ref _bytes, memory.Length - oldLen);
            }
        }

        [Fact]
        public void AppendGathered_AllPrimitiveTypesNonEmptyDestAndWidening_ExactAndZeroLeaks()
        {
            var alloc = new TrackingAllocator();
            using var b0Int = Column.Create(alloc);
            using var b1Int = Column.Create(alloc);
            using var b0Dbl = Column.Create(alloc);
            using var b1Dbl = Column.Create(alloc);
            using var b0Dec = Column.Create(alloc);
            using var b1Dec = Column.Create(alloc);
            using var b0Ts = Column.Create(alloc);
            using var b1Ts = Column.Create(alloc);
            using var b0Bool = Column.Create(alloc);
            using var b1Bool = Column.Create(alloc);
            using var b0Bin = Column.Create(alloc);
            using var b1Bin = Column.Create(alloc);
            using var b0Str = Column.Create(alloc);
            using var b1Str = Column.Create(alloc);

            // b0Int stays 1-byte width, b1Int widens to 8-byte width.
            for (int i = 0; i < 40; i++)
            {
                b0Int.Add(new Int64Value(i));
                b1Int.Add(new Int64Value(1_000_000_000_000L + i));
                b0Dbl.Add(new DoubleValue(i * 0.5));
                b1Dbl.Add(new DoubleValue(-i * 1.25));
                b0Dec.Add(new DecimalValue(i * 1.5m));
                b1Dec.Add(new DecimalValue(-i * 2.75m));
                b0Ts.Add(new TimestampTzValue(1000L + i, (short)(i % 30)));
                b1Ts.Add(new TimestampTzValue(9000L + i, (short)-(i % 30)));
                b0Bool.Add(new BoolValue((i & 1) == 0));
                b1Bool.Add(new BoolValue((i % 3) == 0));
                b0Bin.Add(new BinaryValue(i == 0 ? Array.Empty<byte>() : new byte[] { (byte)i, (byte)(i + 1) }));
                b1Bin.Add(new BinaryValue(new byte[] { (byte)(255 - i) }));
                b0Str.Add(new StringValue(i == 0 ? "" : $"s0_{i}"));
                b1Str.Add(new StringValue($"s1_{i}"));
            }

            var batches = new[]
            {
                new EventBatchData(new IColumn[] { b0Int, b0Dbl, b0Dec, b0Ts, b0Bool, b0Bin, b0Str }),
                new EventBatchData(new IColumn[] { b1Int, b1Dbl, b1Dec, b1Ts, b1Bool, b1Bin, b1Str })
            };

            // Pre-populate destinations with 5 rows (oldCount % 32 != 0 for BoolColumn!).
            var dests = new Column[7];
            for (int c = 0; c < 7; c++) dests[c] = Column.Create(alloc);
            try
            {
                for (int i = 0; i < 5; i++)
                {
                    dests[0].Add(new Int64Value(i));
                    dests[1].Add(new DoubleValue(i));
                    dests[2].Add(new DecimalValue(i));
                    dests[3].Add(new TimestampTzValue(i, 0));
                    dests[4].Add(new BoolValue((i & 1) == 1));
                    dests[5].Add(new BinaryValue(new byte[] { (byte)i }));
                    dests[6].Add(new StringValue($"pre_{i}"));
                }

                var batchIds = new int[80];
                var rowIndices = new int[80];
                for (int i = 0; i < 40; i++)
                {
                    batchIds[2 * i] = 0;
                    rowIndices[2 * i] = i;
                    batchIds[2 * i + 1] = 1;
                    rowIndices[2 * i + 1] = 39 - i;
                }

                for (int c = 0; c < 7; c++)
                {
                    dests[c].AppendGatheredFromBatches(batches, c, batchIds, rowIndices);
                    Assert.Equal(85, dests[c].Count);
                }

                var dv = new DataValueContainer();
                // Verify all 5 pre-existing rows across all 7 columns.
                for (int i = 0; i < 5; i++)
                {
                    dests[0].GetValueAt(i, dv, default); Assert.Equal(i, dv.AsLong);
                    dests[1].GetValueAt(i, dv, default); Assert.Equal((double)i, dv.AsDouble);
                    dests[2].GetValueAt(i, dv, default); Assert.Equal((decimal)i, dv.AsDecimal);
                    dests[3].GetValueAt(i, dv, default); Assert.Equal(new TimestampTzValue(i, 0), dv.AsTimestamp);
                    dests[4].GetValueAt(i, dv, default); Assert.Equal((i & 1) == 1, dv.AsBool);
                    dests[5].GetValueAt(i, dv, default); Assert.Equal(new byte[] { (byte)i }, dv.AsBinary.ToArray());
                    dests[6].GetValueAt(i, dv, default); Assert.Equal($"pre_{i}", dv.AsString.ToString());
                }
                // Verify all 80 gathered rows (both even and odd) across all 7 columns.
                for (int i = 0; i < 40; i++)
                {
                    int even = 5 + 2 * i;
                    int odd = 5 + 2 * i + 1;
                    int rev = 39 - i;

                    dests[0].GetValueAt(even, dv, default); Assert.Equal(i, dv.AsLong);
                    dests[0].GetValueAt(odd, dv, default); Assert.Equal(1_000_000_000_000L + rev, dv.AsLong);

                    dests[1].GetValueAt(even, dv, default); Assert.Equal(i * 0.5, dv.AsDouble);
                    dests[1].GetValueAt(odd, dv, default); Assert.Equal(-rev * 1.25, dv.AsDouble);

                    dests[2].GetValueAt(even, dv, default); Assert.Equal(i * 1.5m, dv.AsDecimal);
                    dests[2].GetValueAt(odd, dv, default); Assert.Equal(-rev * 2.75m, dv.AsDecimal);

                    dests[3].GetValueAt(even, dv, default); Assert.Equal(new TimestampTzValue(1000L + i, (short)(i % 30)), dv.AsTimestamp);
                    dests[3].GetValueAt(odd, dv, default); Assert.Equal(new TimestampTzValue(9000L + rev, (short)-(rev % 30)), dv.AsTimestamp);

                    dests[4].GetValueAt(even, dv, default); Assert.Equal((i & 1) == 0, dv.AsBool);
                    dests[4].GetValueAt(odd, dv, default); Assert.Equal((rev % 3) == 0, dv.AsBool);

                    dests[5].GetValueAt(even, dv, default);
                    Assert.Equal(i == 0 ? Array.Empty<byte>() : new byte[] { (byte)i, (byte)(i + 1) }, dv.AsBinary.ToArray());
                    dests[5].GetValueAt(odd, dv, default);
                    Assert.Equal(new byte[] { (byte)(255 - rev) }, dv.AsBinary.ToArray());

                    dests[6].GetValueAt(even, dv, default); Assert.Equal(i == 0 ? "" : $"s0_{i}", dv.AsString.ToString());
                    dests[6].GetValueAt(odd, dv, default); Assert.Equal($"s1_{rev}", dv.AsString.ToString());
                }
            }
            finally
            {
                for (int c = 0; c < 7; c++) dests[c].Dispose();
            }

            b0Int.Dispose(); b1Int.Dispose();
            b0Dbl.Dispose(); b1Dbl.Dispose();
            b0Dec.Dispose(); b1Dec.Dispose();
            b0Ts.Dispose(); b1Ts.Dispose();
            b0Bool.Dispose(); b1Bool.Dispose();
            b0Bin.Dispose(); b1Bin.Dispose();
            b0Str.Dispose(); b1Str.Dispose();
            Assert.Equal(0L, alloc.AllocatedBytes);
        }

        [Fact]
        public void AppendGathered_SelfAliasingForcingReallocAndMixedDirectWithOffsetAndEmptyNullPtr_Safe()
        {
            var alloc = new TrackingAllocator();
            using var dst = Column.Create(alloc);
            for (int i = 0; i < 70; i++) dst.Add(new Int64Value(i * 10));

            // Self-aliasing: gather 100 rows (> initial 64/128 buffer) to guarantee Realloc relocation (F25).
            var selfBatches = new[] { new EventBatchData(new IColumn[] { dst }) };
            var selfBatchIds = new int[100];
            var selfRowIdx = Enumerable.Range(0, 100).Select(i => 69 - (i % 70)).ToArray();
            dst.AppendGatheredFromBatches(selfBatches, 0, selfBatchIds, selfRowIdx);
            Assert.Equal(170, dst.Count);
            var dv = new DataValueContainer();
            for (int i = 0; i < 100; i++)
            {
                dst.GetValueAt(70 + i, dv, default);
                Assert.Equal((69 - (i % 70)) * 10L, dv.AsLong);
            }

            // Mixed plain Column (batch 0) + ColumnWithOffset containing -1 null offset (batch 1).
            using var offs = new PrimitiveList<int>(alloc);
            offs.Add(0);
            offs.Add(ColumnWithOffset.NullValueIndex);
            offs.Add(2);
            var view = new ColumnWithOffset(dst, offs);
            Assert.True(view.HasNullOffsets_ReadOnly());

            using var outCol = Column.Create(alloc);
            var mixedBatches = new[]
            {
                new EventBatchData(new IColumn[] { dst }),
                new EventBatchData(new IColumn[] { view })
            };
            outCol.AppendGatheredFromBatches(mixedBatches, 0, new[] { 0, 1, 1 }, new[] { 1, 1, 2 });
            Assert.Equal(3, outCol.Count);
            outCol.GetValueAt(0, dv, default); Assert.Equal(10, dv.AsLong);
            outCol.GetValueAt(1, dv, default); Assert.True(dv.IsNull);
            outCol.GetValueAt(2, dv, default); Assert.Equal(20, dv.AsLong);

            // Empty IntegerColumn with elementSize == 8 and ptr == null (pre-sized with TotalRows == 0) MUST return false (F25).
            using var emptyInt = new Column(alloc, new ColumnSizeInfo { DataType = ArrowTypeId.Int64, BitWidth = 64, TotalRows = 0 });
            unsafe
            {
                Assert.False(emptyInt.TryGetNonNullIntegerPointer_Unsafe(out void* ptr, out byte elemSize));
                Assert.True(ptr == null && elemSize == 0);
            }
        }

        [Fact]
        public void AppendGathered_SpanLengthMismatchAndOverflowRejectedSafely()
        {
            var alloc = new TrackingAllocator();
            var decCol = new DecimalColumn(alloc);
            try
            {
                Assert.Throws<ArgumentException>(() =>
                    decCol.AppendGathered(new nint[] { 0 }, new[] { 0, 0 }, new[] { 0 }, alloc));
            }
            finally { decCol.Dispose(alloc); }

            var tsCol = new TimestampTzColumn(alloc);
            try
            {
                Assert.Throws<ArgumentException>(() =>
                    tsCol.AppendGathered(new nint[] { 0 }, new[] { 0, 0 }, new[] { 0 }, alloc));
            }
            finally { tsCol.Dispose(alloc); }

            var boolCol = new BoolColumn(alloc);
            try
            {
                Assert.Throws<ArgumentException>(() =>
                    boolCol.AppendGathered(new nint[] { 0 }, new[] { 0, 0 }, new[] { 0 }, alloc));
            }
            finally { boolCol.Dispose(alloc); }

            var dblCol = new DoubleColumn(alloc);
            try
            {
                Assert.Throws<ArgumentException>(() =>
                    dblCol.AppendGathered(new nint[] { 0 }, new[] { 0, 0 }, new[] { 0 }, alloc));
                Assert.Equal(0, dblCol.Count);
            }
            finally { dblCol.Dispose(alloc); }

            var intList = new IntegerList((byte)8);
            try
            {
                Assert.Throws<ArgumentException>(() =>
                    intList.AppendGathered(new nint[] { 0 }, new byte[] { 8 }, 8, new[] { 0, 0 }, new[] { 0 }, alloc));
                Assert.Equal(0, intList.Count);
            }
            finally { intList.Dispose(alloc); }

            using (var col = Column.Create(alloc))
            {
                Assert.Throws<ArgumentException>(() =>
                    col.AppendGatheredFromBatches(Array.Empty<EventBatchData>(), 0, new[] { 0, 0 }, new[] { 0 }));
            }

            // BinaryList overflow guard: crafted offsets claiming 0x5000_0000 bytes x 2 must throw OverflowException (F8).
            var binList = new BinaryList(alloc);
            try
            {
                unsafe
                {
                    int* fakeOffs = stackalloc int[2];
                    fakeOffs[0] = 0;
                    fakeOffs[1] = 0x5000_0000;
                    nint[] dataPtrs = { 0 };
                    nint[] offPtrs = { (nint)fakeOffs };
                    Assert.Throws<OverflowException>(() =>
                        binList.AppendGathered(dataPtrs, offPtrs, new[] { 0, 0 }, new[] { 0, 0 }, alloc));
                }
            }
            finally
            {
                binList.Dispose(alloc);
            }
            Assert.Equal(0L, alloc.AllocatedBytes);
        }

        [Fact]
        public void AppendGatheredFromBatches_EmptyColumnWithOffset_MustNotBypassIndirection()
        {
            var alloc = new TrackingAllocator();
            using var inner = Column.Create(alloc);
            inner.Add(new Int64Value(42));
            using var emptyOffsets = new PrimitiveList<int>(alloc);
            var emptyView = new ColumnWithOffset(inner, emptyOffsets);
            Assert.Equal(0, emptyView.Count);

            using var dst = Column.Create(alloc);
            var batches = new[] { new EventBatchData(new IColumn[] { emptyView }) };

            Assert.ThrowsAny<Exception>(() =>
                dst.AppendGatheredFromBatches(batches, 0, new[] { 0 }, new[] { 0 }));
        }

        [Fact]
        public void AppendGathered_OutOfRangeBatchId_DoesNotLeaveCorruptedCount()
        {
            var alloc = new TrackingAllocator();
            var src = new DoubleColumn(alloc);
            var dst = new DoubleColumn(alloc);
            try
            {
                src.Add(new DoubleValue(1.5), alloc);
                dst.Add(new DoubleValue(2.5), alloc);
                dst.Add(new DoubleValue(3.5), alloc);

                unsafe
                {
                    nint[] ptrs = { (nint)src.GetRawPointer_Unsafe() };
                    Assert.Throws<IndexOutOfRangeException>(() =>
                        dst.AppendGathered(ptrs, new[] { 0, 99 }, new[] { 0, 0 }, alloc));
                }

                // Count must not be left incremented with uninitialized native memory after a failed gather.
                Assert.Equal(2, dst.Count);
            }
            finally
            {
                src.Dispose(alloc);
                dst.Dispose(alloc);
            }
            Assert.Equal(0L, alloc.AllocatedBytes);
        }

        [Fact]
        public void AppendGatheredFromBatches_Over256BatchesAndMinimalIntWidth()
        {
            // F8 + F27: >256 batches exercises ArrayPool paths, and unreferenced 8-byte Int64 batch must not widen 1-byte output.
            var alloc = new TrackingAllocator();
            const int batchCount = 270;
            var batches = new EventBatchData[batchCount];
            try
            {
                for (int b = 0; b < batchCount; b++)
                {
                    var c = Column.Create(alloc);
                    c.Add(new Int64Value(b == batchCount - 1 ? (1L << 40) : (b % 100)));
                    batches[b] = new EventBatchData(new IColumn[] { c });
                }

                // Gather from batches 0..268 only (all 1-byte ints); batch 269 (8-byte) is unreferenced.
                int pickCount = batchCount - 1;
                var bIds = Enumerable.Range(0, pickCount).ToArray();
                var rIds = new int[pickCount];
                using var dst = Column.Create(alloc);
                long fallbackBefore = Column.GatherFallbackCallsForTests;
                dst.AppendGatheredFromBatches(batches, 0, bIds, rIds);
                Assert.Equal(fallbackBefore, Column.GatherFallbackCallsForTests);
                Assert.Equal(pickCount, dst.Count);

                unsafe
                {
                    Assert.True(dst.TryGetNonNullIntegerPointer_Unsafe(out _, out byte elemSize));
                    Assert.Equal((byte)1, elemSize);
                }

                var dv = new DataValueContainer();
                for (int i = 0; i < pickCount; i++)
                {
                    dst.GetValueAt(i, dv, default);
                    Assert.Equal(i % 100, dv.AsLong);
                }
            }
            finally
            {
                for (int b = 0; b < batchCount; b++)
                {
                    batches[b]?.Dispose();
                }
            }
            Assert.Equal(0L, alloc.AllocatedBytes);
        }

        [Fact]
        public void AppendGatheredFromBatches_AllSevenTypedFastPathsExecuteWithoutFallbackAndNullableUsesFallback()
        {
            // F27: prove every typed non-null gather fast path actually executes (GatherFallbackCallsForTests unchanged),
            // while a nullable source column takes the general fallback path.
            var alloc = new TrackingAllocator();
            var b0Cols = new IColumn[]
            {
                Column.Create(alloc), Column.Create(alloc), Column.Create(alloc),
                Column.Create(alloc), Column.Create(alloc), Column.Create(alloc),
                Column.Create(alloc), Column.Create(alloc)
            };
            var b1Cols = new IColumn[]
            {
                Column.Create(alloc), Column.Create(alloc), Column.Create(alloc),
                Column.Create(alloc), Column.Create(alloc), Column.Create(alloc),
                Column.Create(alloc), Column.Create(alloc)
            };
            var batches = new[] { new EventBatchData(b0Cols), new EventBatchData(b1Cols) };
            try
            {
                for (int i = 0; i < 4; i++)
                {
                    b0Cols[0].Add(new Int64Value(i));
                    b1Cols[0].Add(new Int64Value(100 + i));
                    b0Cols[1].Add(new StringValue($"s0_{i}"));
                    b1Cols[1].Add(new StringValue($"s1_{i}"));
                    b0Cols[2].Add(new BinaryValue(new byte[] { (byte)i, 1 }));
                    b1Cols[2].Add(new BinaryValue(new byte[] { (byte)i, 2 }));
                    b0Cols[3].Add(new DoubleValue(i + 0.5));
                    b1Cols[3].Add(new DoubleValue(10.5 + i));
                    b0Cols[4].Add(new DecimalValue(1.25m + i));
                    b1Cols[4].Add(new DecimalValue(20.75m + i));
                    b0Cols[5].Add(new TimestampTzValue(1000L + i, 0));
                    b1Cols[5].Add(new TimestampTzValue(2000L + i, 0));
                    b0Cols[6].Add(new BoolValue((i & 1) == 0));
                    b1Cols[6].Add(new BoolValue((i & 1) != 0));
                    if (i == 0) b0Cols[7].Add(NullValue.Instance);
                    else b0Cols[7].Add(new Int64Value(i));
                    b1Cols[7].Add(new Int64Value(10 + i));
                }

                int[] bIds = { 0, 1, 0, 1, 1, 0 };
                int[] rIds = { 0, 1, 2, 3, 0, 3 };

                for (int colIdx = 0; colIdx < 7; colIdx++)
                {
                    using var dst = Column.Create(alloc);
                    long fbBefore = Column.GatherFallbackCallsForTests;
                    dst.AppendGatheredFromBatches(batches, colIdx, bIds, rIds);
                    Assert.Equal(fbBefore, Column.GatherFallbackCallsForTests);
                    Assert.Equal(bIds.Length, dst.Count);
                }

                using (var nullableDst = Column.Create(alloc))
                {
                    long fbBefore = Column.GatherFallbackCallsForTests;
                    nullableDst.AppendGatheredFromBatches(batches, 7, bIds, rIds);
                    Assert.True(Column.GatherFallbackCallsForTests > fbBefore,
                        "Expected nullable column gather to take the general fallback path.");
                    Assert.Equal(bIds.Length, nullableDst.Count);
                    Assert.Equal(ArrowTypeId.Null, nullableDst.GetTypeAt(0, default));
                }
            }
            finally
            {
                batches[0].Dispose();
                batches[1].Dispose();
            }
            Assert.Equal(0L, alloc.AllocatedBytes);
        }
    }
}
