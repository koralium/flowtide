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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public sealed class PreSizedNWaySplitTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), $"ft_b2_{Guid.NewGuid():N}");

        public Task InitializeAsync()
        {
            Directory.CreateDirectory(_directory);
            return Task.CompletedTask;
        }

        public Task DisposeAsync()
        {
            if (Directory.Exists(_directory))
            {
                try { Directory.Delete(_directory, recursive: true); } catch { }
            }
            return Task.CompletedTask;
        }

        private sealed class TrackingSlabAllocator : IMemoryAllocator
        {
            private sealed class DefaultSlabDelegate(TrackingSlabAllocator parent, bool supportsSlab) : IMemoryAllocator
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

            public TrackingSlabAllocator(bool supportsSlab = true, bool poisonSlabs = false)
            {
                _supportsSlab = supportsSlab;
                _poisonSlabs = poisonSlabs;
                _slabDelegate = new DefaultSlabDelegate(this, supportsSlab);
            }

            public Func<int, Exception?>? OnAllocateSlab { get; set; }
            public int ShortenNextSlabByBytes { get; set; }
            public bool ThrowOnNextReleaseSlab { get; set; }
            public int LastRequestedSlabBodyLength { get; private set; }
            public nint LastSlabDataPtr { get; private set; }
            public int LastSlabDataLength { get; private set; }

            public bool SupportsSlab => _supportsSlab;
            public long AllocatedBytes => Interlocked.Read(ref _allocatedBytes);
            public long FreedBytes => Interlocked.Read(ref _freedBytes);
            public long OutstandingBytes => AllocatedBytes - FreedBytes;
            public int AllocationEvents => Volatile.Read(ref _allocationEvents);
            public int FreeEvents => Volatile.Read(ref _freeEvents);
            public int SlabAllocations => Volatile.Read(ref _slabAllocations);

            public void ResetCounts()
            {
                Interlocked.Exchange(ref _allocationEvents, 0);
                Interlocked.Exchange(ref _freeEvents, 0);
                Interlocked.Exchange(ref _slabAllocations, 0);
            }

            public unsafe FlowtideMemorySlab AllocateSlab(int bodyLength)
            {
                LastRequestedSlabBodyLength = bodyLength;
                var ex = OnAllocateSlab?.Invoke(bodyLength);
                if (ex != null)
                {
                    throw ex;
                }
                int actualLength = bodyLength;
                if (ShortenNextSlabByBytes > 0)
                {
                    actualLength = Math.Max(64, bodyLength - ShortenNextSlabByBytes);
                    ShortenNextSlabByBytes = 0;
                }
                Interlocked.Increment(ref _slabAllocations);
                var slab = _slabDelegate.AllocateSlab(actualLength);
                if (_poisonSlabs)
                {
                    slab.DataSpan.Fill(0xFF);
                }
                LastSlabDataPtr = (nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(slab.DataSpan));
                LastSlabDataLength = slab.DataSpan.Length;
                return slab;
            }

            public void ReleaseSlab(ref FlowtideMemorySlab slab)
            {
                _slabDelegate.ReleaseSlab(ref slab);
                if (ThrowOnNextReleaseSlab)
                {
                    ThrowOnNextReleaseSlab = false;
                    throw new InvalidOperationException("Injected ReleaseSlab failure.");
                }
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

        private readonly record struct RecordedSplitCall(int SourceStart, int SourceLength, int IncomingCount, int MaxPageSize);

        private sealed class InterceptingKeySerializer : IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>
        {
            private readonly ColumnStoreSerializer _inner;
            private readonly ColumnStoreSerializer _emptyInner;
            private int _createForSplitCalls;
            private int _createEmptyCalls;

            public InterceptingKeySerializer(ColumnStoreSerializer inner, ColumnStoreSerializer? emptyInner = null)
            {
                _inner = inner;
                _emptyInner = emptyInner ?? inner;
            }

            public int CreateForSplitCalls => Volatile.Read(ref _createForSplitCalls);
            public int CreateEmptyCalls => Volatile.Read(ref _createEmptyCalls);
            public int ThrowOnSplitCallNumber { get; set; }
            public List<RecordedSplitCall> RecordedSplits { get; } = new();

            public ColumnKeyStorageContainer CreateEmpty()
            {
                Interlocked.Increment(ref _createEmptyCalls);
                return _emptyInner.CreateEmpty();
            }

            public ColumnKeyStorageContainer CreateForSplit(
                ColumnKeyStorageContainer sourceLeaf,
                int sourceStart,
                int sourceLength,
                ColumnRowReference[] incomingKeys,
                ReadOnlySpan<int> incomingKeyIndices,
                int maxPageSize)
            {
                int call = Interlocked.Increment(ref _createForSplitCalls);
                lock (RecordedSplits)
                {
                    RecordedSplits.Add(new RecordedSplitCall(sourceStart, sourceLength, incomingKeyIndices.Length, maxPageSize));
                }
                if (ThrowOnSplitCallNumber > 0 && call == ThrowOnSplitCallNumber)
                {
                    throw new InvalidOperationException($"Injected CreateForSplit failure on call {call}.");
                }
                return _inner.CreateForSplit(sourceLeaf, sourceStart, sourceLength, incomingKeys, incomingKeyIndices, maxPageSize);
            }

            public ColumnKeyStorageContainer Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);
            public void Serialize(in IBufferWriter<byte> writer, in ColumnKeyStorageContainer values) => _inner.Serialize(in writer, in values);
            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);
            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => _inner.InitializeAsync(context);
        }

        private readonly struct UpsertIntMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                int running = 0;
                for (int i = 0; i < indices.Length; i++)
                {
                    var key = keys[indices[i]];
                    int rowBytes = sizeof(int);
                    for (int c = 0; c < key.referenceBatch.Columns.Count; c++)
                    {
                        rowBytes += key.referenceBatch.Columns[c].GetByteSize(key.RowIndex, key.RowIndex);
                    }
                    running += rowBytes;
                    sizes[i] = running;
                }
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            {
                if (exists)
                {
                    incomingData += existingData;
                }
                return GenericWriteOperation.Upsert;
            }
        }

        [StructLayout(LayoutKind.Sequential, Size = 128)]
        private struct WideValue128
        {
            public long Tag;
        }

        private readonly struct UpsertWide128Mutator : IRowMutator<ColumnRowReference, WideValue128>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                int running = 0;
                for (int i = 0; i < indices.Length; i++)
                {
                    var key = keys[indices[i]];
                    int rowBytes = Unsafe.SizeOf<WideValue128>();
                    for (int c = 0; c < key.referenceBatch.Columns.Count; c++)
                    {
                        rowBytes += key.referenceBatch.Columns[c].GetByteSize(key.RowIndex, key.RowIndex);
                    }
                    running += rowBytes;
                    sizes[i] = running;
                }
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in WideValue128 existingData, ref WideValue128 incomingData, int sortedIndex)
            {
                return GenericWriteOperation.Upsert;
            }
        }

        private static Column[] BuildAllEightColumns(IMemoryAllocator alloc, int rowCount, bool includeNulls, bool wideInts, int seedOffset)
        {
            var cols = new Column[8];
            for (int c = 0; c < 8; c++)
            {
                cols[c] = Column.Create(alloc);
            }
            for (int r = 0; r < rowCount; r++)
            {
                int idx = seedOffset + r;
                bool isNull = includeNulls && (r % 5 == 0);
                if (isNull)
                {
                    for (int c = 0; c < 8; c++)
                    {
                        cols[c].Add(NullValue.Instance);
                    }
                    continue;
                }
                long intVal = wideInts ? (1L << 40) + idx : (idx % 100);
                cols[0].Add(new Int64Value(intVal));
                cols[1].Add(new StringValue($"str_{idx:D4}_{new string((char)('a' + (idx % 26)), (idx % 17) + 3)}"));
                cols[2].Add(new BinaryValue(new byte[] { (byte)(idx & 0xFF), (byte)((idx >> 8) & 0xFF), 0xAA, 0x55 }));
                cols[3].Add(new DoubleValue(idx * 1.25));
                cols[4].Add(new DecimalValue(idx * 0.5m));
                cols[5].Add(new TimestampTzValue(1_700_000_000_000L + idx * 1000L, 60));
                cols[6].Add(new RowRefValue((ulong)(10_000 + idx)));
                cols[7].Add(new BoolValue((idx & 1) == 0));
            }
            return cols;
        }

        private static ColumnKeyStorageContainer BuildContainerFromBatch(ColumnStoreSerializer serializer, EventBatchData batch, int count)
        {
            var container = serializer.CreateEmpty();
            for (int r = 0; r < count; r++)
            {
                container.Add(new ColumnRowReference { referenceBatch = batch, RowIndex = r });
            }
            return container;
        }

        private static Column CreateIntColumn(IMemoryAllocator alloc, params long[] values)
        {
            var col = Column.Create(alloc);
            for (int i = 0; i < values.Length; i++)
            {
                col.Add(new Int64Value(values[i]));
            }
            return col;
        }

        private static void AssertContainersValueEqual(ColumnKeyStorageContainer expected, ColumnKeyStorageContainer actual, int columnCount)
        {
            Assert.Equal(expected.Count, actual.Count);
            var expectedDv = new DataValueContainer();
            var actualDv = new DataValueContainer();
            for (int r = 0; r < expected.Count; r++)
            {
                for (int c = 0; c < columnCount; c++)
                {
                    expected.Data.Columns[c].GetValueAt(r, expectedDv, default);
                    actual.Data.Columns[c].GetValueAt(r, actualDv, default);
                    Assert.Equal(expectedDv.IsNull, actualDv.IsNull);
                    Assert.Equal(expectedDv.Type, actualDv.Type);
                    if (expectedDv.IsNull)
                    {
                        continue;
                    }
                    Assert.Equal(0, FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(expectedDv, actualDv));
                    switch (expectedDv.Type)
                    {
                        case ArrowTypeId.Int64:
                        case ArrowTypeId.RowRef:
                            Assert.Equal(expectedDv.AsLong, actualDv.AsLong);
                            break;
                        case ArrowTypeId.String:
                            Assert.Equal(expectedDv.AsString.ToString(), actualDv.AsString.ToString());
                            break;
                        case ArrowTypeId.Binary:
                            Assert.Equal(expectedDv.AsBinary.ToArray(), actualDv.AsBinary.ToArray());
                            break;
                        case ArrowTypeId.Double:
                            Assert.Equal(expectedDv.AsDouble, actualDv.AsDouble);
                            break;
                        case ArrowTypeId.Decimal128:
                            Assert.Equal(expectedDv.AsDecimal, actualDv.AsDecimal);
                            break;
                        case ArrowTypeId.Timestamp:
                            Assert.Equal(expectedDv.AsTimestamp, actualDv.AsTimestamp);
                            break;
                        case ArrowTypeId.Boolean:
                            Assert.Equal(expectedDv.AsBool, actualDv.AsBool);
                            break;
                    }
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void CreateForSplit_AllEightLeafTypes_SingleSlab_ZeroRealloc_RoundTrip_AndPoolReuse(bool includeNulls)
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var serializer = new ColumnStoreSerializer(8, alloc);
            var oracleSerializer = new ColumnStoreSerializer(8, alloc);
            var roundTripSerializer = new ColumnStoreSerializer(8, alloc);

            using var srcBatch = new EventBatchData(BuildAllEightColumns(alloc, 40, includeNulls, wideInts: false, seedOffset: 0));
            using var incBatch = new EventBatchData(BuildAllEightColumns(alloc, 20, includeNulls, wideInts: true, seedOffset: 100));
            using var sourceLeaf = BuildContainerFromBatch(oracleSerializer, srcBatch, 40);

            var incomingKeys = new ColumnRowReference[20];
            var incomingIndices = new int[20];
            var targetPositions = new int[20];
            var lookupBuf = new int[20];
            for (int i = 0; i < 20; i++)
            {
                incomingKeys[i] = new ColumnRowReference { referenceBatch = incBatch, RowIndex = i };
                incomingIndices[i] = i;
                targetPositions[i] = Math.Min(i, 20);
            }

            // Build independent oracle via CreateEmpty() + AddRangeFrom + InsertFrom.
            using var expectedFirst = oracleSerializer.CreateEmpty();
            expectedFirst.AddRangeFrom(sourceLeaf, 20, 20);
            expectedFirst.InsertFrom(incomingKeys, incomingIndices, targetPositions, lookupBuf);

            IColumn[] firstOuterShells = new IColumn[8];
            IDataColumn[] firstInnerShells = new IDataColumn[8];

            alloc.ResetCounts();
            using (var splitLeaf = serializer.CreateForSplit(sourceLeaf, 20, 20, incomingKeys, incomingIndices, maxPageSize: 32768))
            {
                Assert.Equal(1, alloc.SlabAllocations);
                Assert.Equal(1, alloc.AllocationEvents);

                // Copy 20 source rows (8-bit ints promoted into 64-bit slab) + insert 20 incoming rows with zero reallocs.
                splitLeaf.AddRangeFrom(sourceLeaf, 20, 20);
                splitLeaf.InsertFrom(incomingKeys, incomingIndices, targetPositions, lookupBuf);

                Assert.Equal(40, splitLeaf.Count);
                Assert.Equal(1, alloc.SlabAllocations);
                Assert.Equal(1, alloc.AllocationEvents);

                // Compare splitLeaf cell-by-cell against the independent CreateEmpty oracle.
                AssertContainersValueEqual(expectedFirst, splitLeaf, 8);

                // Verify round-trip serialization against the independent oracle (non-circular).
                var writer = new ArrayBufferWriter<byte>();
                roundTripSerializer.Serialize(writer, splitLeaf);
                var seq = new ReadOnlySequence<byte>(writer.WrittenMemory);
                var reader = new SequenceReader<byte>(seq);
                using var roundTripped = roundTripSerializer.Deserialize(ref reader);
                AssertContainersValueEqual(expectedFirst, roundTripped, 8);

                for (int c = 0; c < 8; c++)
                {
                    firstOuterShells[c] = splitLeaf.Data.Columns[c];
                    firstInnerShells[c] = splitLeaf.Data.Columns[c].DataColumn;
                }
            }

            // Independent oracle for the reused split leaf.
            using var expectedReused = oracleSerializer.CreateEmpty();
            expectedReused.AddRangeFrom(sourceLeaf, 0, 20);
            expectedReused.InsertFrom(incomingKeys, incomingIndices.AsSpan(0, 10), targetPositions.AsSpan(0, 10), lookupBuf.AsSpan(0, 10));

            // Second CreateForSplit on the isolated serializer must reuse the exact outer Column and inner IDataColumn shells.
            alloc.ResetCounts();
            using (var reusedLeaf = serializer.CreateForSplit(sourceLeaf, 0, 20, incomingKeys, incomingIndices.AsSpan(0, 10), maxPageSize: 32768))
            {
                Assert.Equal(1, alloc.SlabAllocations);
                Assert.Equal(1, alloc.AllocationEvents);
                for (int c = 0; c < 8; c++)
                {
                    Assert.Same(firstOuterShells[c], reusedLeaf.Data.Columns[c]);
                    Assert.Same(firstInnerShells[c], reusedLeaf.Data.Columns[c].DataColumn);
                }

                reusedLeaf.AddRangeFrom(sourceLeaf, 0, 20);
                reusedLeaf.InsertFrom(incomingKeys, incomingIndices.AsSpan(0, 10), targetPositions.AsSpan(0, 10), lookupBuf.AsSpan(0, 10));
                Assert.Equal(30, reusedLeaf.Count);
                Assert.Equal(1, alloc.AllocationEvents);
                AssertContainersValueEqual(expectedReused, reusedLeaf, 8);
            }

            expectedReused.Dispose();
            expectedFirst.Dispose();
            sourceLeaf.Dispose();
            srcBatch.Dispose();
            incBatch.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void CreateForSplit_CrossTypeShellReuse_ReusesOuterShellAndReplacesInnerDataColumn()
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var serializer = new ColumnStoreSerializer(2, alloc);
            var oracleSerializer = new ColumnStoreSerializer(2, alloc);

            var colsA = new IColumn[] { CreateIntColumn(alloc, 10, 20), Column.Create(alloc) };
            colsA[1].Add(new StringValue("alpha"));
            colsA[1].Add(new StringValue("beta"));
            using var batchA = new EventBatchData(colsA);
            using var leafA = BuildContainerFromBatch(oracleSerializer, batchA, 2);

            var colsB = new IColumn[] { Column.Create(alloc), Column.Create(alloc) };
            colsB[0].Add(new DoubleValue(3.25));
            colsB[0].Add(new DoubleValue(-7.5));
            colsB[1].Add(new BinaryValue(new byte[] { 0x11, 0x22 }));
            colsB[1].Add(new BinaryValue(new byte[] { 0x33, 0x44, 0x55 }));
            using var batchB = new EventBatchData(colsB);
            using var leafB = BuildContainerFromBatch(oracleSerializer, batchB, 2);

            IColumn outer0;
            IColumn outer1;
            IDataColumn inner0;
            IDataColumn inner1;

            using (var splitA = serializer.CreateForSplit(leafA, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768))
            {
                splitA.AddRangeFrom(leafA, 0, 2);
                outer0 = splitA.Data.Columns[0];
                outer1 = splitA.Data.Columns[1];
                inner0 = splitA.Data.Columns[0].DataColumn;
                inner1 = splitA.Data.Columns[1].DataColumn;
            }

            alloc.ResetCounts();
            using (var splitB = serializer.CreateForSplit(leafB, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768))
            {
                Assert.Equal(1, alloc.SlabAllocations);
                Assert.Same(outer0, splitB.Data.Columns[0]);
                Assert.Same(outer1, splitB.Data.Columns[1]);
                Assert.NotSame(inner0, splitB.Data.Columns[0].DataColumn);
                Assert.NotSame(inner1, splitB.Data.Columns[1].DataColumn);

                splitB.AddRangeFrom(leafB, 0, 2);
                Assert.Equal(1, alloc.AllocationEvents);
                AssertContainersValueEqual(leafB, splitB, 2);
            }

            leafB.Dispose();
            batchB.Dispose();
            leafA.Dispose();
            batchA.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void CreateForSplit_SizesStringAndBinaryByRowIndex_AtSmallPageSize()
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var serializer = new ColumnStoreSerializer(3, alloc);

            var srcCols = new IColumn[] { Column.Create(alloc), Column.Create(alloc), Column.Create(alloc) };
            for (int r = 0; r < 4; r++)
            {
                srcCols[0].Add(new Int64Value(r * 10));
                srcCols[1].Add(new StringValue($"src_{r}"));
                srcCols[2].Add(new BinaryValue(new byte[] { (byte)r, 1, 2 }));
            }
            using var srcBatch = new EventBatchData(srcCols);
            using var sourceLeaf = BuildContainerFromBatch(serializer, srcBatch, 4);

            // Disposed batch at keys[0] proves CreateForSplit reads incomingKeys[incomingKeyIndices[0]], never keys[0].
            var staleCols = new IColumn[] { CreateIntColumn(alloc, 999), Column.Create(alloc), Column.Create(alloc) };
            staleCols[1].Add(new StringValue("disposed"));
            staleCols[2].Add(new BinaryValue(new byte[] { 0xDE, 0xAD }));
            var disposedBatch = new EventBatchData(staleCols);
            disposedBatch.Dispose();

            // Key index k reads batch row k + 1, so sizing by key index picks the tiny row before each large one.
            string bigStrA = new string('A', 8192);
            string bigStrB = new string('B', 8192);
            byte[] bigBinA = Enumerable.Repeat((byte)0x31, 4096).ToArray();
            byte[] bigBinB = Enumerable.Repeat((byte)0x42, 4096).ToArray();
            var liveCols = new IColumn[] { Column.Create(alloc), Column.Create(alloc), Column.Create(alloc) };
            liveCols[0].Add(new Int64Value(1));
            liveCols[1].Add(new StringValue("x"));
            liveCols[2].Add(new BinaryValue(new byte[] { 1 }));
            liveCols[0].Add(new Int64Value(2));
            liveCols[1].Add(new StringValue("y"));
            liveCols[2].Add(new BinaryValue(new byte[] { 2 }));
            liveCols[0].Add(new Int64Value(15));
            liveCols[1].Add(new StringValue(bigStrA));
            liveCols[2].Add(new BinaryValue(bigBinA));
            liveCols[0].Add(new Int64Value(25));
            liveCols[1].Add(new StringValue(bigStrB));
            liveCols[2].Add(new BinaryValue(bigBinB));
            using var liveBatch = new EventBatchData(liveCols);

            var keys = new ColumnRowReference[3];
            keys[0] = new ColumnRowReference { referenceBatch = disposedBatch, RowIndex = 0 };
            keys[1] = new ColumnRowReference { referenceBatch = liveBatch, RowIndex = 2 };
            keys[2] = new ColumnRowReference { referenceBatch = liveBatch, RowIndex = 3 };
            int[] indices = { 1, 2 };

            alloc.ResetCounts();
            // Small maxPageSize keeps slots near 1.125x raw so sizing by incomingKeyIndices[j] reallocates.
            using (var splitLeaf = serializer.CreateForSplit(sourceLeaf, 2, 2, keys, indices, maxPageSize: 4096))
            {
                Assert.Equal(1, alloc.SlabAllocations);
                splitLeaf.AddRangeFrom(sourceLeaf, 2, 2);
                splitLeaf.Add(keys[indices[0]]);
                splitLeaf.Add(keys[indices[1]]);
                Assert.Equal(1, alloc.AllocationEvents);
                Assert.Equal(4, splitLeaf.Count);

                var dv = new DataValueContainer();
                splitLeaf.Data.Columns[0].GetValueAt(2, dv, default);
                Assert.Equal(15L, dv.AsLong);
                splitLeaf.Data.Columns[1].GetValueAt(2, dv, default);
                Assert.Equal(bigStrA, dv.AsString.ToString());
                splitLeaf.Data.Columns[2].GetValueAt(2, dv, default);
                Assert.Equal(bigBinA, dv.AsBinary.ToArray());

                splitLeaf.Data.Columns[0].GetValueAt(3, dv, default);
                Assert.Equal(25L, dv.AsLong);
                splitLeaf.Data.Columns[1].GetValueAt(3, dv, default);
                Assert.Equal(bigStrB, dv.AsString.ToString());
                splitLeaf.Data.Columns[2].GetValueAt(3, dv, default);
                Assert.Equal(bigBinB, dv.AsBinary.ToArray());
            }

            // Default keys[0] (referenceBatch == null) also succeeds cleanly.
            keys[0] = default;
            alloc.ResetCounts();
            using (var splitLeaf2 = serializer.CreateForSplit(sourceLeaf, 0, 2, keys, indices, maxPageSize: 4096))
            {
                Assert.Equal(1, alloc.SlabAllocations);
                splitLeaf2.AddRangeFrom(sourceLeaf, 0, 2);
                splitLeaf2.Add(keys[indices[0]]);
                splitLeaf2.Add(keys[indices[1]]);
                Assert.Equal(1, alloc.AllocationEvents);
                Assert.Equal(4, splitLeaf2.Count);
            }

            liveBatch.Dispose();
            sourceLeaf.Dispose();
            srcBatch.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void CreateForSplit_ColumnWithOffset_AllEightTypes_NullAndNonNull_AndSmallPageRowIndexSizing()
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var serializer = new ColumnStoreSerializer(8, alloc);
            var oracleSerializer = new ColumnStoreSerializer(8, alloc);

            // Source leaf has NO nulls across all 8 types so validity allocation relies strictly on ColumnWithOffset nulls.
            using var srcBatch = new EventBatchData(BuildAllEightColumns(alloc, 6, includeNulls: false, wideInts: false, seedOffset: 0));
            using var sourceLeaf = BuildContainerFromBatch(oracleSerializer, srcBatch, 6);

            // Subcase A: ColumnWithOffset with NullValueIndex across ALL 8 types, sparse keys[0] == default,
            // identity keys[1..2], and oversized lookupBuffer (length 8 for 2 inserts).
            var innerCols = BuildAllEightColumns(alloc, 2, includeNulls: false, wideInts: true, seedOffset: 50);
            using var nullOffsets = new PrimitiveList<int>(alloc);
            nullOffsets.Add(0);
            nullOffsets.Add(ColumnWithOffset.NullValueIndex);
            nullOffsets.Add(1);

            var offsetCols = new IColumn[8];
            for (int c = 0; c < 8; c++)
            {
                offsetCols[c] = new ColumnWithOffset(innerCols[c], nullOffsets);
            }
            var incBatchWithNulls = new EventBatchData(offsetCols);
            int slabWithNulls;
            try
            {
                var keys = new[]
                {
                    default(ColumnRowReference),
                    new ColumnRowReference { referenceBatch = incBatchWithNulls, RowIndex = 1 },
                    new ColumnRowReference { referenceBatch = incBatchWithNulls, RowIndex = 2 }
                };
                int[] indices = { 1, 2 };
                int[] targets = { 0, 3 };
                int[] oversizedLookupBuf = new int[8];

                using var expected = oracleSerializer.CreateEmpty();
                expected.AddRangeFrom(sourceLeaf, 3, 3);
                expected.InsertFrom(keys, indices, targets, oversizedLookupBuf);

                alloc.ResetCounts();
                using (var splitLeaf = serializer.CreateForSplit(sourceLeaf, 3, 3, keys, indices, maxPageSize: 32768))
                {
                    slabWithNulls = alloc.LastRequestedSlabBodyLength;
                    Assert.Equal(1, alloc.SlabAllocations);
                    Assert.Equal(1, alloc.AllocationEvents);

                    splitLeaf.AddRangeFrom(sourceLeaf, 3, 3);
                    splitLeaf.InsertFrom(keys, indices, targets, oversizedLookupBuf);
                    Assert.Equal(1, alloc.AllocationEvents);
                    AssertContainersValueEqual(expected, splitLeaf, 8);
                }
            }
            finally
            {
                for (int c = 0; c < 8; c++)
                {
                    innerCols[c].Dispose();
                }
            }

            // Subcase B: ColumnWithOffset WITHOUT null offsets avoids allocating unused validity bitmaps.
            var innerColsNoNull = BuildAllEightColumns(alloc, 2, includeNulls: false, wideInts: true, seedOffset: 60);
            using var nonNullOffsets = new PrimitiveList<int>(alloc);
            nonNullOffsets.Add(0);
            nonNullOffsets.Add(0);
            nonNullOffsets.Add(1);

            var nonNullOffsetCols = new IColumn[8];
            for (int c = 0; c < 8; c++)
            {
                nonNullOffsetCols[c] = new ColumnWithOffset(innerColsNoNull[c], nonNullOffsets);
            }
            var incBatchNoNulls = new EventBatchData(nonNullOffsetCols);
            try
            {
                var keys = new[]
                {
                    default(ColumnRowReference),
                    new ColumnRowReference { referenceBatch = incBatchNoNulls, RowIndex = 1 },
                    new ColumnRowReference { referenceBatch = incBatchNoNulls, RowIndex = 2 }
                };
                int[] indices = { 1, 2 };
                int[] targets = { 0, 3 };
                int[] lookupBuf = new int[4];

                using var expected = oracleSerializer.CreateEmpty();
                expected.AddRangeFrom(sourceLeaf, 3, 3);
                expected.InsertFrom(keys, indices, targets, lookupBuf);

                alloc.ResetCounts();
                using (var splitLeaf = serializer.CreateForSplit(sourceLeaf, 3, 3, keys, indices, maxPageSize: 32768))
                {
                    Assert.Equal(1, alloc.SlabAllocations);
                    // No validity bitmaps allocated for any of the 8 columns.
                    Assert.True(alloc.LastRequestedSlabBodyLength < slabWithNulls);
                    splitLeaf.AddRangeFrom(sourceLeaf, 3, 3);
                    splitLeaf.InsertFrom(keys, indices, targets, lookupBuf);
                    Assert.Equal(1, alloc.AllocationEvents);
                    AssertContainersValueEqual(expected, splitLeaf, 8);
                }
            }
            finally
            {
                for (int c = 0; c < 8; c++)
                {
                    innerColsNoNull[c].Dispose();
                }
            }

            // Subcase C: ColumnWithOffset with non-identity RowIndex at small maxPageSize sizes using mapped inner row.
            var ser3 = new ColumnStoreSerializer(3, alloc);
            var s3Cols = new IColumn[] { CreateIntColumn(alloc, 1, 2), Column.Create(alloc), Column.Create(alloc) };
            s3Cols[1].Add(new StringValue("s0"));
            s3Cols[1].Add(new StringValue("s1"));
            s3Cols[2].Add(new BinaryValue(new byte[] { 1 }));
            s3Cols[2].Add(new BinaryValue(new byte[] { 2 }));
            using var s3Batch = new EventBatchData(s3Cols);
            using var s3Leaf = BuildContainerFromBatch(ser3, s3Batch, 2);

            string bigCwoStr = new string('Q', 8192);
            byte[] bigCwoBin = Enumerable.Repeat((byte)0x5A, 4096).ToArray();
            var cwoInInt = CreateIntColumn(alloc, 10, 20);
            var cwoInStr = Column.Create(alloc);
            cwoInStr.Add(new StringValue("tiny"));
            cwoInStr.Add(new StringValue(bigCwoStr));
            var cwoInBin = Column.Create(alloc);
            cwoInBin.Add(new BinaryValue(new byte[] { 7 }));
            cwoInBin.Add(new BinaryValue(bigCwoBin));
            using var cwoMap = new PrimitiveList<int>(alloc);
            cwoMap.Add(0); // Row 0 -> tiny
            cwoMap.Add(0); // Row 1 -> tiny
            cwoMap.Add(1); // Row 2 -> 8 KiB string / 4 KiB binary
            var cwoBatch = new EventBatchData(new IColumn[]
            {
                new ColumnWithOffset(cwoInInt, cwoMap),
                new ColumnWithOffset(cwoInStr, cwoMap),
                new ColumnWithOffset(cwoInBin, cwoMap)
            });
            try
            {
                var cwoKeys = new[]
                {
                    new ColumnRowReference { referenceBatch = cwoBatch, RowIndex = 2 }
                };
                alloc.ResetCounts();
                using (var splitCwo = ser3.CreateForSplit(s3Leaf, 0, 2, cwoKeys, new[] { 0 }, maxPageSize: 4096))
                {
                    Assert.Equal(1, alloc.SlabAllocations);
                    splitCwo.AddRangeFrom(s3Leaf, 0, 2);
                    splitCwo.Add(cwoKeys[0]);
                    Assert.Equal(1, alloc.AllocationEvents);
                    Assert.Equal(3, splitCwo.Count);
                    var dv = new DataValueContainer();
                    splitCwo.Data.Columns[1].GetValueAt(2, dv, default);
                    Assert.Equal(bigCwoStr, dv.AsString.ToString());
                    splitCwo.Data.Columns[2].GetValueAt(2, dv, default);
                    Assert.Equal(bigCwoBin, dv.AsBinary.ToArray());
                }
            }
            finally
            {
                cwoInInt.Dispose();
                cwoInStr.Dispose();
                cwoInBin.Dispose();
            }

            cwoMap.Dispose();
            s3Leaf.Dispose();
            s3Batch.Dispose();
            nonNullOffsets.Dispose();
            nullOffsets.Dispose();
            sourceLeaf.Dispose();
            srcBatch.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void CreateForSplit_AsymmetricInt64Widths_AndAsymmetricNullness_ZeroRealloc()
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var serializer = new ColumnStoreSerializer(2, alloc);
            var oracleSerializer = new ColumnStoreSerializer(2, alloc);

            // Subcase A: Source-wider Int64 (64-bit source, 8-bit incoming) + source-only nulls (kills || -> &&).
            var srcColsA = new IColumn[] { Column.Create(alloc), Column.Create(alloc) };
            srcColsA[0].Add(new Int64Value((1L << 45) + 1));
            srcColsA[0].Add(NullValue.Instance);
            srcColsA[1].Add(new DoubleValue(1.5));
            srcColsA[1].Add(NullValue.Instance);
            using var srcBatchA = new EventBatchData(srcColsA);
            using var srcLeafA = BuildContainerFromBatch(oracleSerializer, srcBatchA, 2);

            var incColsA = new IColumn[] { CreateIntColumn(alloc, 3, 7), Column.Create(alloc) };
            incColsA[1].Add(new DoubleValue(2.5));
            incColsA[1].Add(new DoubleValue(3.5));
            using var incBatchA = new EventBatchData(incColsA);
            var keysA = new[]
            {
                new ColumnRowReference { referenceBatch = incBatchA, RowIndex = 0 },
                new ColumnRowReference { referenceBatch = incBatchA, RowIndex = 1 }
            };
            int[] idxA = { 0, 1 };
            int[] posA = { 1, 2 };
            int[] bufA = new int[2];

            using (var expectedA = oracleSerializer.CreateEmpty())
            {
                expectedA.AddRangeFrom(srcLeafA, 0, 2);
                expectedA.InsertFrom(keysA, idxA, posA, bufA);

                alloc.ResetCounts();
                using var splitA = serializer.CreateForSplit(srcLeafA, 0, 2, keysA, idxA, maxPageSize: 32768);
                Assert.Equal(1, alloc.SlabAllocations);
                splitA.AddRangeFrom(srcLeafA, 0, 2);
                splitA.InsertFrom(keysA, idxA, posA, bufA);
                Assert.Equal(1, alloc.AllocationEvents);
                AssertContainersValueEqual(expectedA, splitA, 2);
            }

            // Subcase B: Incoming-wider Int64 (8-bit source, 64-bit incoming) + incoming-only nulls (kills || -> &&).
            var srcColsB = new IColumn[] { CreateIntColumn(alloc, 4, 8), Column.Create(alloc) };
            srcColsB[1].Add(new DoubleValue(10.0));
            srcColsB[1].Add(new DoubleValue(20.0));
            using var srcBatchB = new EventBatchData(srcColsB);
            using var srcLeafB = BuildContainerFromBatch(oracleSerializer, srcBatchB, 2);

            var incColsB = new IColumn[] { Column.Create(alloc), Column.Create(alloc) };
            incColsB[0].Add(new Int64Value((1L << 50) + 9));
            incColsB[0].Add(NullValue.Instance);
            incColsB[1].Add(NullValue.Instance);
            incColsB[1].Add(new DoubleValue(30.0));
            using var incBatchB = new EventBatchData(incColsB);
            var keysB = new[]
            {
                new ColumnRowReference { referenceBatch = incBatchB, RowIndex = 0 },
                new ColumnRowReference { referenceBatch = incBatchB, RowIndex = 1 }
            };

            using (var expectedB = oracleSerializer.CreateEmpty())
            {
                expectedB.AddRangeFrom(srcLeafB, 0, 2);
                expectedB.InsertFrom(keysB, idxA, posA, bufA);

                alloc.ResetCounts();
                using var splitB = serializer.CreateForSplit(srcLeafB, 0, 2, keysB, idxA, maxPageSize: 32768);
                Assert.Equal(1, alloc.SlabAllocations);
                splitB.AddRangeFrom(srcLeafB, 0, 2);
                splitB.InsertFrom(keysB, idxA, posA, bufA);
                Assert.Equal(1, alloc.AllocationEvents);
                AssertContainersValueEqual(expectedB, splitB, 2);
            }

            incBatchB.Dispose();
            srcLeafB.Dispose();
            srcBatchB.Dispose();
            incBatchA.Dispose();
            srcLeafA.Dispose();
            srcBatchA.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void CreateForSplit_InvalidIncomingReferences_FallBackToCreateEmptyForEntireContainer()
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);

            // 1. Fixed-width RowIndex at Count falls back to CreateEmpty.
            {
                var ser = new ColumnStoreSerializer(1, alloc);
                using var batch = new EventBatchData(new IColumn[] { CreateIntColumn(alloc, 7) });
                using var source = BuildContainerFromBatch(ser, batch, 1);
                var keys = new[] { new ColumnRowReference { referenceBatch = batch, RowIndex = 1 } };

                alloc.ResetCounts();
                using var result = ser.CreateForSplit(source, 0, 1, keys, new[] { 0 }, 32768);
                Assert.Equal(0, alloc.SlabAllocations);
                Assert.Equal(ArrowTypeId.Null, result.Data.Columns[0].Type);
            }

            // 2. Fixed-width negative RowIndex falls back to CreateEmpty.
            {
                var ser = new ColumnStoreSerializer(1, alloc);
                using var batch = new EventBatchData(new IColumn[] { CreateIntColumn(alloc, 7) });
                using var source = BuildContainerFromBatch(ser, batch, 1);
                var keys = new[] { new ColumnRowReference { referenceBatch = batch, RowIndex = -1 } };

                alloc.ResetCounts();
                using var result = ser.CreateForSplit(source, 0, 1, keys, new[] { 0 }, 32768);
                Assert.Equal(0, alloc.SlabAllocations);
                Assert.Equal(ArrowTypeId.Null, result.Data.Columns[0].Type);
            }

            // 3. Fixed-width ColumnWithOffset outer OOB, mapped inner OOB, and invalid negative (-2) offset fall back to CreateEmpty.
            foreach (var (rowIndex, mappedIndex) in new[] { (1, 0), (0, 1), (0, -2) })
            {
                var ser = new ColumnStoreSerializer(1, alloc);
                using var sourceBatch = new EventBatchData(new IColumn[] { CreateIntColumn(alloc, 7) });
                using var source = BuildContainerFromBatch(ser, sourceBatch, 1);
                var innerCol = CreateIntColumn(alloc, 9);
                using var offsets = new PrimitiveList<int>(alloc);
                offsets.Add(mappedIndex);
                var incomingBatch = new EventBatchData(new IColumn[] { new ColumnWithOffset(innerCol, offsets) });
                try
                {
                    var keys = new[] { new ColumnRowReference { referenceBatch = incomingBatch, RowIndex = rowIndex } };
                    alloc.ResetCounts();
                    using var result = ser.CreateForSplit(source, 0, 1, keys, new[] { 0 }, 32768);
                    Assert.Equal(0, alloc.SlabAllocations);
                    Assert.Equal(ArrowTypeId.Null, result.Data.Columns[0].Type);
                }
                finally
                {
                    innerCol.Dispose();
                }
            }

            // 4. Invalid string row alongside valid fixed-width column falls back for the ENTIRE container.
            {
                var ser = new ColumnStoreSerializer(2, alloc);
                var strCol = Column.Create(alloc);
                strCol.Add(new StringValue("value"));
                using var batch = new EventBatchData(new IColumn[] { CreateIntColumn(alloc, 7), strCol });
                using var source = BuildContainerFromBatch(ser, batch, 1);
                var keys = new[] { new ColumnRowReference { referenceBatch = batch, RowIndex = 1 } };

                alloc.ResetCounts();
                using var result = ser.CreateForSplit(source, 0, 1, keys, new[] { 0 }, 32768);
                Assert.Equal(0, alloc.SlabAllocations);
                Assert.All(result.Data.Columns, column => Assert.Equal(ArrowTypeId.Null, column.Type));
            }

            // 5. Heterogeneous referenceBatch falls back for the entire container.
            {
                var ser = new ColumnStoreSerializer(1, alloc);
                using var batch1 = new EventBatchData(new IColumn[] { CreateIntColumn(alloc, 1) });
                using var batch2 = new EventBatchData(new IColumn[] { CreateIntColumn(alloc, 2) });
                using var source = BuildContainerFromBatch(ser, batch1, 1);
                var mixedKeys = new[]
                {
                    new ColumnRowReference { referenceBatch = batch1, RowIndex = 0 },
                    new ColumnRowReference { referenceBatch = batch2, RowIndex = 0 }
                };

                alloc.ResetCounts();
                using var result = ser.CreateForSplit(source, 0, 1, mixedKeys, new[] { 0, 1 }, 32768);
                Assert.Equal(0, alloc.SlabAllocations);
                Assert.Equal(ArrowTypeId.Null, result.Data.Columns[0].Type);
            }

            // 6. Incoming batch with fewer columns than schema falls back for the entire container.
            {
                var ser = new ColumnStoreSerializer(2, alloc);
                using var srcBatch = new EventBatchData(new IColumn[] { CreateIntColumn(alloc, 1), CreateIntColumn(alloc, 2) });
                using var shortIncBatch = new EventBatchData(new IColumn[] { CreateIntColumn(alloc, 3) });
                using var source = BuildContainerFromBatch(ser, srcBatch, 1);
                var keys = new[] { new ColumnRowReference { referenceBatch = shortIncBatch, RowIndex = 0 } };

                alloc.ResetCounts();
                using var result = ser.CreateForSplit(source, 0, 1, keys, new[] { 0 }, 32768);
                Assert.Equal(0, alloc.SlabAllocations);
                Assert.All(result.Data.Columns, column => Assert.Equal(ArrowTypeId.Null, column.Type));
            }

            // 7. All-Null schema falls back cleanly with zero slab allocations.
            {
                var ser = new ColumnStoreSerializer(2, alloc);
                var n0 = Column.Create(alloc);
                var n1 = Column.Create(alloc);
                n0.Add(NullValue.Instance);
                n1.Add(NullValue.Instance);
                using var nullBatch = new EventBatchData(new IColumn[] { n0, n1 });
                using var source = BuildContainerFromBatch(ser, nullBatch, 1);

                alloc.ResetCounts();
                using var result = ser.CreateForSplit(source, 0, 1, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768);
                Assert.Equal(0, alloc.SlabAllocations);
                Assert.All(result.Data.Columns, column => Assert.Equal(ArrowTypeId.Null, column.Type));
            }

            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public unsafe void CreateForSplit_ZeroClearsValidityAndBoolSlicesOnPoisonedSlab()
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var serializer = new ColumnStoreSerializer(1, alloc);

            var boolCol = Column.Create(alloc);
            boolCol.Add(new BoolValue(true));
            boolCol.Add(NullValue.Instance);
            using var batch = new EventBatchData(new IColumn[] { boolCol });
            using var source = BuildContainerFromBatch(serializer, batch, 2);

            alloc.ResetCounts();
            using (var splitLeaf = serializer.CreateForSplit(source, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768))
            {
                Assert.Equal(1, alloc.SlabAllocations);
                // The entire requested slab consists of the validity slice + bool data slice; both must be zero-cleared despite 0xFF poison.
                var slabSpan = new ReadOnlySpan<byte>((void*)alloc.LastSlabDataPtr, alloc.LastRequestedSlabBodyLength);
                for (int i = 0; i < slabSpan.Length; i++)
                {
                    Assert.Equal((byte)0, slabSpan[i]);
                }
            }

            source.Dispose();
            batch.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void CreateForSplit_MidBuildShortSlabFault_AndReleaseSlabFault_CleanUpWithoutLeakOrFinalizerCorruption()
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var serializer = new ColumnStoreSerializer(3, alloc);
            var oracleSerializer = new ColumnStoreSerializer(3, alloc);

            var cols = new IColumn[] { CreateIntColumn(alloc, 10, 20), Column.Create(alloc), Column.Create(alloc) };
            cols[1].Add(new StringValue("first"));
            cols[1].Add(new StringValue("second"));
            cols[2].Add(new DoubleValue(1.25));
            cols[2].Add(new DoubleValue(2.50));
            using var batch = new EventBatchData(cols);
            using var sourceLeaf = BuildContainerFromBatch(oracleSerializer, batch, 2);

            // Subcase A: Mid-build CreateSlice fault after columns 0 and 1 have already carved slices.
            long baselineBytes = alloc.OutstandingBytes;
            alloc.ShortenNextSlabByBytes = 64;
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                serializer.CreateForSplit(sourceLeaf, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768));
            Assert.Equal(baselineBytes, alloc.OutstandingBytes);

            // Next CreateForSplit reuses the cleaned-up pooled shells cleanly and produces exact values.
            using (var recovered = serializer.CreateForSplit(sourceLeaf, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768))
            {
                recovered.AddRangeFrom(sourceLeaf, 0, 2);
                AssertContainersValueEqual(sourceLeaf, recovered, 3);
            }
            Assert.Equal(baselineBytes, alloc.OutstandingBytes);

            // Subcase B: Custom ReleaseSlab throwing after ColumnKeyStorageContainer construction must dispose container
            // (suppressing its finalizer) so re-rented shells are never corrupted on GC.
            void TriggerReleaseSlabFault()
            {
                alloc.ThrowOnNextReleaseSlab = true;
                Assert.Throws<InvalidOperationException>(() =>
                    serializer.CreateForSplit(sourceLeaf, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768));
            }
            TriggerReleaseSlabFault();
            Assert.Equal(baselineBytes, alloc.OutstandingBytes);

            using (var liveReused = serializer.CreateEmpty())
            {
                liveReused.AddRangeFrom(sourceLeaf, 0, 2);
                GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true);
                GC.WaitForPendingFinalizers();
                GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true);

                Assert.Equal(2, liveReused.Count);
                AssertContainersValueEqual(sourceLeaf, liveReused, 3);
            }

            sourceLeaf.Dispose();
            batch.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void ColumnKeyStorageContainer_InsertFrom_AndColumnComparer_FindBoundriesBulk_EdgeCases()
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var serializer = new ColumnStoreSerializer(2, alloc);

            var seedCols = new IColumn[] { CreateIntColumn(alloc, 10, 30, 50), Column.Create(alloc) };
            seedCols[1].Add(new StringValue("a"));
            seedCols[1].Add(new StringValue("c"));
            seedCols[1].Add(new StringValue("e"));
            using var seedBatch = new EventBatchData(seedCols);
            using var container = BuildContainerFromBatch(serializer, seedBatch, 3);

            // 1. Empty sortedLookup on InsertFrom returns cleanly without touching keys[0].
            container.InsertFrom(Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, ReadOnlySpan<int>.Empty, Span<int>.Empty);
            Assert.Equal(3, container.Count);

            // 2. Direct FindBoundriesBulk with empty sortedLookup and default keys[0] returns cleanly.
            IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> comparer = new ColumnComparer(2);
            var defaultKeys = new ColumnRowReference[1];
            comparer.FindBoundriesBulk(defaultKeys, ReadOnlySpan<int>.Empty, container, Span<int>.Empty, Span<int>.Empty, Span<int>.Empty);

            // 3. Direct FindBoundriesBulk + InsertFrom with sparse keys[0] == default and identity keys[1..2] + oversized lookupBuffer.
            var incCols = new IColumn[] { CreateIntColumn(alloc, -1, 20, 40), Column.Create(alloc) };
            incCols[1].Add(new StringValue("unused"));
            incCols[1].Add(new StringValue("b"));
            incCols[1].Add(new StringValue("d"));
            using var incBatch = new EventBatchData(incCols);

            var sparseKeys = new ColumnRowReference[3];
            sparseKeys[1] = new ColumnRowReference { referenceBatch = incBatch, RowIndex = 1 };
            sparseKeys[2] = new ColumnRowReference { referenceBatch = incBatch, RowIndex = 2 };
            int[] sortedLookup = { 1, 2 };
            int[] lower = new int[2];
            int[] upper = new int[2];
            int[] oversizedBuf = new int[8];

            comparer.FindBoundriesBulk(sparseKeys, sortedLookup, container, lower, upper, oversizedBuf);
            Assert.Equal(~1, lower[0]);
            Assert.Equal(~2, lower[1]);

            int[] targets = { ~lower[0], ~lower[1] };
            container.InsertFrom(sparseKeys, sortedLookup, targets, oversizedBuf);
            Assert.Equal(5, container.Count);

            long[] expectedInts = { 10, 20, 30, 40, 50 };
            string[] expectedStrs = { "a", "b", "c", "d", "e" };
            var dv = new DataValueContainer();
            for (int r = 0; r < 5; r++)
            {
                container.Data.Columns[0].GetValueAt(r, dv, default);
                Assert.Equal(expectedInts[r], dv.AsLong);
                container.Data.Columns[1].GetValueAt(r, dv, default);
                Assert.Equal(expectedStrs[r], dv.AsString.ToString());
            }

            incBatch.Dispose();
            container.Dispose();
            seedBatch.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void CreateForSplit_EdgeFallbacks_UnsupportedMixedWideSchemas_EmptyStrings_Bounds_AndAllocatorFaults()
        {
            // 1. SupportsSlab == false falls back to CreateEmpty.
            var noSlabAlloc = new TrackingSlabAllocator(supportsSlab: false);
            var noSlabSer = new ColumnStoreSerializer(1, noSlabAlloc);
            using (var b0 = new EventBatchData(new IColumn[] { CreateIntColumn(noSlabAlloc, 1, 2) }))
            using (var leaf0 = BuildContainerFromBatch(noSlabSer, b0, 2))
            {
                noSlabAlloc.ResetCounts();
                using var split0 = noSlabSer.CreateForSplit(leaf0, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768);
                Assert.Equal(0, noSlabAlloc.SlabAllocations);
                split0.AddRangeFrom(leaf0, 0, 2);
                Assert.Equal(2, split0.Count);
            }
            Assert.Equal(0L, noSlabAlloc.OutstandingBytes);

            // 2. Mixed supported (empty String) + unsupported (List) + mismatched (Int64 vs String -> Union).
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var ser3 = new ColumnStoreSerializer(3, alloc);
            var src3 = new IColumn[] { Column.Create(alloc), Column.Create(alloc), CreateIntColumn(alloc, 10, 20) };
            src3[0].Add(new StringValue(string.Empty));
            src3[0].Add(new StringValue(string.Empty));
            src3[1].Add(new ListValue(new IDataValue[] { new Int64Value(1), new Int64Value(2) }));
            src3[1].Add(new ListValue(new IDataValue[] { new Int64Value(3) }));

            var inc3 = new IColumn[] { Column.Create(alloc), Column.Create(alloc), Column.Create(alloc) };
            inc3[0].Add(new StringValue(string.Empty));
            inc3[1].Add(new ListValue(new IDataValue[] { new Int64Value(4) }));
            inc3[2].Add(new StringValue("union_trigger"));

            using (var sb3 = new EventBatchData(src3))
            using (var ib3 = new EventBatchData(inc3))
            using (var sl3 = BuildContainerFromBatch(ser3, sb3, 2))
            {
                var keys3 = new[] { new ColumnRowReference { referenceBatch = ib3, RowIndex = 0 } };
                int[] idx3 = { 0 };
                int[] pos3 = { 1 };
                int[] buf3 = new int[1];

                alloc.ResetCounts();
                using var out3 = ser3.CreateForSplit(sl3, 0, 2, keys3, idx3, maxPageSize: 0);
                // Column 0 (empty string) uses 1 slab; columns 1 & 2 dynamically fall back.
                Assert.Equal(1, alloc.SlabAllocations);
                out3.AddRangeFrom(sl3, 0, 2);
                out3.InsertFrom(keys3, idx3, pos3, buf3);
                Assert.Equal(3, out3.Count);

                var dv = new DataValueContainer();
                out3.Data.Columns[0].GetValueAt(1, dv, default);
                Assert.Equal(string.Empty, dv.AsString.ToString());
                out3.Data.Columns[2].GetValueAt(1, dv, default);
                Assert.Equal("union_trigger", dv.AsString.ToString());

                // Pure incoming split (sourceLength == 0) and pure source split (incCount == 0) + maxPageSize int.MaxValue clamp.
                alloc.ResetCounts();
                using var incOnly = ser3.CreateForSplit(sl3, 0, 0, keys3, idx3, maxPageSize: int.MaxValue);
                Assert.Equal(1, alloc.SlabAllocations);
                incOnly.InsertFrom(keys3, idx3, new[] { 0 }, buf3);
                Assert.Equal(1, incOnly.Count);

                alloc.ResetCounts();
                using var srcOnly = ser3.CreateForSplit(sl3, 1, 1, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, maxPageSize: 32768);
                Assert.Equal(1, alloc.SlabAllocations);
                srcOnly.AddRangeFrom(sl3, 1, 1);
                Assert.Equal(1, srcOnly.Count);

                // Out-of-bounds sourceStart/sourceLength/incomingKeyIndices/RowIndex fall back safely to CreateEmpty.
                alloc.ResetCounts();
                using var oob1 = ser3.CreateForSplit(sl3, -1, 1, keys3, idx3, 32768);
                using var oob2 = ser3.CreateForSplit(sl3, 1, 5, keys3, idx3, 32768);
                using var oob3 = ser3.CreateForSplit(sl3, 0, 1, keys3, new[] { 99 }, 32768);
                var badRowKeys = new[] { new ColumnRowReference { referenceBatch = ib3, RowIndex = 99 } };
                using var oob4 = ser3.CreateForSplit(sl3, 0, 1, badRowKeys, new[] { 0 }, 32768);
                Assert.Equal(0, alloc.SlabAllocations);
            }
            Assert.Equal(0L, alloc.OutstandingBytes);

            // 3. Wide schema (> 64 columns exercises ArrayPool<SplitColumnPlan> rent/return).
            const int wideCols = 70;
            var serWide = new ColumnStoreSerializer(wideCols, alloc);
            var wCols = new IColumn[wideCols];
            for (int c = 0; c < wideCols; c++)
            {
                wCols[c] = CreateIntColumn(alloc, c, c + 100);
            }
            using (var wb = new EventBatchData(wCols))
            using (var wLeaf = BuildContainerFromBatch(serWide, wb, 2))
            {
                alloc.ResetCounts();
                using var wSplit = serWide.CreateForSplit(wLeaf, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768);
                Assert.Equal(1, alloc.SlabAllocations);
                wSplit.AddRangeFrom(wLeaf, 0, 2);
                Assert.Equal(1, alloc.AllocationEvents);
                AssertContainersValueEqual(wLeaf, wSplit, wideCols);
            }
            Assert.Equal(0L, alloc.OutstandingBytes);

            // 4. AllocateSlab throwing OOM cleans up pooled shells and leaks 0 native bytes; next call succeeds.
            var serFault = new ColumnStoreSerializer(2, alloc);
            var fCols = new IColumn[] { CreateIntColumn(alloc, 1), Column.Create(alloc) };
            fCols[1].Add(new StringValue("ok"));
            using (var fb = new EventBatchData(fCols))
            using (var fLeaf = BuildContainerFromBatch(serFault, fb, 1))
            {
                alloc.OnAllocateSlab = _ => new OutOfMemoryException("Injected slab OOM.");
                Assert.Throws<OutOfMemoryException>(() =>
                    serFault.CreateForSplit(fLeaf, 0, 1, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768));
                alloc.OnAllocateSlab = null;

                using var recovered = serFault.CreateForSplit(fLeaf, 0, 1, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768);
                recovered.AddRangeFrom(fLeaf, 0, 1);
                AssertContainersValueEqual(fLeaf, recovered, 2);
            }
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void CreateForSplit_MidBuildShortSlabFault_WithPendingValidityOrOffsetSlice_ReleasesImmediately(bool allocateValidity)
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var serializer = new ColumnStoreSerializer(2, alloc);
            var oracleSerializer = new ColumnStoreSerializer(2, alloc);
            var lastColumn = Column.Create(alloc);
            if (allocateValidity)
            {
                lastColumn.Add(new DoubleValue(1.25));
                lastColumn.Add(NullValue.Instance);
            }
            else
            {
                lastColumn.Add(new StringValue("first"));
                lastColumn.Add(new StringValue("second"));
            }
            using var batch = new EventBatchData(new IColumn[] { CreateIntColumn(alloc, 10, 20), lastColumn });
            using var source = BuildContainerFromBatch(oracleSerializer, batch, 2);
            long baselineBytes = alloc.OutstandingBytes;

            // The final data slice fails after column 0 is built and column 1's validity or offset slice is already pending.
            alloc.ShortenNextSlabByBytes = 64;
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                serializer.CreateForSplit(source, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768));
            Assert.Equal(baselineBytes, alloc.OutstandingBytes);

            using (var recovered = serializer.CreateForSplit(source, 0, 2, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, 32768))
            {
                recovered.AddRangeFrom(source, 0, 2);
                AssertContainersValueEqual(source, recovered, 2);
            }
            Assert.Equal(baselineBytes, alloc.OutstandingBytes);

            source.Dispose();
            batch.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void DefaultInterfaceMethod_CreateForSplit_DelegatesToCreateEmpty()
        {
            IBPlusTreeKeySerializer<long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>> serializer =
                new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance);
            using var source = serializer.CreateEmpty();
            source.Add(42L);
            using var split = serializer.CreateForSplit(source, 0, 1, new[] { 99L }, new[] { 0 }, 32768);
            Assert.Equal(0, split.Count);
        }

        [Fact]
        public async Task BPlusTreeBulkInserter_NWaySplit_KeyShareBudget_ValueHeavyTree_ScalesKeySlab()
        {
            var keyAlloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var valAlloc = new TrackingSlabAllocator(supportsSlab: false);
            using var meter = new Meter($"b2_keyshare_{Guid.NewGuid():N}");
            using var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                MinCachePageCount = 0,
                BackgroundCommit = false,
                PersistentStorage = persistent
            }, NullLoggerFactory.Instance, meter, "b2_keyshare", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            const int pageSizeBytes = 8192;
            var client = stateManager.GetOrCreateClient("node");
            var innerKeySerializer = new ColumnStoreSerializer(1, keyAlloc);
            var spySerializer = new InterceptingKeySerializer(innerKeySerializer);
            var tree = await client.GetOrCreateTree<ColumnRowReference, WideValue128, ColumnKeyStorageContainer, PrimitiveListValueContainer<WideValue128>>(
                "tree",
                new BPlusTreeOptions<ColumnRowReference, WideValue128, ColumnKeyStorageContainer, PrimitiveListValueContainer<WideValue128>>
                {
                    BucketSize = 64,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = pageSizeBytes,
                    Comparer = new ColumnComparer(1),
                    KeySerializer = spySerializer,
                    ValueSerializer = new PrimitiveListValueContainerSerializer<WideValue128>(valAlloc),
                    // Its last check needs the even split's full last leaf
                    InOrderSplits = false,
                    MemoryAllocator = valAlloc
                });

            var inserter = tree.CreateBulkInserter();
            var batches = new List<EventBatchData>();
            try
            {
                async Task InsertRangeAsync(int start, int count)
                {
                    var keyCol = Column.Create(valAlloc);
                    var keys = new ColumnRowReference[count];
                    var vals = new WideValue128[count];
                    var sorted = new int[count];
                    var dups = new int[count];
                    for (int i = 0; i < count; i++)
                    {
                        keyCol.Add(new Int64Value(start + i));
                    }
                    var batch = new EventBatchData(new IColumn[] { keyCol });
                    batches.Add(batch);
                    for (int i = 0; i < count; i++)
                    {
                        keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i };
                        vals[i] = new WideValue128 { Tag = start + i };
                        sorted[i] = i;
                        dups[i] = i;
                    }
                    await inserter.ApplyBatch(keys, vals, count, sorted, dups, new UpsertWide128Mutator(), batch.GetByteSize() + count * Unsafe.SizeOf<WideValue128>());
                }

                // Warm up root so split separator inserts fit without reallocating root keys, then split into multiple siblings.
                await InsertRangeAsync(0, 600);
                spySerializer.RecordedSplits.Clear();
                keyAlloc.ResetCounts();
                await InsertRangeAsync(1000, 300);

                Assert.True(spySerializer.RecordedSplits.Count >= 3);
                // Key share on 1-column Int64 + 128B value is < 10%, so passed keyPageBudget must be far below pageSizeBytes.
                Assert.All(spySerializer.RecordedSplits, s =>
                {
                    Assert.True(s.SourceLength + s.IncomingCount > 0);
                    Assert.True(s.MaxPageSize < pageSizeBytes / 2, $"Expected scaled keyPageBudget < {pageSizeBytes / 2}, got {s.MaxPageSize}");
                });
                // With eviction off, every key allocation event is a single pre-sized split slab (zero key reallocs).
                Assert.Equal(spySerializer.RecordedSplits.Count, keyAlloc.SlabAllocations);
                Assert.Equal(spySerializer.RecordedSplits.Count, keyAlloc.AllocationEvents);
                int actualScaledSlabBytes = keyAlloc.LastRequestedSlabBodyLength;

                // Compare directly against an unscaled pageSizeBytes CreateForSplit call on the same row count and 2-byte Int64 width.
                var lastSplit = spySerializer.RecordedSplits[^1];
                int lastRowCount = lastSplit.SourceLength + lastSplit.IncomingCount;
                var controlAlloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: false);
                var controlSerializer = new ColumnStoreSerializer(1, controlAlloc);
                var controlCol = Column.Create(controlAlloc);
                for (int i = 0; i < lastRowCount; i++)
                {
                    controlCol.Add(new Int64Value(1000 + i));
                }
                using (var controlBatch = new EventBatchData(new IColumn[] { controlCol }))
                using (var controlSource = BuildContainerFromBatch(controlSerializer, controlBatch, lastRowCount))
                using (var unscaledSplit = controlSerializer.CreateForSplit(controlSource, 0, lastRowCount, Array.Empty<ColumnRowReference>(), ReadOnlySpan<int>.Empty, pageSizeBytes))
                {
                    int unscaledSlabBytes = controlAlloc.LastRequestedSlabBodyLength;
                    Assert.True(actualScaledSlabBytes < unscaledSlabBytes,
                        $"Expected scaled slab ({actualScaledSlabBytes} B) < unscaled slab ({unscaledSlabBytes} B)");
                }
                Assert.Equal(0L, controlAlloc.OutstandingBytes);
            }
            finally
            {
                for (int i = 0; i < batches.Count; i++)
                {
                    batches[i].Dispose();
                }
                stateManager.Dispose();
            }
            Assert.Equal(0L, keyAlloc.OutstandingBytes);
            Assert.Equal(0L, valAlloc.OutstandingBytes);
        }

        [Fact]
        public async Task BPlusTreeBulkInserter_NWaySplit_NoEviction_VerifiesSplitArgs_ZeroKeyReallocs_AndImmediateFaultCleanup()
        {
            var keyAlloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var emptyKeyAlloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            var valAlloc = new TrackingSlabAllocator(supportsSlab: false);
            using var meter = new Meter($"b2_noevict_{Guid.NewGuid():N}");
            using var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                MinCachePageCount = 0,
                BackgroundCommit = false,
                PersistentStorage = persistent
            }, NullLoggerFactory.Instance, meter, "b2_noevict", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var client = stateManager.GetOrCreateClient("node");
            var spySerializer = new InterceptingKeySerializer(new ColumnStoreSerializer(3, keyAlloc), new ColumnStoreSerializer(3, emptyKeyAlloc));
            var tree = await client.GetOrCreateTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>(
                "tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    BucketSize = 64,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = 4096,
                    Comparer = new ColumnComparer(3),
                    KeySerializer = spySerializer,
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(valAlloc),
                    MemoryAllocator = valAlloc
                });

            var inserter = tree.CreateBulkInserter();
            var batches = new List<EventBatchData>();
            var expectedKeys = new SortedSet<long>();
            try
            {
                EventBatchData BuildBatch(long[] keyIds, out ColumnRowReference[] keys, out int[] vals, out int[] sorted, out int[] dups)
                {
                    int n = keyIds.Length;
                    var cols = new IColumn[] { Column.Create(valAlloc), Column.Create(valAlloc), Column.Create(valAlloc) };
                    for (int i = 0; i < n; i++)
                    {
                        long k = keyIds[i];
                        cols[0].Add(new Int64Value(k));
                        cols[1].Add(new StringValue($"str_{k:D5}_{new string('m', (int)(k % 24) + 8)}"));
                        cols[2].Add(new BinaryValue(new byte[] { (byte)(k & 0xFF), (byte)((k >> 8) & 0xFF), 0xAB }));
                    }
                    var batch = new EventBatchData(cols);
                    keys = new ColumnRowReference[n];
                    vals = new int[n];
                    sorted = new int[n];
                    dups = new int[n];
                    for (int i = 0; i < n; i++)
                    {
                        keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i };
                        vals[i] = i + 1;
                        sorted[i] = i;
                        dups[i] = i;
                    }
                    return batch;
                }

                // Warm up initial leaves so the split batch targets a populated leaf.
                var warmupIds = Enumerable.Range(0, 600).Select(i => (long)(i * 10)).ToArray();
                var warmupBatch = BuildBatch(warmupIds, out var wKeys, out var wVals, out var wSorted, out var wDups);
                batches.Add(warmupBatch);
                await inserter.ApplyBatch(wKeys, wVals, wKeys.Length, wSorted, wDups, new UpsertIntMutator(), warmupBatch.GetByteSize() + wKeys.Length * sizeof(int));
                foreach (long k in warmupIds) expectedKeys.Add(k);

                // Split a single leaf into 3+ siblings with eviction disabled so slabs come strictly from CreateForSplit.
                var splitIds = Enumerable.Range(0, 200).Select(i => (long)(10_000 + i)).ToArray();
                var splitBatch = BuildBatch(splitIds, out var bKeys, out var bVals, out var bSorted, out var bDups);
                batches.Add(splitBatch);

                int createEmptyBefore = spySerializer.CreateEmptyCalls;
                spySerializer.RecordedSplits.Clear();
                keyAlloc.ResetCounts();
                await inserter.ApplyBatch(bKeys, bVals, bKeys.Length, bSorted, bDups, new UpsertIntMutator(), splitBatch.GetByteSize() + bKeys.Length * sizeof(int));
                foreach (long k in splitIds) expectedKeys.Add(k);

                Assert.True(spySerializer.RecordedSplits.Count >= 3);
                Assert.Equal(createEmptyBefore, spySerializer.CreateEmptyCalls);
                Assert.Equal(spySerializer.RecordedSplits.Count, keyAlloc.SlabAllocations);
                // Zero reallocs on pre-sized split siblings (root CreateEmpty growth is isolated on emptyKeyAlloc).
                Assert.Equal(spySerializer.RecordedSplits.Count, keyAlloc.AllocationEvents);
                Assert.All(spySerializer.RecordedSplits, s => Assert.True(s.SourceLength + s.IncomingCount > 0));

                // Inject a split fault on the 2nd sibling and assert immediate OutstandingBytes cleanup BEFORE stateManager.Dispose().
                using (var faultBatch = BuildBatch(Enumerable.Range(0, 400).Select(i => (long)(50_000 + i)).ToArray(), out var fKeys, out var fVals, out var fSorted, out var fDups))
                {
                    long keyBytesBeforeFault = keyAlloc.OutstandingBytes;
                    long emptyKeyBytesBeforeFault = emptyKeyAlloc.OutstandingBytes;
                    long valBytesBeforeFault = valAlloc.OutstandingBytes;
                    spySerializer.ThrowOnSplitCallNumber = spySerializer.CreateForSplitCalls + 2;
                    await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                        await inserter.ApplyBatch(fKeys, fVals, fKeys.Length, fSorted, fDups, new UpsertIntMutator(), faultBatch.GetByteSize() + fKeys.Length * sizeof(int)));
                    spySerializer.ThrowOnSplitCallNumber = 0;

                    // All aborted sibling slabs and value containers created during the failed split must be freed immediately.
                    Assert.Equal(keyBytesBeforeFault, keyAlloc.OutstandingBytes);
                    Assert.Equal(emptyKeyBytesBeforeFault, emptyKeyAlloc.OutstandingBytes);
                    Assert.Equal(valBytesBeforeFault, valAlloc.OutstandingBytes);
                }

                // Verify all committed keys survived intact in exact ascending order.
                var observed = new List<long>();
                using (var iter = tree.CreateIterator())
                {
                    await iter.SeekFirst();
                    var dv = new DataValueContainer();
                    await foreach (var page in iter)
                    {
                        foreach (var kv in page)
                        {
                            kv.Key.referenceBatch.Columns[0].GetValueAt(kv.Key.RowIndex, dv, default);
                            observed.Add(dv.AsLong);
                        }
                    }
                }
                Assert.Equal(expectedKeys.ToList(), observed);
            }
            finally
            {
                for (int i = 0; i < batches.Count; i++)
                {
                    batches[i].Dispose();
                }
                stateManager.Dispose();
            }
            Assert.Equal(0L, keyAlloc.OutstandingBytes);
            Assert.Equal(0L, emptyKeyAlloc.OutstandingBytes);
            Assert.Equal(0L, valAlloc.OutstandingBytes);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task BPlusTreeBulkInserter_NWaySplit_EndToEnd_SparseKeys_Eviction_AndFaultCleanup(bool usePreviousPointer)
        {
            var alloc = new TrackingSlabAllocator(supportsSlab: true, poisonSlabs: true);
            using var meter = new Meter($"b2_e2e_{Guid.NewGuid():N}");
            string dir = Path.Combine(_directory, $"e2e_{usePreviousPointer}");
            Directory.CreateDirectory(dir);
            using var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 8,
                MinCachePageCount = 2,
                BackgroundCommit = false,
                PersistentStorage = persistent,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "tmp") }
            }, NullLoggerFactory.Instance, meter, "b2_e2e", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var client = stateManager.GetOrCreateClient("node");
            var innerSerializer = new ColumnStoreSerializer(3, alloc);
            var spySerializer = new InterceptingKeySerializer(innerSerializer);
            var tree = await client.GetOrCreateTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>(
                "tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    BucketSize = 64,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = 4096,
                    UsePreviousPointers = usePreviousPointer,
                    Comparer = new ColumnComparer(3),
                    KeySerializer = spySerializer,
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(alloc),
                    MemoryAllocator = alloc
                });

            var inserter = tree.CreateBulkInserter();
            var oracle = new SortedDictionary<long, (string Str, byte[]? Bin, int Val)>();

            // Phase 1: Seed initial keys, then insert large sorted and interleaved batches triggering multi-way splits.
            // Uses sparse arrays where slot 0 is left default and live slots satisfy keys[slot].RowIndex == slot.
            var batchesToDispose = new List<EventBatchData>();
            try
            {
                async Task ApplyBatchAsync(long[] keyIds, bool reverseBatchRows, bool injectSplitFault = false)
                {
                    int n = keyIds.Length;
                    var cols = new IColumn[] { Column.Create(alloc), Column.Create(alloc), Column.Create(alloc) };
                    // Row 0 is an unused placeholder so slot 0 in keys[] stays default.
                    cols[0].Add(new Int64Value(-1));
                    cols[1].Add(new StringValue("unused_slot_0"));
                    cols[2].Add(new BinaryValue(new byte[] { 0 }));
                    for (int i = 0; i < n; i++)
                    {
                        long k = keyIds[reverseBatchRows ? (n - 1 - i) : i];
                        cols[0].Add(new Int64Value(k));
                        if (k % 11 == 0)
                        {
                            cols[1].Add(NullValue.Instance);
                            cols[2].Add(NullValue.Instance);
                        }
                        else
                        {
                            cols[1].Add(new StringValue($"val_{k:D6}_{new string('x', (int)(k % 40) + 12)}"));
                            cols[2].Add(new BinaryValue(new byte[] { (byte)(k & 0xFF), (byte)((k >> 8) & 0xFF), 0xCC }));
                        }
                    }
                    var batch = new EventBatchData(cols);
                    batchesToDispose.Add(batch);

                    var keys = new ColumnRowReference[n + 1];
                    var vals = new int[n + 1];
                    var sortedIndices = new int[n];
                    var dupTags = new int[n];
                    for (int i = 0; i < n; i++)
                    {
                        int slot = (reverseBatchRows ? (n - 1 - i) : i) + 1;
                        keys[slot] = new ColumnRowReference { referenceBatch = batch, RowIndex = slot };
                        vals[slot] = (int)(keyIds[i] % 7) + 1;
                        sortedIndices[i] = slot;
                        dupTags[i] = i;
                    }

                    var mutator = new UpsertIntMutator();
                    if (injectSplitFault)
                    {
                        spySerializer.ThrowOnSplitCallNumber = spySerializer.CreateForSplitCalls + 2;
                        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                            await inserter.ApplyBatch(keys, vals, n, sortedIndices, dupTags, mutator, batch.GetByteSize()));
                        spySerializer.ThrowOnSplitCallNumber = 0;
                    }
                    else
                    {
                        await inserter.ApplyBatch(keys, vals, n, sortedIndices, dupTags, mutator, batch.GetByteSize());
                        for (int i = 0; i < n; i++)
                        {
                            long k = keyIds[i];
                            string str = k % 11 == 0 ? "<null>" : $"val_{k:D6}_{new string('x', (int)(k % 40) + 12)}";
                            byte[]? bin = k % 11 == 0 ? null : new byte[] { (byte)(k & 0xFF), (byte)((k >> 8) & 0xFF), 0xCC };
                            int add = (int)(k % 7) + 1;
                            oracle[k] = oracle.TryGetValue(k, out var prev) ? (str, bin, prev.Val + add) : (str, bin, add);
                        }
                    }
                }

                // Seed 40 keys, then force 3+ way splits with 600 interleaved keys and 600 monotonic keys.
                await ApplyBatchAsync(Enumerable.Range(0, 40).Select(i => (long)(i * 25)).ToArray(), reverseBatchRows: false);
                await ApplyBatchAsync(Enumerable.Range(0, 600).Select(i => (long)(i * 2 + 1)).ToArray(), reverseBatchRows: true);
                await ApplyBatchAsync(Enumerable.Range(0, 600).Select(i => (long)(2000 + i)).ToArray(), reverseBatchRows: false);

                Assert.True(spySerializer.CreateForSplitCalls > 0);
                Assert.True(alloc.SlabAllocations > 0);

                // Inject a failure on the 2nd CreateForSplit call during a multi-way split; verify tree integrity survives.
                await ApplyBatchAsync(Enumerable.Range(0, 400).Select(i => (long)(5000 + i)).ToArray(), reverseBatchRows: false, injectSplitFault: true);

                // Full forward scan must match oracle 100% across all 3 columns (Int64, String, Binary) + Value.
                var actual = new List<(long Key, string Str, byte[]? Bin, int Val)>();
                using (var iter = tree.CreateIterator())
                {
                    await iter.SeekFirst();
                    var dv = new DataValueContainer();
                    await foreach (var page in iter)
                    {
                        foreach (var kv in page)
                        {
                            kv.Key.referenceBatch.Columns[0].GetValueAt(kv.Key.RowIndex, dv, default);
                            long k = dv.AsLong;
                            kv.Key.referenceBatch.Columns[1].GetValueAt(kv.Key.RowIndex, dv, default);
                            string s = dv.IsNull ? "<null>" : dv.AsString.ToString();
                            kv.Key.referenceBatch.Columns[2].GetValueAt(kv.Key.RowIndex, dv, default);
                            byte[]? b = dv.IsNull ? null : dv.AsBinary.ToArray();
                            actual.Add((k, s, b, kv.Value));
                        }
                    }
                }

                Assert.Equal(oracle.Count, actual.Count);
                int idx = 0;
                foreach (var kv in oracle)
                {
                    Assert.Equal(kv.Key, actual[idx].Key);
                    Assert.Equal(kv.Value.Str, actual[idx].Str);
                    Assert.Equal(kv.Value.Bin, actual[idx].Bin);
                    Assert.Equal(kv.Value.Val, actual[idx].Val);
                    idx++;
                }

                // When UsePreviousPointers is enabled, verify reverse scan walks all sibling previous links in exact descending order.
                if (usePreviousPointer)
                {
                    var maxCols = new IColumn[] { CreateIntColumn(alloc, long.MaxValue), Column.Create(alloc), Column.Create(alloc) };
                    maxCols[1].Add(new StringValue("zzz"));
                    maxCols[2].Add(new BinaryValue(new byte[] { 0xFF }));
                    using var maxBatch = new EventBatchData(maxCols);
                    var maxKey = new ColumnRowReference { referenceBatch = maxBatch, RowIndex = 0 };

                    var reverseActual = new List<(long Key, string Str, byte[]? Bin, int Val)>();
                    using (var backIter = tree.CreateBackwardIterator())
                    {
                        await backIter.Seek(maxKey);
                        var dv = new DataValueContainer();
                        await foreach (var page in backIter)
                        {
                            foreach (var kv in page)
                            {
                                kv.Key.referenceBatch.Columns[0].GetValueAt(kv.Key.RowIndex, dv, default);
                                long k = dv.AsLong;
                                kv.Key.referenceBatch.Columns[1].GetValueAt(kv.Key.RowIndex, dv, default);
                                string s = dv.IsNull ? "<null>" : dv.AsString.ToString();
                                kv.Key.referenceBatch.Columns[2].GetValueAt(kv.Key.RowIndex, dv, default);
                                byte[]? b = dv.IsNull ? null : dv.AsBinary.ToArray();
                                reverseActual.Add((k, s, b, kv.Value));
                            }
                        }
                    }

                    Assert.Equal(actual.Count, reverseActual.Count);
                    for (int i = 0; i < actual.Count; i++)
                    {
                        var fwd = actual[actual.Count - 1 - i];
                        var rev = reverseActual[i];
                        Assert.Equal(fwd.Key, rev.Key);
                        Assert.Equal(fwd.Str, rev.Str);
                        Assert.Equal(fwd.Bin, rev.Bin);
                        Assert.Equal(fwd.Val, rev.Val);
                    }
                }

                // Commit cleanly to verify serialization and zero native memory leaks across all slabs and buffers.
                await tree.Commit();
            }
            finally
            {
                for (int i = 0; i < batchesToDispose.Count; i++)
                {
                    batchesToDispose[i].Dispose();
                }
                stateManager.Dispose();
            }

            Assert.Equal(0L, alloc.OutstandingBytes);
        }
    }
}
