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

using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.FileCache.Internal;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Hashing;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Tests.Reservoir
{
    public class BlobFileWriterCompressionPackingTests
    {
        private const int LohThresholdBytes = 85_000;

        private sealed class ByteArrayPage : TestPage
        {
            public byte[] Data { get; }

            public ByteArrayPage(byte[] data) : base(data.Length)
            {
                Data = data;
            }
        }

        private sealed class ByteArrayPageSerializer : IStateSerializer<ByteArrayPage>
        {
            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void ClearTemporaryAllocations() { }
            public ByteArrayPage Deserialize(ReadOnlySequence<byte> bytes, int length) => new ByteArrayPage(bytes.ToArray());
            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);
            public void Dispose() { }
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void Serialize(in IBufferWriter<byte> bufferWriter, in ByteArrayPage value)
            {
                var span = bufferWriter.GetSpan(value.Data.Length);
                value.Data.CopyTo(span);
                bufferWriter.Advance(value.Data.Length);
            }
            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(bufferWriter, (ByteArrayPage)value);
        }

        private sealed class TrackedOwner : IMemoryOwner<byte>
        {
            private readonly IMemoryOwner<byte> _inner;
            private readonly Action _onDispose;
            private int _disposed;

            public TrackedOwner(IMemoryOwner<byte> inner, Action onDispose)
            {
                _inner = inner;
                _onDispose = onDispose;
            }

            public bool IsDisposed => Volatile.Read(ref _disposed) != 0;
            public Memory<byte> Memory => _inner.Memory;

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                {
                    _inner.Dispose();
                    _onDispose();
                }
            }
        }

        private sealed class ThrowingMemoryOwner : IMemoryOwner<byte>
        {
            private readonly IMemoryOwner<byte> _inner;
            private readonly Action _onDispose;
            private int _disposeCalls;

            public ThrowingMemoryOwner(IMemoryOwner<byte> inner, Action onDispose)
            {
                _inner = inner;
                _onDispose = onDispose;
            }

            public int DisposeCalls => Volatile.Read(ref _disposeCalls);

            public Memory<byte> Memory => throw new InvalidOperationException("Injected owner.Memory failure");

            public void Dispose()
            {
                if (Interlocked.Increment(ref _disposeCalls) == 1)
                {
                    _inner.Dispose();
                    _onDispose();
                }
            }
        }

        private sealed class TrackingMemoryPool : MemoryPool<byte>
        {
            private readonly MemoryPool<byte> _inner = Shared;
            private readonly int _minReturnSize;
            private int _activeRents;
            private int _rentCount;
            private int _failOnRentOrdinal = -1;
            private int _throwMemoryOnOrdinal = -1;
            private int _failNext;

            public TrackingMemoryPool(int minReturnSize = 0)
            {
                _minReturnSize = minReturnSize;
            }

            public ConcurrentBag<int> RequestedSizes { get; } = new();
            public ConcurrentBag<int> ActualLengths { get; } = new();
            public List<TrackedOwner> RentedOwners { get; } = new();
            public ThrowingMemoryOwner? LastThrowingOwner { get; private set; }
            public int ActiveRents => Volatile.Read(ref _activeRents);
            public int RentCount => Volatile.Read(ref _rentCount);
            public override int MaxBufferSize => _inner.MaxBufferSize;

            public void FailNextRent() => Volatile.Write(ref _failNext, 1);
            public void FailAtOrdinal(int ordinal) => Volatile.Write(ref _failOnRentOrdinal, ordinal);
            public void ThrowMemoryAtOrdinal(int ordinal) => Volatile.Write(ref _throwMemoryOnOrdinal, ordinal);
            public void ClearRequestedSizes() => RequestedSizes.Clear();

            public override IMemoryOwner<byte> Rent(int minBufferSize = -1)
            {
                int ordinal = Interlocked.Increment(ref _rentCount);
                if (Volatile.Read(ref _failOnRentOrdinal) == ordinal || Interlocked.Exchange(ref _failNext, 0) != 0)
                {
                    throw new OutOfMemoryException($"Injected OOM on rent #{ordinal}");
                }

                RequestedSizes.Add(minBufferSize);
                int rentSize = _minReturnSize > 0 && minBufferSize > 64 ? Math.Max(minBufferSize, _minReturnSize) : minBufferSize;
                var innerOwner = _inner.Rent(rentSize);
                ActualLengths.Add(innerOwner.Memory.Length);
                Interlocked.Increment(ref _activeRents);
                if (Volatile.Read(ref _throwMemoryOnOrdinal) == ordinal)
                {
                    var throwingOwner = new ThrowingMemoryOwner(innerOwner, () => Interlocked.Decrement(ref _activeRents));
                    LastThrowingOwner = throwingOwner;
                    return throwingOwner;
                }
                var tracked = new TrackedOwner(innerOwner, () => Interlocked.Decrement(ref _activeRents));
                lock (RentedOwners)
                {
                    RentedOwners.Add(tracked);
                }
                return tracked;
            }

            protected override void Dispose(bool disposing) { }
        }

        private sealed class TrackingMemoryAllocator : IOperatorMemoryManager, IStreamMemoryManager
        {
            private readonly IMemoryAllocator _inner;
            private int _allocCount;
            private int _failOnAllocOrdinal = -1;
            private long _trackedNativeBytes;

            public ConcurrentBag<int> AllocateSizes { get; } = new();
            public ConcurrentBag<int> ReallocSizes { get; } = new();

            public TrackingMemoryAllocator(IMemoryAllocator inner)
            {
                _inner = inner;
            }

            public void FailOnAllocOrdinal(int ordinal) => Volatile.Write(ref _failOnAllocOrdinal, ordinal);

            public void ClearRecordedSizes()
            {
                AllocateSizes.Clear();
                ReallocSizes.Clear();
            }

            public IMemoryOwner<byte> Allocate(int size, int alignment)
            {
                int ordinal = Interlocked.Increment(ref _allocCount);
                if (Volatile.Read(ref _failOnAllocOrdinal) == ordinal)
                {
                    throw new OutOfMemoryException($"Injected native OOM on allocation #{ordinal}");
                }
                AllocateSizes.Add(size);
                return _inner.Allocate(size, alignment);
            }

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
            {
                ReallocSizes.Add(size);
                return _inner.Realloc(memory, size, alignment);
            }

            public unsafe FlowtideMemory AllocateMemory(int size)
            {
                int ordinal = Interlocked.Increment(ref _allocCount);
                if (Volatile.Read(ref _failOnAllocOrdinal) == ordinal)
                {
                    throw new OutOfMemoryException($"Injected native OOM on AllocateMemory #{ordinal}");
                }
                var allocated = FlowtideMemoryAllocation.AllocateAligned(size, IMemoryAllocator.FlowtideMemoryAlignment);
                RegisterAllocationToMetrics(allocated.length);
                return new FlowtideMemory(allocated.ptr, allocated.length);
            }

            public void RegisterAllocationToMetrics(int size)
            {
                Interlocked.Add(ref _trackedNativeBytes, size);
                _inner.RegisterAllocationToMetrics(size);
            }

            public void RegisterFreeToMetrics(int size)
            {
                Interlocked.Add(ref _trackedNativeBytes, -size);
                _inner.RegisterFreeToMetrics(size);
            }

            public IOperatorMemoryManager CreateOperatorMemoryManager(string operatorName) => this;
            public long GetAllocatedMemory() => Volatile.Read(ref _trackedNativeBytes);
            public void Dispose() { }
        }

        private sealed class RecordingBufferWriter : IBufferWriter<byte>
        {
            private readonly ArrayBufferWriter<byte> _inner = new();
            public int GetSpanCalls { get; private set; }
            public int GetMemoryCalls { get; private set; }
            public int AdvanceCalls { get; private set; }

            public void Advance(int count)
            {
                AdvanceCalls++;
                _inner.Advance(count);
            }

            public Memory<byte> GetMemory(int sizeHint = 0)
            {
                GetMemoryCalls++;
                return _inner.GetMemory(sizeHint);
            }

            public Span<byte> GetSpan(int sizeHint = 0)
            {
                GetSpanCalls++;
                return _inner.GetSpan(sizeHint);
            }
        }

        private sealed class FakeLengthMemoryManager : MemoryManager<byte>
        {
            private readonly int _length;
            public FakeLengthMemoryManager(int length) => _length = length;
            public override Memory<byte> Memory => CreateMemory(_length);
            public override Span<byte> GetSpan() => throw new NotSupportedException();
            public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();
            public override void Unpin() => throw new NotSupportedException();
            protected override void Dispose(bool disposing) { }
        }

        private sealed class CapturingReallocAllocator : IMemoryAllocator
        {
            private readonly int _initialFakeLength;
            public int? CapturedReallocSize { get; private set; }

            public CapturingReallocAllocator(int initialFakeLength) => _initialFakeLength = initialFakeLength;

            public IMemoryOwner<byte> Allocate(int size, int alignment) => new FakeLengthMemoryManager(_initialFakeLength);

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
            {
                CapturedReallocSize = size;
                throw new InvalidOperationException("Captured realloc size.");
            }

            public void RegisterAllocationToMetrics(int size) { }
            public void RegisterFreeToMetrics(int size) { }
        }

        private sealed class RepeatedSequenceSegment : ReadOnlySequenceSegment<byte>
        {
            public RepeatedSequenceSegment(ReadOnlyMemory<byte> memory, long runningIndex)
            {
                Memory = memory;
                RunningIndex = runningIndex;
            }

            public RepeatedSequenceSegment Append(ReadOnlyMemory<byte> memory)
            {
                var next = new RepeatedSequenceSegment(memory, RunningIndex + Memory.Length);
                Next = next;
                return next;
            }
        }

        [Fact]
        public void CompressedPagesPackTightlyWithoutLohSegments()
        {
            using var pool = new TrackingMemoryPool();
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(new ByteArrayPageSerializer(), 3, GlobalMemoryManager.Instance);
            var writer = new BlobFileWriter(_ => { }, pool, GlobalMemoryManager.Instance);
            try
            {
                const int pageCount = 64;
                const int uncompressedSize = 100 * 1024; // > 85 KB LOH threshold when uncompressed
                var expectedPages = new byte[pageCount][];
                var locations = new ReadOnlySequence<byte>[pageCount];

                for (int i = 0; i < pageCount; i++)
                {
                    var payload = new byte[uncompressedSize];
                    for (int j = 0; j < payload.Length; j++)
                    {
                        payload[j] = (byte)((i + (j / 512)) & 0xFF);
                    }
                    expectedPages[i] = payload;
                    locations[i] = writer.Write(i + 1, new SerializableObject(new ByteArrayPage(payload), serializer));
                }

                // Every page must deserialize cleanly before Finish().
                for (int i = 0; i < pageCount; i++)
                {
                    var decoded = serializer.Deserialize(locations[i], (int)locations[i].Length);
                    Assert.Equal(expectedPages[i], decoded.Data);
                }

                writer.Finish();

                long reservedBytes = 0;
                int segmentCount = 0;
                for (var seg = writer.DataStartSegment; seg != null; seg = seg._next)
                {
                    segmentCount++;
                    int ownerLen = seg.MemoryOwner!.Memory.Length;
                    Assert.True(ownerLen < LohThresholdBytes, $"Expected SOH segment (< {LohThresholdBytes} B), got {ownerLen} B");
                    Assert.Equal(16_384, ownerLen);
                    reservedBytes += ownerLen;
                }

                long expectedReserved = ((long)writer.WrittenLength + 16_383) / 16_384 * 16_384;
                Assert.Equal(expectedReserved, reservedBytes);
                Assert.True(reservedBytes < pageCount * 16_384L, $"Expected multiple compressed pages packed per 16 KB segment, got {segmentCount} segments ({reservedBytes} B) for {pageCount} pages.");
                Assert.All(pool.ActualLengths, len => Assert.True(len < LohThresholdBytes));

                for (int i = 0; i < pageCount; i++)
                {
                    var decoded = serializer.Deserialize(locations[i], (int)locations[i].Length);
                    Assert.Equal(expectedPages[i], decoded.Data);
                }
            }
            finally
            {
                writer.Return();
            }
        }

        [Fact]
        public void IncompressibleLargeCompressedPageSplitsAcrossSohSegmentsAndRoundTrips()
        {
            using var pool = new TrackingMemoryPool();
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(new ByteArrayPageSerializer(), 1, GlobalMemoryManager.Instance);
            var writer = new BlobFileWriter(_ => { }, pool, GlobalMemoryManager.Instance);
            try
            {
                var rng = new Random(12345);
                var payload = new byte[100 * 1024];
                rng.NextBytes(payload);

                var location = writer.Write(1, new SerializableObject(new ByteArrayPage(payload), serializer));
                Assert.True(location.Length > LohThresholdBytes);
                writer.Finish();

                long reservedBytes = 0;
                for (var seg = writer.DataStartSegment; seg != null; seg = seg._next)
                {
                    int ownerLen = seg.MemoryOwner!.Memory.Length;
                    Assert.Equal(16_384, ownerLen);
                    reservedBytes += ownerLen;
                }

                long expectedReserved = ((long)writer.WrittenLength + 16_383) / 16_384 * 16_384;
                Assert.Equal(expectedReserved, reservedBytes);

                var decoded = serializer.Deserialize(location, (int)location.Length);
                Assert.Equal(payload, decoded.Data);
            }
            finally
            {
                writer.Return();
            }
        }

        [Fact]
        public void CompressedSerializerWithArrayBufferWriterGrowsToCompressedSizeOnly()
        {
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(new ByteArrayPageSerializer(), 3, GlobalMemoryManager.Instance);
            var payload = new byte[128 * 1024];
            Array.Fill(payload, (byte)0x5A);

            var abw = new ArrayBufferWriter<byte>();
            serializer.Serialize(abw, new ByteArrayPage(payload));

            Assert.True(abw.WrittenCount < 1024);
            Assert.True(abw.Capacity < 16_384, $"Expected ArrayBufferWriter to stay small, got Capacity={abw.Capacity}");

            var decoded = serializer.Deserialize(new ReadOnlySequence<byte>(abw.WrittenMemory), abw.WrittenCount);
            Assert.Equal(payload, decoded.Data);
        }

        [Theory]
        [InlineData(64 * 1024)]
        [InlineData(100 * 1024)]
        [InlineData(1024 * 1024)]
        public void CompressedFileCacheFrameReservesItsContiguousDestinationOnceAfterCleanup(int pageSize)
        {
            var data = new byte[pageSize];
            new Random(12345).NextBytes(data);
            var page = new ByteArrayPage(data);
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(new ByteArrayPageSerializer(), 1, GlobalMemoryManager.Instance);
            var warmup = new ArrayBufferWriter<byte>();
            serializer.Serialize(warmup, page);

            var allocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            using var writer = new FileCacheBufferWriter(allocator, 4096);
            for (int pass = 0; pass < 2; pass++)
            {
                writer.Reset(4096);
                allocator.ClearRecordedSizes();

                serializer.Serialize(writer, page);

                Assert.True(writer.Position >= pageSize, "The random page must exercise a large compressed frame.");
                Assert.True(
                    allocator.ReallocSizes.Count <= 1,
                    $"Pass {pass}, page {pageSize} B: expected at most one destination Realloc, observed {allocator.ReallocSizes.Count}; requested sizes: [{string.Join(", ", allocator.ReallocSizes.OrderBy(x => x))}]");

                var decoded = serializer.Deserialize(new ReadOnlySequence<byte>(writer.Memory.Slice(0, writer.Position)), writer.Position);
                Assert.Equal(data, decoded.Data);
                writer.ClearTemporaryAllocations();
            }
        }

        [Fact]
        public void CompressedSerializerDoesNotMutateOrRentFromBlobWriterWhenMaxRecordBytesExceeded()
        {
            using var pool = new TrackingMemoryPool();
            // Payload is 19,995 random bytes (<= 20,000 uncompressed, > 20,000 compressed + 8-byte header,
            // and compressBound > 16,384 so pre-PR GetSpan(compressBound) would rent a new segment before throwing).
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(
                new ByteArrayPageSerializer(),
                1,
                GlobalMemoryManager.Instance,
                workspacePool: null,
                maxRecordBytes: 20_000);
            var writer = new BlobFileWriter(_ => { }, pool, GlobalMemoryManager.Instance);
            try
            {
                // Prefill 10,000 bytes so remaining capacity (6,384 B) is far below compressBound.
                var prefill = new byte[10_000];
                Array.Fill(prefill, (byte)0x22);
                writer.Write(1, new SerializableObject(prefill));

                int rentsBefore = pool.RentCount;
                var segmentBefore = writer.CurrentSegment;
                int indexBefore = writer.CurrentIndex;
                int writtenBefore = writer.WrittenLength;
                int pageCountBefore = writer.PageIds.Count;

                var rng = new Random(99);
                var payload = new byte[19_995];
                rng.NextBytes(payload);

                Assert.Throws<SpillCapacityException>(() => writer.Write(2, new SerializableObject(new ByteArrayPage(payload), serializer)));

                Assert.Equal(rentsBefore, pool.RentCount);
                Assert.Same(segmentBefore, writer.CurrentSegment);
                Assert.Equal(indexBefore, writer.CurrentIndex);
                Assert.Equal(writtenBefore, writer.WrittenLength);
                Assert.Equal(pageCountBefore, writer.PageIds.Count);
                Assert.Null(writer.DataStartSegment._next);

                // Also verify an arbitrary IBufferWriter receives zero calls when MaxRecordBytes is exceeded.
                var recording = new RecordingBufferWriter();
                Assert.Throws<SpillCapacityException>(() => serializer.Serialize(recording, new ByteArrayPage(payload)));
                Assert.Equal(0, recording.GetSpanCalls);
                Assert.Equal(0, recording.GetMemoryCalls);
                Assert.Equal(0, recording.AdvanceCalls);
            }
            finally
            {
                writer.Return();
            }
        }

        [Fact]
        public void BlobFileWriterMidWriteOomDuringCompressedSerializationDoesNotCorruptPreviouslyWrittenPage()
        {
            using var pool = new TrackingMemoryPool();
            // Rents 1 & 2: ctor (header + segment 1). Rent 3: segment 2 succeeds. Rent 4: segment 3 throws OOM.
            pool.FailAtOrdinal(4);
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(new ByteArrayPageSerializer(), 1, GlobalMemoryManager.Instance);
            var writer = new BlobFileWriter(_ => { }, pool, GlobalMemoryManager.Instance);
            try
            {
                var page1 = new byte[1000];
                Array.Fill(page1, (byte)0x11);
                var page1Seq = writer.Write(1, new SerializableObject(page1));
                int activeRentsAfterPage1 = pool.ActiveRents;

                var rng = new Random(7);
                var page2 = new byte[40 * 1024]; // incompressible, spans 3 x 16 KB segments
                rng.NextBytes(page2);

                Assert.Throws<OutOfMemoryException>(() => writer.Write(2, new SerializableObject(new ByteArrayPage(page2), serializer)));

                // Orphan segment 2 must be unlinked and disposed synchronously, leaving writer rolled back to page 1.
                Assert.Equal(activeRentsAfterPage1, pool.ActiveRents);
                Assert.Null(writer.DataStartSegment._next);
                Assert.Equal(1000, writer.WrittenLength);
                Assert.Equal(page1, page1Seq.ToArray());

                // Subsequent valid write must succeed into the restored first segment.
                var page3 = new byte[500];
                Array.Fill(page3, (byte)0x33);
                writer.Write(3, new SerializableObject(page3));

                writer.Finish();

                Assert.Equal(2, writer.PageIds.Count);
                int storedSize1 = writer.PageOffsets[1] - writer.PageOffsets[0];
                Assert.Equal(1000, storedSize1);
                var storedSlice1 = writer.WrittenData.Slice(writer.PageOffsets[0], storedSize1).ToArray();
                Assert.Equal(writer.Crc32s[0], Crc32.HashToUInt32(storedSlice1));
                Assert.Equal(page1, storedSlice1);

                int storedSize3 = writer.PageOffsets[2] - writer.PageOffsets[1];
                Assert.Equal(500, storedSize3);
                var storedSlice3 = writer.WrittenData.Slice(writer.PageOffsets[1], storedSize3).ToArray();
                Assert.Equal(writer.Crc32s[1], Crc32.HashToUInt32(storedSlice3));
                Assert.Equal(page3, storedSlice3);
            }
            finally
            {
                writer.Return();
            }
        }

        [Fact]
        public void BlobFileWriterMidWriteOomOnSecondSegmentDoesNotCorruptPreviouslyWrittenPage()
        {
            using var pool = new TrackingMemoryPool();
            // Allow ctor's 2 rents; fail immediately on segment 2 rent.
            pool.FailAtOrdinal(3);
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(new ByteArrayPageSerializer(), 1, GlobalMemoryManager.Instance);
            var writer = new BlobFileWriter(_ => { }, pool, GlobalMemoryManager.Instance);
            try
            {
                var page1 = new byte[1000];
                Array.Fill(page1, (byte)0x11);
                writer.Write(1, new SerializableObject(page1));

                var rng = new Random(7);
                var page2 = new byte[32 * 1024];
                rng.NextBytes(page2);

                Assert.Throws<OutOfMemoryException>(() => writer.Write(2, new SerializableObject(new ByteArrayPage(page2), serializer)));

                writer.Finish();

                Assert.Single(writer.PageIds.ToArray());
                int storedSize = writer.PageOffsets[1] - writer.PageOffsets[0];
                Assert.Equal(1000, storedSize);
                var storedSlice = writer.WrittenData.Slice(writer.PageOffsets[0], storedSize).ToArray();
                Assert.Equal(writer.Crc32s[0], Crc32.HashToUInt32(storedSlice));
            }
            finally
            {
                writer.Return();
            }
        }

        [Fact]
        public async Task ReservoirPersistentSessionRollSetupFileWriterOomDoesNotCorruptPagesOnSubsequentCommit()
        {
            using var pool = new TrackingMemoryPool();
            var provider = new TestDataProvider();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = provider,
                MaxFileSize = 1024,
                MemoryPool = pool
            });
            await storage.InitializeAsync(new StorageInitializationMetadata("roll_oom", NullLoggerFactory.Instance, GlobalMemoryManager.Instance));
            using var session = storage.CreateSession();

            var payload = new byte[1200];
            for (int i = 0; i < payload.Length; i++) payload[i] = (byte)(i & 0xFF);

            pool.FailNextRent();
            await Assert.ThrowsAsync<OutOfMemoryException>(() => session.Write(100, new SerializableObject(payload)));

            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 1 }, false);

            var persisted = await storage.ReadAsync(100);
            Assert.Equal(payload, persisted.ToArray());
        }

        [Fact]
        public void MergedBlobFileWriterRejectsAlreadyLayoutFinishedBlobFileWriter()
        {
            var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
            var finishedBlob = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
            try
            {
                finishedBlob.Write(100, new SerializableObject(new byte[] { 1, 2, 3, 4 }));
                finishedBlob.FinishLayout();

                Assert.Throws<InvalidOperationException>(() => merged.AddBlobFile(finishedBlob));
            }
            finally
            {
                finishedBlob.Return();
                merged.Return();
            }
        }

        [Fact]
        public async Task ReservoirPersistentSessionResetSetupFileWriterOomDoesNotLeaveDisposedWriter()
        {
            using var pool = new TrackingMemoryPool();
            var provider = new TestDataProvider();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = provider,
                MemoryPool = pool
            });
            await storage.InitializeAsync(new StorageInitializationMetadata("reset_oom", NullLoggerFactory.Instance, GlobalMemoryManager.Instance));
            var session = (ReservoirPersistentSession)storage.CreateSession();
            try
            {
                int ownersBeforeReset;
                lock (pool.RentedOwners) ownersBeforeReset = pool.RentedOwners.Count;
                var sessionDataOwner = pool.RentedOwners[ownersBeforeReset - 1];

                pool.FailNextRent();
                Assert.Throws<OutOfMemoryException>(() => session.Reset());

                Assert.False(sessionDataOwner.IsDisposed, "Reset() disposed the session's active BlobFileWriter before allocating its replacement.");
            }
            finally
            {
                session.Dispose();
            }
        }

        [Fact]
        public async Task CheckpointAsyncAdminSessionSetupFileWriterOomDoesNotWedgeSubsequentCheckpoints()
        {
            using var pool = new TrackingMemoryPool();
            var provider = new TestDataProvider();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = provider,
                MemoryPool = pool
            });
            await storage.InitializeAsync(new StorageInitializationMetadata("admin_oom", NullLoggerFactory.Instance, GlobalMemoryManager.Instance));
            using var session = storage.CreateSession();

            var payload = new byte[] { 1, 2, 3, 4 };
            await session.Write(100, new SerializableObject(payload));
            await session.Commit();

            // Fail the very next rent (during _adminSession.WriteAndCommitAsync -> CreateFileWriter()).
            pool.FailNextRent();
            await Assert.ThrowsAsync<OutOfMemoryException>(() => storage.CheckpointAsync(new byte[] { 1 }, false).AsTask());

            // Subsequent retry with healthy pool must succeed.
            await storage.CheckpointAsync(new byte[] { 2 }, false);
            Assert.Equal(payload, (await storage.ReadAsync(100)).ToArray());
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void TriggerBlobFileWriterCtorFailure(TrackingMemoryPool p, TrackingMemoryAllocator a, bool expectOom)
        {
            if (expectOom)
            {
                Assert.Throws<OutOfMemoryException>(() => new BlobFileWriter(_ => { }, p, a));
            }
            else
            {
                Assert.Throws<InvalidOperationException>(() => new BlobFileWriter(_ => { }, p, a));
            }
        }

        [Theory]
        [InlineData(1, 0)]
        [InlineData(2, 0)]
        [InlineData(0, 1)]
        [InlineData(0, 2)]
        public void BlobFileWriterConstructorFailureSynchronouslyReleasesOwnedResourcesAndFinalizesSafely(int failRentOrdinal, int throwMemoryOrdinal)
        {
            using var pool = new TrackingMemoryPool();
            var allocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            if (failRentOrdinal > 0) pool.FailAtOrdinal(failRentOrdinal);
            if (throwMemoryOrdinal > 0) pool.ThrowMemoryAtOrdinal(throwMemoryOrdinal);

            TriggerBlobFileWriterCtorFailure(pool, allocator, expectOom: failRentOrdinal > 0);

            // Rented buffers must be released synchronously before any GC/finalizer runs.
            Assert.Equal(0, pool.ActiveRents);
            Assert.Equal(0, allocator.GetAllocatedMemory());
            if (throwMemoryOrdinal > 0)
            {
                Assert.NotNull(pool.LastThrowingOwner);
                Assert.Equal(1, pool.LastThrowingOwner!.DisposeCalls);
            }

            // Force finalization to ensure no NullReferenceException or double-dispose occurs on the finalizer thread.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            Assert.Equal(0, pool.ActiveRents);
            Assert.Equal(0, allocator.GetAllocatedMemory());
            if (throwMemoryOrdinal > 0)
            {
                Assert.Equal(1, pool.LastThrowingOwner!.DisposeCalls);
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void TriggerEnsureCapacityOwnerFailure(BlobFileWriter writer)
        {
            Assert.Throws<InvalidOperationException>(() => writer.GetSpan(32_768));
        }

        [Fact]
        public void BlobFileWriterEnsureCapacityOwnerFailureReleasesRentedOwnerOnceSynchronouslyAndOnFinalizer()
        {
            using var pool = new TrackingMemoryPool();
            pool.ThrowMemoryAtOrdinal(3);
            var writer = new BlobFileWriter(_ => { }, pool, GlobalMemoryManager.Instance);
            try
            {
                int activeBefore = pool.ActiveRents;
                TriggerEnsureCapacityOwnerFailure(writer);
                Assert.Equal(activeBefore, pool.ActiveRents);
                Assert.NotNull(pool.LastThrowingOwner);
                Assert.Equal(1, pool.LastThrowingOwner!.DisposeCalls);

                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();

                Assert.Equal(1, pool.LastThrowingOwner.DisposeCalls);
            }
            finally
            {
                writer.Return();
            }
            Assert.Equal(0, pool.ActiveRents);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static (WeakReference WriterRef, BufferSegment HeaderSegment, BufferSegment DataStartSegment, TrackedOwner DataOwner)
            CreateAbandonedBlobFileWriter(TrackingMemoryPool pool, TrackingMemoryAllocator allocator)
        {
            var writer = new BlobFileWriter(_ => { }, pool, allocator);
            writer.Write(1, new SerializableObject(new byte[64]));
            var headerSegment = (BufferSegment)writer.WrittenData.Start.GetObject()!;
            var dataStart = writer.DataStartSegment;
            var dataOwner = (TrackedOwner)dataStart.MemoryOwner!;
            return (new WeakReference(writer), headerSegment, dataStart, dataOwner);
        }

        [Fact]
        public void BlobFileWriterFinalizerFreesNativeListsWithoutTouchingManagedSegments()
        {
            using var pool = new TrackingMemoryPool();
            var allocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var (writerRef, headerSegment, dataStartSegment, dataOwner) = CreateAbandonedBlobFileWriter(pool, allocator);
            try
            {
                Assert.True(allocator.GetAllocatedMemory() > 0, "Expected native PrimitiveLists to hold allocated memory before finalization.");

                for (int i = 0; i < 5 && writerRef.IsAlive; i++)
                {
                    GC.Collect();
                    GC.WaitForPendingFinalizers();
                    GC.Collect();
                }

                Assert.False(writerRef.IsAlive, "Expected abandoned BlobFileWriter to be finalized.");
                Assert.Equal(0, allocator.GetAllocatedMemory());
                // Managed BufferSegments are rooted here; Dispose(false) must not dispose them on the finalizer thread.
                Assert.False(dataOwner.IsDisposed, "BlobFileWriter.Dispose(false) must not dispose managed BufferSegments.");
                GC.KeepAlive(headerSegment);
                GC.KeepAlive(dataStartSegment);
            }
            finally
            {
                headerSegment.Dispose();
                dataStartSegment.Dispose();
            }
            Assert.Equal(0, pool.ActiveRents);
        }

        [Fact]
        public void BlobFileWriterWriteNativeListOomRollsBackSegmentsAndKeepsListsSynchronized()
        {
            using var pool = new TrackingMemoryPool();
            var allocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            // Alloc #1 = _pageIds.EnsureCapacity(1); Alloc #2 = _pageOffset.EnsureCapacity(1) throws OOM.
            allocator.FailOnAllocOrdinal(2);
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(new ByteArrayPageSerializer(), 1, GlobalMemoryManager.Instance);
            var writer = new BlobFileWriter(_ => { }, pool, allocator);
            try
            {
                int activeRentsBefore = pool.ActiveRents;
                var rng = new Random(13);
                var largePage = new byte[24 * 1024]; // spans 2 x 16 KB segments
                rng.NextBytes(largePage);

                Assert.Throws<OutOfMemoryException>(() => writer.Write(1, new SerializableObject(new ByteArrayPage(largePage), serializer)));

                Assert.Equal(activeRentsBefore, pool.ActiveRents);
                Assert.Null(writer.DataStartSegment._next);
                Assert.Equal(0, writer.WrittenLength);
                Assert.Empty(writer.PageIds);
                Assert.Empty(writer.PageOffsets);
                Assert.Empty(writer.Crc32s);

                var validPage = new byte[256];
                Array.Fill(validPage, (byte)0x55);
                writer.Write(2, new SerializableObject(validPage));
                writer.Finish();

                Assert.Single(writer.PageIds);
                Assert.Equal(2, writer.PageIds[0]);
                int storedSize = writer.PageOffsets[1] - writer.PageOffsets[0];
                Assert.Equal(validPage.Length, storedSize);
                var storedSlice = writer.WrittenData.Slice(writer.PageOffsets[0], storedSize).ToArray();
                Assert.Equal(validPage, storedSlice);
                Assert.Equal(writer.Crc32s[0], Crc32.HashToUInt32(storedSlice));
            }
            finally
            {
                writer.Return();
            }
            Assert.Equal(0, pool.ActiveRents);
            Assert.Equal(0, allocator.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReservoirPersistentSessionDuplicateKeyWriteAndWriteAndCommitDoNotMutateActiveWriter()
        {
            using var pool = new TrackingMemoryPool();
            var provider = new TestDataProvider();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = provider,
                MemoryPool = pool
            });
            await storage.InitializeAsync(new StorageInitializationMetadata("dup_key", NullLoggerFactory.Instance, GlobalMemoryManager.Instance));
            using var session = (ReservoirPersistentSession)storage.CreateSession();

            var payload1 = new byte[512];
            Array.Fill(payload1, (byte)0x11);
            var payload2 = new byte[1024];
            Array.Fill(payload2, (byte)0x22);

            await session.Write(100, new SerializableObject(payload1));

            var activeWriter = (BlobFileWriter)typeof(ReservoirPersistentSession)
                .GetField("_fileWriter", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(session)!;
            int writtenBefore = activeWriter.WrittenLength;
            int pagesBefore = activeWriter.PageIds.Count;
            int activeRentsBefore = pool.ActiveRents;

            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(() => session.Write(100, new SerializableObject(payload2)));
            Assert.Equal(writtenBefore, activeWriter.WrittenLength);
            Assert.Equal(pagesBefore, activeWriter.PageIds.Count);
            Assert.Equal(activeRentsBefore, pool.ActiveRents);

            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(() => session.WriteAndCommitAsync(100, new SerializableObject(payload2)));
            Assert.Equal(writtenBefore, activeWriter.WrittenLength);
            Assert.Equal(pagesBefore, activeWriter.PageIds.Count);
            Assert.Equal(activeRentsBefore, pool.ActiveRents);

            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 1 }, false);
            Assert.Equal(payload1, (await storage.ReadAsync(100)).ToArray());
        }

        [Fact]
        public void BlobFileWriterExposesFullRentedOwnerLengthForTailReuse()
        {
            // Case 1: EnsureCapacity with non-power-of-two sizeHint on MemoryPool<byte>.Shared exposes full 32,768 rented bytes.
            var writer = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
            try
            {
                var span = writer.GetSpan(20_000);
                Assert.Equal(32_768, span.Length);
                writer.Advance(20_000);
                var tail = writer.GetSpan(12_768);
                Assert.Equal(12_768, tail.Length);
            }
            finally
            {
                writer.Return();
            }

            // Case 2: First data segment exposes full owner length when custom MemoryPool returns larger than InitialSegmentSize.
            using var largePool = new TrackingMemoryPool(minReturnSize: 32_768);
            var writer2 = new BlobFileWriter(_ => { }, largePool, GlobalMemoryManager.Instance);
            try
            {
                var firstSpan = writer2.GetSpan(16_384);
                Assert.Equal(32_768, firstSpan.Length);
                Assert.Equal(2, largePool.RentCount);
            }
            finally
            {
                writer2.Return();
            }
        }

        [Fact]
        public async Task ReservoirPersistentSessionAndAdminSessionUseConfiguredMemoryPool()
        {
            using var pool = new TrackingMemoryPool();
            var provider = new TestDataProvider();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = provider,
                MemoryPool = pool
            });
            await storage.InitializeAsync(new StorageInitializationMetadata("custom_pool", NullLoggerFactory.Instance, GlobalMemoryManager.Instance));

            // _adminSession's BlobFileWriter must rent its 16,384-byte data segment from ReservoirStorageOptions.MemoryPool during InitializeAsync.
            Assert.Contains(16_384, pool.RequestedSizes);
            int rentsAfterInit = pool.RentCount;

            using var session = storage.CreateSession();
            Assert.True(pool.RentCount > rentsAfterInit, "Expected CreateSession() to rent BlobFileWriter buffers from ReservoirStorageOptions.MemoryPool.");

            var payload = new byte[512];
            Array.Fill(payload, (byte)7);
            await session.Write(100, new SerializableObject(payload));
            await session.Commit();

            pool.ClearRequestedSizes();
            int rentsBeforeCheckpoint = pool.RentCount;
            await storage.CheckpointAsync(new byte[] { 1 }, false);

            Assert.True(pool.RentCount > rentsBeforeCheckpoint, "Expected _adminSession commit during CheckpointAsync to rent from ReservoirStorageOptions.MemoryPool.");
            // MergedBlobFileWriter only rents the 64-byte header from MemoryPool; 16,384 is uniquely _adminSession's replacement BlobFileWriter data segment.
            Assert.Contains(16_384, pool.RequestedSizes);
            Assert.Equal(payload, (await session.Read(100)).ToArray());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task CrossSessionReadDuringConcurrentFinishLayoutReturnsIntactMultiSegmentCompressedPage(bool typedRead)
        {
            var provider = new TestDataProvider();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = provider,
                MaxFileSize = 32 * 1024
            });
            await storage.InitializeAsync(new StorageInitializationMetadata("cross_session_read", NullLoggerFactory.Instance, GlobalMemoryManager.Instance));

            using var writerSession = (ReservoirPersistentSession)storage.CreateSession();
            using var readerSession = storage.CreateSession();
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(new ByteArrayPageSerializer(), 1, GlobalMemoryManager.Instance);

            var rng = new Random(77);
            var page1 = new byte[20 * 1024]; // multi-segment compressed page (> 16 KB)
            var page2 = new byte[20 * 1024]; // pushes writer past MaxFileSize = 32 KB, triggering FinishLayout
            rng.NextBytes(page1);
            rng.NextBytes(page2);

            await writerSession.Write(100, new SerializableObject(new ByteArrayPage(page1), serializer));

            // Hook FinishLayout and CopyWait on writerSession's active BlobFileWriter so a second session
            // must deterministically enter CopyPage's seqlock wait loop while the layout version is odd.
            var activeWriter = (BlobFileWriter)typeof(ReservoirPersistentSession)
                .GetField("_fileWriter", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(writerSession)!;
            Assert.NotNull(activeWriter.DataStartSegment.Next);

            var layoutEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var copyWaitEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseLayout = new ManualResetEventSlim(false);
            activeWriter.LayoutHookForTests = () =>
            {
                layoutEntered.TrySetResult();
                Assert.True(releaseLayout.Wait(TimeSpan.FromSeconds(30)), "Layout release gate timed out.");
            };
            activeWriter.CopyWaitHookForTests = () => copyWaitEntered.TrySetResult();

            Task<byte[]>? readTask = null;
            var rollTask = Task.Run(() => writerSession.Write(101, new SerializableObject(new ByteArrayPage(page2), serializer)));
            try
            {
                await layoutEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                readTask = Task.Run(async () =>
                {
                    if (typedRead)
                    {
                        return (await readerSession.Read(100, serializer)).Data;
                    }
                    var rawBytes = await readerSession.Read(100);
                    return serializer.Deserialize(new ReadOnlySequence<byte>(rawBytes), rawBytes.Length).Data;
                });

                var first = await Task.WhenAny(copyWaitEntered.Task, readTask).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Same(copyWaitEntered.Task, first);
                Assert.False(readTask.IsCompleted, "Cross-session read completed while the layout version was odd.");

                releaseLayout.Set();
                await rollTask.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(page1, await readTask.WaitAsync(TimeSpan.FromSeconds(10)));
            }
            finally
            {
                releaseLayout.Set();
                await rollTask.WaitAsync(TimeSpan.FromSeconds(10));
                if (readTask != null)
                {
                    await readTask.WaitAsync(TimeSpan.FromSeconds(10));
                }
                activeWriter.LayoutHookForTests = null;
                activeWriter.CopyWaitHookForTests = null;
            }
        }

        [Fact]
        public void MergedBlobFileWriterStartAddingSequencesWithExactBytesAvoidsOverAllocation()
        {
            var trackingAllocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, trackingAllocator);
            try
            {
                const int pageCount = 1000;
                var pageBytes = new byte[128];
                Array.Fill(pageBytes, (byte)0x3C);
                long exactBytes = (long)pageCount * pageBytes.Length;

                trackingAllocator.ClearRecordedSizes();

                merged.StartAddingSequencesWithBytes(exactBytes);
                for (int i = 0; i < pageCount; i++)
                {
                    merged.AddSequence(i + 1, 0, new ReadOnlySequence<byte>(pageBytes));
                }
                merged.FinishAddingSequences();
                merged.Finish();

                Assert.Single(trackingAllocator.AllocateSizes, (int)exactBytes);
                Assert.Empty(trackingAllocator.ReallocSizes);
                Assert.Equal(pageCount, merged.PageIds.Count);
            }
            finally
            {
                merged.Return();
            }
        }

        [Fact]
        public void MergedBlobFileWriterSequenceSizingBoundaryAndOverflowGuards()
        {
            var trackingAllocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, trackingAllocator);
            try
            {
                // 1. Default overload caps huge estimatedCount at 16 MiB without int overflow.
                trackingAllocator.ClearRecordedSizes();
                merged.StartAddingSequences(int.MaxValue);
                Assert.Contains(16 * 1024 * 1024, trackingAllocator.AllocateSizes);
                merged.CancelAddingSequences();

                // 2. Negative estimatedCount clamps to 0.
                trackingAllocator.ClearRecordedSizes();
                merged.StartAddingSequences(-5);
                Assert.Contains(0, trackingAllocator.AllocateSizes);
                merged.CancelAddingSequences();

                // 3. Negative estimatedBytes throws ArgumentOutOfRangeException without mutating state.
                trackingAllocator.ClearRecordedSizes();
                Assert.Throws<ArgumentOutOfRangeException>(() => merged.StartAddingSequencesWithBytes(-1));
                Assert.Empty(trackingAllocator.AllocateSizes);

                // 4. estimatedBytes > int.MaxValue throws OverflowException without mutating state.
                Assert.Throws<OverflowException>(() => merged.StartAddingSequencesWithBytes((long)int.MaxValue + 1));
                Assert.Empty(trackingAllocator.AllocateSizes);

                // 5. AddSequence with a valid >2 GiB logical ReadOnlySequence throws OverflowException cleanly without mutating state.
                merged.StartAddingSequencesWithBytes(64);
                merged.AddSequence(1, 0, new ReadOnlySequence<byte>(new byte[8]));

                var sharedChunk = new byte[1024 * 1024]; // 1 MiB reused across 2,049 segments = 2,049 MiB > int.MaxValue
                var head = new RepeatedSequenceSegment(sharedChunk, 0);
                var tail = head;
                for (int i = 1; i < 2049; i++)
                {
                    tail = tail.Append(sharedChunk);
                }
                var oversized = new ReadOnlySequence<byte>(head, 0, tail, sharedChunk.Length);
                Assert.True(oversized.Length > int.MaxValue);

                Assert.Throws<OverflowException>(() => merged.AddSequence(2, 0, oversized));
                Assert.Single(merged.PageIds.ToArray());

                // Batch remains cleanly cancellable and writer stays reusable.
                merged.CancelAddingSequences();
                merged.StartAddingSequencesWithBytes(16);
                merged.AddSequence(3, 0, new ReadOnlySequence<byte>(new byte[16]));
                merged.FinishAddingSequences();
                merged.Finish();
                Assert.Single(merged.PageIds.ToArray());
                Assert.Equal(3, merged.PageIds[0]);
            }
            finally
            {
                merged.Return();
            }
        }

        [Theory]
        [InlineData("_sequencesOffset")]
        [InlineData("_globalOffset")]
        public void MergedBlobFileWriterAddSequenceRejectsOffsetOverflowBeforeAllocationOrPublication(string offsetFieldName)
        {
            var trackingAllocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, trackingAllocator);
            try
            {
                merged.StartAddingSequencesWithBytes(16);
                var offsetField = typeof(MergedBlobFileWriter).GetField(offsetFieldName, BindingFlags.Instance | BindingFlags.NonPublic)!;
                offsetField.SetValue(merged, int.MaxValue);
                trackingAllocator.ClearRecordedSizes();

                Assert.Throws<OverflowException>(() => merged.AddSequence(1, 0, new ReadOnlySequence<byte>(new byte[1])));

                Assert.Empty(trackingAllocator.AllocateSizes);
                Assert.Empty(trackingAllocator.ReallocSizes);
                Assert.Equal(int.MaxValue, (int)offsetField.GetValue(merged)!);
                var otherOffsetField = typeof(MergedBlobFileWriter).GetField(
                    offsetFieldName == "_sequencesOffset" ? "_globalOffset" : "_sequencesOffset",
                    BindingFlags.Instance | BindingFlags.NonPublic)!;
                Assert.Equal(0, (int)otherOffsetField.GetValue(merged)!);
                Assert.Empty(merged.PageIds);
                Assert.Empty(merged.PageOffsets);
                Assert.Empty(merged.Crc32s);

                merged.CancelAddingSequences();
                merged.StartAddingSequencesWithBytes(16);
                merged.AddSequence(2, 0, new ReadOnlySequence<byte>(new byte[1]));
                merged.FinishAddingSequences();
                merged.Finish();
                Assert.Single(merged.PageIds);
                Assert.Equal(2, merged.PageIds[0]);
            }
            finally
            {
                merged.Return();
            }
        }

        [Fact]
        public void MergedBlobFileWriterAddSequenceDoublingPastOneGiBDoesNotClampToMimallocRejectedSize()
        {
            var allocator = new CapturingReallocAllocator(initialFakeLength: 1_100_000_000);
            var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, allocator);
            try
            {
                merged.StartAddingSequencesWithBytes(0);
                typeof(MergedBlobFileWriter)
                    .GetField("_sequencesOffset", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .SetValue(merged, 1_100_000_000);

                Assert.Throws<InvalidOperationException>(() => merged.AddSequence(1, 0, new ReadOnlySequence<byte>(new byte[16])));

                Assert.NotNull(allocator.CapturedReallocSize);
                int requested = allocator.CapturedReallocSize!.Value;
                long aligned4K = ((long)requested + 4095) & ~4095L;
                long aligned64K = ((long)requested + 65535) & ~65535L;
                Assert.True(aligned4K <= int.MaxValue, $"4 KiB aligned size {aligned4K} exceeds int.MaxValue.");
                Assert.True(aligned64K <= int.MaxValue, $"64 KiB aligned size {aligned64K} exceeds int.MaxValue.");
            }
            finally
            {
                merged.Return();
            }
        }

        [Fact]
        public async Task CompactionWithManySmallPagesAllocatesOnlySurvivingBytes()
        {
            var trackingAllocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var provider = new TestDataProvider();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = provider,
                MaxFileSize = 18_000,
                CompactionFileSizeRatioThreshold = 0.99f,
                SnapshotCheckpointInterval = 1
            });
            await storage.InitializeAsync(new StorageInitializationMetadata("compact_exact_bytes", NullLoggerFactory.Instance, trackingAllocator));
            using var session = storage.CreateSession();

            const int firstKey = 100;
            const int totalPages = 200;
            var payload = new byte[100];
            Array.Fill(payload, (byte)0xAB);
            for (int i = 0; i < totalPages; i++)
            {
                await session.Write(firstKey + i, new SerializableObject(payload));
            }
            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 1 }, false);

            // Delete 80 pages from the rolled 180-page data file so compaction runs on the remaining 100 pages (10,000 bytes >= MaxFileSize / 2).
            for (int i = 0; i < 80; i++)
            {
                await session.Delete(firstKey + i);
            }
            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 2 }, false);

            trackingAllocator.ClearRecordedSizes();
            await storage.CheckpointAsync(new byte[] { 3 }, false);

            // Old code allocated 100 * 16_384 = 1,638,400 bytes; new code allocates exactly 10,000 bytes.
            Assert.Contains(10_000, trackingAllocator.AllocateSizes);
            Assert.DoesNotContain(trackingAllocator.AllocateSizes, s => s >= 100 * 16_384);

            Assert.Equal(payload, (await session.Read(firstKey + 80)).ToArray());
            Assert.Equal(payload, (await session.Read(firstKey + totalPages - 1)).ToArray());
            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(async () => await session.Read(firstKey));
        }

        [Fact]
        public async Task CompactFileWithZeroSurvivingPagesSkipsSequenceAllocationAndKeepsWriterUsable()
        {
            var trackingAllocator = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            var provider = new TestDataProvider();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = provider,
                MaxFileSize = 1024,
                CompactionFileSizeRatioThreshold = 0.99f,
                SnapshotCheckpointInterval = 1
            });
            await storage.InitializeAsync(new StorageInitializationMetadata("compact_zero_survivors", NullLoggerFactory.Instance, trackingAllocator));
            using var session = storage.CreateSession();

            var payload = new byte[600];
            Array.Fill(payload, (byte)0x42);
            await session.Write(100, new SerializableObject(payload));
            await session.Write(101, new SerializableObject(payload));
            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 1 }, false);

            // Locate the rolled data file containing pages 100 and 101.
            var checkpointHandler = (CheckpointHandler)typeof(ReservoirPersistentStorage)
                .GetField("_checkpointHandler", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(storage)!;
            var rolledFile = Assert.Single(checkpointHandler.GetAllFileInformation(), f => f.FileSize > 1000);

            // Shadow both pages in _temporaryPageLocations so ReadDataFilePageIds yields 0 surviving pages during CompactFile.
            var updatedPayload = new byte[600];
            Array.Fill(updatedPayload, (byte)0x99);
            await session.Write(100, new SerializableObject(updatedPayload));
            await session.Write(101, new SerializableObject(updatedPayload));

            trackingAllocator.ClearRecordedSizes();
            await storage.CompactFile(rolledFile.FileId, rolledFile.FileSize, rolledFile.Crc64);

            // Zero surviving pages must skip StartAddingSequencesWithBytes entirely (zero sequence allocations).
            Assert.Empty(trackingAllocator.AllocateSizes);

            // Subsequent commit + checkpoint must still succeed and persist the updated pages.
            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 2 }, false);
            Assert.Equal(updatedPayload, (await storage.ReadAsync(100)).ToArray());
            Assert.Equal(updatedPayload, (await storage.ReadAsync(101)).ToArray());
        }

        [Fact]
        public void CompressedSerializerWithCodecWorkspacePoolPacksTightlyAndSteadyStateAllocatesZero()
        {
            using var pool = new TrackingMemoryPool();
            using var codecPool = new CodecWorkspacePool(GlobalMemoryManager.Instance, budgetBytes: 16 * 1024 * 1024, maxRecordBytes: 16 * 1024 * 1024, maxOneOffWorkspaces: 2);
            using var serializer = new CompressedStateSerializer<ByteArrayPage>(
                new ByteArrayPageSerializer(),
                3,
                GlobalMemoryManager.Instance,
                codecPool);

            var payload = new byte[100 * 1024];
            for (int i = 0; i < payload.Length; i++) payload[i] = (byte)((i / 256) & 0xFF);
            var page = new ByteArrayPage(payload);

            // Verify CodecWorkspacePool path packs tightly into 16 KB SOH segments in BlobFileWriter.
            var blobWriter = new BlobFileWriter(_ => { }, pool, GlobalMemoryManager.Instance);
            try
            {
                var locations = new ReadOnlySequence<byte>[16];
                for (int i = 0; i < locations.Length; i++)
                {
                    locations[i] = blobWriter.Write(i + 1, new SerializableObject(page, serializer));
                }
                blobWriter.Finish();

                for (var seg = blobWriter.DataStartSegment; seg != null; seg = seg._next)
                {
                    Assert.Equal(16_384, seg.MemoryOwner!.Memory.Length);
                }
                Assert.All(locations, loc => Assert.Equal(payload, serializer.Deserialize(loc, (int)loc.Length).Data));
            }
            finally
            {
                blobWriter.Return();
            }

#if !DEBUG
            // Verify steady-state Serialize into warmed contiguous writers allocates 0 managed bytes.
            var abw = new ArrayBufferWriter<byte>(16 * 1024);
            using var fcWriter = new FileCacheBufferWriter(GlobalMemoryManager.Instance, 16 * 1024);
            for (int i = 0; i < 32; i++)
            {
                abw.ResetWrittenCount();
                serializer.Serialize(abw, page);
                fcWriter.Reset(16 * 1024);
                serializer.Serialize(fcWriter, page);
            }

            // Steady-state Serialize reuses CodecWorkspacePool + ArrayPool<byte>.Shared without allocating 128 KB compress buffers.
            // On .NET 10+, JIT stack-allocates ZstdSharp's tiny internal scratch (0 B); on .NET 8, ZstdSharp allocates ~576 B/call (< 16 KB total vs > 2 MB without pooling).
            long beforeAbw = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 16; i++)
            {
                abw.ResetWrittenCount();
                serializer.Serialize(abw, page);
            }
            long abwAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeAbw;
            long beforeFc = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 16; i++)
            {
                fcWriter.Reset(16 * 1024);
                serializer.Serialize(fcWriter, page);
            }
            long fcAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeFc;
#if NET10_0_OR_GREATER
            Assert.Equal(0, abwAlloc);
            Assert.Equal(0, fcAlloc);
#else
            Assert.True(abwAlloc < 16 * 1024, $"Expected pooled steady-state allocation < 16 KB across 16 x 100 KB pages, observed {abwAlloc} B");
            Assert.True(fcAlloc < 16 * 1024, $"Expected pooled steady-state allocation < 16 KB across 16 x 100 KB pages, observed {fcAlloc} B");
#endif
#endif
        }
    }
}
