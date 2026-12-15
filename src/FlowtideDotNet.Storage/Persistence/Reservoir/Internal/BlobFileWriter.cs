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

using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Persistence.Reservoir.Internal
{
    internal class BlobFileWriter : PagesFile, IBufferWriter<byte>, IFileWithSequence
    {
        private const int HeaderSize = 64;

        private readonly Action<PagesFile> doneFunc;
        private readonly MemoryPool<byte> _memoryPool;
        private const int InitialSegmentSize = 16 * 1024;
        private readonly BufferSegment _headerData;
        private BufferSegment _pageIdsSegment;
        private BufferSegment _pageOffsetsSegment;
        private BufferSegment _head;
        private BufferSegment _end;
        private int endIndex = 0;
        private int _writtenBytes = 0;
        private readonly PrimitiveList<long> _pageIds;
        private readonly PrimitiveList<int> _pageOffset;
        private readonly PrimitiveList<uint> _crc32s;
        private SequencePosition _advancedPosition;
        private bool disposedValue;
        private readonly BufferSegment _dataStart;
        private bool _finished = false;
        private readonly object _lock = new object();
        private readonly System.IO.Hashing.Crc32 crc = new System.IO.Hashing.Crc32();
        private ulong _crc64;
        private bool _layoutFinished;
        // Odd while the layout is being rewritten
        private int _layoutVersion;

        private int _rentCounter;

        public BlobFileWriter(Action<PagesFile> doneFunc, MemoryPool<byte> memoryPool, IMemoryAllocator memoryAllocator)
        {
            this.doneFunc = doneFunc;
            this._memoryPool = memoryPool;
            try
            {
                _headerData = RentSegment(HeaderSize, HeaderSize);
                _headerData.End = HeaderSize;
                _head = _headerData;
                _end = _head;
                var firstDataSegment = RentSegment(InitialSegmentSize);
                _dataStart = firstDataSegment;
                _pageIds = new PrimitiveList<long>(memoryAllocator);
                _pageOffset = new PrimitiveList<int>(memoryAllocator);
                _crc32s = new PrimitiveList<uint>(memoryAllocator);
                _pageIdsSegment = new BufferSegment(_pageIds.SlicedMemory);
                _pageOffsetsSegment = new BufferSegment(_pageOffset.SlicedMemory);
                _end.SetNext(_pageIdsSegment);
                _end = _pageIdsSegment;
                _end.SetNext(_pageOffsetsSegment);
                _end = _pageOffsetsSegment;
                _end.SetNext(firstDataSegment);
                _end = firstDataSegment;

                _advancedPosition = WrittenData.Start;
                _rentCounter = 1;
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        public ReadOnlySequence<byte> WrittenData => new ReadOnlySequence<byte>(_head, 0, _end, endIndex);

        public BufferSegment CurrentSegment => _end;
        public int CurrentIndex => endIndex;

        public BufferSegment DataStartSegment => _dataStart;

        public int WrittenLength => _writtenBytes;

        public override PrimitiveList<long> PageIds => _pageIds;

        public override PrimitiveList<int> PageOffsets => _pageOffset;

        public override PrimitiveList<uint> Crc32s => _crc32s;

        public override int FileSize => _writtenBytes + HeaderSize;

        public override ulong Crc64 => _crc64;

        internal bool IsLayoutFinished => _layoutFinished;

        /// <summary>
        /// Runs right before the file is summed, so a test can hold the checksum open.
        /// </summary>
        internal Action? ChecksumHookForTests { get; set; }

        /// <summary>
        /// Test hook, runs inside a page copy.
        /// </summary>
        internal Action? CopyHookForTests { get; set; }

        /// <summary>
        /// Test hook, runs while the layout version is odd.
        /// </summary>
        internal Action? LayoutHookForTests { get; set; }

        /// <summary>
        /// Test hook, runs when a copy must wait.
        /// </summary>
        internal Action? CopyWaitHookForTests { get; set; }

        public ReadOnlySequence<byte> Write(long key, SerializableObject value)
        {
            return Write(key, value, out _);
        }

        public ReadOnlySequence<byte> Write(long key, SerializableObject value, out uint crc32)
        {
            lock (_lock)
            {
                var position = WrittenLength;
                var startSegment = CurrentSegment;
                var segmentPosition = CurrentIndex;
                var startPageCount = _pageIds.Count;
                crc.Reset();
                try
                {
                    if (value.PreSerializedData is { } data)
                    {
                        WriteSerialized(data.Span);
                    }
                    else
                    {
                        value.Serialize(this);
                    }
                    var endSegment = CurrentSegment;
                    var endSegmentPosition = CurrentIndex;
                    var crcNumber = crc.GetCurrentHashAsUInt32();
                    _pageIds.EnsureCapacity(startPageCount + 1);
                    _pageOffset.EnsureCapacity(startPageCount + 1);
                    _crc32s.EnsureCapacity(startPageCount + 1);
                    _pageIds.Add(key);
                    _pageOffset.Add(position);
                    _crc32s.Add(crcNumber);
                    crc32 = crcNumber;
                    return new ReadOnlySequence<byte>(startSegment, segmentPosition, endSegment, endSegmentPosition);
                }
                catch
                {
                    var orphan = startSegment._next;
                    startSegment.ClearNext();
                    while (orphan != null)
                    {
                        var next = orphan._next;
                        orphan.Dispose();
                        orphan = next;
                    }
                    if (!_finished)
                    {
                        startSegment.UpdateMemory_Unsafe(startSegment.AvailableMemory);
                    }
                    _end = startSegment;
                    endIndex = segmentPosition;
                    _writtenBytes = position;
                    throw;
                }
            }
        }

        // Keeps the earlier reads before this one
        private int LayoutVersionAfterReads()
        {
            Interlocked.MemoryBarrier();
            return Volatile.Read(ref _layoutVersion);
        }

        /// <summary>
        /// Copies a page to a pooled array, also during a roll.
        /// </summary>
        /// <remarks>
        /// Hold a rent on the file, return the array to the shared pool.
        /// </remarks>
        internal byte[] CopyPage(ReadOnlySequence<byte> page, out int length)
        {
            var spin = new SpinWait();
            while (true)
            {
                int version = Volatile.Read(ref _layoutVersion);
                if ((version & 1) == 0)
                {
                    byte[]? copy = null;
                    try
                    {
                        // The length comes from segment indices that a roll rewrites
                        length = checked((int)page.Length);
                        CopyHookForTests?.Invoke();
                        copy = ArrayPool<byte>.Shared.Rent(length);
                        page.CopyTo(copy);
                        if (LayoutVersionAfterReads() == version)
                        {
                            return copy;
                        }
                    }
                    catch (Exception) when (LayoutVersionAfterReads() != version)
                    {
                        // The layout changed under the copy
                    }
                    if (copy != null)
                    {
                        ArrayPool<byte>.Shared.Return(copy);
                    }
                }
                else
                {
                    CopyWaitHookForTests?.Invoke();
                }
                spin.SpinOnce();
            }
        }

        private void WriteSerialized(ReadOnlySpan<byte> data)
        {
            if (data.IsEmpty && !_finished)
            {
                return;
            }

            do
            {
                var available = _end.AvailableMemory.Length - endIndex;
                var sizeHint = Math.Min(data.Length, available);
                if (available == 0 && data.Length > InitialSegmentSize)
                {
                    // Large chunks must fit without unused pooled capacity.
                    sizeHint = 1 << BitOperations.Log2((uint)data.Length);
                }

                var destination = GetSpan(sizeHint);
                var count = Math.Min(data.Length, destination.Length);
                data.Slice(0, count).CopyTo(destination);
                Advance(count);
                data = data.Slice(count);
            } while (!data.IsEmpty);
        }

        public void Advance(int count)
        {
            crc.Append(_end.AvailableMemory.Slice(endIndex, count).Span);
            endIndex += count;
            _writtenBytes += count;
        }

        private BufferSegment RentSegment(int minSize, int? exactLength = null)
        {
            var owner = _memoryPool.Rent(minSize);
            try
            {
                return new BufferSegment(owner, exactLength ?? owner.Memory.Length);
            }
            catch
            {
                owner.Dispose();
                throw;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void EnsureCapacity(ref readonly int sizeHint)
        {
            if (_finished) 
            { 
                throw new InvalidOperationException("Cannot write to BlobFileWriter after it has been finished.");
            }
            var available = _end.AvailableMemory.Length - endIndex;
            if (available == 0 || sizeHint > available)
            {
                var segmentSize = Math.Max(sizeHint, InitialSegmentSize);
                var newSegment = RentSegment(segmentSize);
                // Truncate before linking so running index calculates correctly.
                _end.End = endIndex;
                _end.SetNext(newSegment);
                _end = newSegment;
                endIndex = 0;
            }
        }

        public void FinishDataOnly()
        {
            _finished = true;
            _end.End = endIndex;
        }

        public void Finish()
        {
            FinishLayout();
            ComputeChecksum();
        }

        /// <summary>
        /// Finishes the layout, readers see an odd version meanwhile.
        /// </summary>
        internal void FinishLayout()
        {
            lock (_lock)
            {
                Interlocked.Increment(ref _layoutVersion);
                try
                {
                    LayoutHookForTests?.Invoke();
                    SettleLayout();
                }
                finally
                {
                    Interlocked.Increment(ref _layoutVersion);
                }
            }
        }

        private void SettleLayout()
        {
            lock (_lock)
            {
                if (_finished)
                {
                    throw new FlowtidePersistentStorageException("Tried to finish a file already finished");
                }
                // add the last offset
                _pageOffset.Add(WrittenLength);
                _finished = true;
                // Truncate final segment before calculating running indices.
                _end.End = endIndex;

                _pageIdsSegment.UpdateMemory_Unsafe(_pageIds.SlicedMemory);
                _pageOffsetsSegment.UpdateMemory_Unsafe(_pageOffset.SlicedMemory);

                _head.UpdateRunningIndices();

                var pageIdsOffset = _pageIdsSegment.RunningIndex;
                var pageOffsetsOffset = _pageOffsetsSegment.RunningIndex;
                var idsAndOffsetsOffset = (int)(_pageOffsetsSegment.RunningIndex + _pageOffsetsSegment.Length);
                // Update page offsets
                for (int i = 0; i < _pageOffset.Count; i++)
                {
                    _pageOffset[i] = _pageOffset[i] + idsAndOffsetsOffset;
                }

                var headerData = _headerData.AvailableMemory.Span;

                // Write magic number
                BinaryPrimitives.WriteInt32LittleEndian(headerData, MagicNumbers.DataFileMagicNumber);
                headerData = headerData.Slice(4);

                // Write version
                BinaryPrimitives.WriteInt16LittleEndian(headerData, 1);
                headerData = headerData.Slice(2);

                // Flags
                BinaryPrimitives.WriteInt16LittleEndian(headerData, 0);
                headerData = headerData.Slice(2);

                // Write page count
                BinaryPrimitives.WriteInt32LittleEndian(headerData, _pageIds.Count);
                headerData = headerData.Slice(4);

                // Write offset to page ids
                BinaryPrimitives.WriteInt32LittleEndian(headerData, (int)pageIdsOffset);
                headerData = headerData.Slice(4);

                // Write offset to page offsets
                BinaryPrimitives.WriteInt32LittleEndian(headerData, (int)pageOffsetsOffset);
                headerData = headerData.Slice(4);

                // Write offset to page data start
                BinaryPrimitives.WriteInt32LittleEndian(headerData, idsAndOffsetsOffset);
                _layoutFinished = true;
            }
        }

        /// <summary>
        /// Sums the finished file, its bytes no longer change so page reads go on meanwhile.
        /// </summary>
        internal void ComputeChecksum()
        {
            // FinishDataOnly marks a file finished without a layout, that file is never summed here.
            if (!_layoutFinished)
            {
                throw new FlowtidePersistentStorageException("Tried to sum a file before its layout was finished");
            }
            ChecksumHookForTests?.Invoke();
            System.IO.Hashing.Crc64 crc64 = new System.IO.Hashing.Crc64();
            foreach (var segment in WrittenData)
            {
                crc64.Append(segment.Span);
            }
            _crc64 = crc64.GetCurrentHashAsUInt64();
        }

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            EnsureCapacity(in sizeHint);
            return _end.AvailableMemory.Slice(endIndex);
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            EnsureCapacity(in sizeHint);
            return _end.AvailableMemory.Span.Slice(endIndex);
        }

        public override bool TryRead(out ReadResult result)
        {
            var data = WrittenData;
            if (data.End.Equals(_advancedPosition))
            {
                result = new ReadResult(ReadOnlySequence<byte>.Empty, false, true);
                return false;
            }
            result = new ReadResult(WrittenData.Slice(_advancedPosition), false, true);
            return true;
        }

        public override ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
        {
            TryRead(out var result);
            return ValueTask.FromResult(result);
        }

        public override void AdvanceTo(SequencePosition consumed)
        {
            var obj = consumed.GetObject();

            if (obj is byte[] byteArr && byteArr.Length == 0)
            {
                // Nothing was read, so we don't advance
                return;
            }

            _advancedPosition = consumed;
        }

        public override void AdvanceTo(SequencePosition consumed, SequencePosition examined)
        {
            _advancedPosition = consumed;
        }

        public override void CancelPendingRead()
        {
            _advancedPosition = default;
        }

        public override void Complete(Exception? exception = null)
        {
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!disposedValue)
            {
                if (disposing)
                {
                    var segment = _head;
                    while (segment != null)
                    {
                        var next = segment._next;
                        segment.Dispose();
                        segment = next;
                    }

                    _dataStart?.Dispose();
                }

                // Native memory lists must be freed on both deterministic disposal and finalization;
                // they may be unassigned if the constructor threw.
                _pageIds?.Dispose();
                _pageOffset?.Dispose();
                _crc32s?.Dispose();

                disposedValue = true;
            }
        }

        ~BlobFileWriter()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: false);
        }

        private void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }

        public override void DoneWriting()
        {
            doneFunc(this);
        }

        public bool TryRent()
        {
            int current = Volatile.Read(ref _rentCounter);
            while (true)
            {
                // Never rented again once it is returned, also when returned twice
                if (current <= 0) return false;
                int old = Interlocked.CompareExchange(ref _rentCounter, current + 1, current);
                if (old == current) return true;
                current = old;
            }
        }

        public override void Return()
        {
            if (Interlocked.Decrement(ref _rentCounter) == 0)
            {
                Dispose();
            }
        }
    }
}
