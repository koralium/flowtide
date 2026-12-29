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

using FlowtideDotNet.Storage.FileCache.Internal;
using FlowtideDotNet.Storage.FileCache.Internal.Unix;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Utils;
using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Threading.Tasks;

namespace FlowtideDotNet.Storage.FileCache
{
    internal class FileCache : IDisposable, IFileCache
    {
        private sealed class SegmentEntry
        {
            public readonly IFileCacheWriter Writer;
            private int _inFlightIo;
            private int _disposeRequested;

            public SegmentEntry(IFileCacheWriter writer)
            {
                Writer = writer;
            }

            public void EnterIo() => Interlocked.Increment(ref _inFlightIo);

            public void ExitIo()
            {
                if (Interlocked.Decrement(ref _inFlightIo) == 0 && Volatile.Read(ref _disposeRequested) != 0)
                {
                    if (Interlocked.Exchange(ref _disposeRequested, 2) == 1)
                    {
                        Writer.Dispose();
                    }
                }
            }

            public void RequestDispose()
            {
                if (Interlocked.CompareExchange(ref _disposeRequested, 1, 0) == 0)
                {
                    if (Volatile.Read(ref _inFlightIo) == 0)
                    {
                        if (Interlocked.Exchange(ref _disposeRequested, 2) == 1)
                        {
                            Writer.Dispose();
                        }
                    }
                }
            }
        }

        private readonly long cacheSegmentSize;
        private readonly object m_lock = new object();
        private readonly object m_writeLock = new object();
        private readonly FileCacheOptions fileCacheOptions;
        private readonly string fileName;
        private readonly IMemoryAllocator m_memoryAllocator;
        private readonly int m_sectorSize;
        private readonly Dictionary<long, LinkedListNode<Allocation>> allocatedPages = new Dictionary<long, LinkedListNode<Allocation>>();
        private readonly LinkedList<Allocation> memoryNodes = new LinkedList<Allocation>();
        private readonly List<LinkedListNode<Allocation>>?[] _freeBuckets = new List<LinkedListNode<Allocation>>?[64];
        private ulong _nonEmptyBuckets;
        private int _freePageCount;
        private LinkedListNode<Allocation>? _spareEmptySegmentNode;
        private readonly Stack<LinkedListNode<Allocation>> _nodePool = new Stack<LinkedListNode<Allocation>>();

        private readonly Dictionary<int, SegmentEntry> segmentWriters = new Dictionary<int, SegmentEntry>();
        private readonly Func<int, IFileCacheWriter> createWriterFunc;
        private bool disposedValue;
        private bool _hasInFlightWrite;
        private long _inFlightWriteKey;
        private bool _inFlightWriteFreed;

        private FileCacheBufferWriter _bufferWriter;

        public FileCache(FileCacheOptions fileCacheOptions, string fileName, IMemoryAllocator memoryAllocator)
            : this(fileCacheOptions, fileName, memoryAllocator, customCreateWriterFunc: null, enableOverlappedReads: false)
        {
        }

        internal FileCache(FileCacheOptions fileCacheOptions, string fileName, IMemoryAllocator memoryAllocator, bool enableOverlappedReads)
            : this(fileCacheOptions, fileName, memoryAllocator, customCreateWriterFunc: null, enableOverlappedReads)
        {
        }

        internal FileCache(FileCacheOptions fileCacheOptions, string fileName, IMemoryAllocator memoryAllocator, Func<int, IFileCacheWriter>? customCreateWriterFunc)
            : this(fileCacheOptions, fileName, memoryAllocator, customCreateWriterFunc, enableOverlappedReads: false)
        {
        }

        private FileCache(FileCacheOptions fileCacheOptions, string fileName, IMemoryAllocator memoryAllocator, Func<int, IFileCacheWriter>? customCreateWriterFunc, bool enableOverlappedReads)
        {
            cacheSegmentSize = fileCacheOptions.SegmentSize;
            this.fileCacheOptions = fileCacheOptions;
            this.fileName = fileName;
            this.m_memoryAllocator = memoryAllocator;
            m_sectorSize = GetSectorSize();
            _bufferWriter = new FileCacheBufferWriter(memoryAllocator, m_sectorSize);

            if (customCreateWriterFunc != null)
            {
                createWriterFunc = customCreateWriterFunc;
            }
            else if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux) && fileCacheOptions.UseDirectIOOnLinux)
            {
                createWriterFunc = (i) => new FileCacheUnixDirectWriter(GenerateFileName(i), m_sectorSize, fileCacheOptions);
            }
            else
            {
                createWriterFunc = (i) => new FileCacheSegmentWriter(GenerateFileName(i), fileCacheOptions, enableOverlappedReads);
            }
        }

        private int GetSectorSize()
        {
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                if (WindowsNative.GetDiskFreeSpace(GenerateFileName(0), out uint lpSectorsPerCluster,
                                        out uint sectorSize,
                                        out uint lpNumberOfFreeClusters,
                                        out uint lpTotalNumberOfClusters))
                {
                    return (int)sectorSize;
                }
                return 512;
            }
            else if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                return UnixFileSystemInfo.GetAlignment(GenerateFileName(0));
            }
            return 512;
        }

        public void Free(in long pageKey)
        {
            lock (m_lock)
            {
                Free_NoLock(pageKey);
            }
        }

        private string GenerateFileName(int fileNumber)
        {
            return Path.Combine(fileCacheOptions.DirectoryPath, $"fileCache.{fileName}.{fileNumber}.data");
        }

        private LinkedListNode<Allocation> RentNode_NoLock(in Allocation value)
        {
            if (_nodePool.Count > 0)
            {
                var node = _nodePool.Pop();
                node.ValueRef = value;
                return node;
            }
            return new LinkedListNode<Allocation>(value);
        }

        private void ReturnNode_NoLock(LinkedListNode<Allocation> node)
        {
            node.ValueRef = default;
            node.ValueRef.freeBucketIndex = -1;
            if (_nodePool.Count < 4096)
            {
                _nodePool.Push(node);
            }
        }

        private void AddFreePage_NoLock(LinkedListNode<Allocation> node)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            Debug.Assert(node.ValueRef.allocatedSize > 0);
            Debug.Assert(node.ValueRef.freeBucketIndex < 0);
            int bucket = BitOperations.Log2((ulong)node.ValueRef.allocatedSize);
            var list = _freeBuckets[bucket];
            if (list == null)
            {
                list = new List<LinkedListNode<Allocation>>(4);
                _freeBuckets[bucket] = list;
            }
            node.ValueRef.freeBucketIndex = list.Count;
            list.Add(node);
            _nonEmptyBuckets |= 1UL << bucket;
            _freePageCount++;
        }

        private void RemoveFreePage_NoLock(LinkedListNode<Allocation> node)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            int idx = node.ValueRef.freeBucketIndex;
            if (idx < 0)
            {
                return;
            }
            int bucket = BitOperations.Log2((ulong)node.ValueRef.allocatedSize);
            var list = _freeBuckets[bucket]!;
            int lastIdx = list.Count - 1;
            if (idx != lastIdx)
            {
                var moved = list[lastIdx];
                list[idx] = moved;
                moved.ValueRef.freeBucketIndex = idx;
            }
            list.RemoveAt(lastIdx);
            node.ValueRef.freeBucketIndex = -1;
            if (list.Count == 0)
            {
                _nonEmptyBuckets &= ~(1UL << bucket);
            }
            _freePageCount--;
        }

        private LinkedListNode<Allocation>? TryPopFreePage_NoLock(long allocationSize)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            int minBucket = BitOperations.Log2((ulong)allocationSize);
            ulong eligible = _nonEmptyBuckets >> minBucket;
            if (eligible == 0)
            {
                return null;
            }
            int bucket = minBucket + BitOperations.TrailingZeroCount(eligible);
            var list = _freeBuckets[bucket]!;
            int lastIdx = list.Count - 1;
            var node = list[lastIdx];
            list.RemoveAt(lastIdx);
            node.ValueRef.freeBucketIndex = -1;
            if (list.Count == 0)
            {
                _nonEmptyBuckets &= ~(1UL << bucket);
            }
            _freePageCount--;
            if (node == _spareEmptySegmentNode)
            {
                _spareEmptySegmentNode = null;
            }
            return node;
        }

        private bool TryRemoveEmptySegment_NoLock(LinkedListNode<Allocation> node, bool allowSpareRetention = true)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            Debug.Assert(node.ValueRef.freeBucketIndex < 0);
            if (((node.Previous != null && node.Previous.ValueRef.fileNumber != node.ValueRef.fileNumber) || node.Previous == null) &&
                (node.Next == null || node.ValueRef.fileNumber != node.Next.ValueRef.fileNumber))
            {
                if (allowSpareRetention && allocatedPages.Count > 0 && _spareEmptySegmentNode == null)
                {
                    // Retain one spare empty segment while other segments hold live pages to avoid COW segment thrash.
                    _spareEmptySegmentNode = node;
                    return false;
                }
                int fileNumber = node.ValueRef.fileNumber;
                memoryNodes.Remove(node);
                ReturnNode_NoLock(node);
                if (segmentWriters.TryGetValue(fileNumber, out var segment))
                {
                    segmentWriters.Remove(fileNumber);
                    segment.RequestDispose();
                }
                else
                {
                    throw new InvalidOperationException("Segment not found");
                }
                return true;
            }
            return false;
        }

        private void ReleaseSpareSegmentIfEmpty_NoLock()
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            if (allocatedPages.Count == 0 && _spareEmptySegmentNode != null)
            {
                var spare = _spareEmptySegmentNode;
                _spareEmptySegmentNode = null;
                RemoveFreePage_NoLock(spare);
                TryRemoveEmptySegment_NoLock(spare);
            }
        }

        private void Free_NoLock(in long pageKey)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            if (_hasInFlightWrite && _inFlightWriteKey == pageKey)
            {
                _inFlightWriteFreed = true;
            }
            if (allocatedPages.TryGetValue(pageKey, out var node))
            {
                allocatedPages.Remove(pageKey);
                RetireNode_NoLock(node);
                ReleaseSpareSegmentIfEmpty_NoLock();
            }
        }

        private void RetireNode_NoLock(LinkedListNode<Allocation> node, bool allowSpareRetention = true)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            if (node.ValueRef.activeReaders > 0)
            {
                node.ValueRef.pageKey = long.MinValue;
                node.ValueRef.pendingFree = true;
                return;
            }
            ReleaseNodeImmediate_NoLock(node, allowSpareRetention);
        }

        private void ReleaseNodeImmediate_NoLock(LinkedListNode<Allocation> node, bool allowSpareRetention = true)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            if (node.List == null)
            {
                return;
            }
            node.ValueRef.pendingFree = false;
            node.ValueRef.pageKey = null;
            if (node.Next != null && node.Next.ValueRef.pageKey == null && node.Next.ValueRef.fileNumber == node.ValueRef.fileNumber)
            {
                var nextNode = node.Next;
                RemoveFreePage_NoLock(nextNode);
                node.ValueRef.allocatedSize += nextNode.ValueRef.allocatedSize;
                memoryNodes.Remove(nextNode);
                ReturnNode_NoLock(nextNode);
            }
            if (node.Previous != null && node.Previous.ValueRef.pageKey == null && node.Previous.ValueRef.fileNumber == node.ValueRef.fileNumber)
            {
                var previousNode = node.Previous;
                RemoveFreePage_NoLock(previousNode);
                previousNode.ValueRef.allocatedSize += node.ValueRef.allocatedSize;
                memoryNodes.Remove(node);
                ReturnNode_NoLock(node);
                node = previousNode;
            }
            if (!TryRemoveEmptySegment_NoLock(node, allowSpareRetention))
            {
                AddFreePage_NoLock(node);
            }
            ReleaseSpareSegmentIfEmpty_NoLock();
        }

        public void FreeAll(IEnumerable<long> keysToFree)
        {
            lock (m_writeLock)
            {
                lock (m_lock)
                {
                    var keys = allocatedPages.Keys.ToList();
                    foreach (var key in keys)
                    {
                        Free_NoLock(key);
                    }
                }
            }
        }

        public void Allocate(long pageKey, int size)
        {
            lock (m_lock)
            {
                if (disposedValue)
                {
                    throw new ObjectDisposedException(nameof(FileCache));
                }
                Allocate_NoLock(pageKey, size);
            }
        }

        private LinkedListNode<Allocation>? TryReserveSlot_NoLock(int allocationByteLength, int logicalSize)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));

            var allocationSize = UpperPowerOfTwo(allocationByteLength);
            if (allocationSize > cacheSegmentSize)
            {
                return null;
            }

            var iteratorNode = TryPopFreePage_NoLock(allocationSize);
            if (iteratorNode == null)
            {
                int nextFileNumber = 0;
                while (segmentWriters.ContainsKey(nextFileNumber))
                {
                    nextFileNumber++;
                }
                segmentWriters.Add(nextFileNumber, new SegmentEntry(createWriterFunc(nextFileNumber)));
                iteratorNode = RentNode_NoLock(new Allocation()
                {
                    fileNumber = nextFileNumber,
                    pageKey = null,
                    position = 0,
                    allocatedSize = cacheSegmentSize,
                    size = 0,
                    freeBucketIndex = -1
                });
                memoryNodes.AddLast(iteratorNode);
            }

            iteratorNode.ValueRef.pageKey = long.MinValue;
            iteratorNode.ValueRef.size = logicalSize;
            iteratorNode.ValueRef.activeReaders = 0;
            iteratorNode.ValueRef.pendingFree = false;
            iteratorNode.ValueRef.freeBucketIndex = -1;

            var remaining = iteratorNode.ValueRef.allocatedSize - allocationSize;
            iteratorNode.ValueRef.allocatedSize = allocationSize;
            if (remaining > 0)
            {
                var newNode = RentNode_NoLock(new Allocation()
                {
                    fileNumber = iteratorNode.ValueRef.fileNumber,
                    pageKey = null,
                    position = iteratorNode.ValueRef.position + allocationSize,
                    allocatedSize = remaining,
                    freeBucketIndex = -1
                });
                memoryNodes.AddAfter(iteratorNode, newNode);
                AddFreePage_NoLock(newNode);
            }
            return iteratorNode;
        }

        private void Allocate_NoLock(long pageKey, int size)
        {
            var node = TryReserveSlot_NoLock(size, size) ?? throw new InvalidOperationException("Cache is full");
            node.ValueRef.pageKey = pageKey;
            allocatedPages.Add(pageKey, node);
        }

        public void Write(long id, SerializableObject serializableObject)
        {
            lock (m_writeLock)
            {
                if (Volatile.Read(ref disposedValue))
                {
                    throw new ObjectDisposedException(nameof(FileCache));
                }
                _bufferWriter.Reset(4096);
                serializableObject.Serialize(_bufferWriter);
                Write(id, _bufferWriter.Memory, _bufferWriter.Position);
            }
        }

        /// <summary>
        /// Writes data for a page key to storage using copy-on-write publication.
        /// </summary>
        private void Write(long pageKey, Memory<byte> data, int size)
        {
            long position;
            SegmentEntry? segmentEntry;
            LinkedListNode<Allocation> reservedNode;

            lock (m_lock)
            {
                if (disposedValue)
                {
                    throw new ObjectDisposedException(nameof(FileCache));
                }
                reservedNode = TryReserveSlot_NoLock(data.Length, size) ?? throw new InvalidOperationException("Cache is full");
                position = reservedNode.ValueRef.position;
                if (!segmentWriters.TryGetValue(reservedNode.ValueRef.fileNumber, out segmentEntry))
                {
                    ReleaseNodeImmediate_NoLock(reservedNode);
                    throw new InvalidOperationException("Segment not found");
                }
                _hasInFlightWrite = true;
                _inFlightWriteKey = pageKey;
                _inFlightWriteFreed = false;
                segmentEntry.EnterIo();
            }

            try
            {
                segmentEntry.Writer.Write(position, data);
            }
            catch
            {
                segmentEntry.ExitIo();
                lock (m_lock)
                {
                    _hasInFlightWrite = false;
                    if (!disposedValue && reservedNode.List != null)
                    {
                        RetireNode_NoLock(reservedNode, allowSpareRetention: false);
                    }
                }
                throw;
            }

            segmentEntry.ExitIo();
            lock (m_lock)
            {
                bool freedDuringWrite = _inFlightWriteFreed;
                _hasInFlightWrite = false;
                if (disposedValue || freedDuringWrite)
                {
                    if (reservedNode.List != null)
                    {
                        RetireNode_NoLock(reservedNode);
                    }
                }
                else
                {
                    allocatedPages.TryGetValue(pageKey, out var oldNode);
                    reservedNode.ValueRef.pageKey = pageKey;
                    reservedNode.ValueRef.size = size;
                    allocatedPages[pageKey] = reservedNode;
                    if (oldNode != null)
                    {
                        RetireNode_NoLock(oldNode);
                    }
                }
            }
        }

        public bool Exists(long pageKey)
        {
            lock (m_lock)
            {
                return allocatedPages.ContainsKey(pageKey);
            }
        }

        internal sealed record LayoutForTests(
            int Alignment,
            IReadOnlyDictionary<long, (int Size, long AllocatedSize)> Allocations,
            int AllocationIndexCount,
            int AllocationIndexCapacity,
            int MemoryNodeCount,
            int AllocatedNodeCount,
            int FreeNodeCount,
            int FreeIndexCount,
            long HighestAllocatedEnd,
            IReadOnlyDictionary<int, long> SegmentLengths,
            int BufferWriterCapacity,
            int DirectReadBufferSize);

        // Allocator state read under its lock, segment lengths come from each live writer
        internal LayoutForTests GetLayoutForTests()
        {
            lock (m_lock)
            {
                var allocations = new Dictionary<long, (int Size, long AllocatedSize)>();
                int allocatedNodes = 0;
                int freeNodes = 0;
                long highestEnd = 0;
                for (var node = memoryNodes.First; node != null; node = node.Next)
                {
                    if (node.ValueRef.pageKey.HasValue && node.ValueRef.pageKey.Value != long.MinValue)
                    {
                        allocatedNodes++;
                        allocations[node.ValueRef.pageKey.Value] = (node.ValueRef.size, node.ValueRef.allocatedSize);
                        highestEnd = Math.Max(highestEnd, node.ValueRef.position + node.ValueRef.allocatedSize);
                    }
                    else if (!node.ValueRef.pageKey.HasValue)
                    {
                        freeNodes++;
                    }
                }
                var segmentLengths = new Dictionary<int, long>();
                int directReadBuffer = 0;
                foreach (var (fileNumber, entry) in segmentWriters)
                {
                    var writer = entry.Writer;
                    if (writer is FileCacheSegmentWriter segmentWriter)
                    {
                        segmentLengths[fileNumber] = segmentWriter.FileLengthForTests;
                    }
                    else if (writer is FileCacheUnixDirectWriter directWriter)
                    {
                        // The direct writer is on Linux, where the path length is coherent with the descriptor
                        segmentLengths[fileNumber] = new FileInfo(GenerateFileName(fileNumber)).Length;
                        directReadBuffer = Math.Max(directReadBuffer, directWriter.ReadBufferSizeForTests);
                    }
                    else
                    {
                        var fileInfo = new FileInfo(GenerateFileName(fileNumber));
                        segmentLengths[fileNumber] = fileInfo.Exists ? fileInfo.Length : 0;
                    }
                }
                return new LayoutForTests(m_sectorSize, allocations, allocatedPages.Count, allocatedPages.EnsureCapacity(0), memoryNodes.Count, allocatedNodes, freeNodes, _freePageCount, highestEnd, segmentLengths, _bufferWriter.CapacityForTests, directReadBuffer);
            }
        }

        internal string SegmentFileNameForTests(int fileNumber) => GenerateFileName(fileNumber);

        internal bool HasOverlappedReadHandleForTests
        {
            get
            {
                lock (m_lock)
                {
                    foreach (var entry in segmentWriters.Values)
                    {
                        if (entry.Writer is FileCacheSegmentWriter seg && seg.HasAsyncOverlappedHandleForTests)
                        {
                            return true;
                        }
                    }
                    return false;
                }
            }
        }

        internal bool TryRead<T>(long pageKey, IStateSerializer<T> serializer, out ValueTask<T> readTask)
            where T : ICacheObject
        {
            SegmentEntry? segmentEntry = null;
            LinkedListNode<Allocation>? node;
            long position = 0;
            int size = 0;
            lock (m_lock)
            {
                if (allocatedPages.TryGetValue(pageKey, out node) &&
                    segmentWriters.TryGetValue(node.ValueRef.fileNumber, out segmentEntry))
                {
                    position = node.ValueRef.position;
                    size = node.ValueRef.size;
                    node.ValueRef.activeReaders++;
                    segmentEntry.EnterIo();
                }
                else
                {
                    readTask = default;
                    return false;
                }
            }

            try
            {
                readTask = ValueTask.FromResult(segmentEntry.Writer.Read(position, size, serializer));
                return true;
            }
            finally
            {
                CompleteReadIo(segmentEntry, node);
            }
        }

        /// <summary>
        /// Dedicated overlapped read path called exclusively by B-epsilon buffer stores that opted in during setup.
        /// Ordinary FileCache.Read&lt;T&gt; and FileCache.Read(long) execute zero overlapped checks or branches.
        /// </summary>
        internal ValueTask<T> ReadOverlappedAsync<T>(long pageKey, IStateSerializer<T> serializer)
            where T : ICacheObject
        {
            SegmentEntry? segmentEntry = null;
            LinkedListNode<Allocation>? node;
            long position = 0;
            int size = 0;
            lock (m_lock)
            {
                if (allocatedPages.TryGetValue(pageKey, out node) &&
                    segmentWriters.TryGetValue(node.ValueRef.fileNumber, out segmentEntry))
                {
                    position = node.ValueRef.position;
                    size = node.ValueRef.size;
                    node.ValueRef.activeReaders++;
                    segmentEntry.EnterIo();
                }
                else
                {
                    throw new InvalidOperationException("Segment not found");
                }
            }

            if (segmentEntry.Writer is FileCacheSegmentWriter segWriter && segWriter.SupportsAsyncOverlappedReads)
            {
                return ReadOverlappedCoreAsync(segmentEntry, node, segWriter, position, size, serializer);
            }

            try
            {
                return ValueTask.FromResult(segmentEntry.Writer.Read(position, size, serializer));
            }
            finally
            {
                CompleteReadIo(segmentEntry, node);
            }
        }

        private async ValueTask<T> ReadOverlappedCoreAsync<T>(
            SegmentEntry segmentEntry,
            LinkedListNode<Allocation> node,
            FileCacheSegmentWriter segWriter,
            long position,
            int size,
            IStateSerializer<T> serializer)
            where T : ICacheObject
        {
            try
            {
                return await segWriter.ReadAsync(position, size, serializer).ConfigureAwait(false);
            }
            finally
            {
                CompleteReadIo(segmentEntry, node);
            }
        }

        public ValueTask<T> Read<T>(long pageKey, IStateSerializer<T> serializer)
            where T : ICacheObject
        {
            SegmentEntry? segmentEntry = null;
            LinkedListNode<Allocation>? node;
            long position = 0;
            int size = 0;
            lock (m_lock)
            {
                if (allocatedPages.TryGetValue(pageKey, out node) &&
                    segmentWriters.TryGetValue(node.ValueRef.fileNumber, out segmentEntry))
                {
                    position = node.ValueRef.position;
                    size = node.ValueRef.size;
                    node.ValueRef.activeReaders++;
                    segmentEntry.EnterIo();
                }
                else
                {
                    throw new InvalidOperationException("Segment not found");
                }
            }

            try
            {
                return ValueTask.FromResult(segmentEntry.Writer.Read(position, size, serializer));
            }
            finally
            {
                CompleteReadIo(segmentEntry, node);
            }
        }

        private void CompleteReadIo(SegmentEntry segmentEntry, LinkedListNode<Allocation> node)
        {
            segmentEntry.ExitIo();
            lock (m_lock)
            {
                if (!disposedValue && node.List != null)
                {
                    node.ValueRef.activeReaders--;
                    if (node.ValueRef.activeReaders == 0 && node.ValueRef.pendingFree)
                    {
                        ReleaseNodeImmediate_NoLock(node);
                    }
                }
            }
        }

        public ValueTask<ReadOnlyMemory<byte>> Read(long pageKey)
        {
            return ValueTask.FromResult(ReadSync(pageKey));
        }

        /// <summary>
        /// Reads raw bytes for a page key.
        /// </summary>
        public ReadOnlyMemory<byte> ReadSync(long pageKey)
        {
            SegmentEntry? segmentEntry = null;
            LinkedListNode<Allocation>? node;
            long position = 0;
            int size = 0;
            lock (m_lock)
            {
                if (allocatedPages.TryGetValue(pageKey, out node) &&
                    segmentWriters.TryGetValue(node.ValueRef.fileNumber, out segmentEntry))
                {
                    position = node.ValueRef.position;
                    size = node.ValueRef.size;
                    node.ValueRef.activeReaders++;
                    segmentEntry.EnterIo();
                }
                else
                {
                    throw new InvalidOperationException("Segment not found");
                }
            }

            try
            {
                return segmentEntry.Writer.Read(position, size);
            }
            finally
            {
                CompleteReadIo(segmentEntry, node);
            }
        }

        private int UpperPowerOfTwo(int v)
        {
            // sector size is the smallest allocation size
            if (v < m_sectorSize)
            {
                return m_sectorSize;
            }
            v--;
            v |= v >> 1;
            v |= v >> 2;
            v |= v >> 4;
            v |= v >> 8;
            v |= v >> 16;
            v++;
            return v;

        }

        public void Flush()
        {
            lock (m_writeLock)
            {
                lock (m_lock)
                {
                    foreach (var writer in segmentWriters)
                    {
                        writer.Value.Writer.Flush();
                    }
                }
            }
        }

        public void ClearTemporaryAllocations()
        {
            lock (m_writeLock)
            {
                lock (m_lock)
                {
                    if (disposedValue)
                    {
                        return;
                    }
                    _bufferWriter.ClearTemporaryAllocations();
                    foreach (var writer in segmentWriters)
                    {
                        writer.Value.Writer.ClearTemporaryAllocations();
                    }
                }
            }
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!disposedValue)
            {
                if (disposing)
                {
                    lock (m_writeLock)
                    {
                        lock (m_lock)
                        {
                            if (!disposedValue)
                            {
                                Volatile.Write(ref disposedValue, true);
                                allocatedPages.Clear();
                                memoryNodes.Clear();
                                for (int b = 0; b < _freeBuckets.Length; b++)
                                {
                                    _freeBuckets[b]?.Clear();
                                }
                                _nonEmptyBuckets = 0;
                                _freePageCount = 0;
                                _spareEmptySegmentNode = null;
                                _nodePool.Clear();
                                foreach (var segment in segmentWriters)
                                {
                                    segment.Value.RequestDispose();
                                }
                                segmentWriters.Clear();
                                _bufferWriter.Dispose();
                            }
                        }
                    }
                }
                else
                {
                    disposedValue = true;
                }
            }
        }

        public void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }
    }
}
