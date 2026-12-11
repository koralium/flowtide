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

using FlowtideDotNet.Storage.Memory;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Generation-checked single-owner aligned native buffer handle leased from <see cref="SpillBufferPool"/>.
    /// Zero heap allocation on warmed reuse; safe to copy or dispose idempotently, including after pool disposal.
    /// </summary>
    internal readonly struct SpillPooledBuffer : IDisposable
    {
        private readonly SpillBufferPool.BufferSlot? _slot;
        private readonly int _generation;

        internal SpillPooledBuffer(SpillBufferPool.BufferSlot slot, int generation)
        {
            _slot = slot;
            _generation = generation;
        }

        public bool IsValid => _slot != null && _slot.IsActive(_generation);
        public int Capacity => _slot?.LogicalCapacity ?? 0;
        public int ActualBytes => _slot?.ActualBytes ?? 0;
        public int Alignment => _slot?.Alignment ?? 0;
        public bool IsOutOfBudget => _slot?.IsOutOfBudget ?? false;
        public bool IsDisposed => !IsValid;

        public Memory<byte> Memory
        {
            get
            {
                var slot = _slot;
                if (slot == null || !slot.IsActive(_generation))
                {
                    throw new ObjectDisposedException(nameof(SpillPooledBuffer));
                }
                return slot.Owner.Memory.Slice(0, slot.LogicalCapacity);
            }
        }

        public Span<byte> Span => Memory.Span;

        public void Dispose()
        {
            _slot?.TryReturn(_generation);
        }
    }

    /// <summary>
    /// Non-waiting per-stream pool of aligned native buffers charged to <see cref="IMemoryAllocator"/>.
    /// Never blocks or yields; trims idle retained buffers under pressure before declining,
    /// accounts actual allocator-rounded native bytes, and supports tracked out-of-budget allocations.
    /// </summary>
    internal sealed class SpillBufferPool : IDisposable
    {
        internal sealed class BufferSlot
        {
            private readonly SpillBufferPool _pool;
            public readonly IMemoryOwner<byte> Owner;
            public readonly int LogicalCapacity;
            public readonly int ActualBytes;
            public readonly int Alignment;
            public readonly int BucketIndex;
            public bool IsOutOfBudget;
            // Odd generation = actively leased; even = idle/returned.
            private int _generation;

            public BufferSlot(
                SpillBufferPool pool,
                IMemoryOwner<byte> owner,
                int logicalCapacity,
                int actualBytes,
                int alignment,
                int bucketIndex,
                bool isOutOfBudget)
            {
                _pool = pool;
                Owner = owner;
                LogicalCapacity = logicalCapacity;
                ActualBytes = actualBytes;
                Alignment = alignment;
                BucketIndex = bucketIndex;
                IsOutOfBudget = isOutOfBudget;
                _generation = 1;
            }

            public int CurrentGeneration => Volatile.Read(ref _generation);

            public bool IsActive(int expectedGeneration) => Volatile.Read(ref _generation) == expectedGeneration;

            public int AcquireNextGeneration(bool isOutOfBudget)
            {
                IsOutOfBudget = isOutOfBudget;
                int next = _generation + 1;
                if ((next & 1) == 0)
                {
                    next++;
                }
                Volatile.Write(ref _generation, next);
                return next;
            }

            public void TryReturn(int expectedGeneration)
            {
                int nextIdle = unchecked(expectedGeneration + 1);
                if (Interlocked.CompareExchange(ref _generation, nextIdle, expectedGeneration) != expectedGeneration)
                {
                    return;
                }
                _pool.Return(this);
            }
        }

        private const int MinBucketSizeBytes = 4096;
        private const int MaxPooledBucketSizeBytes = SpillLayout.ChunkSizeBytes; // 1 MiB
        private const int MaxRetainedPerBucket = 16;

        private static readonly ConditionalWeakTable<Meter, SharedMeterRegistration> s_meterRegistrations = new();

        private sealed class PoolMetricsNode
        {
            public readonly long Id;
            public readonly string? StreamName;
            public readonly WeakReference<SpillBufferPool> Owner;
            public long OutOfBudgetAllocations;
            public long OutOfBudgetInUseBytes;

            public PoolMetricsNode(long id, string? streamName, SpillBufferPool owner)
            {
                Id = id;
                StreamName = streamName;
                Owner = new WeakReference<SpillBufferPool>(owner);
            }
        }

        private sealed class SharedMeterRegistration
        {
            private readonly ConcurrentDictionary<long, PoolMetricsNode> _activePools = new();
            private long _nextId;

            public SharedMeterRegistration(Meter meter)
            {
                meter.CreateObservableCounter("flowtide_spill_buffer_pool_out_of_budget_allocations", ObserveAllocations);
                meter.CreateObservableGauge("flowtide_spill_buffer_pool_out_of_budget_in_use_bytes", ObserveInUseBytes, "bytes");
            }

            public PoolMetricsNode Register(SpillBufferPool owner, string? streamName)
            {
                long id = Interlocked.Increment(ref _nextId);
                var node = new PoolMetricsNode(id, string.IsNullOrEmpty(streamName) ? null : streamName, owner);
                _activePools[id] = node;
                return node;
            }

            public void Unregister(PoolMetricsNode node)
            {
                _activePools.TryRemove(node.Id, out _);
            }

            private IEnumerable<Measurement<long>> ObserveAllocations() => Observe(isCounter: true);

            private IEnumerable<Measurement<long>> ObserveInUseBytes() => Observe(isCounter: false);

            private IEnumerable<Measurement<long>> Observe(bool isCounter)
            {
                if (_activePools.IsEmpty)
                {
                    return Array.Empty<Measurement<long>>();
                }

                List<Measurement<long>>? tagged = null;
                long untaggedSum = 0;
                bool hasUntagged = false;

                foreach (var kvp in _activePools)
                {
                    var node = kvp.Value;
                    if (!node.Owner.TryGetTarget(out _))
                    {
                        _activePools.TryRemove(kvp.Key, out _);
                        continue;
                    }

                    long val = isCounter
                        ? Volatile.Read(ref node.OutOfBudgetAllocations)
                        : Volatile.Read(ref node.OutOfBudgetInUseBytes);

                    if (node.StreamName != null)
                    {
                        (tagged ??= new List<Measurement<long>>()).Add(
                            new Measurement<long>(val, new KeyValuePair<string, object?>("stream", node.StreamName)));
                    }
                    else
                    {
                        untaggedSum += val;
                        hasUntagged = true;
                    }
                }

                if (tagged == null)
                {
                    return hasUntagged
                        ? new[] { new Measurement<long>(untaggedSum) }
                        : Array.Empty<Measurement<long>>();
                }

                if (hasUntagged)
                {
                    tagged.Add(new Measurement<long>(untaggedSum));
                }
                return tagged;
            }
        }

        private readonly IMemoryAllocator _allocator;
        private readonly int _minBucketSize;
        private readonly int _bucketCount;
        private readonly Stack<BufferSlot>[] _buckets;
        private readonly int[] _bucketSizes;
        private readonly SharedMeterRegistration? _metricsRegistration;
        private readonly PoolMetricsNode? _metricsNode;
        private readonly object _lock = new object();

        private long _inUseBytes;
        private long _retainedIdleBytes;
        private long _outOfBudgetInUseBytes;
        private long _outOfBudgetAllocationsCount;
        private long _outOfBudgetPeakBytes;
        private bool _disposed;

        public SpillBufferPool(
            IMemoryAllocator allocator,
            long budgetBytes,
            int alignment = 4096,
            Meter? meter = null,
            string? streamName = null)
        {
            RawTransferHelper.ValidateAlignment(alignment);
            if (budgetBytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(budgetBytes));
            }
            _allocator = allocator;
            BudgetBytes = budgetBytes;
            Alignment = alignment;
            _minBucketSize = Math.Max(MinBucketSizeBytes, alignment);
            if (_minBucketSize > MaxPooledBucketSizeBytes)
            {
                throw new ArgumentOutOfRangeException(nameof(alignment), alignment, $"Alignment cannot exceed {MaxPooledBucketSizeBytes} bytes.");
            }

            var sizes = new List<int>();
            for (int sz = _minBucketSize; sz <= MaxPooledBucketSizeBytes; sz <<= 1)
            {
                sizes.Add(sz);
                if (sz == MaxPooledBucketSizeBytes)
                {
                    break;
                }
            }
            _bucketSizes = sizes.ToArray();
            _bucketCount = _bucketSizes.Length;
            _buckets = new Stack<BufferSlot>[_bucketCount];
            for (int i = 0; i < _bucketCount; i++)
            {
                // Pre-size to MaxRetainedPerBucket so Return Push never resizes/allocates under _lock (F53/F44).
                _buckets[i] = new Stack<BufferSlot>(MaxRetainedPerBucket);
            }

            if (meter != null)
            {
                _metricsRegistration = s_meterRegistrations.GetValue(meter, static m => new SharedMeterRegistration(m));
                _metricsNode = _metricsRegistration.Register(this, streamName);
            }
        }

        public long BudgetBytes { get; }
        public int Alignment { get; }

        public long InUseBytes
        {
            get { lock (_lock) return _inUseBytes; }
        }

        public long RetainedIdleBytes
        {
            get { lock (_lock) return _retainedIdleBytes; }
        }

        public long OutOfBudgetInUseBytes
        {
            get { lock (_lock) return _outOfBudgetInUseBytes; }
        }

        public long OutOfBudgetAllocationsCount
        {
            get { lock (_lock) return _outOfBudgetAllocationsCount; }
        }

        public long OutOfBudgetPeakBytes
        {
            get { lock (_lock) return _outOfBudgetPeakBytes; }
        }

        /// <summary>
        /// Attempts to rent an aligned buffer of at least <paramref name="minSize"/> bytes without ever waiting.
        /// If <paramref name="allowOutOfBudget"/> is true (non-declinable read/commit path), allocates outside
        /// budget when exhausted and records out-of-budget metrics after allocation succeeds.
        /// </summary>
        public bool TryRent(int minSize, bool allowOutOfBudget, out SpillPooledBuffer buffer)
        {
            if (minSize <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(minSize), minSize, "Requested buffer size must be positive.");
            }

            int bucketIdx = FindBucketIndex(minSize, out int logicalCapacity);
            int allocAlignment = bucketIdx >= 0 ? Math.Max(Alignment, MinBucketSizeBytes) : Alignment;
            int predictedBytes = 0;

            BufferSlot? reused = null;
            int reusedGeneration = 0;
            List<BufferSlot>? toDispose = null;
            bool allocatedOutOfBudget = false;
            bool declined = false;
            bool reservedInUse = false;

            lock (_lock)
            {
                if (_disposed)
                {
                    buffer = default;
                    return false;
                }

                // 1. Fast path: pop from matching idle bucket (0 managed allocations).
                if (bucketIdx >= 0 && _buckets[bucketIdx].Count > 0)
                {
                    reused = _buckets[bucketIdx].Pop();
                    _retainedIdleBytes -= reused.ActualBytes;
                    _inUseBytes += reused.ActualBytes;
                    reusedGeneration = reused.AcquireNextGeneration(isOutOfBudget: false);
                }
                else
                {
                    predictedBytes = SpillMetadataBudget.PredictAllocatedBytes(logicalCapacity, allocAlignment);
                    // 2. Avoid futile trimming on declinable requests that cannot fit even if all idle buffers were freed.
                    long maxAvailableAfterTrim = BudgetBytes - _inUseBytes;
                    if (!allowOutOfBudget && maxAvailableAfterTrim < predictedBytes)
                    {
                        declined = true;
                    }
                    else
                    {
                        long available = BudgetBytes - (_inUseBytes + _retainedIdleBytes);
                        if (available < predictedBytes && _retainedIdleBytes > 0)
                        {
                            long needed = predictedBytes - available;
                            toDispose = TrimIdle_Locked(needed);
                            available = BudgetBytes - (_inUseBytes + _retainedIdleBytes);
                        }

                        if (available >= predictedBytes)
                        {
                            _inUseBytes += predictedBytes;
                            reservedInUse = true;
                        }
                        else if (allowOutOfBudget)
                        {
                            allocatedOutOfBudget = true;
                        }
                        else
                        {
                            declined = true;
                        }
                    }
                }
            }

            if (reused != null)
            {
                buffer = new SpillPooledBuffer(reused, reusedGeneration);
                return true;
            }

            if (declined)
            {
                if (toDispose != null)
                {
                    DisposeList(toDispose);
                }
                buffer = default;
                return false;
            }

            IMemoryOwner<byte>? owner = null;
            long chargedInUse = reservedInUse ? predictedBytes : 0;
            try
            {
                if (toDispose != null)
                {
                    DisposeList(toDispose);
                }

                owner = _allocator.Allocate(logicalCapacity, allocAlignment);
                int actualBytes = owner.Memory.Length;

                // Ensure actual native bytes fit within budget on declinable allocations if a custom allocator rounded larger.
                if (reservedInUse && actualBytes > predictedBytes)
                {
                    long extra = actualBytes - predictedBytes;
                    bool overBudget = false;
                    lock (_lock)
                    {
                        if (!allowOutOfBudget && _inUseBytes + _retainedIdleBytes + extra > BudgetBytes)
                        {
                            _inUseBytes -= chargedInUse;
                            chargedInUse = 0;
                            reservedInUse = false;
                            overBudget = true;
                        }
                        else
                        {
                            _inUseBytes += extra;
                            chargedInUse = actualBytes;
                        }
                    }
                    if (overBudget)
                    {
                        owner.Dispose();
                        owner = null;
                        buffer = default;
                        return false;
                    }
                }
                else if (reservedInUse && actualBytes < predictedBytes)
                {
                    lock (_lock)
                    {
                        _inUseBytes -= (predictedBytes - actualBytes);
                        chargedInUse = actualBytes;
                    }
                }

                var slot = new BufferSlot(this, owner, logicalCapacity, actualBytes, allocAlignment, bucketIdx, allocatedOutOfBudget);
                if (allocatedOutOfBudget)
                {
                    lock (_lock)
                    {
                        _outOfBudgetInUseBytes += actualBytes;
                        _outOfBudgetAllocationsCount++;
                        if (_outOfBudgetInUseBytes > _outOfBudgetPeakBytes)
                        {
                            _outOfBudgetPeakBytes = _outOfBudgetInUseBytes;
                        }
                        if (_metricsNode != null)
                        {
                            Volatile.Write(ref _metricsNode.OutOfBudgetInUseBytes, _outOfBudgetInUseBytes);
                            Volatile.Write(ref _metricsNode.OutOfBudgetAllocations, _outOfBudgetAllocationsCount);
                        }
                    }
                }

                buffer = new SpillPooledBuffer(slot, slot.CurrentGeneration);
                return true;
            }
            catch
            {
                owner?.Dispose();
                if (chargedInUse > 0)
                {
                    lock (_lock)
                    {
                        _inUseBytes -= chargedInUse;
                    }
                }
                throw;
            }
        }

        public void TrimAllIdle()
        {
            List<BufferSlot>? toDispose;
            lock (_lock)
            {
                toDispose = TrimIdle_Locked(long.MaxValue);
            }
            if (toDispose != null)
            {
                DisposeList(toDispose);
            }
        }

        internal void Return(BufferSlot slot)
        {
            bool disposeNow = false;
            lock (_lock)
            {
                if (slot.IsOutOfBudget)
                {
                    _outOfBudgetInUseBytes -= slot.ActualBytes;
                    if (_metricsNode != null)
                    {
                        Volatile.Write(ref _metricsNode.OutOfBudgetInUseBytes, _outOfBudgetInUseBytes);
                    }
                    disposeNow = true;
                }
                else
                {
                    _inUseBytes -= slot.ActualBytes;
                    if (_disposed ||
                        slot.BucketIndex < 0 ||
                        _buckets[slot.BucketIndex].Count >= MaxRetainedPerBucket ||
                        _inUseBytes + _retainedIdleBytes + slot.ActualBytes > BudgetBytes)
                    {
                        disposeNow = true;
                    }
                    else
                    {
                        _buckets[slot.BucketIndex].Push(slot);
                        _retainedIdleBytes += slot.ActualBytes;
                    }
                }
            }

            if (disposeNow)
            {
                slot.Owner.Dispose();
            }
        }

        public void Dispose()
        {
            List<BufferSlot>? toDispose;
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
                toDispose = TrimIdle_Locked(long.MaxValue);
            }
            if (_metricsRegistration != null && _metricsNode != null)
            {
                _metricsRegistration.Unregister(_metricsNode);
            }
            if (toDispose != null)
            {
                DisposeList(toDispose);
            }
        }

        private int FindBucketIndex(int minSize, out int allocSize)
        {
            if (minSize <= _minBucketSize)
            {
                allocSize = _minBucketSize;
                return 0;
            }
            if (minSize <= MaxPooledBucketSizeBytes)
            {
                uint pow2 = BitOperations.RoundUpToPowerOf2((uint)minSize);
                allocSize = (int)pow2;
                for (int i = 0; i < _bucketCount; i++)
                {
                    if (_bucketSizes[i] >= allocSize)
                    {
                        allocSize = _bucketSizes[i];
                        return i;
                    }
                }
            }
            allocSize = RawTransferHelper.AlignUpInt(minSize, Alignment);
            return -1;
        }

        private List<BufferSlot>? TrimIdle_Locked(long targetBytesToFree)
        {
            if (_retainedIdleBytes == 0 || targetBytesToFree <= 0)
            {
                return null;
            }
            List<BufferSlot>? toDispose = null;
            long freed = 0;
            for (int i = _bucketCount - 1; i >= 0 && freed < targetBytesToFree; i--)
            {
                while (_buckets[i].Count > 0 && freed < targetBytesToFree)
                {
                    var slot = _buckets[i].Pop();
                    (toDispose ??= new List<BufferSlot>()).Add(slot);
                    _retainedIdleBytes -= slot.ActualBytes;
                    freed += slot.ActualBytes;
                }
            }
            return toDispose;
        }

        private static void DisposeList(List<BufferSlot> items)
        {
            Exception? firstException = null;
            for (int i = 0; i < items.Count; i++)
            {
                try
                {
                    items[i].Owner.Dispose();
                }
                catch (Exception ex)
                {
                    firstException ??= ex;
                }
            }
            if (firstException != null)
            {
                throw firstException;
            }
        }
    }
}
