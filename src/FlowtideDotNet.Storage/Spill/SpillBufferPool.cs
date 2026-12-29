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
            public readonly string? PoolName;
            public readonly WeakReference<SpillBufferPool> Owner;
            public long OutOfBudgetAllocations;
            public long OutOfBudgetInUseBytes;

            public PoolMetricsNode(long id, string? streamName, string? poolName, SpillBufferPool owner)
            {
                Id = id;
                StreamName = streamName;
                PoolName = poolName;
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

            public PoolMetricsNode Register(SpillBufferPool owner, string? streamName, string? poolName)
            {
                long id = Interlocked.Increment(ref _nextId);
                var node = new PoolMetricsNode(
                    id,
                    string.IsNullOrEmpty(streamName) ? null : streamName,
                    string.IsNullOrEmpty(poolName) ? null : poolName,
                    owner);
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

                    if (node.StreamName != null && node.PoolName != null)
                    {
                        (tagged ??= new List<Measurement<long>>()).Add(
                            new Measurement<long>(
                                val,
                                new KeyValuePair<string, object?>("stream", node.StreamName),
                                new KeyValuePair<string, object?>("pool", node.PoolName)));
                    }
                    else if (node.StreamName != null)
                    {
                        (tagged ??= new List<Measurement<long>>()).Add(
                            new Measurement<long>(val, new KeyValuePair<string, object?>("stream", node.StreamName)));
                    }
                    else if (node.PoolName != null)
                    {
                        (tagged ??= new List<Measurement<long>>()).Add(
                            new Measurement<long>(val, new KeyValuePair<string, object?>("pool", node.PoolName)));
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
        private readonly BufferSlot?[][] _buckets;
        private readonly int[] _bucketSizes;
        private readonly SharedMeterRegistration? _metricsRegistration;
        private readonly PoolMetricsNode? _metricsNode;
        private readonly object _lock = new object();

        private long _committedBytes;
        private long _inUseBytes;
        private long _retainedIdleBytes;
        private long _outOfBudgetInUseBytes;
        private long _outOfBudgetAllocationsCount;
        private long _outOfBudgetPeakBytes;
        private int _disposed;

        public SpillBufferPool(
            IMemoryAllocator allocator,
            long budgetBytes,
            int alignment = 4096,
            Meter? meter = null,
            string? streamName = null,
            string? poolName = null)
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
            _buckets = new BufferSlot?[_bucketCount][];
            for (int i = 0; i < _bucketCount; i++)
            {
                _buckets[i] = new BufferSlot?[MaxRetainedPerBucket];
            }

            if (meter != null)
            {
                _metricsRegistration = s_meterRegistrations.GetValue(meter, static m => new SharedMeterRegistration(m));
                _metricsNode = _metricsRegistration.Register(this, streamName, poolName);
            }
        }

        public long BudgetBytes { get; }
        public int Alignment { get; }

        public long InUseBytes => Volatile.Read(ref _inUseBytes);

        public long RetainedIdleBytes => Volatile.Read(ref _retainedIdleBytes);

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

            // 1. Lock-free, zero-allocation fast path: pop from matching idle bucket array.
            // _committedBytes is invariant across pop/push transitions so budget checks never tear or double-count.
            if (Volatile.Read(ref _disposed) == 0 && bucketIdx >= 0 && TryPopFromBucketLockFree(bucketIdx, out var fastReused))
            {
                Interlocked.Add(ref _inUseBytes, fastReused.ActualBytes);
                Interlocked.Add(ref _retainedIdleBytes, -fastReused.ActualBytes);
                if (Volatile.Read(ref _disposed) != 0)
                {
                    Interlocked.Add(ref _inUseBytes, -fastReused.ActualBytes);
                    Interlocked.Add(ref _committedBytes, -fastReused.ActualBytes);
                    fastReused.Owner.Dispose();
                    buffer = default;
                    return false;
                }
                int fastGen = fastReused.AcquireNextGeneration(isOutOfBudget: false);
                buffer = new SpillPooledBuffer(fastReused, fastGen);
                return true;
            }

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
                if (Volatile.Read(ref _disposed) != 0)
                {
                    buffer = default;
                    return false;
                }

                // Re-check bucket under _lock in case a buffer was just returned.
                if (bucketIdx >= 0 && TryPopFromBucketLockFree(bucketIdx, out reused))
                {
                    Interlocked.Add(ref _inUseBytes, reused.ActualBytes);
                    Interlocked.Add(ref _retainedIdleBytes, -reused.ActualBytes);
                    reusedGeneration = reused.AcquireNextGeneration(isOutOfBudget: false);
                }
                else
                {
                    predictedBytes = SpillMetadataBudget.PredictAllocatedBytes(logicalCapacity, allocAlignment);
                    // 2. Drive all budget decisions from single atomic _committedBytes (no torn inUse+idle sum).
                    long curCommitted = Volatile.Read(ref _committedBytes);
                    long curIdle = Volatile.Read(ref _retainedIdleBytes);
                    long minInUse = Math.Max(0, curCommitted - curIdle);
                    if (!allowOutOfBudget && BudgetBytes - minInUse < predictedBytes)
                    {
                        declined = true;
                    }
                    else
                    {
                        long available = BudgetBytes - curCommitted;
                        if (available < predictedBytes && curIdle > 0)
                        {
                            long needed = predictedBytes - available;
                            toDispose = TrimIdle_Locked(needed);
                            curCommitted = Volatile.Read(ref _committedBytes);
                            available = BudgetBytes - curCommitted;
                        }

                        if (available >= predictedBytes)
                        {
                            Interlocked.Add(ref _committedBytes, predictedBytes);
                            Interlocked.Add(ref _inUseBytes, predictedBytes);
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
                        if (!allowOutOfBudget && Volatile.Read(ref _committedBytes) + extra > BudgetBytes)
                        {
                            Interlocked.Add(ref _committedBytes, -chargedInUse);
                            Interlocked.Add(ref _inUseBytes, -chargedInUse);
                            chargedInUse = 0;
                            reservedInUse = false;
                            overBudget = true;
                        }
                        else
                        {
                            Interlocked.Add(ref _committedBytes, extra);
                            Interlocked.Add(ref _inUseBytes, extra);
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
                    long refund = predictedBytes - actualBytes;
                    Interlocked.Add(ref _committedBytes, -refund);
                    Interlocked.Add(ref _inUseBytes, -refund);
                    chargedInUse = actualBytes;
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
                    Interlocked.Add(ref _committedBytes, -chargedInUse);
                    Interlocked.Add(ref _inUseBytes, -chargedInUse);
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
            // Lock-free, zero-allocation fast path for in-budget poolable buffers.
            if (!slot.IsOutOfBudget &&
                slot.BucketIndex >= 0 &&
                Volatile.Read(ref _disposed) == 0 &&
                Volatile.Read(ref _committedBytes) <= BudgetBytes)
            {
                int bucketIdx = slot.BucketIndex;
                Interlocked.Add(ref _retainedIdleBytes, slot.ActualBytes);
                Interlocked.Add(ref _inUseBytes, -slot.ActualBytes);
                if (TryPushToBucketLockFree(bucketIdx, slot))
                {
                    // Re-check disposal after storing so concurrent Dispose() can never miss a just-returned buffer.
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        DrainBucketOnDispose(bucketIdx);
                    }
                    return;
                }
                // Bucket full (MaxRetainedPerBucket reached): undo idle/committed credit and dispose native buffer.
                Interlocked.Add(ref _retainedIdleBytes, -slot.ActualBytes);
                Interlocked.Add(ref _committedBytes, -slot.ActualBytes);
                slot.Owner.Dispose();
                return;
            }

            if (slot.IsOutOfBudget)
            {
                lock (_lock)
                {
                    _outOfBudgetInUseBytes -= slot.ActualBytes;
                    if (_metricsNode != null)
                    {
                        Volatile.Write(ref _metricsNode.OutOfBudgetInUseBytes, _outOfBudgetInUseBytes);
                    }
                }
            }
            else
            {
                Interlocked.Add(ref _inUseBytes, -slot.ActualBytes);
                Interlocked.Add(ref _committedBytes, -slot.ActualBytes);
            }

            slot.Owner.Dispose();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryPopFromBucketLockFree(int bucketIdx, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out BufferSlot? slot)
        {
            var slots = _buckets[bucketIdx];
            int mask = slots.Length - 1;
            int start = Environment.CurrentManagedThreadId & mask;
            for (int i = 0; i < slots.Length; i++)
            {
                int idx = (start + i) & mask;
                if (Volatile.Read(ref slots[idx]) != null)
                {
                    var popped = Interlocked.Exchange(ref slots[idx], null);
                    if (popped != null)
                    {
                        slot = popped;
                        return true;
                    }
                }
            }
            slot = null;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryPushToBucketLockFree(int bucketIdx, BufferSlot slot)
        {
            var slots = _buckets[bucketIdx];
            int mask = slots.Length - 1;
            int start = Environment.CurrentManagedThreadId & mask;
            for (int i = 0; i < slots.Length; i++)
            {
                int idx = (start + i) & mask;
                if (Volatile.Read(ref slots[idx]) == null &&
                    Interlocked.CompareExchange(ref slots[idx], slot, null) == null)
                {
                    return true;
                }
            }
            return false;
        }

        private void DrainBucketOnDispose(int bucketIdx)
        {
            var slots = _buckets[bucketIdx];
            for (int i = 0; i < slots.Length; i++)
            {
                var popped = Interlocked.Exchange(ref slots[i], null);
                if (popped != null)
                {
                    Interlocked.Add(ref _retainedIdleBytes, -popped.ActualBytes);
                    Interlocked.Add(ref _committedBytes, -popped.ActualBytes);
                    popped.Owner.Dispose();
                }
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }
            List<BufferSlot>? toDispose;
            lock (_lock)
            {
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
            // Final lock-free sweep to catch any buffer pushed right before _disposed became visible.
            for (int i = 0; i < _bucketCount; i++)
            {
                DrainBucketOnDispose(i);
            }
        }

        internal int GetRentBytes(int minSize)
        {
            if (minSize <= 0)
            {
                return 0;
            }
            FindBucketIndex(minSize, out int allocSize);
            return allocSize;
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
            if (Volatile.Read(ref _retainedIdleBytes) <= 0 || targetBytesToFree <= 0)
            {
                return null;
            }
            List<BufferSlot>? toDispose = null;
            long freed = 0;
            for (int i = _bucketCount - 1; i >= 0 && freed < targetBytesToFree; i--)
            {
                var slots = _buckets[i];
                for (int s = 0; s < slots.Length && freed < targetBytesToFree; s++)
                {
                    if (Volatile.Read(ref slots[s]) != null)
                    {
                        var slot = Interlocked.Exchange(ref slots[s], null);
                        if (slot != null)
                        {
                            (toDispose ??= new List<BufferSlot>()).Add(slot);
                            Interlocked.Add(ref _retainedIdleBytes, -slot.ActualBytes);
                            Interlocked.Add(ref _committedBytes, -slot.ActualBytes);
                            freed += slot.ActualBytes;
                        }
                    }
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
