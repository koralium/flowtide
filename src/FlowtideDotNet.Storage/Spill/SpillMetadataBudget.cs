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

namespace FlowtideDotNet.Storage.Spill
{
    using MiMalloc = FlowtideDotNet.MiMalloc.MiMalloc;

    /// <summary>
    /// Tracks native spill metadata allocations (table segments, directories, scatter tile lists, tile metadata)
    /// against an optional <see cref="SpillStoreOptions.MetadataBytes"/> ceiling (-1 = unbounded).
    /// Separates live from transient holdings so permanent saturation throws <see cref="SpillCapacityException"/>
    /// while temporary exhaustion declines without waiting.
    /// </summary>
    internal sealed class SpillMetadataBudget
    {
        private readonly object _lock = new object();
        private long _liveBytes;
        private long _transientBytes;
        private long _peakBytes;

        /// <summary>
        /// Predicts the actual native byte size that <see cref="FlowtideMemoryAllocation.AllocateAligned"/> will allocate
        /// (accounting for alignment rounding and mimalloc size-class rounding on 64-bit processes).
        /// </summary>
        public static int PredictAllocatedBytes(int requestedBytes, int alignment = IMemoryAllocator.FlowtideMemoryAlignment)
        {
            if (requestedBytes <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(requestedBytes));
            }
            int aligned = RawTransferHelper.AlignUpInt(requestedBytes, alignment);
            if (IntPtr.Size == 8)
            {
                nuint good = MiMalloc.mi_good_size((nuint)aligned);
                if (good > int.MaxValue)
                {
                    throw new OverflowException($"Allocator rounded size {good} exceeds Int32.MaxValue.");
                }
                return (int)good;
            }
            return aligned;
        }

        public SpillMetadataBudget(long limitBytes = -1)
        {
            if (limitBytes == 0 || limitBytes < -1)
            {
                throw new ArgumentOutOfRangeException(nameof(limitBytes), limitBytes, "Metadata limit must be -1 (unbounded) or positive.");
            }
            LimitBytes = limitBytes;
        }

        public long LimitBytes { get; }

        public long LiveBytes
        {
            get { lock (_lock) return _liveBytes; }
        }

        public long TransientBytes
        {
            get { lock (_lock) return _transientBytes; }
        }

        public long TotalBytes
        {
            get { lock (_lock) return _liveBytes + _transientBytes; }
        }

        public long PeakBytes
        {
            get { lock (_lock) return _peakBytes; }
        }

        /// <summary>
        /// Reserves permanent/live metadata bytes. Throws <see cref="SpillCapacityException"/> if the request
        /// cannot fit even with all transient bytes released; returns <c>false</c> if only transient holdings block it.
        /// </summary>
        public bool TryReserveLive(long bytes, long? pageKey = null)
        {
            if (bytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(bytes));
            }
            if (bytes == 0)
            {
                return true;
            }
            lock (_lock)
            {
                if (LimitBytes > 0)
                {
                    if (bytes > LimitBytes - _liveBytes)
                    {
                        throw new SpillCapacityException("MetadataBytes", bytes, LimitBytes, pageKey);
                    }
                    long remaining = LimitBytes - _liveBytes - _transientBytes;
                    if (bytes > remaining)
                    {
                        return false;
                    }
                }
                long nextLive = checked(_liveBytes + bytes);
                long nextTotal = checked(nextLive + _transientBytes);
                _liveBytes = nextLive;
                if (nextTotal > _peakBytes)
                {
                    _peakBytes = nextTotal;
                }
                return true;
            }
        }

        /// <summary>
        /// Reserves transient metadata bytes (e.g. temporary directory copy during doubling).
        /// Throws <see cref="SpillCapacityException"/> if live bytes alone leave no room; returns <c>false</c>
        /// when transient holdings temporarily block it.
        /// </summary>
        public bool TryReserveTransient(long bytes, long? pageKey = null)
        {
            if (bytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(bytes));
            }
            if (bytes == 0)
            {
                return true;
            }
            lock (_lock)
            {
                if (LimitBytes > 0)
                {
                    if (bytes > LimitBytes - _liveBytes)
                    {
                        throw new SpillCapacityException("MetadataBytes", bytes, LimitBytes, pageKey);
                    }
                    long remaining = LimitBytes - _liveBytes - _transientBytes;
                    if (bytes > remaining)
                    {
                        return false;
                    }
                }
                long nextTransient = checked(_transientBytes + bytes);
                long nextTotal = checked(_liveBytes + nextTransient);
                _transientBytes = nextTransient;
                if (nextTotal > _peakBytes)
                {
                    _peakBytes = nextTotal;
                }
                return true;
            }
        }

        public void ReleaseLive(long bytes)
        {
            if (bytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(bytes));
            }
            if (bytes == 0)
            {
                return;
            }
            lock (_lock)
            {
                if (bytes > _liveBytes)
                {
                    throw new InvalidOperationException($"Metadata budget live release underflow: releasing {bytes} B with only {_liveBytes} B live.");
                }
                _liveBytes -= bytes;
            }
        }

        public void ReleaseTransient(long bytes)
        {
            if (bytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(bytes));
            }
            if (bytes == 0)
            {
                return;
            }
            lock (_lock)
            {
                if (bytes > _transientBytes)
                {
                    throw new InvalidOperationException($"Metadata budget transient release underflow: releasing {bytes} B with only {_transientBytes} B transient.");
                }
                _transientBytes -= bytes;
            }
        }

        /// <summary>
        /// Reclassifies bytes from live to transient (e.g. a retired scatter list awaiting final unpin).
        /// </summary>
        public void MoveLiveToTransient(long bytes)
        {
            if (bytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(bytes));
            }
            if (bytes == 0)
            {
                return;
            }
            lock (_lock)
            {
                if (bytes > _liveBytes)
                {
                    throw new InvalidOperationException($"Metadata budget live-to-transient underflow: moving {bytes} B with only {_liveBytes} B live.");
                }
                _liveBytes -= bytes;
                _transientBytes = checked(_transientBytes + bytes);
            }
        }

        /// <summary>
        /// Reclassifies bytes from transient to live (e.g. a newly allocated segment/directory promoted into place).
        /// </summary>
        public void MoveTransientToLive(long bytes)
        {
            if (bytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(bytes));
            }
            if (bytes == 0)
            {
                return;
            }
            lock (_lock)
            {
                if (bytes > _transientBytes)
                {
                    throw new InvalidOperationException($"Metadata budget transient-to-live underflow: moving {bytes} B with only {_transientBytes} B transient.");
                }
                _transientBytes -= bytes;
                _liveBytes = checked(_liveBytes + bytes);
            }
        }

        /// <summary>
        /// Adjusts a live reservation when a custom allocator returns a slightly different actual length than predicted.
        /// </summary>
        public void ReconcileLive(long reservedBytes, long actualBytes)
        {
            if (reservedBytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(reservedBytes));
            }
            if (actualBytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(actualBytes));
            }
            long delta = actualBytes - reservedBytes;
            if (delta == 0)
            {
                return;
            }
            lock (_lock)
            {
                if (delta > 0)
                {
                    _liveBytes = checked(_liveBytes + delta);
                    long total = checked(_liveBytes + _transientBytes);
                    if (total > _peakBytes)
                    {
                        _peakBytes = total;
                    }
                }
                else
                {
                    long release = -delta;
                    if (release > _liveBytes)
                    {
                        throw new InvalidOperationException($"Metadata budget live reconcile underflow ({release} > {_liveBytes}).");
                    }
                    _liveBytes -= release;
                }
            }
        }

        /// <summary>
        /// Adjusts a transient reservation when a custom allocator returns a slightly different actual length than predicted.
        /// </summary>
        public void ReconcileTransient(long reservedBytes, long actualBytes)
        {
            if (reservedBytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(reservedBytes));
            }
            if (actualBytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(actualBytes));
            }
            long delta = actualBytes - reservedBytes;
            if (delta == 0)
            {
                return;
            }
            lock (_lock)
            {
                if (delta > 0)
                {
                    _transientBytes = checked(_transientBytes + delta);
                    long total = checked(_liveBytes + _transientBytes);
                    if (total > _peakBytes)
                    {
                        _peakBytes = total;
                    }
                }
                else
                {
                    long release = -delta;
                    if (release > _transientBytes)
                    {
                        throw new InvalidOperationException($"Metadata budget transient reconcile underflow ({release} > {_transientBytes}).");
                    }
                    _transientBytes -= release;
                }
            }
        }
    }
}
