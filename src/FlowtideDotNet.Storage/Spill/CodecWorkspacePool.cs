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
using FlowtideDotNet.Storage.StateManager.Internal;
using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Stream-wide non-blocking pool of Zstd codec workspaces shared across all trees and clients.
    /// </summary>
    internal sealed class CodecWorkspacePool : IDisposable
    {
        internal const long EstimatedContextBytes = 640 * 1024;
        internal const long MinRetainableWorkspaceBytes = 2L * 1024 * 1024;
        private const long MinPerWorkspaceScratchCapBytes = 4L * 1024 * 1024;

        private const int StateIdle = 0;
        private const int StateLeased = 1;
        private const int StateDisposed = 2;
        private const int StateReturning = 3;
        private const int StateMask = 0x3;
        private const int TokenMask = 0x3FFFFFFF;

        private static int MakeState(int token, int state) => ((token & TokenMask) << 2) | state;
        private static int NextToken(int stateAndToken)
        {
            int next = ((stateAndToken >> 2) + 1) & TokenMask;
            return next == 0 ? 1 : next;
        }

        [ThreadStatic]
        private static int t_declinableScopeDepth;

        internal ref struct DeclinableScope
        {
            private bool _active;

            internal DeclinableScope(bool active)
            {
                _active = active;
            }

            public void Dispose()
            {
                if (_active)
                {
                    _active = false;
                    t_declinableScopeDepth--;
                    Debug.Assert(t_declinableScopeDepth >= 0);
                }
            }
        }

        internal static DeclinableScope EnterDeclinableScope()
        {
            t_declinableScopeDepth++;
            return new DeclinableScope(active: true);
        }

        internal static bool IsInDeclinableScope => t_declinableScopeDepth > 0;

        internal sealed class Workspace
        {
            public readonly FlowtideZstdCompressor Compressor;
            public ArrayBufferWriter<byte> BufferWriter;
            public readonly bool IsOneOff;
            public readonly bool IsOutOfBudget;
            public readonly int SlotIndex;
            public int StateAndToken;
            public long ChargedBytes;

            public Workspace(IMemoryAllocator allocator, int initialLevel, bool isOneOff, bool isOutOfBudget, int slotIndex, long initialChargedBytes)
            {
                Compressor = new FlowtideZstdCompressor(allocator, initialLevel);
                BufferWriter = new ArrayBufferWriter<byte>();
                IsOneOff = isOneOff;
                IsOutOfBudget = isOutOfBudget;
                SlotIndex = slotIndex;
                StateAndToken = MakeState(1, StateLeased);
                ChargedBytes = initialChargedBytes;
            }
        }

        internal ref struct Lease
        {
            private CodecWorkspacePool? _pool;
            private Workspace? _workspace;
            private int _leaseToken;

            internal Lease(CodecWorkspacePool pool, Workspace workspace, int leaseToken)
            {
                _pool = pool;
                _workspace = workspace;
                _leaseToken = leaseToken;
            }

            public FlowtideZstdCompressor Compressor => _workspace!.Compressor;
            public ArrayBufferWriter<byte> BufferWriter => _workspace!.BufferWriter;
            internal bool IsOneOff => _workspace!.IsOneOff;
            internal bool IsOutOfBudget => _workspace!.IsOutOfBudget;

            public void Dispose()
            {
                var ws = _workspace;
                var pool = _pool;
                var token = _leaseToken;
                _workspace = null;
                _pool = null;
                _leaseToken = 0;
                if (ws != null && pool != null)
                {
                    pool.Return(ws, token);
                }
            }
        }

        private readonly IMemoryAllocator _allocator;
        private readonly long _budgetBytes;
        private readonly long _oneOffBudgetBytes;
        private readonly long _maxRetainedScratchBytes;
        private readonly int _maxOneOffWorkspaces;
        private readonly long _maxRecordBytes;
        private readonly string? _streamName;
        private readonly Workspace?[] _slots;
        private readonly int _slotMask;
        private readonly object _lock = new object();

        private long _pooledBytes;
        private long _oneOffBytes;
        private int _oneOffCount;
        private long _activeOutOfBudgetBytes;
        private long _outOfBudgetTotalCount;
        private long _outOfBudgetTotalBytes;
        private int _disposed;

        public CodecWorkspacePool(
            IMemoryAllocator allocator,
            long budgetBytes,
            long maxRecordBytes,
            int maxOneOffWorkspaces,
            Meter? meter = null,
            string? streamName = null)
        {
            _allocator = allocator;
            _budgetBytes = Math.Max(0, budgetBytes);
            _oneOffBudgetBytes = _budgetBytes / 4;
            _maxOneOffWorkspaces = Math.Max(0, maxOneOffWorkspaces);
            _maxRecordBytes = Math.Max(1, maxRecordBytes);
            _streamName = streamName;

            int slotCount = 4;
            int target = Math.Min(64, Math.Max(4, Environment.ProcessorCount * 2));
            while (slotCount < target)
            {
                slotCount <<= 1;
            }
            _slots = new Workspace?[slotCount];
            _slotMask = slotCount - 1;
            _maxRetainedScratchBytes = Math.Max(MinPerWorkspaceScratchCapBytes, _budgetBytes / slotCount);

            if (meter != null)
            {
                if (!string.IsNullOrEmpty(_streamName))
                {
                    var streamTag = new KeyValuePair<string, object?>("stream", _streamName);
                    meter.CreateObservableGauge("flowtide_spill_codec_pool_bytes", () => new Measurement<long>(CurrentBytes, streamTag));
                    meter.CreateObservableCounter("flowtide_spill_codec_out_of_budget_count", () => new Measurement<long>(Volatile.Read(ref _outOfBudgetTotalCount), streamTag));
                    meter.CreateObservableCounter("flowtide_spill_codec_out_of_budget_bytes", () => new Measurement<long>(Volatile.Read(ref _outOfBudgetTotalBytes), streamTag));
                }
                else
                {
                    meter.CreateObservableGauge("flowtide_spill_codec_pool_bytes", () => CurrentBytes);
                    meter.CreateObservableCounter("flowtide_spill_codec_out_of_budget_count", () => Volatile.Read(ref _outOfBudgetTotalCount));
                    meter.CreateObservableCounter("flowtide_spill_codec_out_of_budget_bytes", () => Volatile.Read(ref _outOfBudgetTotalBytes));
                }
            }
        }

        public long BudgetBytes => _budgetBytes;
        public long MaxRecordBytes => _maxRecordBytes;
        public long CurrentBytes => Volatile.Read(ref _pooledBytes) + Volatile.Read(ref _oneOffBytes) + Volatile.Read(ref _activeOutOfBudgetBytes);
        public long OutOfBudgetCount => Volatile.Read(ref _outOfBudgetTotalCount);
        public long OutOfBudgetBytes => Volatile.Read(ref _outOfBudgetTotalBytes);
        internal int SlotCountForTests => _slots.Length;
        internal Action? BeforePublishIdleHookForTests { get; set; }

        internal int ActiveSlotCountForTests
        {
            get
            {
                int count = 0;
                for (int i = 0; i < _slots.Length; i++)
                {
                    if (Volatile.Read(ref _slots[i]) != null)
                    {
                        count++;
                    }
                }
                return count;
            }
        }

        private static bool TryAcquireIdle(Workspace ws, out int leaseToken)
        {
            int current = Volatile.Read(ref ws.StateAndToken);
            if ((current & StateMask) != StateIdle)
            {
                leaseToken = 0;
                return false;
            }
            int nextToken = NextToken(current);
            int leased = MakeState(nextToken, StateLeased);
            if (Interlocked.CompareExchange(ref ws.StateAndToken, leased, current) == current)
            {
                leaseToken = nextToken;
                return true;
            }
            leaseToken = 0;
            return false;
        }

        private static bool TryClaimIdleForDispose(Workspace ws)
        {
            int current = Volatile.Read(ref ws.StateAndToken);
            if ((current & StateMask) != StateIdle)
            {
                return false;
            }
            int disposed = MakeState((current >> 2) & TokenMask, StateDisposed);
            return Interlocked.CompareExchange(ref ws.StateAndToken, disposed, current) == current;
        }

        /// <summary>
        /// Acquires a codec workspace without waiting or blocking on any lock.
        /// </summary>
        public Lease Acquire(int compressionLevel, bool declinable)
        {
            if (Volatile.Read(ref _disposed) == 0)
            {
                // 1. Own thread-affine slot (lock-free).
                int startSlot = Environment.CurrentManagedThreadId & _slotMask;
                var own = Volatile.Read(ref _slots[startSlot]);
                if (own != null && TryAcquireIdle(own, out int ownToken))
                {
                    return ConfigureAndWrap(own, ownToken, compressionLevel);
                }

                // 2. Steal any idle slot (lock-free).
                for (int i = 1; i < _slots.Length; i++)
                {
                    int idx = (startSlot + i) & _slotMask;
                    var candidate = Volatile.Read(ref _slots[idx]);
                    if (candidate != null && TryAcquireIdle(candidate, out int candidateToken))
                    {
                        return ConfigureAndWrap(candidate, candidateToken, compressionLevel);
                    }
                }
            }

            // 3. Non-blocking slow path.
            return AcquireSlow(compressionLevel, declinable);
        }

        private Lease ConfigureAndWrap(Workspace ws, int leaseToken, int compressionLevel)
        {
            try
            {
                ws.Compressor.EnsureCompressionLevel(compressionLevel);
                return new Lease(this, ws, leaseToken);
            }
            catch
            {
                Return(ws, leaseToken);
                throw;
            }
        }

        private Lease AcquireSlow(int compressionLevel, bool declinable)
        {
            // Never wait on _lock while callers hold storage locks.
            if (!Monitor.TryEnter(_lock))
            {
                if (declinable)
                {
                    throw new SpillAdmissionDeclinedException("CodecPoolBytes", EstimatedContextBytes);
                }
                return CreateOutOfBudgetWorkspace(compressionLevel);
            }

            List<FlowtideZstdCompressor>? toDisposeOutsideLock = null;
            try
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    if (declinable)
                    {
                        throw new SpillAdmissionDeclinedException("CodecPoolBytes", EstimatedContextBytes);
                    }
                    return CreateOutOfBudgetWorkspace(compressionLevel);
                }

                // Re-check slots for an idle workspace or empty slot.
                int startSlot = Environment.CurrentManagedThreadId & _slotMask;
                int emptySlot = -1;
                for (int i = 0; i < _slots.Length; i++)
                {
                    int idx = (startSlot + i) & _slotMask;
                    var ws = Volatile.Read(ref _slots[idx]);
                    if (ws == null)
                    {
                        if (emptySlot < 0)
                        {
                            emptySlot = idx;
                        }
                    }
                    else if (TryAcquireIdle(ws, out int token))
                    {
                        return ConfigureAndWrap(ws, token, compressionLevel);
                    }
                }

                // Reclaim idle slots if pooled budget is tight or all slots are occupied.
                if (Volatile.Read(ref _pooledBytes) + EstimatedContextBytes > _budgetBytes || emptySlot < 0)
                {
                    if (ReclaimIdle_Locked(EstimatedContextBytes, ref toDisposeOutsideLock) > 0 && emptySlot < 0)
                    {
                        for (int i = 0; i < _slots.Length; i++)
                        {
                            if (Volatile.Read(ref _slots[i]) == null)
                            {
                                emptySlot = i;
                                break;
                            }
                        }
                    }
                }

                if (emptySlot >= 0 && TryReservePooledBytes(EstimatedContextBytes))
                {
                    Workspace ws;
                    try
                    {
                        ws = new Workspace(_allocator, compressionLevel, isOneOff: false, isOutOfBudget: false, slotIndex: emptySlot, initialChargedBytes: EstimatedContextBytes);
                    }
                    catch
                    {
                        Interlocked.Add(ref _pooledBytes, -EstimatedContextBytes);
                        throw;
                    }
                    Volatile.Write(ref _slots[emptySlot], ws);
                    return new Lease(this, ws, 1);
                }

                // Shared one-off budget (quarter of CodecPoolBytes and MaxOneOffWorkspaces count).
                if (TryReserveOneOff(EstimatedContextBytes))
                {
                    Workspace ws;
                    try
                    {
                        ws = new Workspace(_allocator, compressionLevel, isOneOff: true, isOutOfBudget: false, slotIndex: -1, initialChargedBytes: EstimatedContextBytes);
                    }
                    catch
                    {
                        Interlocked.Add(ref _oneOffBytes, -EstimatedContextBytes);
                        Interlocked.Decrement(ref _oneOffCount);
                        throw;
                    }
                    return new Lease(this, ws, 1);
                }

                // Exhausted: declinable operations distinguish temporary vs permanent; required operations go out-of-budget.
                if (declinable)
                {
                    // Only a budget permanently smaller than one context is unrecoverable; otherwise exhaustion is transient.
                    if (_budgetBytes < EstimatedContextBytes)
                    {
                        throw new SpillCapacityException("CodecPoolBytes", EstimatedContextBytes, _budgetBytes);
                    }
                    throw new SpillAdmissionDeclinedException("CodecPoolBytes", EstimatedContextBytes);
                }

                return CreateOutOfBudgetWorkspace(compressionLevel);
            }
            finally
            {
                Monitor.Exit(_lock);
                DisposeCompressors(toDisposeOutsideLock);
            }
        }

        private bool TryReservePooledBytes(long bytes)
        {
            while (true)
            {
                long current = Volatile.Read(ref _pooledBytes);
                if (current + bytes > _budgetBytes)
                {
                    return false;
                }
                if (Interlocked.CompareExchange(ref _pooledBytes, current + bytes, current) == current)
                {
                    return true;
                }
            }
        }

        private bool TryAdjustPooledBytesWithinBudget(long oldCharged, long newCharged)
        {
            long delta = newCharged - oldCharged;
            if (delta == 0)
            {
                return Volatile.Read(ref _pooledBytes) <= _budgetBytes;
            }
            if (delta < 0)
            {
                long after = Interlocked.Add(ref _pooledBytes, delta);
                return after <= _budgetBytes;
            }
            while (true)
            {
                long current = Volatile.Read(ref _pooledBytes);
                if (current + delta > _budgetBytes)
                {
                    return false;
                }
                if (Interlocked.CompareExchange(ref _pooledBytes, current + delta, current) == current)
                {
                    return true;
                }
            }
        }

        private bool TryReserveOneOff(long bytes)
        {
            while (true)
            {
                int count = Volatile.Read(ref _oneOffCount);
                if (count >= _maxOneOffWorkspaces)
                {
                    return false;
                }
                if (Interlocked.CompareExchange(ref _oneOffCount, count + 1, count) != count)
                {
                    continue;
                }
                while (true)
                {
                    long currentBytes = Volatile.Read(ref _oneOffBytes);
                    if (currentBytes + bytes > _oneOffBudgetBytes)
                    {
                        Interlocked.Decrement(ref _oneOffCount);
                        return false;
                    }
                    if (Interlocked.CompareExchange(ref _oneOffBytes, currentBytes + bytes, currentBytes) == currentBytes)
                    {
                        return true;
                    }
                }
            }
        }

        private Lease CreateOutOfBudgetWorkspace(int compressionLevel)
        {
            var ws = new Workspace(_allocator, compressionLevel, isOneOff: false, isOutOfBudget: true, slotIndex: -1, initialChargedBytes: EstimatedContextBytes);
            Interlocked.Increment(ref _outOfBudgetTotalCount);
            Interlocked.Add(ref _outOfBudgetTotalBytes, EstimatedContextBytes);
            Interlocked.Add(ref _activeOutOfBudgetBytes, EstimatedContextBytes);
            return new Lease(this, ws, 1);
        }

        private long ReclaimIdle_Locked(long neededBytes, ref List<FlowtideZstdCompressor>? toDispose)
        {
            Debug.Assert(Monitor.IsEntered(_lock));
            long freed = 0;
            for (int i = 0; i < _slots.Length; i++)
            {
                var ws = Volatile.Read(ref _slots[i]);
                if (ws != null && TryClaimIdleForDispose(ws))
                {
                    long charged = ws.ChargedBytes;
                    Interlocked.Add(ref _pooledBytes, -charged);
                    Interlocked.CompareExchange(ref _slots[i], null, ws);
                    (toDispose ??= new List<FlowtideZstdCompressor>()).Add(ws.Compressor);
                    freed += charged;
                    if (Volatile.Read(ref _pooledBytes) + neededBytes <= _budgetBytes)
                    {
                        break;
                    }
                }
            }
            return freed;
        }

        private void Return(Workspace ws, int leaseToken)
        {
            int expectedLeased = MakeState(leaseToken, StateLeased);
            int returning = MakeState(leaseToken, StateReturning);
            if (Interlocked.CompareExchange(ref ws.StateAndToken, returning, expectedLeased) != expectedLeased)
            {
                return;
            }

            if (ws.IsOutOfBudget)
            {
                long actualCapacity = Math.Max(ws.ChargedBytes, ws.Compressor.NativeBytes + ws.BufferWriter.Capacity);
                long extra = actualCapacity - ws.ChargedBytes;
                if (extra > 0)
                {
                    Interlocked.Add(ref _outOfBudgetTotalBytes, extra);
                }
                Interlocked.Add(ref _activeOutOfBudgetBytes, -ws.ChargedBytes);
                ws.Compressor.Dispose();
                Volatile.Write(ref ws.StateAndToken, MakeState(leaseToken, StateDisposed));
                return;
            }

            if (ws.IsOneOff)
            {
                ws.Compressor.Dispose();
                Interlocked.Add(ref _oneOffBytes, -ws.ChargedBytes);
                Interlocked.Decrement(ref _oneOffCount);
                Volatile.Write(ref ws.StateAndToken, MakeState(leaseToken, StateDisposed));
                return;
            }

            // Retain scratch across calls within both per-workspace cap and total pooled budget.
            ws.BufferWriter.ResetWrittenCount();
            bool retained = false;
            if (ws.BufferWriter.Capacity <= _maxRetainedScratchBytes)
            {
                long actualWithScratch = Math.Max(EstimatedContextBytes, ws.Compressor.NativeBytes + ws.BufferWriter.Capacity);
                retained = TryAdjustPooledBytesWithinBudget(ws.ChargedBytes, actualWithScratch);
                if (retained)
                {
                    ws.ChargedBytes = actualWithScratch;
                }
            }

            if (!retained)
            {
                ws.BufferWriter = new ArrayBufferWriter<byte>();
                long actualWithoutScratch = Math.Max(EstimatedContextBytes, ws.Compressor.NativeBytes);
                retained = TryAdjustPooledBytesWithinBudget(ws.ChargedBytes, actualWithoutScratch);
                if (retained)
                {
                    ws.ChargedBytes = actualWithoutScratch;
                }
            }

            if (!retained || Volatile.Read(ref _disposed) != 0)
            {
                Volatile.Write(ref ws.StateAndToken, MakeState(leaseToken, StateDisposed));
                DisposePooledWorkspace(ws);
                return;
            }

            BeforePublishIdleHookForTests?.Invoke();

            // Full-fence transition prevents store-load reordering against Dispose().
            int idle = MakeState(leaseToken, StateIdle);
            Interlocked.CompareExchange(ref ws.StateAndToken, idle, returning);

            if (Volatile.Read(ref _disposed) != 0 && TryClaimIdleForDispose(ws))
            {
                DisposePooledWorkspace(ws);
            }
        }

        private void DisposePooledWorkspace(Workspace ws)
        {
            // Return bytes before clearing the slot so concurrent declinable acquires never see an empty slot with charged bytes.
            Interlocked.Add(ref _pooledBytes, -ws.ChargedBytes);
            if (ws.SlotIndex >= 0)
            {
                Interlocked.CompareExchange(ref _slots[ws.SlotIndex], null, ws);
            }
            ws.Compressor.Dispose();
        }

        private static void DisposeCompressors(List<FlowtideZstdCompressor>? compressors)
        {
            if (compressors == null)
            {
                return;
            }
            for (int i = 0; i < compressors.Count; i++)
            {
                compressors[i].Dispose();
            }
        }

        /// <summary>
        /// Frees all idle pooled workspaces and their native contexts outside the pool monitor.
        /// </summary>
        public void TrimIdle()
        {
            List<FlowtideZstdCompressor>? toDispose = null;
            lock (_lock)
            {
                for (int i = 0; i < _slots.Length; i++)
                {
                    var ws = Volatile.Read(ref _slots[i]);
                    if (ws != null && TryClaimIdleForDispose(ws))
                    {
                        Interlocked.Add(ref _pooledBytes, -ws.ChargedBytes);
                        Interlocked.CompareExchange(ref _slots[i], null, ws);
                        (toDispose ??= new List<FlowtideZstdCompressor>()).Add(ws.Compressor);
                    }
                }
            }
            DisposeCompressors(toDispose);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }
            TrimIdle();
        }
    }
}
