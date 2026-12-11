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
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Reference-counted lease held by background workers while accessing a tree's <see cref="SpillTable"/>.
    /// Prevents table native memory from being freed until the last lease releases; safe to dispose idempotently.
    /// </summary>
    internal sealed class SpillTreeLease : IDisposable
    {
        private readonly SpillTreeRegistry _registry;
        private readonly SpillTreeRegistry.TreeSlot _slot;
        private readonly int _leaseEpoch;
        private int _disposed;

        internal SpillTreeLease(SpillTreeRegistry registry, SpillTreeRegistry.TreeSlot slot, int handleId, int incarnation, int leaseEpoch, SpillTable table)
        {
            _registry = registry;
            _slot = slot;
            _leaseEpoch = leaseEpoch;
            HandleId = handleId;
            Incarnation = incarnation;
            Table = table;
        }

        public int HandleId { get; }
        public int Incarnation { get; }
        public SpillTable Table { get; }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }
            _registry.ReleaseLease(_slot, _leaseEpoch);
        }
    }

    /// <summary>
    /// Per-stream registry of spill tree slots carrying (handleId, incarnation, leaseCount, retiring, resetting, table).
    /// Enforces Invariants #6 and #7: background work reaches a table only under a matching lease;
    /// retiring trees grant no new leases, always complete removal callbacks under an internal cleanup lease,
    /// and free their native memory on the last releaser without blocking.
    /// </summary>
    internal sealed class SpillTreeRegistry : IDisposable
    {
        internal sealed class TreeSlot
        {
            public readonly int HandleId;
            public int Incarnation;
            public int RegistrationEpoch;
            public int LeaseEpoch;
            public int LeaseCount;
            public bool Retiring;
            public bool Resetting;
            public bool Active;
            public SpillPlacementClass PlacementClass;
            public SpillTable? Table;

            public TreeSlot(int handleId)
            {
                HandleId = handleId;
            }
        }

        private readonly IMemoryAllocator _allocator;
        private readonly SpillMetadataBudget _budget;
        private readonly object _lock = new object();
        private readonly List<TreeSlot> _slots = new List<TreeSlot>();
        private readonly Stack<int> _freeSlotIds = new Stack<int>();
        private bool _disposed;

        public SpillTreeRegistry(IMemoryAllocator allocator, SpillMetadataBudget budget)
        {
            _allocator = allocator;
            _budget = budget;
        }

        public int ActiveTreeCount
        {
            get
            {
                lock (_lock)
                {
                    int active = 0;
                    for (int i = 0; i < _slots.Count; i++)
                    {
                        if (_slots[i].Active && !_slots[i].Retiring)
                        {
                            active++;
                        }
                    }
                    return active;
                }
            }
        }

        public (int HandleId, int Incarnation, SpillTable Table) Register(SpillPlacementClass placementClass)
        {
            lock (_lock)
            {
                if (_disposed)
                {
                    throw new ObjectDisposedException(nameof(SpillTreeRegistry));
                }

                TreeSlot slot;
                if (_freeSlotIds.Count > 0)
                {
                    int id = _freeSlotIds.Pop();
                    slot = _slots[id];
                    slot.Incarnation = NextIncarnation(slot.Incarnation);
                    slot.RegistrationEpoch = slot.Incarnation;
                    slot.LeaseEpoch = NextIncarnation(slot.LeaseEpoch);
                }
                else
                {
                    // Pre-size free-slot stack before committing slot so Retire/ReleaseLease Push never allocates (F44).
                    _freeSlotIds.EnsureCapacity(_slots.Count + 1);
                    int id = _slots.Count;
                    slot = new TreeSlot(id)
                    {
                        Incarnation = 1,
                        RegistrationEpoch = 1,
                        LeaseEpoch = 1
                    };
                    _slots.Add(slot);
                }

                var table = new SpillTable(_allocator, _budget);
                slot.Table = table;
                slot.PlacementClass = placementClass;
                slot.LeaseCount = 0;
                slot.Retiring = false;
                slot.Resetting = false;
                slot.Active = true;
                return (slot.HandleId, slot.Incarnation, table);
            }
        }

        public int GetCurrentIncarnation(int handleId, int ownerIdentity)
        {
            lock (_lock)
            {
                if ((uint)handleId >= (uint)_slots.Count)
                {
                    throw new ArgumentOutOfRangeException(nameof(handleId));
                }
                var slot = _slots[handleId];
                if (_disposed || !slot.Active || slot.Retiring)
                {
                    throw new ObjectDisposedException($"Spill tree handle {handleId} is not active.");
                }
                if (ownerIdentity != slot.RegistrationEpoch && ownerIdentity != slot.Incarnation)
                {
                    throw new InvalidOperationException($"Spill tree handle {handleId} identity mismatch: expected {slot.RegistrationEpoch} or {slot.Incarnation}, got {ownerIdentity}.");
                }
                return slot.Incarnation;
            }
        }

        public bool TryAcquireLease(int handleId, int incarnation, [NotNullWhen(true)] out SpillTreeLease? lease)
        {
            lock (_lock)
            {
                if (_disposed || (uint)handleId >= (uint)_slots.Count)
                {
                    lease = null;
                    return false;
                }

                var slot = _slots[handleId];
                if (!slot.Active || slot.Retiring || slot.Resetting || slot.Incarnation != incarnation || slot.Table == null)
                {
                    lease = null;
                    return false;
                }

                // Allocate managed lease token BEFORE incrementing LeaseCount so OOM cannot strand the count (F44).
                var acquired = new SpillTreeLease(this, slot, slot.HandleId, slot.Incarnation, slot.LeaseEpoch, slot.Table);
                slot.LeaseCount++;
                lease = acquired;
                return true;
            }
        }

        internal void ReleaseLease(TreeSlot slot, int expectedLeaseEpoch)
        {
            SpillTable? tableToDispose = null;
            lock (_lock)
            {
                if (slot.LeaseEpoch != expectedLeaseEpoch)
                {
                    throw new InvalidOperationException(
                        $"Tree slot {slot.HandleId} lease epoch mismatch: expected {expectedLeaseEpoch}, actual {slot.LeaseEpoch}.");
                }
                if (slot.LeaseCount <= 0)
                {
                    throw new InvalidOperationException($"Tree slot {slot.HandleId} lease count underflow.");
                }
                slot.LeaseCount--;
                if (slot.LeaseCount == 0 && slot.Retiring && slot.Active)
                {
                    tableToDispose = DetachRetiredSlot_Locked(slot);
                }
            }
            tableToDispose?.Dispose();
        }

        private int ReleaseResetLease(TreeSlot slot, int expectedLeaseEpoch, bool advanceIncarnation)
        {
            SpillTable? tableToDispose = null;
            int resultingIncarnation;
            lock (_lock)
            {
                if (slot.LeaseEpoch != expectedLeaseEpoch)
                {
                    throw new InvalidOperationException(
                        $"Tree slot {slot.HandleId} reset lease epoch mismatch: expected {expectedLeaseEpoch}, actual {slot.LeaseEpoch}.");
                }
                if (slot.LeaseCount <= 0)
                {
                    throw new InvalidOperationException($"Tree slot {slot.HandleId} lease count underflow during reset.");
                }
                if (advanceIncarnation && !slot.Retiring)
                {
                    slot.Incarnation = NextIncarnation(slot.Incarnation);
                }
                resultingIncarnation = slot.Incarnation;
                slot.Resetting = false;
                slot.LeaseCount--;
                if (slot.LeaseCount == 0 && slot.Retiring && slot.Active)
                {
                    tableToDispose = DetachRetiredSlot_Locked(slot);
                }
            }
            tableToDispose?.Dispose();
            return resultingIncarnation;
        }

        /// <summary>
        /// Resets one tree identified by (<paramref name="handleId"/>, <paramref name="expectedIncarnation"/>),
        /// accepting either the owner's registration identity from <see cref="Register"/> or the latest incarnation.
        /// Holds an internal cleanup lease while clearing its table entries, blocks new leases until Clear finishes,
        /// and advances the incarnation only after Clear succeeds so a throwing callback never orphans the tree slot.
        /// Touches only this tree's records (Invariant #7).
        /// </summary>
        public int Reset(int handleId, int expectedIncarnation, Action<SpillTableEntry>? onRemoved = null)
        {
            TreeSlot slot;
            SpillTable table;
            int leaseEpoch;
            lock (_lock)
            {
                if ((uint)handleId >= (uint)_slots.Count)
                {
                    throw new ArgumentOutOfRangeException(nameof(handleId));
                }
                slot = _slots[handleId];
                if (!slot.Active || slot.Retiring || slot.Table == null)
                {
                    throw new ObjectDisposedException($"Spill tree handle {handleId} is already retired.");
                }
                if (slot.Incarnation != expectedIncarnation && slot.RegistrationEpoch != expectedIncarnation)
                {
                    throw new InvalidOperationException(
                        $"Spill tree handle {handleId} identity mismatch on Reset: expected {expectedIncarnation}, current incarnation {slot.Incarnation} (registration {slot.RegistrationEpoch}).");
                }
                if (slot.Resetting)
                {
                    throw new InvalidOperationException($"Spill tree handle {handleId} is already resetting.");
                }

                slot.Resetting = true;
                slot.LeaseCount++;
                leaseEpoch = slot.LeaseEpoch;
                table = slot.Table;
            }

            bool cleared = false;
            try
            {
                table.Clear(onRemoved, releaseNativeMemory: false);
                cleared = true;
            }
            finally
            {
                expectedIncarnation = ReleaseResetLease(slot, leaseEpoch, advanceIncarnation: cleared);
            }
            return expectedIncarnation;
        }

        /// <summary>
        /// Retires a tree identified by (<paramref name="handleId"/>, <paramref name="expectedIncarnation"/>) without
        /// blocking on external leases, accepting either the owner's registration identity or latest incarnation.
        /// Acquires an internal cleanup lease, exhaustively attempts <paramref name="onRemoved"/> for every record even
        /// if a callback throws, and always frees/detaches native memory in finally when the last lease exits.
        /// </summary>
        public void Retire(int handleId, int expectedIncarnation, Action<SpillTableEntry>? onRemoved = null)
        {
            TreeSlot? slot;
            SpillTable? tableToClear;
            int leaseEpoch;
            lock (_lock)
            {
                if ((uint)handleId >= (uint)_slots.Count)
                {
                    return;
                }
                slot = _slots[handleId];
                if (!slot.Active || slot.Retiring)
                {
                    return;
                }
                if (slot.Incarnation != expectedIncarnation && slot.RegistrationEpoch != expectedIncarnation)
                {
                    return;
                }
                slot.Retiring = true;
                slot.Incarnation = NextIncarnation(slot.Incarnation);
                slot.LeaseCount++;
                tableToClear = slot.Table;
                leaseEpoch = slot.LeaseEpoch;
            }

            try
            {
                tableToClear?.Clear(onRemoved, releaseNativeMemory: false, continueOnError: true);
            }
            finally
            {
                ReleaseLease(slot, leaseEpoch);
            }
        }

        public void ResetAll(Action<SpillTableEntry>? onRemoved = null)
        {
            List<(TreeSlot Slot, SpillTable Table, int LeaseEpoch)> targets;
            lock (_lock)
            {
                targets = new List<(TreeSlot, SpillTable, int)>(_slots.Count);
                for (int i = 0; i < _slots.Count; i++)
                {
                    var slot = _slots[i];
                    if (slot.Active && !slot.Retiring && !slot.Resetting && slot.Table != null)
                    {
                        slot.Resetting = true;
                        slot.LeaseCount++;
                        targets.Add((slot, slot.Table, slot.LeaseEpoch));
                    }
                }
            }

            List<Exception>? exceptions = null;
            int releasedThrough = -1;
            try
            {
                if (targets.Count > 0)
                {
                    exceptions = new List<Exception>(targets.Count);
                }
                for (int i = 0; i < targets.Count; i++)
                {
                    var (slot, table, leaseEpoch) = targets[i];
                    bool cleared = false;
                    try
                    {
                        table.Clear(onRemoved, releaseNativeMemory: false);
                        cleared = true;
                    }
                    catch (Exception ex)
                    {
                        exceptions!.Add(ex);
                    }
                    finally
                    {
                        releasedThrough = i;
                        ReleaseResetLease(slot, leaseEpoch, advanceIncarnation: cleared);
                    }
                }
            }
            finally
            {
                for (int j = releasedThrough + 1; j < targets.Count; j++)
                {
                    var (slot, _, leaseEpoch) = targets[j];
                    ReleaseResetLease(slot, leaseEpoch, advanceIncarnation: false);
                }
            }

            if (exceptions != null && exceptions.Count > 0)
            {
                if (exceptions.Count == 1)
                {
                    ExceptionDispatchInfo.Capture(exceptions[0]).Throw();
                }
                throw new AggregateException(exceptions);
            }
        }

        public void Dispose()
        {
            // Zero-allocation disposal: mark all slots retiring first, then detach and dispose unleased tables one by one.
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
                for (int i = 0; i < _slots.Count; i++)
                {
                    var slot = _slots[i];
                    if (slot.Active && slot.Table != null)
                    {
                        slot.Retiring = true;
                    }
                }
                _freeSlotIds.Clear();
            }

            while (true)
            {
                SpillTable? tableToDispose = null;
                lock (_lock)
                {
                    for (int i = 0; i < _slots.Count; i++)
                    {
                        var slot = _slots[i];
                        if (slot.Active && slot.Table != null && slot.LeaseCount == 0)
                        {
                            tableToDispose = DetachRetiredSlot_Locked(slot);
                            break;
                        }
                    }
                }
                if (tableToDispose == null)
                {
                    break;
                }
                tableToDispose.Dispose();
            }
        }

        private SpillTable? DetachRetiredSlot_Locked(TreeSlot slot)
        {
            var table = slot.Table;
            slot.Table = null;
            slot.Active = false;
            slot.Retiring = false;
            slot.Resetting = false;
            if (!_disposed)
            {
                _freeSlotIds.Push(slot.HandleId);
            }
            return table;
        }

        private static int NextIncarnation(int current)
        {
            int next = unchecked(current + 1);
            return next <= 0 ? 1 : next;
        }
    }
}
