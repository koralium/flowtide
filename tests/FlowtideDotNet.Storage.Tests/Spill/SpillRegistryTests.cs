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
using FlowtideDotNet.Storage.Spill;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillRegistryTests
    {
        [Fact]
        public void TryAcquireLease_RejectsStaleIncarnationAndRetiringSlot_DefersFreeUntilLastRelease()
        {
            using var streamMem = new StreamMemoryManager("spill_registry_leases");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var registry = new SpillTreeRegistry(mem, budget))
            {
                var (handleId, inc1, table) = registry.Register(SpillPlacementClass.Committing);
                var entry = SpillTableEntry.Create(10, 1, SpillLocationKind.Chunk, 0, 0, 128, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(table.TryUpsert(in entry, out _, out _));

                Assert.True(registry.TryAcquireLease(handleId, inc1, out var lease1));
                Assert.Same(table, lease1.Table);

                Assert.False(registry.TryAcquireLease(handleId, inc1 + 1, out _));

                long removedCount = 0;
                registry.Retire(handleId, inc1, _ => removedCount++);
                Assert.Equal(1, removedCount);
                Assert.Equal(0, table.Count);
                Assert.False(registry.TryAcquireLease(handleId, inc1, out _));
                Assert.True(streamMem.GetAllocatedMemory() > 0, "Table native memory must remain allocated until active lease releases.");

                // Double-dispose on reference lease is idempotent and cannot underflow LeaseCount.
                lease1.Dispose();
                lease1.Dispose();
                Assert.Equal(0, streamMem.GetAllocatedMemory());
                Assert.Equal(0, budget.TotalBytes);

                var (reusedHandleId, inc2, table2) = registry.Register(SpillPlacementClass.StagingBuffer);
                Assert.Equal(handleId, reusedHandleId);
                Assert.True(inc2 > inc1);

                // Stale Retire with old incarnation must NOT touch the newly registered tree!
                var e2 = SpillTableEntry.Create(20, 1, SpillLocationKind.Chunk, 0, 0, 128, SpillRecordClass.Packed, SpillPlacementClass.StagingBuffer);
                Assert.True(table2.TryUpsert(in e2, out _, out _));
                registry.Retire(reusedHandleId, inc1);
                Assert.Equal(1, registry.ActiveTreeCount);
                Assert.Equal(1, table2.Count);

                registry.Retire(reusedHandleId, inc2);
            }

            Assert.Equal(0, streamMem.GetAllocatedMemory());
            Assert.Equal(0, budget.TotalBytes);
        }

        [Fact]
        public void Retire_WhenOnRemovedThrows_AttemptsEveryRecordAndDisposesDetachedTableWithZeroLeak()
        {
            using var streamMem = new StreamMemoryManager("spill_registry_retire_throw");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var registry = new SpillTreeRegistry(mem, budget))
            {
                var (handleId, inc, table) = registry.Register(SpillPlacementClass.Committing);
                foreach (long key in new long[] { 6, 149, 155, 200 })
                {
                    var entry = SpillTableEntry.Create(key, 1, SpillLocationKind.Chunk, 0, 0, 128, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in entry, out _, out _));
                }

                var attempted = new List<long>();
                Assert.Throws<InvalidOperationException>(() =>
                    registry.Retire(handleId, inc, e =>
                    {
                        attempted.Add(e.PageId);
                        if (attempted.Count == 1)
                        {
                            throw new InvalidOperationException("Simulated callback failure");
                        }
                    }));

                Assert.Equal(4, attempted.Count);
                Assert.Equal(0, registry.ActiveTreeCount);
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void Reset_WhenOnRemovedThrows_DoesNotOrphanSlotAndAllowsRetryOrRetire()
        {
            using var streamMem = new StreamMemoryManager("spill_registry_reset_throw");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var registry = new SpillTreeRegistry(mem, budget))
            {
                var (h1, inc1, t1) = registry.Register(SpillPlacementClass.Committing);
                for (long k = 0; k < 4; k++)
                {
                    var e = SpillTableEntry.Create(k, 1, SpillLocationKind.LocalTile, 1, (uint)k, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(t1.TryUpsert(in e, out _, out _));
                }

                int calls = 0;
                Assert.Throws<InvalidOperationException>(() =>
                    registry.Reset(h1, inc1, _ =>
                    {
                        if (++calls == 2)
                        {
                            throw new InvalidOperationException("Simulated reset callback failure");
                        }
                    }));

                var remaining = new List<long>();
                int newInc = registry.Reset(h1, inc1, e => remaining.Add(e.PageId));
                Assert.True(newInc > inc1);
                Assert.Equal(3, remaining.Count);
                Assert.Equal(0, t1.Count);

                // Second tree: throwing Reset followed directly by Retire with registered identity must retire and notify all entries.
                var (h2, inc2, t2) = registry.Register(SpillPlacementClass.Committing);
                var e2 = SpillTableEntry.Create(4, 1, SpillLocationKind.LocalTile, 0, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(t2.TryUpsert(in e2, out _, out _));
                Assert.Throws<InvalidOperationException>(() =>
                    registry.Reset(h2, inc2, _ => throw new InvalidOperationException("Boom")));

                int retiredRemoved = 0;
                registry.Retire(h2, inc2, _ => retiredRemoved++);
                Assert.Equal(1, retiredRemoved);
                Assert.Equal(1, registry.ActiveTreeCount);

                // Pinning check: a failed Reset on a post-reset intermediate incarnation must NOT advance slot.Incarnation.
                var (h3, regInc3, t3) = registry.Register(SpillPlacementClass.Committing);
                var e3a = SpillTableEntry.Create(10, 1, SpillLocationKind.LocalTile, 0, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(t3.TryUpsert(in e3a, out _, out _));
                int midInc3 = registry.Reset(h3, regInc3);
                Assert.True(midInc3 > regInc3);
                var e3b = SpillTableEntry.Create(11, 1, SpillLocationKind.LocalTile, 0, 1, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(t3.TryUpsert(in e3b, out _, out _));
                Assert.Throws<InvalidOperationException>(() => registry.Reset(h3, midInc3, _ => throw new InvalidOperationException("Boom")));
                Assert.Equal(midInc3, registry.GetCurrentIncarnation(h3, regInc3));
                Assert.True(registry.TryAcquireLease(h3, midInc3, out var midLease));
                midLease.Dispose();
                Assert.Throws<InvalidOperationException>(() => registry.GetCurrentIncarnation(h3, midInc3 + 999));
                registry.Retire(h3, midInc3);
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void ResetAll_ThenOwnerRetireAndResetWithRegisteredIdentity_SucceedAndRejectReusedSlotStaleIdentity()
        {
            using var streamMem = new StreamMemoryManager("spill_registry_resetall_owner");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var registry = new SpillTreeRegistry(mem, budget))
            {
                var (h1, regInc1, t1) = registry.Register(SpillPlacementClass.Committing);
                var e1 = SpillTableEntry.Create(1, 1, SpillLocationKind.LocalTile, 0, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(t1.TryUpsert(in e1, out _, out _));

                registry.ResetAll();
                Assert.Equal(0, t1.Count);
                int curInc1 = registry.GetCurrentIncarnation(h1, regInc1);
                Assert.True(curInc1 > regInc1);
                Assert.False(registry.TryAcquireLease(h1, regInc1, out _));
                Assert.True(registry.TryAcquireLease(h1, curInc1, out var lease));
                lease.Dispose();

                // Owner can still Reset and Retire using its original registered identity after ResetAll!
                var e2 = SpillTableEntry.Create(2, 1, SpillLocationKind.LocalTile, 0, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(t1.TryUpsert(in e2, out _, out _));
                int resetRemoved = 0;
                int afterResetInc = registry.Reset(h1, regInc1, _ => resetRemoved++);
                Assert.Equal(1, resetRemoved);
                Assert.True(afterResetInc > curInc1);

                var e3 = SpillTableEntry.Create(3, 1, SpillLocationKind.LocalTile, 1, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(t1.TryUpsert(in e3, out _, out _));
                int retireRemoved = 0;
                registry.Retire(h1, regInc1, _ => retireRemoved++);
                Assert.Equal(1, retireRemoved);
                Assert.Equal(0, registry.ActiveTreeCount);

                // Re-registering the recycled slot rejects the previous owner's stale identity on both Reset and Retire.
                var (hReused, regInc2, _) = registry.Register(SpillPlacementClass.Committing);
                Assert.Equal(h1, hReused);
                Assert.True(regInc2 > regInc1);
                Assert.Throws<InvalidOperationException>(() => registry.Reset(hReused, regInc1));
                registry.Retire(hReused, regInc1);
                Assert.Equal(1, registry.ActiveTreeCount);
                registry.Retire(hReused, regInc2);
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void Reset_TouchesOnlyTargetTree_InvalidatesOldIncarnation_AndRejectsStaleReset()
        {
            using var streamMem = new StreamMemoryManager("spill_registry_isolation");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var registry = new SpillTreeRegistry(mem, budget))
            {
                var (h1, inc1, t1) = registry.Register(SpillPlacementClass.Committing);
                var (h2, inc2, t2) = registry.Register(SpillPlacementClass.EphemeralTree);

                var e1 = SpillTableEntry.Create(1, 1, SpillLocationKind.LocalTile, 0, 0, 256, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                var e2 = SpillTableEntry.Create(2, 1, SpillLocationKind.LocalTile, 1, 0, 512, SpillRecordClass.Packed, SpillPlacementClass.EphemeralTree);
                Assert.True(t1.TryUpsert(in e1, out _, out _));
                Assert.True(t2.TryUpsert(in e2, out _, out _));

                var removedPages = new List<long>();
                int newInc1 = registry.Reset(h1, inc1, e => removedPages.Add(e.PageId));

                Assert.Equal(new long[] { 1 }, removedPages);
                Assert.True(newInc1 > inc1);
                Assert.Equal(0, t1.Count);
                Assert.Equal(1, t2.Count);
                Assert.True(t2.TryGet(2, out var got2));
                Assert.Equal(512u, got2.Length);

                // Old incarnation can no longer acquire background leases; new incarnation can.
                Assert.False(registry.TryAcquireLease(h1, inc1, out _));
                Assert.True(registry.TryAcquireLease(h1, newInc1, out var newLease1));
                newLease1.Dispose();
                Assert.True(registry.TryAcquireLease(h2, inc2, out var lease2));
                lease2.Dispose();
            }

            Assert.Equal(0, streamMem.GetAllocatedMemory());
            Assert.Equal(0, budget.TotalBytes);
        }

        [Fact]
        public void ResetAll_ContinuesClearingRemainingTreesWhenOneTreeCallbackThrows()
        {
            using var streamMem = new StreamMemoryManager("spill_registry_resetall_throw");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var registry = new SpillTreeRegistry(mem, budget))
            {
                var (_, _, t1) = registry.Register(SpillPlacementClass.Committing);
                var (_, _, t2) = registry.Register(SpillPlacementClass.Committing);

                var e1 = SpillTableEntry.Create(1, 1, SpillLocationKind.LocalTile, 0, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                var e2 = SpillTableEntry.Create(2, 1, SpillLocationKind.LocalTile, 1, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(t1.TryUpsert(in e1, out _, out _));
                Assert.True(t2.TryUpsert(in e2, out _, out _));

                var visited = new List<long>();
                Assert.Throws<InvalidOperationException>(() =>
                    registry.ResetAll(e =>
                    {
                        visited.Add(e.PageId);
                        if (e.PageId == 1)
                        {
                            throw new InvalidOperationException("Boom on tree 1");
                        }
                    }));

                // Tree 2 MUST still have been cleared despite tree 1 throwing.
                Assert.Contains(2L, visited);
                Assert.Equal(0, t2.Count);
            }

            Assert.Equal(0, streamMem.GetAllocatedMemory());
            Assert.Equal(0, budget.TotalBytes);
        }
    }
}
