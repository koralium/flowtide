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
using System.Buffers;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillRemoteBlobDirectoryTests
    {
        private const int MiB = 1024 * 1024;

        private static StreamMemoryManager CreateMemory()
        {
            return new StreamMemoryManager("spill_remote_dir_test");
        }

        [Fact]
        public void SlotLifecycle_RecyclesWithBumpedNonZeroGenerationAndZeroLeak()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 16 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                var outcome = dir.TryReserveUploadSlot(4 * MiB, isCompaction: false, deletesHealthy: true, compactionHealthy: true, placementClass: 0,
                    out uint slot1, out uint gen1, out ulong file1, out _);
                Assert.Equal(RemoteReservationOutcome.Reserved, outcome);
                Assert.Equal(1UL, file1);
                Assert.Equal(1u, gen1);
                Assert.Equal(4L * MiB, dir.InFlightUploadBytes);
                Assert.True(dir.NativeMetadataBytes > 0);
                Assert.Equal(dir.NativeMetadataBytes, budget.LiveBytes);

                dir.PublishSlot(slot1, gen1, 4 * MiB, 4 * MiB, 2);
                Assert.Equal(0L, dir.InFlightUploadBytes);
                Assert.Equal(4L * MiB, dir.AllocatedBytes);
                Assert.Equal(4L * MiB, dir.LiveBytes);

                // Reader pins slot before final release; delete must defer until unpin and EndPublish.
                Assert.True(dir.TryPin(slot1, gen1, out ulong pinnedFile, out int pinnedLen));
                Assert.Equal(file1, pinnedFile);
                Assert.Equal(4 * MiB, pinnedLen);

                Assert.True(dir.ReleaseRecord(slot1, gen1, 2 * MiB, out bool del1, out _));
                Assert.False(del1);
                Assert.True(dir.ReleaseRecord(slot1, gen1, 2 * MiB, out bool del2, out _));
                Assert.False(del2);
                Assert.Equal(4L * MiB, dir.DeletingBytes);
                Assert.Equal(4L * MiB, dir.RetiredPendingUnpinBytes);

                // Reader unpins; publisher pin still keeps blob in RetiredPendingUnpin.
                dir.Unpin(slot1, gen1, out bool del3, out _, out _);
                Assert.False(del3);
                Assert.Equal(4L * MiB, dir.RetiredPendingUnpinBytes);

                // EndPublish drops final pin and immediately transitions to Deleting.
                dir.EndPublish(slot1, gen1, out bool del4, out ulong delFile, out bool woke);
                Assert.True(del4);
                Assert.True(woke);
                Assert.Equal(file1, delFile);
                Assert.Equal(0L, dir.RetiredPendingUnpinBytes);
                Assert.Equal(4L * MiB, dir.DeletingBytes);

                // Stale pin fails once retired/deleting.
                Assert.False(dir.TryPin(slot1, gen1, out _, out _));

                Assert.True(dir.CompleteDelete(slot1, gen1));
                Assert.Equal(0L, dir.AllocatedBytes);
                Assert.Equal(0L, dir.DeletingBytes);
                Assert.Equal(0L, dir.ActiveBlobCount);

                // Recycling returns same slot with bumped non-zero generation and next file id.
                var outcome2 = dir.TryReserveUploadSlot(4 * MiB, isCompaction: false, deletesHealthy: true, compactionHealthy: true, placementClass: 0,
                    out uint slot2, out uint gen2, out ulong file2, out _);
                Assert.Equal(RemoteReservationOutcome.Reserved, outcome2);
                Assert.Equal(slot1, slot2);
                Assert.Equal(gen1 + 1u, gen2);
                Assert.Equal(2UL, file2);

                // Failed/stale upload retires directly to Deleting keeping bytes charged until CompleteDelete.
                Assert.True(dir.RetireUploadingSlotToDeleting(slot2, gen2, out ulong staleFile));
                Assert.Equal(file2, staleFile);
                Assert.Equal(0L, dir.InFlightUploadBytes);
                Assert.Equal(4L * MiB, dir.AllocatedBytes);
                Assert.Equal(4L * MiB, dir.DeletingBytes);

                Assert.True(dir.CompleteDelete(slot2, gen2));
                Assert.Equal(0L, dir.AllocatedBytes);
                Assert.Equal(0L, dir.DeletingBytes);
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void ApplyFileIdFloor_AdvancesNextFileIdStrictlyAbovePendingIds()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: -1, remoteBlobTargetBytes: 4 * MiB))
            {
                dir.ApplyFileIdFloor(42);
                Assert.Equal(43UL, dir.NextFileId);

                // Lower floor never moves next id backward.
                dir.ApplyFileIdFloor(10);
                Assert.Equal(43UL, dir.NextFileId);

                var outcome = dir.TryReserveUploadSlot(1024, isCompaction: false, deletesHealthy: true, compactionHealthy: true, placementClass: 0,
                    out _, out _, out ulong fileId, out _);
                Assert.Equal(RemoteReservationOutcome.Reserved, outcome);
                Assert.Equal(43UL, fileId);
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void EmergencyCompactionAdmission_SixtyPercentLiveBlobsDeclinedAndNonFittingCapImpossible()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();

            // 16 MiB cap (4 MiB reserve, 12 MiB ordinary ceiling) with three 4 MiB blobs at 60% live (2.4 MiB each).
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 16 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                for (int i = 0; i < 3; i++)
                {
                    Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(4 * MiB, false, true, true, 0, out uint s, out uint g, out _, out _));
                    int live = (int)(2.4 * MiB);
                    dir.PublishSlot(s, g, 4 * MiB, live, 10);
                    dir.EndPublish(s, g, out _, out _, out _);
                }

                // Multi-step emergency compaction frees 3 * 1.6 MiB = 4.8 MiB -> 12 - 4.8 + 4 = 11.2 <= 12 -> Declined.
                var outcome = dir.TryReserveUploadSlot(4 * MiB, false, deletesHealthy: true, compactionHealthy: true, 0,
                    out _, out _, out _, out bool waitingOnPins);
                Assert.Equal(RemoteReservationOutcome.Declined, outcome);
                Assert.False(waitingOnPins);

                // Emergency compaction selects the 60%-live blob even though proactive (<= 50%) would not.
                var proactive = new List<RemoteCompactionCandidate>();
                Assert.Equal(0, dir.SelectAndPinCompactionCandidates(emergency: false, maxOutputBytes: 4 * MiB, proactive));

                var emergency = new List<RemoteCompactionCandidate>();
                Assert.Equal(1, dir.SelectAndPinCompactionCandidates(emergency: true, maxOutputBytes: 4 * MiB, emergency));
                dir.Unpin(emergency[0].SlotId, emergency[0].Generation, out _, out _, out _);

                // Pinning all three sparse blobs switches Declined to waitingOnPinsOnly = true via condition (d).
                Assert.True(dir.TryPin(0, 1, out _, out _));
                Assert.True(dir.TryPin(1, 1, out _, out _));
                Assert.True(dir.TryPin(2, 1, out _, out _));
                var pinBlocked = dir.TryReserveUploadSlot(4 * MiB, false, deletesHealthy: true, compactionHealthy: true, 0,
                    out _, out _, out _, out bool waitingOnPins2);
                Assert.Equal(RemoteReservationOutcome.Declined, pinBlocked);
                Assert.True(waitingOnPins2);

                // Unpinning wakes pin-blocked waiters.
                dir.Unpin(0, 1, out _, out _, out bool woke0);
                Assert.True(woke0);
                dir.Unpin(1, 1, out _, out _, out _);
                dir.Unpin(2, 1, out _, out _, out _);
            }

            // 8 MiB cap (4 MiB reserve, 4 MiB ordinary ceiling) with one 4 MiB blob holding 2 MiB live:
            // non-splittable 3 MiB request needs 2 + 3 = 5 > 4 -> Impossible immediately.
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 8 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(4 * MiB, false, true, true, 0, out uint s, out uint g, out _, out _));
                dir.PublishSlot(s, g, 4 * MiB, 2 * MiB, 4);
                dir.EndPublish(s, g, out _, out _, out _);

                var outcome = dir.TryReserveUploadSlot(3 * MiB, false, deletesHealthy: true, compactionHealthy: true, 0,
                    out _, out _, out _, out _);
                Assert.Equal(RemoteReservationOutcome.Impossible, outcome);
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void AdvancingStepCap_AllowsMultiStepCompactionOfLargerSparseBlob()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();

            // 12 MiB cap (4 MiB reserve, 8 MiB ordinary ceiling); initial headroom 2 MiB after 10 MiB allocated via compaction.
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 12 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                // Blob A: 3 MiB total, 1.5 MiB live (fits initial 2 MiB headroom; reclaims 1.5 MiB -> next stepCap = 3.5 MiB).
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(3 * MiB, false, true, true, 0, out uint sA, out uint gA, out _, out _));
                dir.PublishSlot(sA, gA, 3 * MiB, (int)(1.5 * MiB), 3);
                dir.EndPublish(sA, gA, out _, out _, out _);

                // Blob B: 4 MiB total, 3.0 MiB live (does not fit initial 2 MiB headroom, fits 3.5 MiB after Blob A; reclaims 1.0 MiB).
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(4 * MiB, false, true, true, 0, out uint sB, out uint gB, out _, out _));
                dir.PublishSlot(sB, gB, 4 * MiB, 3 * MiB, 4);
                dir.EndPublish(sB, gB, out _, out _, out _);

                // Blob C (compaction output occupying part of reserve): 3 MiB total, 3 MiB full -> total allocated = 10 MiB, initialHeadroom = 2 MiB.
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(3 * MiB, isCompaction: true, true, true, 0, out uint sC, out uint gC, out _, out _));
                dir.PublishSlot(sC, gC, 3 * MiB, 3 * MiB, 3);
                dir.EndPublish(sC, gC, out _, out _, out _);

                // After Blob A (1.5 MiB) + Blob B (1.0 MiB) = 2.5 MiB reclaimed -> 10 - 2.5 + 0.5 = 8.0 <= 8.0 -> Declined!
                var outcome = dir.TryReserveUploadSlot(MiB / 2, isCompaction: false, deletesHealthy: true, compactionHealthy: true, 0,
                    out _, out _, out _, out bool waitingOnPins);
                Assert.Equal(RemoteReservationOutcome.Declined, outcome);
                Assert.False(waitingOnPins);
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void DeletionDebtGate_SetsWaitingOnPinsOnlyWhenAllDebtIsRetiredPendingUnpin()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 16 * MiB, remoteBlobTargetBytes: 4 * MiB, maxDeletionDebtBytes: 4 * MiB))
            {
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(4 * MiB, false, true, true, 0, out uint s, out uint g, out _, out _));
                dir.PublishSlot(s, g, 4 * MiB, 4 * MiB, 1);
                // Keep publisher pin held while releasing the sole record -> enters RetiredPendingUnpin.
                Assert.True(dir.ReleaseRecord(s, g, 4 * MiB, out bool del, out _));
                Assert.False(del);

                var outcome = dir.TryReserveUploadSlot(1 * MiB, false, deletesHealthy: true, compactionHealthy: true, 0,
                    out _, out _, out _, out bool waitingOnPins);
                Assert.Equal(RemoteReservationOutcome.Declined, outcome);
                Assert.True(waitingOnPins);

                // Once unpinned to Deleting, waitingOnPinsOnly becomes false.
                dir.EndPublish(s, g, out bool del2, out _, out _);
                Assert.True(del2);

                var outcome2 = dir.TryReserveUploadSlot(1 * MiB, false, deletesHealthy: true, compactionHealthy: true, 0,
                    out _, out _, out _, out bool waitingOnPins2);
                Assert.Equal(RemoteReservationOutcome.Declined, outcome2);
                Assert.False(waitingOnPins2);

                // If deletes are unhealthy, debt gate fails immediately with Impossible.
                var outcome3 = dir.TryReserveUploadSlot(1 * MiB, false, deletesHealthy: false, compactionHealthy: true, 0,
                    out _, out _, out _, out _);
                Assert.Equal(RemoteReservationOutcome.Impossible, outcome3);
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void MetadataBudgetRefusal_ReturnsImpossibleAndTinyCapHandlesCleanly()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var tinyBudget = new SpillMetadataBudget(limitBytes: 64);
            using (var dir = new SpillRemoteBlobDirectory(alloc, tinyBudget, maxRemoteBytes: 16 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                var outcome = dir.TryReserveUploadSlot(1024, isCompaction: false, deletesHealthy: true, compactionHealthy: true, placementClass: 0,
                    out _, out _, out _, out _);
                Assert.Equal(RemoteReservationOutcome.Impossible, outcome);
            }

            // Tiny MaxRemoteBytes < 2 * target has 0 compaction reserve and fails cleanly when full.
            var normalBudget = new SpillMetadataBudget();
            using (var dir = new SpillRemoteBlobDirectory(alloc, normalBudget, maxRemoteBytes: 5 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                Assert.Equal(0L, dir.CompactionReserveBytes);
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(4 * MiB, false, true, true, 0, out uint s, out uint g, out _, out _));
                dir.PublishSlot(s, g, 4 * MiB, 4 * MiB, 1);
                dir.EndPublish(s, g, out _, out _, out _);

                Assert.Equal(RemoteReservationOutcome.Impossible, dir.TryReserveUploadSlot(2 * MiB, false, true, true, 0, out _, out _, out _, out _));
            }

            Assert.Equal(0L, tinyBudget.LiveBytes);
            Assert.Equal(0L, normalBudget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TryReserveUploadSlot_UnhealthyDeletes_DoesNotPromiseCompactionReclamation()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();

            // 10 MiB cap (4 MiB reserve, 6 MiB ordinary ceiling, 5 MiB deletion debt cap).
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 10 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                for (int i = 0; i < 2; i++)
                {
                    Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(3 * MiB, false, true, true, 0, out uint s, out uint g, out _, out _));
                    dir.PublishSlot(s, g, 3 * MiB, 1 * MiB, 2);
                    dir.EndPublish(s, g, out _, out _, out _);
                }

                // When deletes are unhealthy, compaction cannot reduce _allocatedBytes because retired source blobs cannot complete deletion.
                var outcome = dir.TryReserveUploadSlot(2 * MiB, isCompaction: false, deletesHealthy: false, compactionHealthy: true, placementClass: 0,
                    out _, out _, out _, out _);
                Assert.Equal(RemoteReservationOutcome.Impossible, outcome);

                // Even with pinned sparse blobs (rule 4(d)), unhealthy deletes must still return Impossible immediately.
                Assert.True(dir.TryPin(0, 1, out _, out _));
                var pinnedOutcome = dir.TryReserveUploadSlot(2 * MiB, isCompaction: false, deletesHealthy: false, compactionHealthy: true, placementClass: 0,
                    out _, out _, out _, out _);
                Assert.Equal(RemoteReservationOutcome.Impossible, pinnedOutcome);
                dir.Unpin(0, 1, out _, out _, out _);
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void MetadataBudgetPressure_TransientAndDrainableSlotPressureReturnDeclined()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");

            // Transient metadata pressure (TryReserveLive returns false without throwing) yields Declined.
            int extentAllocBytes = SpillMetadataBudget.PredictAllocatedBytes(SpillRemoteBlobDirectory.ExtentSizeBytes);
            var transientBudget = new SpillMetadataBudget(limitBytes: extentAllocBytes);
            Assert.True(transientBudget.TryReserveTransient(extentAllocBytes));
            using (var dir = new SpillRemoteBlobDirectory(alloc, transientBudget, maxRemoteBytes: 16 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                var outcome = dir.TryReserveUploadSlot(1024, false, deletesHealthy: true, compactionHealthy: true, 0,
                    out _, out _, out _, out bool waitingOnPins);
                Assert.Equal(RemoteReservationOutcome.Declined, outcome);
                Assert.False(waitingOnPins);
            }
            transientBudget.ReleaseTransient(extentAllocBytes);

            // Permanent 1-extent cap with all 128 slots in Deleting (deletesHealthy=true) returns Declined so slots recycle.
            var oneExtentBudget = new SpillMetadataBudget(limitBytes: extentAllocBytes);
            using (var dir = new SpillRemoteBlobDirectory(alloc, oneExtentBudget, maxRemoteBytes: -1, remoteBlobTargetBytes: 4 * MiB, maxDeletionDebtBytes: 64L * MiB))
            {
                var slots = new (uint Slot, uint Gen)[SpillRemoteBlobDirectory.SlotsPerExtent];
                for (int i = 0; i < slots.Length; i++)
                {
                    Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(1024, false, true, true, 0, out uint s, out uint g, out _, out _));
                    slots[i] = (s, g);
                    Assert.True(dir.RetireUploadingSlotToDeleting(s, g, out _));
                }

                // 129th slot cannot grow a second extent, but pending deletes will recycle slots -> Declined.
                var decl = dir.TryReserveUploadSlot(1024, false, deletesHealthy: true, compactionHealthy: true, 0,
                    out _, out _, out _, out bool waitingOnPins);
                Assert.Equal(RemoteReservationOutcome.Declined, decl);
                Assert.False(waitingOnPins);

                // If deletes are unhealthy, recycling cannot happen -> Impossible.
                var imp = dir.TryReserveUploadSlot(1024, false, deletesHealthy: false, compactionHealthy: true, 0,
                    out _, out _, out _, out _);
                Assert.Equal(RemoteReservationOutcome.Impossible, imp);

                for (int i = 0; i < slots.Length; i++)
                {
                    Assert.True(dir.CompleteDelete(slots[i].Slot, slots[i].Gen));
                }
            }

            Assert.Equal(0L, transientBudget.LiveBytes);
            Assert.Equal(0L, oneExtentBudget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void AdmissionEdgeCases_Rule1OversizedReserveMultiExtentAndRecycledLiveAba()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();

            // Rule 1, Rule 4(a), and oversized-into-reserve admission.
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 10 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                // Rule 1: blobBytes > MaxRemoteBytes -> Impossible.
                Assert.Equal(RemoteReservationOutcome.Impossible, dir.TryReserveUploadSlot(11 * MiB, false, true, true, 0, out _, out _, out _, out _));

                // Oversized single record (7 MiB > 6 MiB normal ceiling, <= 10 MiB cap) succeeds when tier is empty.
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(7 * MiB, false, true, true, 0, out uint s0, out uint g0, out _, out _));

                // Rule 4(a): in-flight upload -> Declined.
                Assert.Equal(RemoteReservationOutcome.Declined, dir.TryReserveUploadSlot(7 * MiB, false, true, true, 0, out _, out _, out _, out _));

                dir.PublishSlot(s0, g0, 7 * MiB, 7 * MiB, 1);
                dir.EndPublish(s0, g0, out _, out _, out _);

                // Oversized-into-reserve while a Live blob exists -> Impossible (compaction cannot shrink to 0).
                Assert.Equal(RemoteReservationOutcome.Impossible, dir.TryReserveUploadSlot(7 * MiB, false, true, true, 0, out _, out _, out _, out _));

                // Release sole live record -> Deleting; oversized-into-reserve can now drain to 0 -> Declined.
                Assert.True(dir.ReleaseRecord(s0, g0, 7 * MiB, out bool enq, out _));
                Assert.True(enq);
                Assert.Equal(RemoteReservationOutcome.Declined, dir.TryReserveUploadSlot(7 * MiB, false, true, true, 0, out _, out _, out _, out _));
                Assert.True(dir.CompleteDelete(s0, g0));

                // Recycled Live slot rejects stale generation (ABA protection).
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(1 * MiB, false, true, true, 0, out uint sRec, out uint gRec, out _, out _));
                Assert.Equal(s0, sRec);
                Assert.Equal(g0 + 1u, gRec);
                dir.PublishSlot(sRec, gRec, 1 * MiB, 1 * MiB, 1);
                Assert.False(dir.TryPin(sRec, g0, out _, out _));
                Assert.True(dir.TryPin(sRec, gRec, out _, out _));
                dir.Unpin(sRec, gRec, out _, out _, out _);
                dir.EndPublish(sRec, gRec, out _, out _, out _);
            }

            // Second native extent (> 128 active slots).
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: -1, remoteBlobTargetBytes: 4 * MiB))
            {
                for (int i = 0; i < 140; i++)
                {
                    Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(1024, false, true, true, 0, out uint s, out uint g, out _, out _));
                    dir.PublishSlot(s, g, 1024, 1024, 1);
                    dir.EndPublish(s, g, out _, out _, out _);
                }
                Assert.Equal(140L, dir.ActiveBlobCount);
                Assert.True(dir.NativeMetadataBytes >= 2L * SpillRemoteBlobDirectory.ExtentSizeBytes);
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void PublishSlot_RejectsTotalBytesAboveReservation()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 8 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(1 * MiB, false, true, true, 0, out uint s, out uint g, out _, out _));

                // Publish larger than the reservation.
                Assert.Throws<ArgumentOutOfRangeException>(() => dir.PublishSlot(s, g, 16 * MiB, 16 * MiB, 1));
                Assert.True(dir.AllocatedBytes <= dir.MaxRemoteBytes);

                Assert.True(dir.RetireUploadingSlotToDeleting(s, g, out _));
                Assert.True(dir.CompleteDelete(s, g));
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TryReserveUploadSlot_DebtHeldOnlyByReaderPinsWithPinnedSparseBlob_WaitsOnPins()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();

            // 10 MiB cap (4 MiB reserve, 6 MiB ordinary ceiling, 5 MiB deletion debt cap).
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 10 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                // Blob A: sparse (1 of 3 MiB live) and held by a reader pin.
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(3 * MiB, false, true, true, 0, out uint sA, out uint gA, out _, out _));
                dir.PublishSlot(sA, gA, 3 * MiB, 1 * MiB, 2);
                dir.EndPublish(sA, gA, out _, out _, out _);
                Assert.True(dir.TryPin(sA, gA, out _, out _));

                // Blob B: last record released while the publisher pin is held, so it is RetiredPendingUnpin.
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(3 * MiB, false, true, true, 0, out uint sB, out uint gB, out _, out _));
                dir.PublishSlot(sB, gB, 3 * MiB, 3 * MiB, 1);
                Assert.True(dir.ReleaseRecord(sB, gB, 3 * MiB, out bool delB, out _));
                Assert.False(delB);
                Assert.Equal(3L * MiB, dir.RetiredPendingUnpinBytes);
                Assert.Equal(dir.DeletingBytes, dir.RetiredPendingUnpinBytes);

                // 6 + 2 > 6 does not fit; every deleting byte waits on a pin and no unpinned blob can be compacted.
                var outcome = dir.TryReserveUploadSlot(2 * MiB, false, deletesHealthy: true, compactionHealthy: true, 0,
                    out _, out _, out _, out bool waitingOnPins);
                Assert.Equal(RemoteReservationOutcome.Declined, outcome);
                Assert.True(waitingOnPins);

                dir.Unpin(sA, gA, out _, out _, out _);
                dir.EndPublish(sB, gB, out bool delB2, out _, out _);
                Assert.True(delB2);
                Assert.True(dir.CompleteDelete(sB, gB));
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        private sealed unsafe class DoubleFreeDetectingAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private readonly HashSet<nint> _livePointers = new();
            public int DoubleFreeCount { get; private set; }

            public DoubleFreeDetectingAllocator(IMemoryAllocator inner) => _inner = inner;

            public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
            public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);

            public FlowtideMemory AllocateMemory(int size)
            {
                var mem = _inner.AllocateMemory(size);
                _livePointers.Add((nint)mem.Pointer);
                return mem;
            }

            public void Free(ref FlowtideMemory memory)
            {
                if (memory.IsNull)
                {
                    return;
                }
                nint ptr = (nint)memory.Pointer;
                if (!_livePointers.Remove(ptr))
                {
                    DoubleFreeCount++;
                    memory = default;
                    return;
                }
                _inner.Free(ref memory);
            }
        }

        [Fact]
        public void TryGrowExtent_AccountingListFailure_DoesNotRetainOrDoubleFreeExtent()
        {
            using var streamMem = CreateMemory();
            var trackingAlloc = new DoubleFreeDetectingAllocator(streamMem.CreateOperatorMemoryManager("dir"));
            var budget = new SpillMetadataBudget();

            using (var dir = new SpillRemoteBlobDirectory(trackingAlloc, budget, maxRemoteBytes: 16 * MiB, remoteBlobTargetBytes: 4 * MiB))
            {
                bool threwOnce = false;
                dir.OnBeforeExtentAccountingAddForTests = () =>
                {
                    if (!threwOnce)
                    {
                        threwOnce = true;
                        throw new OutOfMemoryException("Injected accounting-list growth failure.");
                    }
                };

                Assert.Throws<OutOfMemoryException>(() =>
                    dir.TryReserveUploadSlot(4 * MiB, false, true, true, 0, out _, out _, out _, out _));

                // Subsequent reservation after recovery from managed failure must still succeed cleanly.
                var outcome = dir.TryReserveUploadSlot(4 * MiB, false, true, true, 0, out uint s, out uint g, out _, out _);
                Assert.Equal(RemoteReservationOutcome.Reserved, outcome);
                Assert.True(dir.RetireUploadingSlotToDeleting(s, g, out _));
                Assert.True(dir.CompleteDelete(s, g));
            }

            Assert.Equal(0, trackingAlloc.DoubleFreeCount);
            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TryReserveUploadSlot_PinBlockedDeletesAndPinnedSparseBlob_SetsWaitingOnPinsOnly()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();

            // 1024 B cap, 256 B target -> 256 B compaction reserve, 768 B ordinary ceiling, 512 B deletion debt cap.
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 1024, remoteBlobTargetBytes: 256))
            {
                // Slot 0: Live sparse blob (512 B total, 256 B live), reader-pinned.
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(512, false, true, true, 0, out uint s0, out uint g0, out _, out _));
                dir.PublishSlot(s0, g0, 512, 256, 1);
                dir.EndPublish(s0, g0, out _, out _, out _);
                Assert.True(dir.TryPin(s0, g0, out _, out _));

                // Slot 1: RetiredPendingUnpin blob (256 B deleting, 100% pin-blocked).
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(256, false, true, true, 0, out uint s1, out uint g1, out _, out _));
                dir.PublishSlot(s1, g1, 256, 256, 1);
                dir.EndPublish(s1, g1, out _, out _, out _);
                Assert.True(dir.TryPin(s1, g1, out _, out _));
                Assert.True(dir.ReleaseRecord(s1, g1, 256, out bool enq, out _));
                Assert.False(enq);
                Assert.Equal(256L, dir.RetiredPendingUnpinBytes);

                // Every blob is pinned; zero unpinned compaction candidates exist and zero actionable deletes exist.
                var candidates = new List<RemoteCompactionCandidate>();
                Assert.Equal(0, dir.SelectAndPinCompactionCandidates(emergency: true, maxOutputBytes: 256, output: candidates));

                var outcome = dir.TryReserveUploadSlot(
                    blobBytes: 128,
                    isCompaction: false,
                    deletesHealthy: true,
                    compactionHealthy: true,
                    placementClass: 0,
                    out _, out _, out _, out bool waitingOnPinsOnly);

                Assert.Equal(RemoteReservationOutcome.Declined, outcome);
                Assert.True(waitingOnPinsOnly, "All progress is blocked on reader pins; waitingOnPinsOnly must be true.");

                dir.Unpin(s0, g0, out _, out _, out _);
                dir.Unpin(s1, g1, out _, out _, out _);
                Assert.True(dir.CompleteDelete(s1, g1));
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TryReserveUploadSlot_FullCapWithPinBlockedDeleteAndSparseBlobs_ReturnsDeclinedWaitingOnPins()
        {
            using var streamMem = CreateMemory();
            var alloc = streamMem.CreateOperatorMemoryManager("dir");
            var budget = new SpillMetadataBudget();

            // 12 KiB cap, 4 KiB target -> 4 KiB compaction reserve, 8 KiB ordinary ceiling, 6 KiB deletion debt cap.
            using (var dir = new SpillRemoteBlobDirectory(alloc, budget, maxRemoteBytes: 12 * 1024, remoteBlobTargetBytes: 4 * 1024))
            {
                // Two 4 KiB sparse Live blobs (1 KiB live each) = 8 KiB allocated.
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(4 * 1024, false, true, true, 0, out uint s0, out uint g0, out _, out _));
                dir.PublishSlot(s0, g0, 4 * 1024, 1024, 1);
                dir.EndPublish(s0, g0, out _, out _, out _);

                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(4 * 1024, false, true, true, 0, out uint s1, out uint g1, out _, out _));
                dir.PublishSlot(s1, g1, 4 * 1024, 1024, 1);
                dir.EndPublish(s1, g1, out _, out _, out _);

                // One 4 KiB compaction-reserved blob that becomes RetiredPendingUnpin (allocated = 12 KiB == MaxRemoteBytes).
                Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(4 * 1024, isCompaction: true, true, true, 0, out uint s2, out uint g2, out _, out _));
                dir.PublishSlot(s2, g2, 4 * 1024, 4 * 1024, 1);
                Assert.True(dir.TryPin(s2, g2, out _, out _));
                dir.EndPublish(s2, g2, out _, out _, out _);
                Assert.True(dir.ReleaseRecord(s2, g2, 4 * 1024, out bool enq, out _));
                Assert.False(enq);
                Assert.Equal(12 * 1024, dir.AllocatedBytes);
                Assert.Equal(4 * 1024, dir.RetiredPendingUnpinBytes);

                // Once s2 unpins and deletes, 4 KiB compaction headroom opens and compacting s0+s1 frees 6 KiB >= 3 KiB needed.
                var outcome = dir.TryReserveUploadSlot(
                    blobBytes: 3 * 1024,
                    isCompaction: false,
                    deletesHealthy: true,
                    compactionHealthy: true,
                    placementClass: 0,
                    out _, out _, out _, out bool waitingOnPinsOnly);

                Assert.Equal(RemoteReservationOutcome.Declined, outcome);
                Assert.True(waitingOnPinsOnly);

                dir.Unpin(s2, g2, out _, out _, out _);
                Assert.True(dir.CompleteDelete(s2, g2));
            }

            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }
    }
}
