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

using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace FlowtideDotNet.Storage.Tests.S3Fifo
{
    /// <summary>
    /// Functional tests for the S3-FIFO cache table.
    /// Tests stop the cleanup task and drive eviction through ForceCleanup.
    /// MaxSize 10 gives threshold 7 and small target 1.
    /// </summary>
    public class S3FifoTableSyncTests
    {
        [Fact]
        public async Task AddAndGetValueRentsAndReturnsValue()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            var obj = new TestCacheObject(1);

            Assert.False(table.Add(1, obj, handler));
            Assert.Equal(1, table.Count);

            Assert.True(table.TryRentForCommit(1, out var cacheObject));
            Assert.Same(obj, cacheObject.Value);
            // One reference held by the cache, one by this test.
            Assert.Equal(2, obj.RentCount);
            obj.Return();
            Assert.Equal(1, obj.RentCount);

            Assert.False(table.TryRentForCommit(2, out _));
        }

        [Fact]
        public async Task NewEntriesEnterSmallQueueAndEvictInFifoOrder()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[10];
            for (var i = 0; i < 10; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
                Assert.True(table.TryPeekEntry(i, out var newEntry));
                Assert.Equal(S3FifoQueueLocation.Small, newEntry.Location);
            }

            await table.ForceCleanup();

            // The three oldest never-promoted entries are evicted in insertion order.
            Assert.Equal(new List<long> { 0, 1, 2 }, handler.EvictedKeys);
            Assert.Equal(7, table.Count);
            for (var i = 0; i < 3; i++)
            {
                Assert.False(table.TryRentForCommit(i, out _));
                // The cache held the only reference, so it is disposed.
                Assert.Equal(0, objects[i].RentCount);
                Assert.Equal(1, objects[i].DisposeCount);
                // Evicted from small, so the key is remembered in ghost.
                Assert.True(table.IsInGhostForTests(i));
            }
        }

        [Fact]
        public async Task GhostHitRoutesByRecordedReuse()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 10; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // Key 0 counts one reuse before eviction, key 1 none.
            Assert.True(table.TryRead(0, out var hit));
            hit!.Return();
            await table.ForceCleanup();
            Assert.True(table.IsInGhostForTests(0));
            Assert.True(table.IsInGhostForTests(1));

            // One counted reuse plus the re-reference, straight to main.
            table.Add(0, new TestCacheObject(0), handler);
            Assert.True(table.TryPeekEntry(0, out var entry));
            Assert.Equal(S3FifoQueueLocation.Main, entry.Location);
            Assert.False(table.IsInGhostForTests(0));

            // No counted reuse, so the re-reference is banked as frequency.
            table.Add(1, new TestCacheObject(1), handler);
            Assert.True(table.TryPeekEntry(1, out var coldEntry));
            Assert.Equal(S3FifoQueueLocation.Small, coldEntry.Location);
            Assert.Equal(1, coldEntry.Frequency);
            Assert.False(table.IsInGhostForTests(1));

            // One counted hit completes the pair, the scan promotes on 2.
            Assert.True(table.TryRead(1, out var pairHit));
            pairHit!.Return();
            Assert.Equal(2, coldEntry.Frequency);

            // A new key goes to small with nothing banked.
            table.Add(100, new TestCacheObject(100), handler);
            Assert.True(table.TryPeekEntry(100, out var freshEntry));
            Assert.Equal(S3FifoQueueLocation.Small, freshEntry.Location);
            Assert.Equal(0, freshEntry.Frequency);
        }

        [Fact]
        public async Task EntriesAccessedMoreThanOncePromoteToMainInsteadOfEvicting()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[10];
            for (var i = 0; i < 10; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            // Access keys 0..2 twice, frequency 2 promotes.
            for (var round = 0; round < 2; round++)
            {
                for (var i = 0; i < 3; i++)
                {
                    Assert.True(table.TryRead(i, out var cacheObject));
                    cacheObject!.Return();
                }
            }

            await table.ForceCleanup();

            // 0..2 promoted, so the next oldest went instead.
            Assert.Equal(new List<long> { 3, 4, 5 }, handler.EvictedKeys);
            for (var i = 0; i < 3; i++)
            {
                Assert.True(table.TryPeekEntry(i, out var entry));
                Assert.Equal(S3FifoQueueLocation.Main, entry.Location);
            }
            Assert.Equal(7, table.Count);
        }

        [Fact]
        public async Task EntryAccessedOnceIsNotPromotedFromSmallQueue()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 10; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // One access is the first event, main needs two.
            // It leaves through ghost with the reuse recorded.
            Assert.True(table.TryRead(0, out var cacheObject));
            cacheObject!.Return();

            await table.ForceCleanup();

            Assert.Contains(0, handler.EvictedKeys);
            Assert.True(table.IsInGhostForTests(0));
        }

        [Fact]
        public async Task MainQueueGivesSecondChancesAndDoesNotGhostItsEvictions()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(4);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[4];
            for (var i = 0; i < 4; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }
            // Frequency 2 on every entry, so the scan promotes them all.
            for (var round = 0; round < 2; round++)
            {
                for (var i = 0; i < 4; i++)
                {
                    Assert.True(table.TryRead(i, out var cacheObject));
                    cacheObject!.Return();
                }
            }

            await table.ForceCleanup();

            // All four promoted, then the scan decrements until the oldest reaches 0.
            Assert.Equal(new List<long> { 0 }, handler.EvictedKeys);
            Assert.Equal(3, table.Count);
            for (var i = 1; i < 4; i++)
            {
                Assert.True(table.TryPeekEntry(i, out var entry));
                Assert.Equal(S3FifoQueueLocation.Main, entry.Location);
            }

            // Main evictions skip ghost, so a re-add starts over in small.
            Assert.False(table.IsInGhostForTests(0));
            table.Add(0, new TestCacheObject(0), handler);
            Assert.True(table.TryPeekEntry(0, out var readdedEntry));
            Assert.Equal(S3FifoQueueLocation.Small, readdedEntry.Location);
        }


        [Fact]
        public async Task ValueModifiedDuringEvictionStaysCached()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(4);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[4];

            // A client modifying the page while it serializes.
            // The version bump must prevent the removal.
            handler.OnEvict = (values, _) =>
            {
                foreach (var value in values)
                {
                    if (value.Item1.Key == 0)
                    {
                        table.Add(0, value.Item1.Value, handler);
                    }
                }
            };

            for (var i = 0; i < 4; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            await table.ForceCleanup();

            // Key 0 was the victim, but its version changed.
            Assert.Equal(new List<long> { 0 }, handler.EvictedKeys);
            Assert.Equal(4, table.Count);
            Assert.False(objects[0].Disposed);
            Assert.False(objects[0].RemovedFromCache);
            Assert.True(table.TryRentForCommit(0, out var cacheObject));
            cacheObject.Value.Return();
            // Back where it came from, a write is not reuse.
            Assert.True(table.TryPeekEntry(0, out var entry));
            Assert.Equal(S3FifoQueueLocation.Small, entry.Location);
            Assert.False(table.IsInGhostForTests(0));
        }

        [Fact]
        public async Task LargeEvictionBatchIsSelectedInChunks()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            const int total = 5000;
            var objects = new TestCacheObject[total];
            for (var i = 0; i < total; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            // 5000 entries over a threshold of 7 selects 4993 victims.
            // They must span many lock acquisitions and keep FIFO order.
            var acquisitionsBefore = table.SelectionLockAcquisitionsForTests;
            await table.ForceCleanup();
            var acquisitions = table.SelectionLockAcquisitionsForTests - acquisitionsBefore;

            Assert.True(acquisitions > 1, $"Selection used {acquisitions} lock acquisition(s); large batches must be chunked");
            Assert.Equal(7, table.Count);
            Assert.Equal(total - 7, handler.Evictions.Count);
            // FIFO order across chunks, oldest out and newest kept.
            Assert.Equal(0, handler.EvictedKeys.First());
            Assert.Equal(total - 8, handler.EvictedKeys.Last());
            for (var i = total - 7; i < total; i++)
            {
                Assert.True(table.TryRentForCommit(i, out var cached));
                cached.Value.Return();
            }
            for (var i = 0; i < total - 7; i++)
            {
                Assert.Equal(0, objects[i].RentCount);
                Assert.Equal(1, objects[i].DisposeCount);
            }
        }

        [Fact]
        public async Task EvictHandlerFailureKeepsVictimsCachedAndEvictable()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, minSize: 0, timeProvider: time);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[10];
            for (var i = 0; i < 10; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            // Storage fails while serializing, the pass must fail loudly.
            // The victims must stay cached and evictable.
            handler.OnEvict = (_, _) => throw new IOException("temporary storage failure");
            await Assert.ThrowsAsync<IOException>(() => table.ForceCleanup());

            Assert.Equal(10, table.Count);
            Assert.True(table.TryRentForCommit(0, out var stillCached));
            stillCached.Value.Return();

            // Handler recovers: normal pass evicts to cleanupStart (7), then 10 s idle deep clean empties the rest.
            handler.OnEvict = null;
            await table.ForceCleanup();
            Assert.Equal(7, table.Count);

            // Observe post-eviction hit baseline, then advance 10 s without hits.
            await table.ForceCleanup();
            time.Advance(TimeSpan.FromSeconds(10));
            await table.ForceCleanup();

            Assert.Equal(0, table.Count);
            foreach (var obj in objects)
            {
                Assert.Equal(0, obj.RentCount);
                Assert.Equal(1, obj.DisposeCount);
            }
        }

        [Fact]
        public async Task VictimModifiedAndDeletedDuringEvictionIsNotResurrected()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(4);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[4];
            handler.OnEvict = (values, _) =>
            {
                foreach (var value in values)
                {
                    if (value.Item1.Key == 0)
                    {
                        // Modified then deleted while serializing.
                        // The delete must win, no resurrection.
                        table.Add(0, value.Item1.Value, handler);
                        table.Delete(0);
                    }
                }
            };
            for (var i = 0; i < 4; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            await table.ForceCleanup();

            Assert.Equal(3, table.Count);
            Assert.False(table.TryRentForCommit(0, out _));
            Assert.Equal(0, objects[0].RentCount);
            Assert.Equal(1, objects[0].DisposeCount);
            // The deleted victim must not occupy any queue slot.
            var counts = table.GetQueueCountsForTests();
            Assert.Equal(0, counts.MainCount);
            Assert.Equal(0, counts.MainStale);
        }

        [Fact]
        public async Task StaleEntryReferenceReadsAsMissAfterRemoval()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            var obj = new TestCacheObject(0);
            table.Add(0, obj, handler);
            Assert.True(table.TryPeekEntry(0, out var entry));

            table.Delete(0);

            // A stale entry reference must miss, not throw, and must not rent.
            Assert.False(entry!.TryRentValue());
            Assert.Equal(0, obj.RentCount);

            // Same when another holder still rents the object.
            var held = new TestCacheObject(1);
            Assert.True(held.TryRent());
            table.Add(1, held, handler);
            Assert.True(table.TryPeekEntry(1, out var heldEntry));
            table.Delete(1);
            Assert.False(heldEntry!.TryRentValue());
            Assert.Equal(1, held.RentCount);
            held.Return();
        }

        [Fact]
        public async Task DeleteReturnsCacheReferenceAndLeavesSkippableStaleSlot()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            var obj0 = new TestCacheObject(0);
            table.Add(0, obj0, handler);
            table.Add(1, new TestCacheObject(1), handler);

            table.Delete(0);

            Assert.Equal(0, obj0.RentCount);
            Assert.Equal(1, obj0.DisposeCount);
            Assert.False(table.TryRentForCommit(0, out _));
            Assert.Equal(1, table.Count);
            var counts = table.GetQueueCountsForTests();
            Assert.Equal(1, counts.SmallStale);

            // A second delete of the same key is a no-op.
            table.Delete(0);
            Assert.Equal(1, obj0.DisposeCount);

            // Fill and clean, the stale slot must be skipped.
            for (var i = 2; i <= 10; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            await table.ForceCleanup();
            Assert.Equal(new List<long> { 1, 2, 3 }, handler.EvictedKeys);
        }

        [Fact]
        public async Task AddReportsFullWhenCountExceedsMaxSize()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(2);
            var handler = new TestEvictHandler();
            Assert.False(table.Add(0, new TestCacheObject(0), handler));
            Assert.False(table.Add(1, new TestCacheObject(1), handler));
            Assert.False(table.Add(2, new TestCacheObject(2), handler));
            // Count 3 over MaxSize 2, the caller is told to wait.
            Assert.True(table.Add(3, new TestCacheObject(3), handler));
        }

        /// <summary>
        /// A referenced page must never be removed from the cache or wastefully serialized.
        /// Selection skips RentCount > 1 so free pages behind it evict immediately while identity stays stable.
        /// </summary>
        [Fact]
        public async Task HeldPagesAreNotEvictedSoTheirIdentityIsStable()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(4);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[4];
            for (var i = 0; i < 4; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            // Hold key 0 across a cleanup, like a tree iterator would.
            // Rent on the object, a table read would count as a hit.
            Assert.True(objects[0].TryRent());

            await table.ForceCleanup();

            // Key 0 is skipped during selection (zero serialization/spill); free key 1 evicts in the same pass.
            Assert.DoesNotContain(0, handler.EvictedKeys);
            Assert.Contains(1, handler.EvictedKeys);
            Assert.True(table.TryRentForCommit(0, out var again));
            Assert.Same(objects[0], again.Value);
            again.Value.Return();
            Assert.False(objects[0].RemovedFromCache);
            Assert.False(objects[0].Disposed);
            Assert.Equal(3, table.Count);
            Assert.Equal(1, objects[1].DisposeCount);
            // Kept in its origin queue, being held is not proven reuse.
            Assert.True(table.TryPeekEntry(0, out var entry));
            Assert.Equal(S3FifoQueueLocation.Small, entry!.Location);

            // Accounting survives the skipped eviction, cache plus our rent.
            Assert.Equal(2, objects[0].RentCount);
            objects[0].Return();
            Assert.Equal(1, objects[0].RentCount);
        }

        /// <summary>
        /// A page rented concurrently after selection (during Evict) must still fail TryReclaimForEviction,
        /// preserve identity, and requeue to its origin queue.
        /// </summary>
        [Fact]
        public async Task ConcurrentlyHeldVictimRequeuesToOriginQueueWithoutEvicting()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(4);
            var objects = new TestCacheObject[4];
            var handler = new TestEvictHandler();
            handler.OnEvict = (_, _) => Assert.True(objects[0].TryRent());
            for (var i = 0; i < 4; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            await table.ForceCleanup();

            Assert.Contains(0, handler.EvictedKeys);
            Assert.False(objects[0].RemovedFromCache);
            Assert.False(objects[0].Disposed);
            Assert.Equal(4, table.Count);
            Assert.True(table.TryPeekEntry(0, out var entry));
            Assert.Equal(S3FifoQueueLocation.Small, entry!.Location);
            Assert.False(table.IsInGhostForTests(0));
            Assert.Equal(2, objects[0].RentCount);

            handler.OnEvict = null;
            objects[0].Return();
            await table.ForceCleanup();
            Assert.Equal(3, table.Count);
        }

        [Fact]
        public async Task AddingSameObjectAgainOnlyBumpsVersion()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            var obj = new TestCacheObject(0);
            table.Add(0, obj, handler);
            table.Add(0, obj, handler);
            table.Add(0, obj, handler);

            Assert.Equal(1, table.Count);
            Assert.Equal(1, obj.RentCount);
            Assert.True(table.TryPeekEntry(0, out var entry));
            Assert.Equal(2, entry.Version);
        }

        [Fact]
        public async Task AddingDifferentObjectForExistingKeyThrows()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            table.Add(0, new TestCacheObject(0), handler);
            Assert.Throws<InvalidOperationException>(() => table.Add(0, new TestCacheObject(0), handler));
        }

        /// <summary>
        /// The deep clean drops to MinSize, not to empty.
        /// Every other test runs with a floor of zero.
        /// </summary>
        [Fact]
        public async Task DeepCleanupStopsAtMinSize()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, minSize: 3, timeProvider: time);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 5; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }

            // Below the threshold, nothing goes until 10 s without cache hits elapse.
            time.Advance(TimeSpan.FromSeconds(9));
            await table.ForceCleanup();
            Assert.Equal(5, table.Count);

            time.Advance(TimeSpan.FromSeconds(1));
            await table.ForceCleanup();

            Assert.Equal(3, table.Count);
            Assert.Equal(2, handler.Evictions.Count);
            Assert.All(handler.Evictions, e => Assert.True(e.IsCleanup));

            // The floor holds, further idle time must not drain it.
            time.Advance(TimeSpan.FromMinutes(1));
            await table.ForceCleanup();
            Assert.Equal(3, table.Count);
        }

        [Fact]
        public async Task NoCacheHitsForALongTimeTriggersDeepCleanup()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, minSize: 0, timeProvider: time);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 5; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }

            // 5 entries is below the threshold of 7.
            // Nothing goes until 10 s without hits elapse, then all of it does.
            time.Advance(TimeSpan.FromSeconds(9));
            await table.ForceCleanup();
            Assert.Equal(5, table.Count);

            time.Advance(TimeSpan.FromSeconds(1));
            await table.ForceCleanup();

            Assert.Equal(0, table.Count);
            Assert.Equal(5, handler.Evictions.Count);
            Assert.All(handler.Evictions, e => Assert.True(e.IsCleanup));
        }

        /// <summary>
        /// The deep clean should pay with unread pages, not proven ones.
        /// MaxSize 100 gives threshold 70 and window 2, MinSize 10 is the target.
        /// </summary>
        [Fact]
        public async Task DeepCleanupKeepsReusedPagesOverUnprovenOnes()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, minSize: 10, timeProvider: time);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 71; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // Keys 0..4 count two spaced reuses, so the scan promotes them.
            for (var i = 0; i < 5; i++)
            {
                Assert.True(table.TryRead(i, out var reused));
                reused!.Return();
            }
            table.Add(71, new TestCacheObject(71), handler);
            table.Add(72, new TestCacheObject(72), handler);
            for (var i = 0; i < 5; i++)
            {
                Assert.True(table.TryRead(i, out var reusedAgain));
                reusedAgain!.Return();
            }

            // Over the threshold, so this pass evicts and promotes.
            await table.ForceCleanup();

            var afterEviction = table.GetQueueCountsForTests();
            Assert.Equal(5, afterEviction.MainCount);
            for (var i = 0; i < 5; i++)
            {
                Assert.True(table.TryPeekEntry(i, out var promoted));
                Assert.Equal(S3FifoQueueLocation.Main, promoted.Location);
            }

            // Idle for 10 s so the deep clean drops to MinSize.
            time.Advance(TimeSpan.FromSeconds(10));
            await table.ForceCleanup();

            Assert.Equal(10, table.Count);
            // The floor is for the reused pages, the small tail pays.
            var afterDeepClean = table.GetQueueCountsForTests();
            Assert.Equal(5, afterDeepClean.MainCount);
            Assert.Equal(5, afterDeepClean.SmallCount);
        }

        /// <summary>
        /// A held page survives eviction and returns to its own queue.
        /// Sending it to main would buy admission without the two reuse events.
        /// </summary>
        [Fact]
        public async Task HeldVictimRequeuesToItsOriginQueue()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[10];
            for (var i = 0; i < 10; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }
            // Hold the small head directly, a table read counts as reuse.
            Assert.True(objects[0].TryRent());

            await table.ForceCleanup();

            Assert.True(table.TryPeekEntry(0, out var entry));
            Assert.Equal(S3FifoQueueLocation.Small, entry.Location);
            Assert.False(table.IsInGhostForTests(0));
            objects[0].Return();
        }

        /// <summary>
        /// Adds pages the test holds, and counts handler Evict invocations.
        /// </summary>
        private static (TestCacheObject[] Objects, Func<int> EvictCalls) AddHeldPages(S3FifoTableSync table, int pageCount)
        {
            var evictCalls = 0;
            var handler = new TestEvictHandler() { OnEvict = (_, _) => Interlocked.Increment(ref evictCalls) };
            var objects = new TestCacheObject[pageCount];
            for (var i = 0; i < objects.Length; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
                Assert.True(objects[i].TryRent());
            }
            return (objects, () => Volatile.Read(ref evictCalls));
        }

        [Fact]
        public async Task HeldPagesAreSkippedDuringSelectionWithZeroEvictCallsAndExponentialBackOff()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, timeProvider: time);
            var (objects, evictCalls) = AddHeldPages(table, 10);

            // First full 1-lap scan finds 0 evictable victims, never calls handler.Evict, and starts 20 ms backoff.
            await table.RunCleanupPass();
            Assert.Equal(0, evictCalls());
            Assert.Equal(10, table.Count);
            Assert.Equal(TimeSpan.FromMilliseconds(20), table.HeldBackOffDelayForTests);
            Assert.Equal(TimeSpan.FromMilliseconds(20), table.PlannedCleanupDelayForTests);
            Assert.True(table.IsRestingForTests);

            // Backoff doubles up to 1000 ms across subsequent held-only scans.
            var expectedDelays = new[] { 40, 80, 160, 320, 640, 1000, 1000 };
            foreach (var expectedMs in expectedDelays)
            {
                time.Advance(table.HeldBackOffDelayForTests);
                await table.RunCleanupPass();
                Assert.Equal(TimeSpan.FromMilliseconds(expectedMs), table.HeldBackOffDelayForTests);
                Assert.Equal(0, evictCalls());
            }

            // Releasing pages and advancing past the backoff evicts down to cleanupStart (7) and resets backoff.
            foreach (var obj in objects)
            {
                obj.Return();
            }
            time.Advance(TimeSpan.FromMilliseconds(1000));
            await table.RunCleanupPass();
            Assert.Equal(7, table.Count);
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);
            Assert.Equal(TimeSpan.FromMilliseconds(10), table.PlannedCleanupDelayForTests);
        }

        [Fact]
        public async Task FreePagesBehindHeldOnesEvictInSinglePassWithoutBackOff()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, timeProvider: time);
            var (held, heldEvictCalls) = AddHeldPages(table, 70);
            var freeHandler = new TestEvictHandler();
            for (var i = 0; i < 10; i++)
            {
                table.Add(1000 + i, new TestCacheObject(1000 + i), freeHandler);
            }

            // One single pass rotates past the 70 held pages and evicts all 10 free pages behind them.
            await table.RunCleanupPass();

            foreach (var obj in held)
            {
                obj.Return();
            }

            Assert.Equal(70, table.Count);
            Assert.Equal(0, heldEvictCalls());
            Assert.Equal(10, freeHandler.Evictions.Count);
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);
        }

        [Fact]
        public async Task EarlyDrainWithAllHeldPagesBacksOffAndDoesZeroEvictCalls()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, drainSmallQueueEarly: true, timeProvider: time);
            var (objects, evictCalls) = AddHeldPages(table, 5);

            await table.RunCleanupPass();
            Assert.Equal(0, evictCalls());
            Assert.Equal(TimeSpan.FromMilliseconds(20), table.HeldBackOffDelayForTests);

            // Releasing the pages and advancing 20 ms lets early drain reduce small to its target (1).
            foreach (var obj in objects)
            {
                obj.Return();
            }
            time.Advance(TimeSpan.FromMilliseconds(20));
            await table.RunCleanupPass();
            Assert.Equal(1, table.Count);
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);
        }

        [Fact]
        public async Task RunningTableSleepsUntilDeepCleanThenParksIndefinitelyAndWakesOnActivity()
        {
            var time = new FakeTimeProvider();
            var deepCleanCallbacks = 0;
            using var meter = new System.Diagnostics.Metrics.Meter("s3fifo_park");
            using var table = new S3FifoTableSync(new CacheTableOptions("", Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, meter, new ZeroMemoryStats())
            {
                MaxSize = 100,
                MinSize = 0,
                TimeProvider = time,
                IdleDeepClean = () =>
                {
                    Interlocked.Increment(ref deepCleanCallbacks);
                    return false;
                }
            });

            // Wait for initial loop arm (10 ms active pace).
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(table.IsRestingForTests);
            Assert.Equal(TimeSpan.FromMilliseconds(10), table.PlannedCleanupDelayForTests);

            table.Add(1, new TestCacheObject(1), new TestEvictHandler());

            // Advance 10 ms to observe the add, then 1 s of quiet time -> loop plans 8.99 s sleep to idle deep clean.
            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(table.IsRestingForTests);

            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(table.IsRestingForTests);
            Assert.Equal(TimeSpan.FromMilliseconds(8990), table.PlannedCleanupDelayForTests);
            Assert.Equal(1, table.Count);

            // Advance the remaining 8.99 s in one jump -> single wakeup runs idle deep clean, then parks at Infinite.
            var passesBeforeDeepClean = table.CleanupPassCountForTests;
            time.Advance(TimeSpan.FromMilliseconds(8990));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, table.Count);
            Assert.Equal(1, Volatile.Read(ref deepCleanCallbacks));
            Assert.Equal(passesBeforeDeepClean + 1, table.CleanupPassCountForTests);
            Assert.True(table.IsRestingForTests);
            Assert.Equal(Timeout.InfiniteTimeSpan, table.PlannedCleanupDelayForTests);

            // Advance 24 simulated hours while parked: ZERO wakeups, ZERO passes, ZERO extra deep cleans.
            var passesWhileParked = table.CleanupPassCountForTests;
            time.Advance(TimeSpan.FromHours(24));
            Assert.Equal(passesWhileParked, table.CleanupPassCountForTests);
            Assert.Equal(1, Volatile.Read(ref deepCleanCallbacks));

            // Adding a new page wakes the parked loop immediately back to 10 ms active pace.
            table.Add(2, new TestCacheObject(2), new TestEvictHandler());
            Assert.False(table.IsRestingForTests);
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TimeSpan.FromMilliseconds(10), table.PlannedCleanupDelayForTests);
            Assert.Equal(1, table.Count);
        }

        [Fact]
        public async Task ReadOnlyCacheHitsDelayIdleDeepCleanWithoutHighFrequencyPolling()
        {
            var time = new FakeTimeProvider();
            using var table = S3FifoTestHelpers.CreateRunningTable(100, minSize: 0, timeProvider: time);
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));

            table.Add(1, new TestCacheObject(1), new TestEvictHandler());
            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

            // Enter quiet rest after 1 s -> schedules 8.99 s sleep until the 10 s deep clean mark.
            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TimeSpan.FromMilliseconds(8990), table.PlannedCleanupDelayForTests);

            // Perform a read hit before 10 s; at 10 s the single wakeup observes the hit and sleeps another 10 s.
            Assert.True(table.TryRead(1, out var hit));
            hit!.Return();

            var passesBefore = table.CleanupPassCountForTests;
            time.Advance(TimeSpan.FromMilliseconds(8990));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, table.Count);
            Assert.Equal(passesBefore + 1, table.CleanupPassCountForTests);
            Assert.Equal(TimeSpan.FromSeconds(10), table.PlannedCleanupDelayForTests);

            // Now stop reading: 10 s later deep clean evicts the page and parks at Timeout.InfiniteTimeSpan.
            time.Advance(TimeSpan.FromSeconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, table.Count);
            Assert.Equal(Timeout.InfiniteTimeSpan, table.PlannedCleanupDelayForTests);
        }

        [Fact]
        public async Task UpdateAddAndDeleteStaleThresholdWakeSleepingTable()
        {
            var time = new FakeTimeProvider();
            using var table = S3FifoTestHelpers.CreateRunningTable(4000, minSize: 0, timeProvider: time);
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));

            var handler = new TestEvictHandler();
            var obj = new TestCacheObject(1);
            table.Add(1, obj, handler);
            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(table.IsRestingForTests);

            // Updating an existing entry (AddCore update path) wakes the sleeping table.
            table.Add(1, obj, handler);
            Assert.False(table.IsRestingForTests);
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TimeSpan.FromMilliseconds(10), table.PlannedCleanupDelayForTests);

            // Insert 1100 entries, let it rest, then delete them all so stale >= 1024 && stale >= live -> wakes and compacts!
            for (var i = 2; i <= 1100; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(table.IsRestingForTests);

            // Pause eviction briefly while deleting all 1100 entries so every stale slot lands atomically
            // before the woken pass runs, deterministically verifying threshold wake + full compaction.
            await table.PauseEvictionAsync();
            try
            {
                for (var i = 1; i <= 1100; i++)
                {
                    table.Delete(i);
                }
            }
            finally
            {
                table.ResumeEviction();
            }
            Assert.False(table.IsRestingForTests);
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, table.GetQueueCountsForTests().SmallStale);
        }

        [Fact]
        public async Task EvictingCacheDoesNotRestUntilEvictionFinishes()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, timeProvider: time);
            var (objects, _) = AddHeldPages(table, 30);

            // Release one page every 200 ms across 3 seconds (> 1 s quiet delay): active eviction keeps it awake.
            for (var i = 0; i < 15; i++)
            {
                objects[i].Return();
                time.Advance(TimeSpan.FromMilliseconds(200));
                await table.RunCleanupPass();
                Assert.False(table.IsRestingForTests);
            }

            foreach (var obj in objects.Skip(15))
            {
                obj.Return();
            }
            // Drain down to cleanupStart (7).
            time.Advance(TimeSpan.FromMilliseconds(10));
            await table.RunCleanupPass();
            Assert.Equal(7, table.Count);
            Assert.False(table.IsRestingForTests);

            // After 1 s with nothing left to evict, it enters rest.
            time.Advance(TimeSpan.FromSeconds(1));
            await table.RunCleanupPass();
            Assert.True(table.IsRestingForTests);
        }

        /// <summary>
        /// An eviction error restarts the loop at active pace even when it happened while resting.
        /// </summary>
        [Fact]
        public async Task LoopRestartedByAnErrorIsNotResting()
        {
            var time = new FakeTimeProvider();
            using var table = S3FifoTestHelpers.CreateRunningTable(10, minSize: 0, timeProvider: time);
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));

            var restingAfterError = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var failed = false;
            var handler = new TestEvictHandler();
            handler.OnEvict = (_, _) =>
            {
                if (!failed)
                {
                    failed = true;
                    throw new InvalidOperationException("Disk error");
                }
                restingAfterError.TrySetResult(table.IsRestingForTests);
            };
            // Add 1 page, let loop rest for 1 s, then advance 9 s so the error occurs inside a resting deep clean.
            table.Add(1, new TestCacheObject(1), handler);
            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(table.IsRestingForTests);

            // Trigger the deep clean that throws -> loop restarts and must NOT be resting.
            time.Advance(TimeSpan.FromSeconds(9));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(table.IsRestingForTests);
            Assert.Equal(TimeSpan.FromMilliseconds(10), table.PlannedCleanupDelayForTests);

            // Add pages over threshold so the restarted loop invokes handler.OnEvict and confirms not resting.
            for (var i = 2; i <= 10; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            time.Advance(TimeSpan.FromMilliseconds(10));
            Assert.False(await restingAfterError.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        }

        /// <summary>
        /// A declined page may be free, so it must not trigger held-page backoff.
        /// </summary>
        [Fact]
        public async Task DeclinedPagesDoNotBackOff()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, timeProvider: time);
            var handler = new LimitedEvictHandler() { Accept = 0 };
            for (var i = 0; i < 10; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            for (var i = 0; i < 10; i++)
            {
                await table.RunCleanupPass();
            }
            Assert.Equal(10, table.Count);
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);

            handler.Accept = int.MaxValue;
            await table.ForceCleanup();

            Assert.Equal(7, table.Count);
        }

        [Fact]
        public async Task NewPageResetsHeldBackOffImmediately()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, timeProvider: time);
            var (objects, _) = AddHeldPages(table, 10);

            // Enter backoff (20 ms -> 40 ms -> 80 ms).
            await table.RunCleanupPass();
            time.Advance(TimeSpan.FromMilliseconds(20));
            await table.RunCleanupPass();
            time.Advance(TimeSpan.FromMilliseconds(40));
            await table.RunCleanupPass();
            Assert.Equal(TimeSpan.FromMilliseconds(80), table.HeldBackOffDelayForTests);

            // Adding a new free page wakes and resets backoff immediately without waiting 80 ms.
            table.Add(100, new TestCacheObject(100), new TestEvictHandler());
            Assert.False(table.IsRestingForTests);
            await table.RunCleanupPass();
            Assert.Equal(10, table.Count);
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);

            foreach (var obj in objects)
            {
                obj.Return();
            }
        }

        [Fact]
        public async Task DeepCleanIsNotSkippedByBackOff()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, drainSmallQueueEarly: true, timeProvider: time);
            var (held, _) = AddHeldPages(table, 5);

            // Enter held-only backoff (20 ms -> 40 ms).
            await table.RunCleanupPass();
            time.Advance(TimeSpan.FromMilliseconds(20));
            await table.RunCleanupPass();
            Assert.Equal(TimeSpan.FromMilliseconds(40), table.HeldBackOffDelayForTests);

            // Release pages inside the backoff window and advance directly to the 10 s deep clean deadline.
            foreach (var obj in held)
            {
                obj.Return();
            }
            time.Advance(TimeSpan.FromSeconds(10));
            await table.RunCleanupPass();

            Assert.Equal(0, table.Count);
        }

        /// <summary>
        /// A cache below its threshold keeps what it has.
        /// Trading resident pages for queue shares throws away capacity.
        /// </summary>
        [Fact]
        public async Task CacheBelowThresholdKeepsEverything()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 60; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // A hit, the pass runs the same without one.
            Assert.True(table.TryRentForCommit(0, out var hit));
            hit.Value.Return();

            await table.ForceCleanup();

            // 60 is over the 10% share but under the 70 threshold.
            Assert.Empty(handler.Evictions);
            Assert.Equal(60, table.Count);
            Assert.Equal(60, table.GetQueueCountsForTests().SmallCount);
        }

        /// <summary>
        /// A main page that stops being read loses frequency on turnover.
        /// Once aged out, eviction takes it before the small head.
        /// </summary>
        [Fact]
        public async Task AgedOutMainPagesAreEvictedBeforeSmallQueuePages()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, minSize: 0);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 71; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // Key 0 earns two spaced reuses and is promoted.
            Assert.True(table.TryRead(0, out var first));
            first!.Return();
            table.Add(71, new TestCacheObject(71), handler);
            table.Add(72, new TestCacheObject(72), handler);
            Assert.True(table.TryRead(0, out var second));
            second!.Return();

            await table.ForceCleanup();
            Assert.True(table.TryPeekEntry(0, out var promoted));
            Assert.Equal(S3FifoQueueLocation.Main, promoted.Location);

            // Nothing reads key 0 again, so turnover ages it to zero.
            // At zero it is the first thing eviction takes.
            for (var round = 0; round < 40 && !handler.EvictedKeys.Contains(0); round++)
            {
                for (var i = 0; i < 100; i++)
                {
                    table.Add(1000 + (round * 100) + i, new TestCacheObject(0), handler);
                }
                Assert.True(table.TryRead(1000 + (round * 100), out var keepAlive));
                keepAlive!.Return();
                await table.ForceCleanup();
            }

            Assert.Contains(0, handler.EvictedKeys);
            Assert.Equal(0, table.GetQueueCountsForTests().MainCount);
        }

        /// <summary>
        /// Aging is paced by turnover, no inserts means no aging.
        /// </summary>
        [Fact]
        public async Task AgingDoesNotRunWithoutInsertions()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, minSize: 0);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 71; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            Assert.True(table.TryRead(0, out var first));
            first!.Return();
            table.Add(71, new TestCacheObject(71), handler);
            table.Add(72, new TestCacheObject(72), handler);
            Assert.True(table.TryRead(0, out var second));
            second!.Return();
            await table.ForceCleanup();

            Assert.True(table.TryPeekEntry(0, out var promoted));
            Assert.Equal(S3FifoQueueLocation.Main, promoted.Location);
            var frequencyAfterPromotion = promoted.Frequency;

            // No inserts, no turnover, so the hand does not move.
            for (var i = 0; i < 50; i++)
            {
                await table.ForceCleanup();
            }

            Assert.Equal(frequencyAfterPromotion, promoted.Frequency);
            Assert.Equal(S3FifoQueueLocation.Main, promoted.Location);
        }

        /// <summary>
        /// With the drain on, small is held at its share below the threshold.
        /// </summary>
        [Fact]
        public async Task EarlyDrainHoldsSmallQueueAtItsTargetWhenEnabled()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, drainSmallQueueEarly: true);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 60; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // A hit, the pass runs the same without one.
            Assert.True(table.TryRentForCommit(0, out var hit));
            hit.Value.Return();

            await table.ForceCleanup();

            Assert.Equal(10, table.GetQueueCountsForTests().SmallCount);
            Assert.NotEmpty(handler.Evictions);
        }

        /// <summary>
        /// The drain promotes into main, so it must take its aged out pages too.
        /// Otherwise main only ever grows below the threshold.
        /// </summary>
        [Fact]
        public async Task EarlyDrainAlsoEvictsAgedOutMainPages()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, drainSmallQueueEarly: true);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 60; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // Key 0 earns two spaced reuses, the first drain promotes it.
            Assert.True(table.TryRead(0, out var first));
            first!.Return();
            table.Add(60, new TestCacheObject(60), handler);
            table.Add(61, new TestCacheObject(61), handler);
            Assert.True(table.TryRead(0, out var second));
            second!.Return();

            await table.ForceCleanup();
            Assert.True(table.TryPeekEntry(0, out var promoted));
            Assert.Equal(S3FifoQueueLocation.Main, promoted.Location);

            // Nothing reads key 0 again, so turnover ages it out.
            // The drain takes it instead of paying from small.
            for (var round = 0; round < 40 && !handler.EvictedKeys.Contains(0); round++)
            {
                for (var i = 0; i < 40; i++)
                {
                    table.Add(1000 + (round * 100) + i, new TestCacheObject(0), handler);
                }
                Assert.True(table.TryRead(1000 + (round * 100), out var keepAlive));
                keepAlive!.Return();
                // Under the threshold, so only the drain can evict on this pass.
                Assert.True(table.Count <= 70, $"count {table.Count} crossed the threshold, the regular pass would run");
                await table.ForceCleanup();
            }

            Assert.Contains(0, handler.EvictedKeys);
            Assert.Equal(0, table.GetQueueCountsForTests().MainCount);
        }

        /// <summary>
        /// Re-adds a key only when it is no longer cached.
        /// A second instance for a cached key is a caller error.
        /// </summary>
        private static bool ReAddIfEvicted(S3FifoTableSync table, long key, TestEvictHandler handler)
        {
            if (table.TryPeekEntry(key, out _))
            {
                return false;
            }
            table.Add(key, new TestCacheObject(key), handler);
            return true;
        }

        /// <summary>
        /// Off by default, the small queue keeps the fixed share.
        /// </summary>
        [Fact]
        public async Task SmallQueueShareIsFixedUnlessAdaptationIsEnabled()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100);
            var handler = new TestEvictHandler();
            for (var round = 0; round < 5; round++)
            {
                for (var i = 0; i < 100; i++)
                {
                    table.Add((round * 100) + i, new TestCacheObject(i), handler);
                }
                await table.ForceCleanup();
                // Re-reference evicted keys, which would move an adaptive split.
                for (var i = 0; i < 20; i++)
                {
                    ReAddIfEvicted(table, (round * 100) + i, handler);
                }
            }

            Assert.Equal(100, table.SmallTargetPermilleForTests);
        }

        /// <summary>
        /// Aging is paced off the resident pages, not the ceiling.
        /// </summary>
        [Fact]
        public async Task AgingIsPacedByResidentPagesNotTheConfiguredCeiling()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10000, drainSmallQueueEarly: true);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 2000; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // Two hits past the 250 wide window promote key 0.
            Assert.True(table.TryRead(0, out var first));
            first!.Return();
            for (var i = 2000; i < 2400; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            Assert.True(table.TryRead(0, out var second));
            second!.Return();

            await table.ForceCleanup();
            Assert.True(table.TryPeekEntry(0, out var promoted));
            Assert.Equal(S3FifoQueueLocation.Main, promoted.Location);

            var stepsBefore = table.AgingStepsForTests;
            var residentBefore = table.Count;

            // Turn the resident pages over several times. The drain keeps residency near the
            // small queue target, far below the ceiling.
            for (var round = 0; round < 6; round++)
            {
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(10000 + (round * 1000) + i, new TestCacheObject(i), handler);
                }
                // A hit on another key keeps it off the idle path.
                // Reading key 0 would pump its frequency back up.
                Assert.True(table.TryRead(10000 + (round * 1000), out var keepAlive));
                keepAlive!.Return();
                await table.ForceCleanup();
            }

            Assert.True(residentBefore < 3000, $"expected the drain to hold residency low, saw {residentBefore}");
            Assert.True(table.AgingStepsForTests > stepsBefore,
                "the main queue never aged, so aging is paced off the ceiling rather than the resident pages");
        }

        /// <summary>
        /// An owed sweep is cut to the laps that matter.
        /// </summary>
        [Fact]
        public void AnOwedAgingSweepIsCutToTheLapsThatCanStillChangeSomething()
        {
            // Three laps of 70000 pages is every point they could lose.
            // An owed sweep of a hundred laps is cut to those three.
            Assert.Equal(210_000, S3FifoTableSync.UsefulAgingSteps(stepsToRun: 7_800_000, liveMain: 70_000));

            // Exactly at the bound is kept whole.
            Assert.Equal(210_000, S3FifoTableSync.UsefulAgingSteps(stepsToRun: 210_000, liveMain: 70_000));

            // An ordinary pass earns a fraction of a lap and is left alone.
            Assert.Equal(140, S3FifoTableSync.UsefulAgingSteps(stepsToRun: 140, liveMain: 70_000));

            // Nothing queued to sweep.
            Assert.Equal(0, S3FifoTableSync.UsefulAgingSteps(stepsToRun: 5_000, liveMain: 0));
        }

        /// <summary>
        /// The aging hand rotates, a hot head shields nothing behind it.
        /// </summary>
        [Fact]
        public async Task AHotMainHeadDoesNotShieldTheAbandonedPagesBehindIt()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000);
            var handler = new TestEvictHandler();

            // Fill past the cleanup threshold so a pass actually scans the small queue.
            for (var i = 0; i < 1000; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // Warm 0..199 twice. Only inserts advance the clock.
            // The two reads must straddle a window of them to both count.
            for (var i = 0; i < 200; i++)
            {
                if (table.TryRead(i, out var v)) { v!.Return(); }
            }
            for (var i = 0; i < 100; i++)
            {
                table.Add(50000 + i, new TestCacheObject(i), handler);
            }
            for (var i = 0; i < 200; i++)
            {
                if (table.TryRead(i, out var v)) { v!.Return(); }
            }
            await table.ForceCleanup();

            var inMain = 0;
            for (var i = 0; i < 200; i++)
            {
                if (table.TryPeekEntry(i, out var e) && e.Location == S3FifoQueueLocation.Main) { inMain++; }
            }
            var countsAfterPromote = table.GetQueueCountsForTests();

            // Only key 0 is read now, 1..199 are abandoned in main.
            var key = 100000L;
            for (var round = 0; round < 40; round++)
            {
                for (var i = 0; i < 500; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                if (table.TryRead(0, out var hot)) { hot!.Return(); }
                await table.ForceCleanup();
            }

            table.TryPeekEntry(0, out var head);
            var survivors = 0;
            var zeroFreq = 0;
            for (var i = 1; i < 200; i++)
            {
                if (table.TryPeekEntry(i, out var e))
                {
                    survivors++;
                    if (e.Frequency == 0) { zeroFreq++; }
                }
            }
            var counts = table.GetQueueCountsForTests();

            Assert.True(inMain > 100, $"the hot set never reached main, only {inMain} of 200 promoted");
            Assert.True(table.AgingStepsForTests > 0, "the aging hand never moved");

            // The one page still being read kept its place and its frequency.
            Assert.NotNull(head);
            Assert.Equal(S3FifoQueueLocation.Main, head!.Location);
            Assert.True(head.Frequency > 0, "the page being read every round still aged out");

            // Everything abandoned behind it drained to zero and was taken.
            Assert.Equal(0, survivors);
            Assert.Equal(0, zeroFreq);
            Assert.True(counts.MainCount < 10,
                $"main kept {counts.MainCount} pages when only one was still being read");
        }

        /// <summary>
        /// Ghost size follows the cache size only, never the queue shares.
        /// Sizing it from the split would feed the split its own output.
        /// </summary>
        [Fact]
        public async Task GhostCapacityFollowsTheCacheSizeOnly()
        {
            using var small = await S3FifoTestHelpers.CreateStoppedTable(100, adaptiveSmallQueueSize: true);
            Assert.Equal(50, small.GhostCapacityForTests);

            using var large = await S3FifoTestHelpers.CreateStoppedTable(10000);
            Assert.Equal(5000, large.GhostCapacityForTests);
        }

        /// <summary>
        /// The split moves a bounded amount per pass, whatever evidence arrives.
        /// </summary>
        [Fact]
        public async Task SplitMovementPerPassIsBounded()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000, adaptiveSmallQueueSize: true);
            var handler = new TestEvictHandler();

            var key = 1000000L;
            var start = table.SmallTargetPermilleForTests;
            var previous = start;
            for (var round = 0; round < 15; round++)
            {
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                var evictedBefore = handler.Evictions.Count;
                await table.ForceCleanup();

                var now = table.SmallTargetPermilleForTests;
                Assert.True(Math.Abs(now - previous) <= 8,
                    $"split moved from {previous} to {now} in one pass, the slew rate is not bounded");
                previous = now;

                // Bring back the newest keys this pass evicted, the ghost still remembers those.
                // A burst of evidence for the next pass, far more than one step is worth.
                var evictedNow = handler.Evictions.Count;
                foreach (var evicted in handler.Evictions.Skip(Math.Max(evictedBefore, evictedNow - 200)))
                {
                    ReAddIfEvicted(table, evicted.Key, handler);
                }
            }

            // The evidence arrived every round and the clamp is what limited the moves.
            Assert.True(table.AdaptEvidenceForTests.SmallHits > 8 * 15, $"only {table.AdaptEvidenceForTests.SmallHits} ghost hits, the clamp was never exercised");
            Assert.True(table.SmallTargetPermilleForTests > start, "the split never moved");
        }

        /// <summary>
        /// The share rests on the reuse ratio, not on raw expiry counts.
        /// Hits forgive expiries, so a stream with modest reuse holds its share,
        /// and once the reuse stops the forgiveness drains and shrink resumes.
        /// </summary>
        [Fact]
        public async Task ModestReuseForgivesExpiriesUntilItStops()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000, adaptiveSmallQueueSize: true);
            var handler = new TestEvictHandler();
            var start = table.SmallTargetPermilleForTests;

            // Each round evicts about a thousand and wants twelve back, one in
            // eighty, above the resting ratio.
            var key = 0L;
            for (var round = 0; round < 40; round++)
            {
                var roundStart = key;
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                await table.ForceCleanup();
                for (var i = 0; i < 12; i++)
                {
                    ReAddIfEvicted(table, roundStart + i, handler);
                }
                await table.ForceCleanup();
            }
            Assert.True(table.SmallTargetPermilleForTests >= start,
                $"a reused stream shrank the share to {table.SmallTargetPermilleForTests}");

            // The reuse stops, the junk stream shrinks the share.
            var held = table.SmallTargetPermilleForTests;
            for (var round = 0; round < 60; round++)
            {
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                await table.ForceCleanup();
            }
            Assert.True(table.SmallTargetPermilleForTests < held,
                $"the share stayed at {table.SmallTargetPermilleForTests} after the reuse stopped");
        }

        /// <summary>
        /// Clear wipes the ghost queue, so movement earned from it goes too.
        /// The next pass must not move the split on discarded evidence.
        /// </summary>
        [Fact]
        public async Task ClearDropsPendingAdaptationEvidence()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000, adaptiveSmallQueueSize: true);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 1000; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            await table.ForceCleanup();

            // Ghost hits bank pending growth that no pass has applied yet.
            var banked = 0;
            for (var i = 0; i < 1000 && banked < 20; i++)
            {
                if (!table.TryPeekEntry(i, out _) && table.IsInGhostForTests(i))
                {
                    table.Add(i, new TestCacheObject(i), handler);
                    banked++;
                }
            }
            Assert.True(banked >= 8, $"only {banked} ghost hits were banked");
            var before = table.SmallTargetPermilleForTests;

            table.Clear();

            // A hit, adaptation runs on every pass either way.
            for (var i = 0; i < 10; i++)
            {
                table.Add(5000 + i, new TestCacheObject(i), handler);
            }
            Assert.True(table.TryRentForCommit(5000, out var hit));
            hit.Value.Return();
            await table.ForceCleanup();

            Assert.Equal(before, table.SmallTargetPermilleForTests);
        }

        /// <summary>
        /// Off by default, the split keeps the fixed share.
        /// </summary>
        [Fact]
        public async Task SplitIsFixedUnlessAdaptationIsEnabled()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000);
            var handler = new TestEvictHandler();

            var key = 0L;
            var readded = 0;
            for (var round = 0; round < 10; round++)
            {
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                var evictedBefore = handler.Evictions.Count;
                await table.ForceCleanup();
                // Bring back the newest keys this pass evicted, ghost hits the fixed split must ignore.
                var evictedNow = handler.Evictions.Count;
                foreach (var evicted in handler.Evictions.Skip(Math.Max(evictedBefore, evictedNow - 200)))
                {
                    if (ReAddIfEvicted(table, evicted.Key, handler))
                    {
                        readded++;
                    }
                }
            }

            Assert.True(readded > 0, "no evicted key was brought back, nothing tested the split");
            Assert.Equal(100, table.SmallTargetPermilleForTests);
        }

        /// <summary>
        /// Ghost entries aging out unused shrink the small queue share.
        /// Must work with an empty main queue, no reuse produces that.
        /// </summary>
        [Fact]
        public async Task UnusedGhostEntriesShrinkTheSmallQueue()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000, adaptiveSmallQueueSize: true);
            var handler = new TestEvictHandler();
            var startPermille = table.SmallTargetPermilleForTests;

            // Every key is touched once, so every eviction expires unused.
            var key = 0L;
            for (var round = 0; round < 25; round++)
            {
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                await table.ForceCleanup();
            }

            var evidence = table.AdaptEvidenceForTests;
            Assert.Equal(0, table.GetQueueCountsForTests().MainCount);
            Assert.True(evidence.SmallEvictions > 0, $"the small queue never evicted anything: {evidence}");
            Assert.True(table.SmallTargetPermilleForTests < startPermille,
                $"share stayed at {table.SmallTargetPermilleForTests} with evidence {evidence}");
        }

        /// <summary>
        /// The mirror, evictions wanted back again grow the small queue share.
        /// </summary>
        [Fact]
        public async Task GhostHitsGrowTheSmallQueue()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000, adaptiveSmallQueueSize: true);
            var handler = new TestEvictHandler();
            var startPermille = table.SmallTargetPermilleForTests;

            var key = 0L;
            for (var round = 0; round < 25; round++)
            {
                var roundStart = key;
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                await table.ForceCleanup();
                // Most of what was just evicted is wanted again.
                for (var i = 0; i < 600; i++)
                {
                    ReAddIfEvicted(table, roundStart + i, handler);
                }
                await table.ForceCleanup();
            }

            var evidence = table.AdaptEvidenceForTests;
            Assert.True(evidence.SmallHits > 0, $"no eviction was ever wanted back: {evidence}");
            Assert.True(table.SmallTargetPermilleForTests > startPermille,
                $"share stayed at {table.SmallTargetPermilleForTests} with evidence {evidence}");
        }

        /// <summary>
        /// A full cache does not honour growth above the paper's share.
        /// Shrink below it still counts, that only makes small give up sooner.
        /// </summary>
        [Fact]
        public async Task GrowthAboveThePaperShareIsNotDefendedUnderPressure()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000, adaptiveSmallQueueSize: true);
            var handler = new TestEvictHandler();

            var key = 0L;
            for (var round = 0; round < 25; round++)
            {
                var roundStart = key;
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                await table.ForceCleanup();
                for (var i = 0; i < 600; i++)
                {
                    ReAddIfEvicted(table, roundStart + i, handler);
                }
                await table.ForceCleanup();
            }

            var grown = table.SmallTargetPermilleForTests;
            Assert.True(grown > 100, $"the workload never grew the target, it is at {grown}");
            Assert.Equal(100, table.SmallQueuePressureShareForTests(1000));
        }

        /// <summary>
        /// A grown target must not send eviction to main.
        /// A main scan grinds frequencies down and destroys main's evidence.
        /// </summary>
        [Fact]
        public async Task AGrownTargetDoesNotDrainTheMainQueue()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000, adaptiveSmallQueueSize: true);
            var handler = new TestEvictHandler();

            var key = 0L;
            for (var round = 0; round < 25; round++)
            {
                var roundStart = key;
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                await table.ForceCleanup();
                for (var i = 0; i < 600; i++)
                {
                    ReAddIfEvicted(table, roundStart + i, handler);
                }
                await table.ForceCleanup();
            }
            var grown = table.SmallTargetPermilleForTests;

            // A hot set in main, read every round so it never ages out.
            const int HotCount = 600;
            var hotStart = key;
            for (var i = 0; i < HotCount; i++)
            {
                table.Add(key++, new TestCacheObject(i), handler);
            }
            for (var touch = 0; touch < 2; touch++)
            {
                // Past the correlation window, so both reads count and the set promotes.
                for (var i = 0; i < 50; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                for (var i = 0; i < HotCount; i++)
                {
                    if (table.TryRead(hotStart + i, out var hot))
                    {
                        hot!.Return();
                    }
                }
            }
            await table.ForceCleanup();

            // Keep small between the paper share and the grown target.
            var before = table.AdaptEvidenceForTests;
            for (var round = 0; round < 10; round++)
            {
                for (var i = 0; i < 200; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                for (var i = 0; i < HotCount; i++)
                {
                    if (table.TryRead(hotStart + i, out var hot))
                    {
                        hot!.Return();
                    }
                }
                await table.ForceCleanup();
            }
            var after = table.AdaptEvidenceForTests;

            var smallGaveUp = after.SmallEvictions - before.SmallEvictions;
            var mainGaveUp = after.MainEvictions - before.MainEvictions;
            Assert.True(table.GetQueueCountsForTests().MainCount > 0, "the hot set never reached main, the rule would be untested");
            Assert.True(smallGaveUp > 0, "nothing was evicted, so the rule was never exercised");
            Assert.True(mainGaveUp == 0,
                $"main gave up {mainGaveUp} proven pages while the small queue gave up " +
                $"{smallGaveUp} and was above the paper's share the whole time, target {grown}");
        }

        /// <summary>
        /// A hit from the queue that rarely evicts weighs more, ARC's |B2|/|B1|.
        /// Counted in raw events the small queue would win everything.
        /// </summary>
        [Fact]
        public void RareQueueRegretsWeighProportionallyMore()
        {
            // A tenth of the ghost queue makes its hit worth ten.
            Assert.Equal(10, S3FifoTableSync.GhostHitWeightForTests(otherGhostEntries: 10000, ownGhostEntries: 1000));

            // The queue filling the ghost queue keeps a plain step.
            Assert.Equal(1, S3FifoTableSync.GhostHitWeightForTests(otherGhostEntries: 1000, ownGhostEntries: 10000));

            // Capped, and no memberships left is the extreme, not a divide by zero.
            Assert.Equal(16, S3FifoTableSync.GhostHitWeightForTests(otherGhostEntries: 10000000, ownGhostEntries: 100));
            Assert.Equal(16, S3FifoTableSync.GhostHitWeightForTests(otherGhostEntries: 10000, ownGhostEntries: 0));

            // A near empty ghost queue is not trusted to weight anything.
            Assert.Equal(1, S3FifoTableSync.GhostHitWeightForTests(otherGhostEntries: 40, ownGhostEntries: 4));
        }

        /// <summary>
        /// The shares must match what the ghost queue remembers.
        /// Wanted again, aged out and replaced all end a membership.
        /// </summary>
        [Fact]
        public async Task GhostMembershipCountsFollowTheGhostQueue()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1000, adaptiveSmallQueueSize: true);
            var handler = new TestEvictHandler();

            for (var i = 0; i < 1000; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            await table.ForceCleanup();

            var evicted = table.GhostMembershipForTests;
            Assert.True(evicted.Small > 0, "small queue evictions were not remembered");
            Assert.Equal(evicted.Remembered, evicted.Small + evicted.Main);

            // Wanting the evicted keys back ends those memberships.
            foreach (var evictedKey in handler.EvictedKeys.ToList())
            {
                ReAddIfEvicted(table, evictedKey, handler);
            }
            var afterHits = table.GhostMembershipForTests;
            Assert.Equal(afterHits.Remembered, afterHits.Small + afterHits.Main);

            // So does churning until the oldest age out, and re-evicting remembered keys.
            var key = 100000L;
            for (var round = 0; round < 20; round++)
            {
                for (var i = 0; i < 1000; i++)
                {
                    table.Add(key++, new TestCacheObject(i), handler);
                }
                await table.ForceCleanup();
                for (var i = 0; i < 300; i++)
                {
                    ReAddIfEvicted(table, key - 1000 + i, handler);
                }
                await table.ForceCleanup();
                var counts = table.GhostMembershipForTests;
                Assert.Equal(counts.Remembered, counts.Small + counts.Main);
            }
        }

        [Fact]
        public async Task ClearEmptiesTheTable()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 5; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }

            table.Clear();

            Assert.Equal(0, table.Count);
            Assert.False(table.TryRentForCommit(0, out _));
            var counts = table.GetQueueCountsForTests();
            Assert.Equal(0, counts.SmallCount);
            Assert.Equal(0, counts.MainCount);
            Assert.Equal(0, counts.GhostCount);
        }

        /// <summary>
        /// Clear must not mark entries removed or return the cache reference.
        /// Clients short circuit on !Removed to reach memory only pages.
        /// Marking them removed shows up as TestPullBucketOutput, "Segment not found".
        /// </summary>
        [Fact]
        public async Task ClearKeepsEntryHandlesRentableForTheClientLookupSlots()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            var values = new List<TestCacheObject>();
            for (var i = 0; i < 5; i++)
            {
                var value = new TestCacheObject(i);
                values.Add(value);
                table.Add(i, value, handler);
            }
            Assert.True(table.TryGetCacheValue(2, out var entry));

            table.Clear();

            Assert.False(Volatile.Read(ref entry.Removed));
            Assert.True(entry.TryRentValue());
            entry.Value.Return();
            Assert.All(values, v => Assert.Equal(0, v.DisposeCount));
        }

        [Fact]
        public async Task WaitCompletesWhenNoCleanupIsRunning()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var wait = table.Wait();
            var completed = await Task.WhenAny(wait, Task.Delay(5000));
            Assert.Same(wait, completed);
        }

        [Fact]
        public async Task DeleteHeavyChurnCompactsStaleQueueSlots()
        {
            // Large max size so eviction never kicks in, only add and delete churn.
            using var table = await S3FifoTestHelpers.CreateStoppedTable(1_000_000);
            var handler = new TestEvictHandler();

            for (var i = 0; i < 1500; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
                table.Delete(i);
            }

            var before = table.GetQueueCountsForTests();
            Assert.Equal(1500, before.SmallCount);
            Assert.Equal(1500, before.SmallStale);

            // The maintenance pass inside cleanup compacts the queues once stale slots dominate.
            await table.ForceCleanup();

            var after = table.GetQueueCountsForTests();
            Assert.Equal(0, after.SmallCount);
            Assert.Equal(0, after.SmallStale);
            Assert.Equal(0, table.Count);
        }

        [Fact]
        public async Task DisposeReturnsAllCacheReferences()
        {
            var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[5];
            for (var i = 0; i < 5; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            table.Dispose();

            for (var i = 0; i < 5; i++)
            {
                Assert.Equal(0, objects[i].RentCount);
                Assert.Equal(1, objects[i].DisposeCount);
            }
        }

        /// <summary>
        /// A delete between the requeue decision and the requeue must not resurrect it.
        /// That slot would carry no stale count and drift the accounting.
        /// </summary>
        [Fact]
        public async Task DeleteDuringVictimRequeueDoesNotResurrectDeadEntry()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();

            using var gateEntered = new SemaphoreSlim(0);
            using var gateRelease = new ManualResetEventSlim(false);

            var objects = new TestCacheObject[10];
            // Rent key 0 inside Evict (after selection) so TryReclaimForEviction fails and queues key 0 for requeue.
            handler.OnEvict = (_, _) => Assert.True(objects[0].TryRent());
            for (var i = 0; i < 10; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            // Key 1 holds the removal phase open after key 0 was queued for requeue.
            objects[1].OnTryReclaimForEviction = () =>
            {
                gateEntered.Release();
                gateRelease.Wait();
            };

            var cleanup = Task.Run(() => table.ForceCleanup());
            Assert.True(await gateEntered.WaitAsync(5000));

            // Delete key 0 between its requeue decision and the requeue.
            table.Delete(0);

            gateRelease.Set();
            await cleanup;

            // The dead entry must not be resurrected into the main queue.
            var counts = table.GetQueueCountsForTests();
            Assert.Equal(0, counts.MainCount);
            Assert.Equal(0, counts.MainStale);
            Assert.Equal(7, table.Count);

            // The delete already returned the cache reference, this is the held rent.
            objects[0].Return();
            Assert.True(objects[0].Disposed);
        }

        /// <summary>
        /// Hits and misses are counted per path.
        /// TryGetCacheValue is the read path and TryGetValue is the commit path.
        /// </summary>
        [Fact]
        public async Task HitAndMissCountersAreSplitByPath()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10);
            var handler = new TestEvictHandler();
            table.Add(1, new TestCacheObject(1), handler);

            Assert.True(table.TryGetCacheValue(1, out var entry));
            entry!.Value.Return();
            Assert.False(table.TryGetCacheValue(2, out _));

            Assert.True(table.TryRentForCommit(1, out var obj));
            obj.Value.Return();
            Assert.True(table.TryRentForCommit(1, out obj));
            obj.Value.Return();
            Assert.False(table.TryRentForCommit(3, out _));

            Assert.Equal(1, table.ReadCacheHitsForTests);
            Assert.Equal(1, table.ReadCacheMissesForTests);
            Assert.Equal(2, table.CommitCacheHitsForTests);
            Assert.Equal(1, table.CommitCacheMissesForTests);
        }

        /// <summary>
        /// Stopping the cleanup task must complete while eviction is paused.
        /// The parked wait must observe the cancellation.
        /// </summary>
        [Fact]
        public async Task StopCleanupTaskCompletesWhileEvictionIsPaused()
        {
            using var table = S3FifoTestHelpers.CreateRunningTable(10);
            await table.PauseEvictionAsync();

            // Let the timer tick so the loop parks on the eviction pause lock.
            await Task.Delay(100);

            var stop = table.StopCleanupTask();
            var finished = await Task.WhenAny(stop, Task.Delay(2000)) == stop;
            table.ResumeEviction();

            Assert.True(finished, "cleanup task did not observe cancellation while eviction was paused");
            await stop;
        }

        [Fact]
        public async Task MemoryPressureShrinkEvictsImmediatelyDuringBackOff()
        {
            var time = new FakeTimeProvider();
            var stats = new FixedMemoryStats(100_000);
            using var table = await S3FifoTestHelpers.CreateStoppedTable(
                maxSize: 200,
                minSize: 0,
                drainSmallQueueEarly: true,
                maxMemoryUsageInBytes: 5_000_000,
                memoryStats: stats,
                timeProvider: time);

            var handler = new TestEvictHandler();
            // 60 free pages promoted to main with Frequency > 0 so early drain does not touch them.
            for (var i = 0; i < 60; i++)
            {
                var obj = new TestCacheObject(i);
                table.Add(i, obj, handler);
                Assert.True(table.TryPeekEntry(i, out var entry));
                Volatile.Write(ref entry!.Frequency, S3FifoCacheEntry.MaxFrequency);
            }
            await table.ForceCleanup();
            Assert.True(table.GetQueueCountsForTests().MainCount >= 40);

            // Add 40 held pages in small (total Count = 100 <= cleanupStart 140, smallTarget = 20).
            var heldObjects = new List<TestCacheObject>();
            for (var i = 100; i < 140; i++)
            {
                var obj = new TestCacheObject(i);
                Assert.True(obj.TryRent());
                heldObjects.Add(obj);
                table.Add(i, obj, handler);
            }

            // Drive early-drain passes on the held small pages into exponential backoff.
            await table.RunCleanupPass();
            time.Advance(TimeSpan.FromMilliseconds(20));
            await table.RunCleanupPass();
            Assert.Equal(TimeSpan.FromMilliseconds(40), table.HeldBackOffDelayForTests);
            var countBeforePressure = table.Count;
            Assert.Equal(100, countBeforePressure);

            // Memory pressure spikes while inside the 40 ms backoff window: PlanEviction shrinks maxSize 200 -> 100.
            stats.Set(50_000_000);
            Assert.True(table.TryRead(0, out var hit));
            hit!.Return();

            await table.ForceCleanup();

            foreach (var obj in heldObjects)
            {
                obj.Return();
            }

            // Urgent memory-pressure eviction must reset backoff and free unheld main pages immediately.
            Assert.True(table.Count < countBeforePressure,
                $"Expected memory-pressure shrink to evict free main pages immediately, count stayed {table.Count}");
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);
        }

        [Fact]
        public async Task WaitOnFullBackedOffCacheDoesNotSkipEvictionPasses()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, timeProvider: time);
            var (objects, _) = AddHeldPages(table, 12);

            // Enter a long backoff window (1000 ms).
            for (var i = 0; i < 7; i++)
            {
                await table.RunCleanupPass();
                time.Advance(table.HeldBackOffDelayForTests);
            }
            await table.RunCleanupPass();
            Assert.Equal(TimeSpan.FromMilliseconds(1000), table.HeldBackOffDelayForTests);

            // Release all pages inside the 1000 ms window (without advancing time).
            foreach (var obj in objects)
            {
                obj.Return();
            }

            // Wait() wakes and resets held backoff so the very next pass evicts immediately.
            await table.Wait();
            await table.RunCleanupPass();

            Assert.True(table.Count <= 7, $"Expected freed pages to evict immediately after Wait, count stayed {table.Count}");
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);
        }

        [Fact]
        public async Task VersionMismatchWritesDoNotTriggerHeldPageBackOff()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(10, timeProvider: time);
            var handler = new TestEvictHandler();
            var objects = new TestCacheObject[10];
            for (var i = 0; i < 10; i++)
            {
                objects[i] = new TestCacheObject(i);
                table.Add(i, objects[i], handler);
            }

            // Simulate active writers bumping Version on selected victims AND a concurrent rent causing
            // reclaimHeldFailures > 0 on one victim so the versionMismatches == 0 guard is genuinely exercised.
            TestCacheObject? rentedDuringEvict = null;
            handler.OnEvict = (victims, _) =>
            {
                for (var i = 0; i < victims.Count; i++)
                {
                    var (entry, _) = victims[i];
                    if (i == 0 && rentedDuringEvict == null && entry.Value is TestCacheObject tco && tco.TryRent())
                    {
                        rentedDuringEvict = tco;
                    }
                    else
                    {
                        table.Add(entry.Key, entry.Value, handler);
                    }
                }
            };
            try
            {
                for (var i = 0; i < 4; i++)
                {
                    await table.RunCleanupPass();
                    Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);
                }
                Assert.NotNull(rentedDuringEvict);
                Assert.Equal(10, table.Count);
            }
            finally
            {
                rentedDuringEvict?.Return();
            }

            // Writers stop; unheld pages must evict immediately on the next pass.
            handler.OnEvict = null;
            await table.ForceCleanup();

            Assert.Equal(7, table.Count);
        }

        [Fact]
        public async Task HeldMainPagesDoNotStarveFreeSmallPagesIntoBackOff()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, timeProvider: time);
            var handler = new TestEvictHandler();

            // Promote 10 held pages into main, then age their frequency to 0 so MainHeadHasAgedOut is true.
            var heldMain = new TestCacheObject[10];
            for (var i = 0; i < 10; i++)
            {
                heldMain[i] = new TestCacheObject(i);
                Assert.True(heldMain[i].TryRent());
                table.Add(i, heldMain[i], handler);
                Assert.True(table.TryPeekEntry(i, out var entry));
                Volatile.Write(ref entry!.Frequency, 2);
            }
            // Add 70 free pages so total count is 80 (10 over cleanupStart 70).
            for (var i = 10; i < 80; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            // First pass promotes the 10 held entries to main and evicts 10 free small entries; refill to 80.
            await table.ForceCleanup();
            for (var i = 80; i < 90; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            for (var i = 0; i < 10; i++)
            {
                Assert.True(table.TryPeekEntry(i, out var entry));
                Assert.Equal(S3FifoQueueLocation.Main, entry!.Location);
                Volatile.Write(ref entry.Frequency, 0);
            }

            // A single pass skips the 10 held aged-out main pages and immediately evicts 10 free small pages.
            await table.RunCleanupPass();

            foreach (var obj in heldMain)
            {
                obj.Return();
            }

            Assert.Equal(70, table.Count);
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);
        }

        [Fact]
        public async Task IdleDeepCleanDoesNotWakeRestingTable()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, minSize: 0, timeProvider: time);
            table.Add(1, new TestCacheObject(1), new TestEvictHandler());
            await table.RunCleanupPass();
            Assert.False(table.IsRestingForTests);

            // Quiet for 1 s enters rest (9 s sleep until deep clean).
            time.Advance(TimeSpan.FromSeconds(1));
            await table.RunCleanupPass();
            Assert.True(table.IsRestingForTests);
            Assert.Equal(TimeSpan.FromSeconds(9), table.PlannedCleanupDelayForTests);

            // Advance 9 s to run idle deep clean, emptying the cache.
            time.Advance(TimeSpan.FromSeconds(9));
            await table.RunCleanupPass();
            Assert.Equal(0, table.Count);

            // Emptying an already-idle cache on a scheduled deep clean must keep it resting and park infinitely.
            Assert.True(table.IsRestingForTests);
            Assert.Equal(Timeout.InfiniteTimeSpan, table.PlannedCleanupDelayForTests);
        }

        [Fact]
        public async Task ActiveHitsUnderMemoryLimitUseOneSecondMemoryChecksInsteadOfHundredHz()
        {
            var time = new FakeTimeProvider();
            var stats = new FixedMemoryStats(100_000);
            using var table = await S3FifoTestHelpers.CreateStoppedTable(
                maxSize: 200,
                minSize: 0,
                maxMemoryUsageInBytes: 5_000_000,
                memoryStats: stats,
                timeProvider: time);
            var handler = new TestEvictHandler();
            for (var i = 0; i < 100; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            await table.RunCleanupPass();

            // After 1 s with only read hits (no adds/updates/evictions), the table settles to 1 Hz memory checks
            // rather than spinning at 100 Hz, while still deferring the 10 s idle deep clean.
            time.Advance(TimeSpan.FromSeconds(1));
            Assert.True(table.TryRead(0, out var hit));
            hit!.Return();
            await table.RunCleanupPass();
            Assert.Equal(TimeSpan.FromSeconds(1), table.PlannedCleanupDelayForTests);
            Assert.Equal(100, table.Count);

            // Continuous reads across 15 s keep the working set resident at 1 Hz without deep-cleaning it.
            for (var s = 0; s < 15; s++)
            {
                time.Advance(TimeSpan.FromSeconds(1));
                Assert.True(table.TryRead(0, out hit));
                hit!.Return();
                await table.RunCleanupPass();
                Assert.Equal(TimeSpan.FromSeconds(1), table.PlannedCleanupDelayForTests);
                Assert.Equal(100, table.Count);
            }

            // When memory pressure rises during reads, the next 1 s check shrinks and evicts promptly.
            stats.Set(50_000_000);
            time.Advance(TimeSpan.FromSeconds(1));
            await table.RunCleanupPass();
            Assert.True(table.Count < 100);
        }

        [Fact]
        public async Task IdleDeepCleanRepeatsWhileCallbackReportsPendingWorkThenParks()
        {
            var time = new FakeTimeProvider();
            var remainingWorkPasses = 2;
            var deepCleanCalls = 0;
            using var meter = new System.Diagnostics.Metrics.Meter("s3fifo_multi_deep_clean");
            using var table = new S3FifoTableSync(new CacheTableOptions("", Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, meter, new ZeroMemoryStats())
            {
                MaxSize = 100,
                MinSize = 0,
                TimeProvider = time,
                IdleDeepClean = () =>
                {
                    Interlocked.Increment(ref deepCleanCalls);
                    return Interlocked.Decrement(ref remainingWorkPasses) > 0;
                }
            });

            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
            table.Add(1, new TestCacheObject(1), new TestEvictHandler());
            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

            // First deep clean evicts page 1 and callback reports pending follow-up work -> schedules another 10 s pass.
            time.Advance(TimeSpan.FromMilliseconds(8990));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, table.Count);
            Assert.Equal(1, Volatile.Read(ref deepCleanCalls));
            Assert.Equal(TimeSpan.FromSeconds(10), table.PlannedCleanupDelayForTests);

            // Second deep clean callback reports no remaining work -> parks indefinitely at Timeout.InfiniteTimeSpan.
            time.Advance(TimeSpan.FromSeconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(2, Volatile.Read(ref deepCleanCalls));
            Assert.Equal(Timeout.InfiniteTimeSpan, table.PlannedCleanupDelayForTests);
        }

        [Fact]
        public async Task WaitOnFullBackedOffRunningCacheKeepsActivePaceAcrossWaitPasses()
        {
            var time = new FakeTimeProvider();
            using var table = S3FifoTestHelpers.CreateRunningTable(10, minSize: 0, timeProvider: time);
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
            var (objects, _) = AddHeldPages(table, 12);

            // Drive into held-page backoff.
            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TimeSpan.FromMilliseconds(20), table.PlannedCleanupDelayForTests);

            // Start Wait() while still all-held: it wakes the loop and keeps active 10 ms pace while waiting.
            var waitTask = Task.Run(() => table.Wait());
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TimeSpan.FromMilliseconds(10), table.PlannedCleanupDelayForTests);

            // Release pages; next 10 ms pass evicts and unblocks Wait().
            foreach (var obj in objects)
            {
                obj.Return();
            }
            time.Advance(TimeSpan.FromMilliseconds(10));
            await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            await waitTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(table.Count <= 7);
        }

        [Fact]
        public async Task SteadyStateQuietCleanupPassDoesNotAllocate()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, minSize: 0, timeProvider: time);
            table.Add(1, new TestCacheObject(1), new TestEvictHandler());

            // Warm up JIT and steady-state non-evicting pass.
            for (var i = 0; i < 5; i++)
            {
                time.Advance(TimeSpan.FromMilliseconds(10));
                await table.RunCleanupPass();
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < 50; i++)
            {
                time.Advance(TimeSpan.FromMilliseconds(10));
                var task = table.RunCleanupPass();
                Assert.True(task.IsCompletedSuccessfully);
            }
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.Equal(0, allocated);
        }

        [Fact]
        public async Task CoalescedWakeSignalWaitCycleDoesNotAllocate()
        {
            var signal = new FlowtideDotNet.Storage.Utils.CoalescedWakeSignal();
            using var cts = new CancellationTokenSource();
            using var reg = cts.Token.UnsafeRegister(static (state, ct) => ((FlowtideDotNet.Storage.Utils.CoalescedWakeSignal)state!).Cancel(ct), signal);

            // 1. Synchronous pre-signaled fast path: 0 bytes allocated.
            for (int i = 0; i < 5; i++)
            {
                signal.Reset();
                signal.Set();
                await signal.WaitAsync(cts.Token);
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 100; i++)
            {
                signal.Reset();
                signal.Set();
                var vt = signal.WaitAsync(cts.Token);
                Assert.True(vt.IsCompletedSuccessfully);
            }
            Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);

            // 2. Truly suspended IValueTaskSource.OnCompleted path: awaiter registers before Set() fires.
            using var completed = new ManualResetEventSlim(false);
            System.Runtime.CompilerServices.ValueTaskAwaiter currentAwaiter = default;
            Action continuation = () =>
            {
                currentAwaiter.GetResult();
                completed.Set();
            };

            for (int i = 0; i < 5; i++)
            {
                completed.Reset();
                signal.Reset();
                var vt = signal.WaitAsync(cts.Token);
                Assert.False(vt.IsCompleted);
                currentAwaiter = vt.GetAwaiter();
                currentAwaiter.UnsafeOnCompleted(continuation);
                signal.Set();
                Assert.True(completed.Wait(TimeSpan.FromSeconds(5)));
            }

            var suspendedAllocated = 0L;
            for (int i = 0; i < 100; i++)
            {
                completed.Reset();
                var enterBefore = GC.GetAllocatedBytesForCurrentThread();
                signal.Reset();
                var vt = signal.WaitAsync(cts.Token);
                currentAwaiter = vt.GetAwaiter();
                currentAwaiter.UnsafeOnCompleted(continuation);
                suspendedAllocated += GC.GetAllocatedBytesForCurrentThread() - enterBefore;
                Assert.False(vt.IsCompleted);
                signal.Set();
                Assert.True(completed.Wait(TimeSpan.FromSeconds(5)));
            }
            // Zero per-wait Task, CancellationTokenRegistration, or ValueTask box allocations when entering suspension.
            Assert.Equal(0, suspendedAllocated);

            // 3. After Cancel(canceledToken), WaitAsync with a non-canceled token must return a canceled ValueTask
            // rather than throwing ArgumentOutOfRangeException.
            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await signal.WaitAsync(CancellationToken.None));
        }

        private sealed class ZeroAllocManualTimer : ITimer
        {
            public Action? OnFire;
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;
            public void Fire() => OnFire?.Invoke();
            public void Dispose() { }
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }

        [Fact]
        public async Task CleanupWaitPreparationDoesNotAllocateAcrossActivePasses()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, minSize: 0, timeProvider: time);
            var signal = new FlowtideDotNet.Storage.Utils.CoalescedWakeSignal();
            typeof(S3FifoTableSync)
                .GetField("m_wakeSignal", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                .SetValue(table, signal);
            // Verify WaitForNextPassAsync async Task wrapper was eliminated in favor of inline awaits in CleanupTask.
            Assert.Null(typeof(S3FifoTableSync).GetMethod("WaitForNextPassAsync", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance));

            using var timer = new ZeroAllocManualTimer { OnFire = signal.Set };
            var delay = TimeSpan.FromMilliseconds(10);

            using var completed = new ManualResetEventSlim(false);
            System.Runtime.CompilerServices.ValueTaskAwaiter currentAwaiter = default;
            Action continuation = () =>
            {
                currentAwaiter.GetResult();
                completed.Set();
            };

            // Warm up.
            for (var i = 0; i < 10; i++)
            {
                completed.Reset();
                Assert.True(table.TryPrepareCleanupWait(timer, delay, out _));
                var vt = signal.WaitAsync(CancellationToken.None);
                Assert.False(vt.IsCompleted);
                currentAwaiter = vt.GetAwaiter();
                currentAwaiter.UnsafeOnCompleted(continuation);
                timer.Fire();
                Assert.True(completed.Wait(TimeSpan.FromSeconds(5)));
            }

            // Measure production TryPrepareCleanupWait + suspended WaitAsync + OnCompleted across 100 active 10 ms waits.
            long totalAllocated = 0;
            for (var i = 0; i < 100; i++)
            {
                completed.Reset();
                var before = GC.GetAllocatedBytesForCurrentThread();
                Assert.True(table.TryPrepareCleanupWait(timer, delay, out _));
                var vt = signal.WaitAsync(CancellationToken.None);
                currentAwaiter = vt.GetAwaiter();
                currentAwaiter.UnsafeOnCompleted(continuation);
                totalAllocated += GC.GetAllocatedBytesForCurrentThread() - before;
                Assert.False(vt.IsCompleted);
                timer.Fire();
                Assert.True(completed.Wait(TimeSpan.FromSeconds(5)));
            }
            Assert.Equal(0, totalAllocated);
        }

        [Fact]
        public async Task HeldPagesAboveMinSizeBackOffIdleDeepCleanRetriesUpToSixtySeconds()
        {
            var time = new FakeTimeProvider();
            using var table = S3FifoTestHelpers.CreateRunningTable(100, minSize: 0, timeProvider: time);
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
            var held = new TestCacheObject(1);
            Assert.True(held.TryRent());
            try
            {
                table.Add(1, held, new TestEvictHandler());
                time.Advance(TimeSpan.FromMilliseconds(10));
                waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                time.Advance(TimeSpan.FromSeconds(1));
                waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                // First deep clean at 10 s makes no eviction progress -> backs off to 20 s, then 40 s, then capped 60 s.
                time.Advance(table.PlannedCleanupDelayForTests);
                waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(TimeSpan.FromSeconds(20), table.PlannedCleanupDelayForTests);

                time.Advance(TimeSpan.FromSeconds(20));
                waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(TimeSpan.FromSeconds(40), table.PlannedCleanupDelayForTests);

                time.Advance(TimeSpan.FromSeconds(40));
                waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(TimeSpan.FromSeconds(60), table.PlannedCleanupDelayForTests);

                time.Advance(TimeSpan.FromSeconds(60));
                await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(TimeSpan.FromSeconds(60), table.PlannedCleanupDelayForTests);
            }
            finally
            {
                held.Return();
            }
        }

        [Fact]
        public async Task AgedOutHeldMainHeadDoesNotEvictHotMainPagesAheadOfColdSmallPages()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, drainSmallQueueEarly: true, timeProvider: time);
            var handler = new TestEvictHandler();

            var held = new TestCacheObject(0);
            Assert.True(held.TryRent());
            table.Add(0, held, handler);
            Assert.True(table.TryPeekEntry(0, out var heldEntry));
            Volatile.Write(ref heldEntry!.Frequency, 2);

            for (var i = 1; i <= 4; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
                Assert.True(table.TryPeekEntry(i, out var hotEntry));
                Volatile.Write(ref hotEntry!.Frequency, S3FifoCacheEntry.MaxFrequency);
            }
            for (var i = 10; i < 25; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            await table.ForceCleanup();
            Assert.Equal(5, table.GetQueueCountsForTests().MainCount);
            Assert.Equal(10, table.GetQueueCountsForTests().SmallCount);

            table.Add(100, new TestCacheObject(100), handler);
            Assert.True(table.TryPeekEntry(0, out heldEntry));
            Assert.Equal(S3FifoQueueLocation.Main, heldEntry!.Location);
            Volatile.Write(ref heldEntry.Frequency, 0);
            for (var i = 1; i <= 4; i++)
            {
                Assert.True(table.TryPeekEntry(i, out var hotEntry));
                Assert.Equal(S3FifoQueueLocation.Main, hotEntry!.Location);
                Volatile.Write(ref hotEntry.Frequency, S3FifoCacheEntry.MaxFrequency);
            }

            var agingBefore = table.AgingStepsForTests;
            await table.RunCleanupPass();
            Assert.Equal(agingBefore, table.AgingStepsForTests);

            held.Return();

            for (var i = 1; i <= 4; i++)
            {
                Assert.True(table.TryPeekEntry(i, out var stillResident), $"Hot main page {i} was evicted ahead of cold small pages.");
                Assert.Equal(S3FifoCacheEntry.MaxFrequency, Volatile.Read(ref stillResident!.Frequency));
            }
        }

        [Fact]
        public async Task HeldMainPagesDoNotStarveHotUnheldMainPagesIntoBackOff()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, timeProvider: time);
            var handler = new TestEvictHandler();

            var held = new TestCacheObject[70];
            for (var i = 0; i < 70; i++)
            {
                held[i] = new TestCacheObject(i);
                Assert.True(held[i].TryRent());
                table.Add(i, held[i], handler);
                Assert.True(table.TryPeekEntry(i, out var entry));
                Volatile.Write(ref entry!.Frequency, 2);
            }
            var hotUnheld = new TestCacheObject[10];
            for (var i = 70; i < 80; i++)
            {
                hotUnheld[i - 70] = new TestCacheObject(i);
                // Temporarily hold during setup ForceCleanup so keys 70..79 promote into main without being evicted early.
                Assert.True(hotUnheld[i - 70].TryRent());
                table.Add(i, hotUnheld[i - 70], handler);
                Assert.True(table.TryPeekEntry(i, out var entry));
                Volatile.Write(ref entry!.Frequency, S3FifoCacheEntry.MaxFrequency);
            }
            for (var i = 80; i < 90; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            await table.ForceCleanup();

            // Release keys 70..79 now that 0..79 are all resident in main (80..89 were evicted).
            foreach (var obj in hotUnheld)
            {
                obj.Return();
            }

            for (var i = 0; i < 70; i++)
            {
                Assert.True(table.TryPeekEntry(i, out var entry));
                Assert.Equal(S3FifoQueueLocation.Main, entry!.Location);
                Volatile.Write(ref entry.Frequency, 0);
            }
            for (var i = 70; i < 80; i++)
            {
                Assert.True(table.TryPeekEntry(i, out var entry));
                Assert.Equal(S3FifoQueueLocation.Main, entry!.Location);
                Volatile.Write(ref entry.Frequency, S3FifoCacheEntry.MaxFrequency);
            }
            Assert.Equal(80, table.Count);

            await table.RunCleanupPass();

            foreach (var obj in held)
            {
                obj.Return();
            }

            Assert.Equal(70, table.Count);
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);
        }

        [Fact]
        public async Task FailedIdleDeepCleanRetriesInsteadOfStrandingPagesAtInfinitePark()
        {
            var time = new FakeTimeProvider();
            using var table = S3FifoTestHelpers.CreateRunningTable(100, minSize: 0, timeProvider: time);
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));

            var failOnce = true;
            var handler = new TestEvictHandler
            {
                OnEvict = (_, _) =>
                {
                    if (failOnce)
                    {
                        failOnce = false;
                        throw new InvalidOperationException("transient deep-clean fault");
                    }
                }
            };
            for (var i = 0; i < 5; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }

            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(table.IsRestingForTests);

            time.Advance(TimeSpan.FromSeconds(9));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(5, table.Count);
            Assert.False(table.IsRestingForTests);

            // After restart: advance past active pass (10 ms), quiet window (1 s), and retry deep-clean window (~9 s).
            // The restarted loop must retry idle deep clean rather than parking at Infinite with 5 pages stranded.
            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(table.IsRestingForTests);
            Assert.NotEqual(Timeout.InfiniteTimeSpan, table.PlannedCleanupDelayForTests);

            time.Advance(table.PlannedCleanupDelayForTests);
            await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(0, table.Count);
            Assert.Equal(Timeout.InfiniteTimeSpan, table.PlannedCleanupDelayForTests);
        }

        [Fact]
        public async Task HeldPagesReleasedAfterIdleDeepCleanAreEventuallyReclaimed()
        {
            var time = new FakeTimeProvider();
            using var table = S3FifoTestHelpers.CreateRunningTable(100, minSize: 0, timeProvider: time);
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
            var held = new TestCacheObject(1);
            Assert.True(held.TryRent());
            table.Add(1, held, new TestEvictHandler());

            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(9));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, table.Count);

            // Returning a held page does not call Add, Delete, or Wait on the table.
            held.Return();
            Assert.NotEqual(Timeout.InfiniteTimeSpan, table.PlannedCleanupDelayForTests);

            for (var i = 0; i < 10 && table.Count > 0; i++)
            {
                var planned = table.PlannedCleanupDelayForTests;
                if (planned == Timeout.InfiniteTimeSpan)
                {
                    break;
                }
                time.Advance(planned);
                waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            }

            Assert.Equal(0, table.Count);
            Assert.Equal(Timeout.InfiniteTimeSpan, table.PlannedCleanupDelayForTests);
        }

        [Fact]
        public async Task MemoryPressureShrinkDuringQuietWindowEvictsWithoutWaitingTenSeconds()
        {
            var time = new FakeTimeProvider();
            var stats = new FixedMemoryStats(100_000);
            using var table = S3FifoTestHelpers.CreateRunningTable(
                maxSize: 200,
                minSize: 0,
                maxMemoryUsageInBytes: 5_000_000,
                memoryStats: stats,
                timeProvider: time);
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));

            var handler = new TestEvictHandler();
            for (var i = 0; i < 100; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }

            time.Advance(TimeSpan.FromMilliseconds(10));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(TimeSpan.FromSeconds(1));
            waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TimeSpan.FromSeconds(1), table.PlannedCleanupDelayForTests);
            Assert.Equal(100, table.Count);

            stats.Set(50_000_000);

            time.Advance(TimeSpan.FromSeconds(1));
            await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(table.Count < 100,
                $"Expected 1 s quiet-window memory-check wakeup to shrink and evict, but Count stayed {table.Count}.");
        }

        [Fact]
        public async Task ContinuousInPlaceUpdatesDoNotEnterRest()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, minSize: 0, timeProvider: time);
            var handler = new TestEvictHandler();
            var page = new TestCacheObject(1);
            table.Add(1, page, handler);
            await table.RunCleanupPass();
            Assert.False(table.IsRestingForTests);

            for (var i = 0; i < 20; i++)
            {
                table.Add(1, page, handler);
                time.Advance(TimeSpan.FromMilliseconds(100));
                await table.RunCleanupPass();
                Assert.False(table.IsRestingForTests);
            }
        }

        [Fact]
        public async Task AddsIntoAnAllHeldCacheDoNotDriveUnpacedPasses()
        {
            var time = new FakeTimeProvider();
            using var table = S3FifoTestHelpers.CreateRunningTable(100, minSize: 0, timeProvider: time);
            var handler = new TestEvictHandler();
            var held = new List<TestCacheObject>();
            try
            {
                var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));

                for (var i = 0; i < 80; i++)
                {
                    var obj = new TestCacheObject(i);
                    Assert.True(obj.TryRent());
                    held.Add(obj);
                    table.Add(i, obj, handler);
                }

                time.Advance(TimeSpan.FromMilliseconds(10));
                await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(TimeSpan.FromMilliseconds(20), table.PlannedCleanupDelayForTests);

                var passesBefore = table.CleanupPassCountForTests;
                var sw = System.Diagnostics.Stopwatch.StartNew();
                var key = 1000L;
                while (sw.ElapsedMilliseconds < 200 && key < 21_000)
                {
                    var obj = new TestCacheObject(key);
                    Assert.True(obj.TryRent());
                    held.Add(obj);
                    table.Add(key, obj, handler);
                    key++;
                }
                await Task.Delay(100);
                var passes = table.CleanupPassCountForTests - passesBefore;

                Assert.InRange(passes, 0, 5);
            }
            finally
            {
                foreach (var obj in held)
                {
                    obj.Return();
                }
            }
        }

        [Fact]
        public async Task PromotedUnheldSmallPageIsEvictedInsteadOfFalseHeldBackOffWhenMainIsAllHeld()
        {
            var time = new FakeTimeProvider();
            using var table = await S3FifoTestHelpers.CreateStoppedTable(100, timeProvider: time);
            var handler = new TestEvictHandler();

            var held = new TestCacheObject[70];
            for (var i = 0; i < 70; i++)
            {
                held[i] = new TestCacheObject(i);
                Assert.True(held[i].TryRent());
                table.Add(i, held[i], handler);
                Assert.True(table.TryPeekEntry(i, out var entry));
                Volatile.Write(ref entry!.Frequency, 2);
            }
            for (var i = 70; i < 80; i++)
            {
                table.Add(i, new TestCacheObject(i), handler);
            }
            await table.ForceCleanup();

            for (var i = 0; i < 70; i++)
            {
                Assert.True(table.TryPeekEntry(i, out var entry));
                Assert.Equal(S3FifoQueueLocation.Main, entry!.Location);
                Volatile.Write(ref entry.Frequency, 0);
            }
            Assert.Equal(70, table.Count);
            Assert.Equal(0, table.GetQueueCountsForTests().SmallCount);

            var unheldHot = new TestCacheObject(200);
            table.Add(200, unheldHot, handler);
            Assert.True(table.TryPeekEntry(200, out var hotSmall));
            Assert.Equal(S3FifoQueueLocation.Small, hotSmall!.Location);
            Volatile.Write(ref hotSmall.Frequency, 2);

            await table.RunCleanupPass();

            foreach (var obj in held)
            {
                obj.Return();
            }

            Assert.Equal(70, table.Count);
            Assert.Equal(TimeSpan.Zero, table.HeldBackOffDelayForTests);
        }

        [Fact]
        public void ConcurrentLoopWaitNotificationsAreAllCounted()
        {
            var observer = new FlowtideDotNet.Storage.Utils.LoopWaitObserver();
            const int notificationCount = 100_000;

            Parallel.For(0, notificationCount,
                new ParallelOptions { MaxDegreeOfParallelism = 4 },
                _ => observer.NotifyWaiting());

            Assert.Equal((long)notificationCount, observer.Count);
        }

        [Fact]
        public async Task FreshWriteAfterBackedOffIdleDeepCleanDoesNotTriggerPrematureDeepClean()
        {
            var time = new FakeTimeProvider();
            var stats = new FixedMemoryStats(100_000);
            using var table = S3FifoTestHelpers.CreateRunningTable(
                maxSize: 200,
                minSize: 0,
                maxMemoryUsageInBytes: 5_000_000,
                memoryStats: stats,
                timeProvider: time);
            var handler = new TestEvictHandler();
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));

            var held = new TestCacheObject[71];
            for (var i = 0; i < held.Length; i++)
            {
                held[i] = new TestCacheObject(i);
                Assert.True(held[i].TryRent());
                table.Add(i, held[i], handler);
            }

            try
            {
                time.Advance(TimeSpan.FromMilliseconds(10));
                waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                time.Advance(TimeSpan.FromSeconds(1));
                waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                for (var s = 0; s < 10; s++)
                {
                    time.Advance(TimeSpan.FromSeconds(1));
                    waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                }
                for (var s = 0; s < 11; s++)
                {
                    time.Advance(TimeSpan.FromSeconds(1));
                    waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                }

                stats.Set(50_000_000);
                time.Advance(TimeSpan.FromSeconds(1));
                waitCount = await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(table.IsRestingForTests);
                Assert.Equal(71, table.Count);

                stats.Set(100_000);
                table.Delete(69);
                table.Delete(70);
                table.Add(999, new TestCacheObject(999), handler);
                Assert.Equal(70, table.Count);

                time.Advance(TimeSpan.FromMilliseconds(10));
                await table.WaitForCleanupWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                Assert.True(table.TryPeekEntry(999, out _),
                    "SyncActivityState shrank backed-off m_idleDeepCleanRetryDelay to 10 s without resetting m_lastHitChangeTimestamp, firing an immediate idle deep clean 10 ms after a fresh Add.");
            }
            finally
            {
                for (var i = 0; i < held.Length; i++)
                {
                    held[i].Return();
                }
            }
        }
    }
}
