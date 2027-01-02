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
using System.Collections.Concurrent;
using System.Diagnostics;
using Xunit;

namespace FlowtideDotNet.Storage.Tests.S3Fifo
{
    /// <summary>
    /// Race condition tests for the S3-FIFO cache table.
    /// Reads may race freely with eviction, deletes and adds of other keys.
    /// Add and Delete on one key are serialized by giving each key one owner task.
    /// At the end every object must have rent count 0 and be disposed exactly once.
    /// </summary>
    public class S3FifoTableSyncConcurrencyTests
    {
        private static readonly TimeSpan StormDuration = TimeSpan.FromSeconds(2);

        private static void AssertCleanAccounting(IEnumerable<TestCacheObject> objects)
        {
            foreach (var obj in objects)
            {
                Assert.Equal(0, obj.RentCount);
                Assert.Equal(1, obj.DisposeCount);
                Assert.Equal(0, obj.RentAfterDisposeViolations);
                Assert.Equal(0, obj.NegativeRentViolations);
            }
        }

        private static async Task RunAll(ConcurrentQueue<Exception> failures, params Func<Task>[] bodies)
        {
            var tasks = bodies.Select(body => Task.Run(async () =>
            {
                try
                {
                    await body();
                }
                catch (Exception e)
                {
                    failures.Enqueue(e);
                }
            })).ToArray();
            await Task.WhenAll(tasks);
            if (!failures.IsEmpty)
            {
                throw new AggregateException(failures);
            }
        }

        /// <summary>
        /// Readers hammer the cache while owners reload evicted keys and two drivers evict.
        /// A successful get must never see a disposed object and accounting must balance.
        /// </summary>
        [Fact]
        public async Task ReadersRaceEvictionAndReload()
        {
            const int keyCount = 256;
            const int ownerCount = 4;
            const int readerCount = 4;

            using var table = S3FifoTestHelpers.CreateRunningTable(maxSize: 64);
            var handler = new TestEvictHandler
            {
                // Widen the eviction window so removal races are actually exercised.
                OnEvict = (_, _) => Thread.SpinWait(200)
            };
            var allObjects = new ConcurrentQueue<TestCacheObject>();
            var failures = new ConcurrentQueue<Exception>();
            using var stop = new CancellationTokenSource(StormDuration);

            Func<Task> Owner(int ownerIndex) => async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    for (var key = ownerIndex; key < keyCount; key += ownerCount)
                    {
                        if (table.TryRead(key, out var cacheObject))
                        {
                            if (((TestCacheObject)cacheObject!).Disposed)
                            {
                                throw new InvalidOperationException($"Rented a disposed object for key {key}");
                            }
                            cacheObject.Return();
                        }
                        else
                        {
                            // Cache miss, reload like a state client reading from storage.
                            var obj = new TestCacheObject(key);
                            allObjects.Enqueue(obj);
                            if (table.Add(key, obj, handler))
                            {
                                await table.Wait();
                            }
                        }
                    }
                }
            };

            Func<Task> Reader() => () =>
            {
                var random = new Random(Environment.CurrentManagedThreadId);
                while (!stop.IsCancellationRequested)
                {
                    var key = random.Next(keyCount);
                    if (random.Next(2) == 0)
                    {
                        if (table.TryRead(key, out var cacheObject))
                        {
                            if (((TestCacheObject)cacheObject!).Disposed)
                            {
                                throw new InvalidOperationException($"Rented a disposed object for key {key}");
                            }
                            cacheObject.Return();
                        }
                    }
                    else
                    {
                        // Same path the state client lookup tables use.
                        if (table.TryGetCacheValue(key, out var entry))
                        {
                            if (((TestCacheObject)entry!.Value).Disposed)
                            {
                                throw new InvalidOperationException($"Rented a disposed object for key {key}");
                            }
                            entry.Value.Return();
                        }
                    }
                }
                return Task.CompletedTask;
            };

            Func<Task> CleanupHammer() => async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    await table.ForceCleanup();
                }
            };

            var bodies = new List<Func<Task>>();
            for (var i = 0; i < ownerCount; i++)
            {
                bodies.Add(Owner(i));
            }
            for (var i = 0; i < readerCount; i++)
            {
                bodies.Add(Reader());
            }
            bodies.Add(CleanupHammer());

            await RunAll(failures, bodies.ToArray());

            table.Dispose();
            Assert.True(allObjects.Count > 0);
            AssertCleanAccounting(allObjects);
        }

        /// <summary>
        /// Owners keep their own reference to every object under eviction pressure.
        /// Held pages must never leave the cache, so every read must return the same object.
        /// A miss or a foreign object means the identity contract broke.
        /// </summary>
        [Fact]
        public async Task HeldPagesKeepTheirIdentityUnderEvictionPressure()
        {
            const int keyCount = 128;
            const int ownerCount = 2;
            const int readerCount = 2;

            using var table = S3FifoTestHelpers.CreateRunningTable(maxSize: 32);
            var handler = new TestEvictHandler
            {
                OnEvict = (_, _) => Thread.SpinWait(200)
            };
            var objectsByKey = new TestCacheObject[keyCount];
            var failures = new ConcurrentQueue<Exception>();
            using var stop = new CancellationTokenSource(StormDuration);

            for (var key = 0; key < keyCount; key++)
            {
                var obj = new TestCacheObject(key);
                // The owner holds its own reference for the whole test, on top of the
                // initial reference that the cache takes ownership of on Add.
                Assert.True(obj.TryRent());
                objectsByKey[key] = obj;
                table.Add(key, obj, handler);
            }

            Func<Task> Owner(int ownerIndex) => () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    for (var key = ownerIndex; key < keyCount; key += ownerCount)
                    {
                        if (!table.TryRead(key, out var cacheObject))
                        {
                            // A held page must never be evicted out of the cache.
                            throw new InvalidOperationException($"Held page {key} disappeared from the cache");
                        }
                        if (!ReferenceEquals(cacheObject, objectsByKey[key]))
                        {
                            throw new InvalidOperationException($"Key {key} returned a foreign object");
                        }
                        cacheObject!.Return();
                    }
                }
                return Task.CompletedTask;
            };

            Func<Task> Reader() => () =>
            {
                var random = new Random(Environment.CurrentManagedThreadId);
                while (!stop.IsCancellationRequested)
                {
                    var key = random.Next(keyCount);
                    if (table.TryRead(key, out var cacheObject))
                    {
                        if (((TestCacheObject)cacheObject!).Disposed)
                        {
                            throw new InvalidOperationException($"Rented a disposed object for key {key}");
                        }
                        cacheObject.Return();
                    }
                }
                return Task.CompletedTask;
            };

            Func<Task> CleanupHammer() => async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    await table.ForceCleanup();
                }
            };

            var bodies = new List<Func<Task>>();
            for (var i = 0; i < ownerCount; i++)
            {
                bodies.Add(Owner(i));
            }
            for (var i = 0; i < readerCount; i++)
            {
                bodies.Add(Reader());
            }
            bodies.Add(CleanupHammer());

            await RunAll(failures, bodies.ToArray());

            // No object may have died while its owner held a reference.
            foreach (var obj in objectsByKey)
            {
                Assert.False(obj.Disposed);
                obj.Return();
            }

            table.Dispose();
            AssertCleanAccounting(objectsByKey);
        }

        /// <summary>
        /// Add and delete churn with readers and a cleanup loop, no eviction pressure.
        /// Stale slots left by deletes must be compacted and delete accounting must stay exact.
        /// </summary>
        [Fact]
        public async Task DeleteChurnDoesNotLeakQueueSlots()
        {
            const int keysPerOwner = 100;
            const int ownerCount = 4;
            const int readerCount = 2;

            using var table = S3FifoTestHelpers.CreateRunningTable(maxSize: 1_000_000);
            var handler = new TestEvictHandler();
            var allObjects = new ConcurrentQueue<TestCacheObject>();
            var failures = new ConcurrentQueue<Exception>();
            using var stop = new CancellationTokenSource(StormDuration);
            long churnedKeys = 0;

            Func<Task> Owner(int ownerIndex) => () =>
            {
                var firstKey = ownerIndex * keysPerOwner;
                while (!stop.IsCancellationRequested)
                {
                    for (var key = firstKey; key < firstKey + keysPerOwner; key++)
                    {
                        var obj = new TestCacheObject(key);
                        allObjects.Enqueue(obj);
                        table.Add(key, obj, handler);
                        table.Delete(key);
                        Interlocked.Increment(ref churnedKeys);
                    }
                }
                return Task.CompletedTask;
            };

            Func<Task> Reader() => () =>
            {
                var random = new Random(Environment.CurrentManagedThreadId);
                while (!stop.IsCancellationRequested)
                {
                    var key = random.Next(ownerCount * keysPerOwner);
                    if (table.TryRead(key, out var cacheObject))
                    {
                        if (((TestCacheObject)cacheObject!).Disposed)
                        {
                            throw new InvalidOperationException($"Rented a disposed object for key {key}");
                        }
                        cacheObject.Return();
                    }
                }
                return Task.CompletedTask;
            };

            Func<Task> CleanupHammer() => async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    await table.ForceCleanup();
                }
            };

            var bodies = new List<Func<Task>>();
            for (var i = 0; i < ownerCount; i++)
            {
                bodies.Add(Owner(i));
            }
            for (var i = 0; i < readerCount; i++)
            {
                bodies.Add(Reader());
            }
            bodies.Add(CleanupHammer());

            await RunAll(failures, bodies.ToArray());

            // Far more churn happened than any bounded queue could retain by accident.
            Assert.True(Interlocked.Read(ref churnedKeys) > 10_000, $"Only {churnedKeys} keys churned, test too short to be meaningful");

            // Compact whatever the final in-flight iterations left behind.
            await table.ForceCleanup();
            var counts = table.GetQueueCountsForTests();
            var totalSlots = counts.SmallCount + counts.MainCount;
            Assert.True(totalSlots < 4096, $"Queues retained {totalSlots} slots after churn of {churnedKeys} keys");

            table.Dispose();
            AssertCleanAccounting(allObjects);
        }

        /// <summary>
        /// The evict handler bumps versions of half the victims while they are being evicted,
        /// racing readers and reloads. Bumped victims must survive and accounting must balance.
        /// </summary>
        [Fact]
        public async Task VersionBumpsDuringEvictionRaceReadersAndReloads()
        {
            const int keyCount = 64;
            const int readerCount = 3;

            using var table = S3FifoTestHelpers.CreateRunningTable(maxSize: 32);
            var failures = new ConcurrentQueue<Exception>();
            var allObjects = new ConcurrentQueue<TestCacheObject>();
            using var stop = new CancellationTokenSource(StormDuration);

            var handler = new TestEvictHandler();
            handler.OnEvict = (values, _) =>
            {
                foreach (var value in values)
                {
                    // Bump every other victim, marking its serialized copy stale.
                    if (value.Item1.Key % 2 == 0)
                    {
                        table.Add(value.Item1.Key, value.Item1.Value, handler);
                    }
                }
            };

            Func<Task> Owner() => async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    for (var key = 0; key < keyCount; key++)
                    {
                        if (table.TryRead(key, out var cacheObject))
                        {
                            cacheObject!.Return();
                        }
                        else
                        {
                            var obj = new TestCacheObject(key);
                            allObjects.Enqueue(obj);
                            if (table.Add(key, obj, handler))
                            {
                                await table.Wait();
                            }
                        }
                    }
                }
            };

            Func<Task> Reader() => () =>
            {
                var random = new Random(Environment.CurrentManagedThreadId);
                while (!stop.IsCancellationRequested)
                {
                    var key = random.Next(keyCount);
                    if (table.TryRead(key, out var cacheObject))
                    {
                        if (((TestCacheObject)cacheObject!).Disposed)
                        {
                            throw new InvalidOperationException($"Rented a disposed object for key {key}");
                        }
                        cacheObject.Return();
                    }
                }
                return Task.CompletedTask;
            };

            Func<Task> CleanupHammer() => async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    await table.ForceCleanup();
                }
            };

            var bodies = new List<Func<Task>> { Owner(), CleanupHammer() };
            for (var i = 0; i < readerCount; i++)
            {
                bodies.Add(Reader());
            }

            await RunAll(failures, bodies.ToArray());

            table.Dispose();
            Assert.True(allObjects.Count > 0);
            AssertCleanAccounting(allObjects);
        }

        /// <summary>
        /// Writers race large chunked victim selections.
        /// Owners add fresh keys so Add and Delete interleave with selection at chunk boundaries.
        /// Chunked selection must keep exact rent accounting.
        /// </summary>
        [Fact]
        public async Task LargeEvictionBatchesRaceWriters()
        {
            const int ownerCount = 3;

            // cleanupStart = 1400, so each cleanup under pressure selects hundreds of
            // victims, spanning multiple 256-operation selection chunks.
            using var table = S3FifoTestHelpers.CreateRunningTable(maxSize: 2000);
            var handler = new TestEvictHandler();
            var allObjects = new ConcurrentQueue<TestCacheObject>();
            var failures = new ConcurrentQueue<Exception>();
            using var stop = new CancellationTokenSource(StormDuration);

            Func<Task> Owner(int ownerIndex) => () =>
            {
                // Each owner adds an endless stream of fresh keys in its own key space.
                var key = (long)ownerIndex * 1_000_000_000;
                while (!stop.IsCancellationRequested)
                {
                    var obj = new TestCacheObject(key);
                    allObjects.Enqueue(obj);
                    table.Add(key, obj, handler);
                    key++;
                    // Delete a fraction shortly after adding to mix stale slots into the
                    // queues that selection must skip over.
                    if ((key & 7) == 0)
                    {
                        table.Delete(key - 1);
                    }
                }
                return Task.CompletedTask;
            };

            Func<Task> CleanupHammer() => async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    await table.ForceCleanup();
                }
            };

            var bodies = new List<Func<Task>>();
            for (var i = 0; i < ownerCount; i++)
            {
                bodies.Add(Owner(i));
            }
            bodies.Add(CleanupHammer());

            await RunAll(failures, bodies.ToArray());

            Assert.True(table.SelectionLockAcquisitionsForTests > 1, "Storm never exercised chunked selection");
            table.Dispose();
            Assert.True(allObjects.Count > 1000);
            AssertCleanAccounting(allObjects);
        }

        /// <summary>
        /// Two-thread storm on the removed-check and rent handoff.
        /// One thread evicts a single key while another reads and re-adds it on miss, crossing
        /// the window between the removed check and TryRent. The reader loop runs adaptively
        /// until enough evict and re-add cycles are observed.
        /// </summary>
        [Fact]
        public async Task SingleKeyEvictReadStorm()
        {
            using var table = await S3FifoTestHelpers.CreateStoppedTable(maxSize: 0);
            var handler = new TestEvictHandler();
            var allObjects = new ConcurrentQueue<TestCacheObject>();
            var failures = new ConcurrentQueue<Exception>();
            const long key = 42;
            const int targetEvictReAddCycles = 200;
            var stop = false;

            // maxSize 0 makes cleanupStart 0, so every cleanup evicts everything present.
            Func<Task> Evictor() => async () =>
            {
                while (!Volatile.Read(ref stop))
                {
                    await table.ForceCleanup();
                }
            };

            Func<Task> OwnerReader() => () =>
            {
                var stopwatch = Stopwatch.StartNew();
                var iteration = 0L;
                while (true)
                {
                    if (table.TryRead(key, out var cacheObject))
                    {
                        if (((TestCacheObject)cacheObject!).Disposed)
                        {
                            throw new InvalidOperationException("Rented a disposed object");
                        }
                        cacheObject.Return();
                    }
                    else
                    {
                        var obj = new TestCacheObject(key);
                        allObjects.Enqueue(obj);
                        table.Add(key, obj, handler);
                    }
                    iteration++;
                    if ((iteration & 1023) == 0 &&
                        (allObjects.Count > targetEvictReAddCycles || stopwatch.Elapsed > TimeSpan.FromSeconds(15)))
                    {
                        break;
                    }
                }
                Volatile.Write(ref stop, true);
                return Task.CompletedTask;
            };

            await RunAll(failures, Evictor(), OwnerReader());

            table.Dispose();
            Assert.True(allObjects.Count > 1, "The key was never evicted and re-added, storm did not exercise the race");
            AssertCleanAccounting(allObjects);
        }

        /// <summary>
        /// Concurrent producers hammering Add, update, Wait, and Delete across repeated sleep/wake
        /// transitions and eviction-handler fault restarts must enter rest, wake cleanly on activity,
        /// recover from handler faults, and preserve exact reference accounting.
        /// </summary>
        [Fact]
        public async Task ConcurrentSleepWakeAndErrorRestartStorm()
        {
            var time = new Microsoft.Extensions.Time.Testing.FakeTimeProvider();
            using var table = S3FifoTestHelpers.CreateRunningTable(maxSize: 32, minSize: 0, timeProvider: time);
            var waitCount = await table.WaitForCleanupWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
            var evictCount = 0;
            var handler = new TestEvictHandler
            {
                OnEvict = (_, _) =>
                {
                    if (Interlocked.Increment(ref evictCount) % 17 == 0)
                    {
                        throw new InvalidOperationException("transient eviction error");
                    }
                }
            };
            var allObjects = new ConcurrentQueue<TestCacheObject>();
            var failures = new ConcurrentQueue<Exception>();
            var observedSleep = false;
            var observedWake = false;

            // Alternate active concurrent bursts (driving evictions, Wait(), and fault restarts) with quiet
            // intervals (driving real Sleeping = 1 rest and wake transitions) across multiple cycles.
            for (var cycle = 0; cycle < 3; cycle++)
            {
                var targetEvicts = Volatile.Read(ref evictCount) + 12;
                using var burstStop = new CancellationTokenSource(TimeSpan.FromSeconds(10));

                Func<Task> Producer(int id) => async () =>
                {
                    long baseKey = (cycle * 10_000L) + (id * 1000L);
                    int iter = 0;
                    while (!burstStop.IsCancellationRequested)
                    {
                        for (int k = 0; k < 20; k++)
                        {
                            var key = baseKey + k;
                            if (table.TryRead(key, out var existing))
                            {
                                table.Add(key, existing!, handler);
                                existing!.Return();
                            }
                            else
                            {
                                var obj = new TestCacheObject(key);
                                allObjects.Enqueue(obj);
                                if (table.Add(key, obj, handler))
                                {
                                    await table.Wait();
                                }
                            }
                        }
                        if ((++iter % 3) == 0)
                        {
                            for (int k = 0; k < 10; k++)
                            {
                                table.Delete(baseKey + k);
                            }
                        }
                        await Task.Yield();
                    }
                };

                var clockDriver = Task.Run(async () =>
                {
                    while (!burstStop.IsCancellationRequested)
                    {
                        var beforeWait = table.CleanupWaitCountForTests;
                        time.Advance(TimeSpan.FromMilliseconds(10));
                        await Task.WhenAny(table.WaitForCleanupWaitAsync(beforeWait), Task.Delay(10));
                        if (Volatile.Read(ref evictCount) >= targetEvicts)
                        {
                            burstStop.Cancel();
                            break;
                        }
                    }
                });

                await RunAll(failures, Producer(1), Producer(2), Producer(3), Producer(4));
                await clockDriver;

                // Drain down below cleanupStart and advance past QuietBeforeRestDelay so the table genuinely sleeps.
                for (var step = 0; step < 30 && !table.IsRestingForTests; step++)
                {
                    var currentWait = table.CleanupWaitCountForTests;
                    time.Advance(step < 10 ? TimeSpan.FromMilliseconds(10) : TimeSpan.FromSeconds(1));
                    waitCount = await table.WaitForCleanupWaitAsync(currentWait).WaitAsync(TimeSpan.FromSeconds(5));
                }
                if (table.IsRestingForTests)
                {
                    observedSleep = true;
                }

                // Refresh waitCount immediately before waking from rest so an already-resting table does not use a stale count.
                var waitBeforeWake = table.CleanupWaitCountForTests;
                var wakeObj = new TestCacheObject(900_000 + cycle);
                allObjects.Enqueue(wakeObj);
                table.Add(900_000 + cycle, wakeObj, handler);
                if (!table.IsRestingForTests)
                {
                    observedWake = true;
                }
                waitCount = await table.WaitForCleanupWaitAsync(waitBeforeWake).WaitAsync(TimeSpan.FromSeconds(5));
            }

            table.Dispose();
            Assert.True(observedSleep, "Expected cleanup loop to actually enter resting/sleep state between bursts.");
            Assert.True(observedWake, "Expected producer activity to wake the resting cleanup loop.");
            Assert.True(Volatile.Read(ref evictCount) >= 17, "Expected fault restarts during the storm.");
            AssertCleanAccounting(allObjects);
        }
    }
}
