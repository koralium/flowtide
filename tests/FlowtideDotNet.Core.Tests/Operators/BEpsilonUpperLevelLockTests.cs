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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Aggregate.Column;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Window.Bulk;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Core.Tests.Operators
{
    [Collection(nameof(BEpsilonConcurrentRoutingStressCollection))]
    public class BEpsilonUpperLevelLockTests
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

        [Fact]
        public async Task ReadersShare_WriterWaitsUntilAllReadersExit()
        {
            var upper = new BEpsilonUpperLevelLock();
            await upper.EnterReadAsync();
            await upper.EnterReadAsync();
            Assert.Equal(2, upper.ActiveReadersForTests);

            var writer = upper.EnterUpperWriteAsync().AsTask();
            Assert.False(writer.IsCompleted);
            Assert.Equal(1, upper.WritersWaitingForTests);

            upper.ExitRead();
            Assert.False(writer.IsCompleted);
            Assert.Equal(1, upper.ActiveReadersForTests);

            upper.ExitRead();
            await writer.WaitAsync(Timeout);
            Assert.True(upper.WriterHeldForTests);
            Assert.Equal(1, upper.WriteContended);

            upper.ExitUpperWrite();
            Assert.False(upper.WriterHeldForTests);
        }

        [Fact]
        public async Task WriterPreference_NewReaderQueuesBehindWaitingWriter_ThenAllReadersGrantedOnExit()
        {
            var upper = new BEpsilonUpperLevelLock();
            await upper.EnterReadAsync();

            var writer = upper.EnterUpperWriteAsync().AsTask();
            var lateReader1 = upper.EnterReadAsync().AsTask();
            var lateReader2 = upper.EnterReadAsync().AsTask();
            Assert.False(lateReader1.IsCompleted);
            Assert.False(lateReader2.IsCompleted);
            Assert.Equal(2, upper.ReadContended);

            upper.ExitRead();
            await writer.WaitAsync(Timeout);
            Assert.False(lateReader1.IsCompleted);
            Assert.False(lateReader2.IsCompleted);

            upper.ExitUpperWrite();
            await Task.WhenAll(lateReader1, lateReader2).WaitAsync(Timeout);
            Assert.Equal(2, upper.ActiveReadersForTests);
            Assert.Equal(2, upper.ReadContended);

            upper.ExitRead();
            upper.ExitRead();
            Assert.Equal(0, upper.ActiveReadersForTests);
        }

        [Fact]
        public async Task CanceledWaitingReader_DoesNotLeakReaderSlot()
        {
            var upper = new BEpsilonUpperLevelLock();
            await upper.EnterUpperWriteAsync();

            using var cts = new CancellationTokenSource();
            var reader = upper.EnterReadAsync(cts.Token).AsTask();
            Assert.False(reader.IsCompleted);
            Assert.Equal(1, upper.ReadContended);
            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reader.WaitAsync(Timeout));

            upper.ExitUpperWrite();
            Assert.Equal(0, upper.ActiveReadersForTests);

            // Writer can be re-acquired immediately: no phantom reader holds the lock.
            var writer = upper.EnterUpperWriteAsync().AsTask();
            await writer.WaitAsync(Timeout);
            upper.ExitUpperWrite();
        }

        [Fact]
        public async Task WriterIsNotThreadAffine_AcquireAndReleaseOnDifferentThreads()
        {
            var upper = new BEpsilonUpperLevelLock();
            int acquireThread = -1;
            int releaseThread = -1;
            using var acquired = new ManualResetEventSlim();
            using var released = new ManualResetEventSlim();
            Exception? threadError = null;

            var t1 = new Thread(() =>
            {
                try
                {
                    upper.EnterUpperWriteAsync().AsTask().GetAwaiter().GetResult();
                    acquireThread = Environment.CurrentManagedThreadId;
                    acquired.Set();
                    Assert.True(released.Wait(Timeout));
                }
                catch (Exception ex)
                {
                    Interlocked.CompareExchange(ref threadError, ex, null);
                }
            });
            var t2 = new Thread(() =>
            {
                try
                {
                    Assert.True(acquired.Wait(Timeout));
                    Assert.True(upper.WriterHeldForTests);
                    releaseThread = Environment.CurrentManagedThreadId;
                    upper.ExitUpperWrite();
                    released.Set();
                }
                catch (Exception ex)
                {
                    Interlocked.CompareExchange(ref threadError, ex, null);
                }
            });

            t1.Start();
            t2.Start();
            Assert.True(t1.Join(Timeout));
            Assert.True(t2.Join(Timeout));
            Assert.Null(threadError);
            Assert.NotEqual(acquireThread, releaseThread);
            Assert.False(upper.WriterHeldForTests);

            await upper.EnterReadAsync().AsTask().WaitAsync(Timeout);
            upper.ExitRead();
        }

        private readonly struct UpsertDeleteMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                if (indices.Length == 0)
                {
                    return;
                }
                var batch = keys[indices[0]].referenceBatch;
                for (int c = 0; c < batch.Columns.Count; c++)
                {
                    batch.Columns[c].GetPrefixSumByteSizes(indices, sizes);
                }
                int running = 0;
                for (int i = 0; i < indices.Length; i++)
                {
                    running += sizeof(int);
                    sizes[i] += running;
                }
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            {
                if (incomingData == 0)
                {
                    return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
                }
                return GenericWriteOperation.Upsert;
            }
        }

        private static EventBatchData CreateKeyBatch(IMemoryAllocator alloc, IReadOnlyList<(long Key, string? Payload)> rows)
        {
            var c0 = Column.Create(alloc);
            var c1 = Column.Create(alloc);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                if (rows[i].Payload == null) c1.Add(NullValue.Instance);
                else c1.Add(new StringValue(rows[i].Payload!));
            }
            return new EventBatchData(new IColumn[] { c0, c1 });
        }

        [Fact]
        public async Task BPlusTree_LeafOnlySplitDoesNotAcquireUpperWrite_Height2SplitAndClearDo()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_upper_h2_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                });
                var mem = new StreamMemoryManager("upper_h2");
                using var smMeter = new Meter($"sm_upper_h2_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        DefaultBPlusTreePageSizeBytes = 2048,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "upper_h2",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("tree_op");
                var alloc = GlobalMemoryManager.Instance;
                var tree = await client.GetOrCreateTree(
                    "t",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        KeySerializer = new ColumnStoreSerializer(2, alloc),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = alloc,
                        UseByteBasedPageSizes = true
                    });

                var upper = new BEpsilonUpperLevelLock();
                var host = (IBPlusTreeUpperLevelGuardHost)tree;
                host.UpperLevelGuard = upper;
                Assert.True(host.SupportsConcurrentRouting);

                var inserter = tree.CreateBulkInserter();
                string pad = new string('x', 80);

                // Grow until the tree reaches Depth 2 (first height-1 root split must acquire upper write).
                long nextKey = 0;
                while (host.RoutingDepth < 2 && nextKey < 20_000)
                {
                    var rows = new List<(long, string?)>(64);
                    for (int i = 0; i < 64; i++) rows.Add((nextKey++ * 1000L, $"{pad}_{nextKey}"));
                    var batch = CreateKeyBatch(alloc, rows);
                    try
                    {
                        var keys = new ColumnRowReference[rows.Count];
                        var vals = new int[rows.Count];
                        for (int i = 0; i < rows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                        await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally { batch.Dispose(); }
                }

                Assert.True(host.RoutingDepth >= 2, $"Expected Depth >= 2, got {host.RoutingDepth}");
                long writesAtDepth2 = upper.WriteAcquisitions;
                Assert.True(writesAtDepth2 >= 1, "Depth 1 -> 2 root split must acquire upper write.");

                // Now insert a small burst that splits leaves inside an existing height-1 child without overflowing height-1:
                // upper write count must stay unchanged.
                var smallRows = new List<(long, string?)>(24);
                for (int i = 0; i < 24; i++) smallRows.Add((1000L + i + 1, $"{pad}_leaf_{i}"));
                var smallBatch = CreateKeyBatch(alloc, smallRows);
                try
                {
                    var keys = new ColumnRowReference[smallRows.Count];
                    var vals = new int[smallRows.Count];
                    for (int i = 0; i < smallRows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = smallBatch, RowIndex = i }; vals[i] = 1; }
                    await inserter.ApplyBatch(keys, vals, smallRows.Count, new UpsertDeleteMutator(), smallBatch.GetByteSize() + smallRows.Count * sizeof(int));
                }
                finally { smallBatch.Dispose(); }
                Assert.Equal(writesAtDepth2, upper.WriteAcquisitions);

                // Keep inserting until another height-1 -> height-2 internal split occurs: upper write must increment.
                long writesBeforeMore = upper.WriteAcquisitions;
                for (int b = 0; b < 80 && upper.WriteAcquisitions == writesBeforeMore; b++)
                {
                    var rows = new List<(long, string?)>(64);
                    for (int i = 0; i < 64; i++) rows.Add((nextKey++ * 1000L, $"{pad}_m_{nextKey}"));
                    var batch = CreateKeyBatch(alloc, rows);
                    try
                    {
                        var keys = new ColumnRowReference[rows.Count];
                        var vals = new int[rows.Count];
                        for (int i = 0; i < rows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                        await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally { batch.Dispose(); }
                }
                Assert.True(upper.WriteAcquisitions > writesBeforeMore, "Expected height-1 -> height-2 split to acquire upper write.");

                // Clear() must also acquire the upper write lock and reset depth to 0.
                long writesBeforeClear = upper.WriteAcquisitions;
                await tree.Clear();
                Assert.Equal(writesBeforeClear + 1, upper.WriteAcquisitions);
                Assert.Equal(0, host.RoutingDepth);
                Assert.False(upper.WriterHeldForTests);
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task SyncStateClient_ConcurrentColdUpperNodeRoutingAndDrainerEvictionStress_ZeroErrorsAndExactParity()
        {
            // Tiny cache (24 pages) + 2 KB B+ tree pages forces repeated eviction of upper internal nodes to FileCache
            // while a concurrent router reads cold upper nodes (mixing nullable & non-null strings to stress ColumnBoundarySearch)
            // and a concurrent writer mutates leaves, triggers height-1/height-2 splits & merges, and runs single-row upserts/deletes.
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_upper_stress_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                });
                var mem = new StreamMemoryManager("upper_stress");
                using var smMeter = new Meter($"sm_upper_stress_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 24,
                        MinCachePageCount = 12,
                        DefaultBPlusTreePageSizeBytes = 2048,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "upper_stress",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("stress_op");
                var alloc = GlobalMemoryManager.Instance;
                var tree = await client.GetOrCreateTree(
                    "t",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        KeySerializer = new ColumnStoreSerializer(2, alloc),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = alloc,
                        UseByteBasedPageSizes = true
                    });

                var upper = new BEpsilonUpperLevelLock();
                var host = (IBPlusTreeUpperLevelGuardHost)tree;
                var router = (IBPlusTreeKeyRouter<ColumnRowReference>)tree;
                host.UpperLevelGuard = upper;

                var inserter = tree.CreateBulkInserter();
                var expectedRows = new Dictionary<long, string?>();
                var writerRng = new Random(12345);
                string pad = new string('s', 72);

                // Seed until Depth >= 2.
                for (int b = 0; b < 40 && host.RoutingDepth < 2; b++)
                {
                    var rows = new List<(long, string?)>(64);
                    for (int i = 0; i < 64; i++)
                    {
                        long k = ((long)writerRng.Next() << 16) ^ writerRng.Next();
                        string? p = (i % 7 == 0) ? null : $"{pad}_seed_{b}_{i}";
                        if (expectedRows.TryAdd(k, p))
                        {
                            rows.Add((k, p));
                        }
                    }
                    if (rows.Count == 0) continue;
                    var batch = CreateKeyBatch(alloc, rows);
                    try
                    {
                        var keys = new ColumnRowReference[rows.Count];
                        var vals = new int[rows.Count];
                        for (int i = 0; i < rows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                        await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally { batch.Dispose(); }
                }
                Assert.True(host.RoutingDepth >= 2);
                long acqAfterSeed = upper.WriteAcquisitions;

                using var stopCts = new CancellationTokenSource();
                long routedSlices = 0;

                // Concurrent router loop: alternates non-null and nullable string probe batches to exercise
                // ColumnBoundarySearch delegate cache switching + cold FileCache loads under upper read lock.
                var routerTask = Task.Run(async () =>
                {
                    var routerRng = new Random(999);
                    var outSlices = new List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)>(64);
                    var orderedChildren = new List<long>(64);
                    var indices = Enumerable.Range(0, 32).ToArray();
                    byte[] idxBytes = MemoryMarshal.AsBytes(indices.AsSpan()).ToArray();
                    int iter = 0;
                    while (!stopCts.IsCancellationRequested)
                    {
                        iter++;
                        bool includeNulls = (iter & 1) == 0;
                        var probeRows = new List<(long, string?)>(32);
                        for (int i = 0; i < 32; i++)
                        {
                            long k = ((long)routerRng.Next() << 16) ^ routerRng.Next();
                            probeRows.Add((k, includeNulls && (i % 5 == 0) ? null : $"probe_{iter}_{i}"));
                        }
                        probeRows.Sort((a, b) => a.Item1.CompareTo(b.Item1));
                        var probeBatch = CreateKeyBatch(alloc, probeRows);
                        try
                        {
                            await upper.EnterReadAsync();
                            try
                            {
                                if (host.RoutingDepth >= 2)
                                {
                                    var input = new[] { (new ColumnRowReference { referenceBatch = probeBatch, RowIndex = 0 }, (ReadOnlyMemory<byte>)idxBytes, 0, probeRows.Count) };
                                    var (_, depth, childCount) = await router.RouteSingleLevelBatchAsync(-1, input, outSlices, orderedChildren);
                                    Assert.True(depth >= 2);
                                    Assert.True(childCount >= 2);
                                    Assert.True(outSlices.Count >= 1);
                                    int sumLen = 0;
                                    for (int s = 0; s < outSlices.Count; s++) sumLen += outSlices[s].Length;
                                    Assert.Equal(probeRows.Count, sumLen);

                                    // If Depth >= 3, also route one level deeper through the first child (cold height-2 internal node).
                                    if (depth >= 3 && orderedChildren.Count > 0)
                                    {
                                        var childInput = new[] { (new ColumnRowReference { referenceBatch = probeBatch, RowIndex = 0 }, (ReadOnlyMemory<byte>)idxBytes, 0, probeRows.Count) };
                                        await router.RouteSingleLevelBatchAsync(orderedChildren[0], childInput, outSlices, null);
                                    }
                                    Interlocked.Increment(ref routedSlices);
                                }
                            }
                            finally
                            {
                                upper.ExitRead();
                            }
                        }
                        finally
                        {
                            probeBatch.Dispose();
                        }
                    }
                });

                // Concurrent writer loop: mixes bulk inserts (with nullable & non-null strings), real deletes, and direct Upsert/Delete.
                var insertedList = expectedRows.Keys.ToList();
                int deleteIdx = 0;
                int actualDeletes = 0;
                try
                {
                    for (int round = 0; round < 60; round++)
                    {
                        bool nullableRound = (round & 1) == 1;
                        var rows = new List<(long, string?)>(64);
                        var valsList = new List<int>(64);
                        for (int i = 0; i < 64; i++)
                        {
                            long k = ((long)writerRng.Next() << 16) ^ writerRng.Next();
                            string? p = nullableRound && (i % 6 == 0) ? null : $"{pad}_w_{round}_{i}";
                            if (expectedRows.TryAdd(k, p))
                            {
                                insertedList.Add(k);
                                rows.Add((k, p));
                                valsList.Add(1);
                            }
                        }
                        if (rows.Count > 0)
                        {
                            var batch = CreateKeyBatch(alloc, rows);
                            try
                            {
                                var keys = new ColumnRowReference[rows.Count];
                                var vals = valsList.ToArray();
                                for (int i = 0; i < rows.Count; i++) keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i };
                                await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                            }
                            finally { batch.Dispose(); }
                        }

                        // Periodically delete real previously inserted keys to exercise concurrent merges under upper lock.
                        if (round % 4 == 2 && deleteIdx + 24 < insertedList.Count)
                        {
                            var delRows = new List<(long, string?)>(24);
                            for (int i = 0; i < 24; i++)
                            {
                                long dk = insertedList[deleteIdx++];
                                if (expectedRows.Remove(dk, out var dp))
                                {
                                    delRows.Add((dk, dp));
                                }
                            }
                            if (delRows.Count > 0)
                            {
                                var delBatch = CreateKeyBatch(alloc, delRows);
                                try
                                {
                                    for (int i = 0; i < delRows.Count; i++)
                                    {
                                        var delRef = new ColumnRowReference { referenceBatch = delBatch, RowIndex = i };
                                        var op = await tree.RMWNoResult(delRef, default, static (_, _, found) =>
                                            found ? (default, GenericWriteOperation.Delete) : (default, GenericWriteOperation.None));
                                        Assert.Equal(GenericWriteOperation.Delete, op);
                                        actualDeletes++;
                                    }
                                }
                                finally { delBatch.Dispose(); }
                            }
                        }

                        // Periodically exercise direct single-row Upsert on the same guarded tree.
                        if (round % 10 == 0)
                        {
                            long directKey = ((long)writerRng.Next() << 16) ^ writerRng.Next();
                            string? dp = $"{pad}_direct_{round}";
                            if (expectedRows.TryAdd(directKey, dp))
                            {
                                insertedList.Add(directKey);
                                var singleBatch = CreateKeyBatch(alloc, new (long, string?)[] { (directKey, dp) });
                                try
                                {
                                    await tree.Upsert(new ColumnRowReference { referenceBatch = singleBatch, RowIndex = 0 }, 1);
                                }
                                finally { singleBatch.Dispose(); }
                            }
                        }
                    }
                }
                finally
                {
                    stopCts.Cancel();
                    await routerTask.WaitAsync(TimeSpan.FromSeconds(10));
                }

                Assert.True(Volatile.Read(ref routedSlices) > 20, $"Expected concurrent routing iterations, got {routedSlices}");
                Assert.True(actualDeletes >= 200, $"Expected real concurrent deletes, got {actualDeletes}");
                Assert.True(upper.WriteAcquisitions > acqAfterSeed, $"Expected post-seed upper write acquisitions (> {acqAfterSeed}), got {upper.WriteAcquisitions}.");
                Assert.Equal(0, upper.ActiveReadersForTests);
                Assert.False(upper.WriterHeldForTests);

                // Verify exact key count & sorted order in the resulting tree.
                long treeCount = 0;
                long prevKey = long.MinValue;
                using var iterTree = tree.CreateIterator();
                await iterTree.SeekFirst();
                await foreach (var page in iterTree)
                {
                    for (int i = 0; i < page.Keys.Count; i++)
                    {
                        long k = page.Keys._data.Columns[0].GetValueAt(i, default).AsLong;
                        Assert.True(k > prevKey, $"Out-of-order key {k} <= {prevKey}");
                        Assert.True(expectedRows.ContainsKey(k), $"Unexpected key {k}");
                        prevKey = k;
                        treeCount++;
                    }
                }
                Assert.Equal(expectedRows.Count, treeCount);
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        private static EventBatchWeighted CreateWeightedKeyBatch(IMemoryAllocator alloc, IReadOnlyList<(long Key, string Payload, int Weight)> rows)
        {
            var c0 = Column.Create(alloc);
            var c1 = Column.Create(alloc);
            var weights = new PrimitiveList<int>(alloc);
            var iters = new PrimitiveList<uint>(alloc);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                c1.Add(new StringValue(rows[i].Payload));
                weights.Add(rows[i].Weight);
                iters.Add(0);
            }
            return new EventBatchWeighted(weights, iters, new EventBatchData(new IColumn[] { c0, c1 }));
        }

        [Fact]
        public async Task MultiLevelCascading_Depth3_ExactParityWithConcurrentSplitsAndInternalCascades()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_ml_d3_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p")) });
                var mem = new StreamMemoryManager("ml_d3");
                using var smMeter = new Meter($"sm_ml_d3_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "ml_d3",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("ml_op");
                var alloc = GlobalMemoryManager.Instance;
                var tree = await client.GetOrCreateTree(
                    "t",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        KeySerializer = new ColumnStoreSerializer(2, alloc),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = alloc,
                        UseByteBasedPageSizes = true,
                        // The cascades below need the leaves of splits in half
                        InOrderSplits = false
                    });

                var upper = new BEpsilonUpperLevelLock();
                var host = (IBPlusTreeUpperLevelGuardHost)tree;
                host.UpperLevelGuard = upper;

                // Seed tree until Depth >= 3 (1 KB pages reach Depth 3 in ~1,500 rows).
                var inserter = tree.CreateBulkInserter();
                string pad = new string('p', 96);
                long seedKey = 0;
                while (host.RoutingDepth < 3 && seedKey < 10_000)
                {
                    var rows = new List<(long, string?)>(64);
                    for (int i = 0; i < 64; i++) rows.Add((seedKey++ * 100L, $"{pad}_{seedKey}"));
                    var batch = CreateKeyBatch(alloc, rows);
                    try
                    {
                        var keys = new ColumnRowReference[rows.Count];
                        var vals = new int[rows.Count];
                        for (int i = 0; i < rows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                        await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally { batch.Dispose(); }
                }
                Assert.True(host.RoutingDepth >= 3, $"Expected Depth >= 3, got {host.RoutingDepth}");
                long acqAfterSeed = upper.WriteAcquisitions;

                await using var stage = new BEpsilonTreeStage(
                    client,
                    alloc,
                    new List<int> { 0 },
                    2,
                    "ml_d3",
                    keepZeroWeightTombstones: false,
                    alignChunksToKeyOrder: false,
                    rootFlushBytes: 16 * 1024,
                    l1FlushBytes: 8 * 1024,
                    globalMaxBufferedBytes: 64L * 1024 * 1024,
                    bufferPageTargetBytes: 4 * 1024,
                    scheduler: TaskScheduler.Default,
                    emitChunkRows: 128);
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)tree);
                stage.SetUpperLevelCascadeGuard(upper, host);
                stage.SetMultiLevelBufferingForTests(true);

                // Start Stage 2 continuous elevator producer CONCURRENTLY with Stage 1 foreground flushes
                // and real tree mutations (inserts + deletes triggering internal splits and merges).
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prodTask = stage.RunContinuousElevatorProducerAsync(ch.Writer, alloc, CancellationToken.None);
                var actual = new Dictionary<(long Key, string Payload), int>();
                long totalCanceledEmitted = 0;
                var consumeTask = Task.Run(async () =>
                {
                    await foreach (var item in ch.Reader.ReadAllAsync())
                    {
                        if (item.CanceledRows != 0)
                        {
                            totalCanceledEmitted += item.CanceledRows;
                        }
                        if (item.Chunk != null)
                        {
                            try
                            {
                                for (int r = 0; r < item.Chunk.Count; r++)
                                {
                                    long k = item.Chunk.EventBatchData.Columns[0].GetValueAt(r, default).AsLong;
                                    string p = item.Chunk.EventBatchData.Columns[1].GetValueAt(r, default).AsString.ToString();
                                    int w = item.Chunk.Weights[r];
                                    actual[(k, p)] = actual.GetValueOrDefault((k, p)) + w;
                                }
                            }
                            finally { item.Chunk.Return(); }
                        }
                        if (item.ReleaseBytes > 0)
                        {
                            stage.ReleaseInFlightBytes(item.ReleaseBytes);
                        }
                    }
                });

                // Stage 12 batches of random keys + duplicates + cancellations across the Depth-3 tree
                // concurrently with Stage 2 cascades and real tree inserts + deletes.
                var expected = new Dictionary<(long Key, string Payload), int>();
                var rng = new Random(12345);
                long deleteCursor = 0;
                for (int b = 0; b < 12; b++)
                {
                    var batchRows = new List<(long Key, string Payload, int Weight)>(120);
                    for (int i = 0; i < 120; i++)
                    {
                        long k = (rng.Next(0, (int)seedKey) * 100L) + rng.Next(1, 99);
                        string payload = $"{pad}_v{k % 17}";
                        int w = (i % 7 == 0) ? -1 : 1;
                        batchRows.Add((k, payload, w));
                        expected[(k, payload)] = expected.GetValueOrDefault((k, payload)) + w;
                    }
                    // Include an exact +1/-1 canceling pair to verify cascade-canceled rows are reported on chunkWriter.
                    batchRows.Add((999_999L, $"{pad}_cancel_{b}", 1));
                    batchRows.Add((999_999L, $"{pad}_cancel_{b}", -1));

                    var wb = CreateWeightedKeyBatch(alloc, batchRows);
                    wb.Rent(1);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int));
                    }
                    finally { wb.Return(); }

                    var plan = stage.DetachLiveBatchesToPlan();
                    await upper.EnterReadAsync();
                    try
                    {
                        plan = await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    finally { upper.ExitRead(); }
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: b == 11, alloc, CancellationToken.None);

                    // Trigger real tree splits and deletes concurrently with Stage 2 cascades.
                    if (b % 3 == 0)
                    {
                        var splitRows = new List<(long, string?)>(64);
                        for (int i = 0; i < 64; i++) splitRows.Add((seedKey++ * 100L, $"{pad}_sp_{seedKey}"));
                        var sb = CreateKeyBatch(alloc, splitRows);
                        try
                        {
                            var keys = new ColumnRowReference[splitRows.Count];
                            var vals = new int[splitRows.Count];
                            for (int i = 0; i < splitRows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = sb, RowIndex = i }; vals[i] = 1; }
                            await inserter.ApplyBatch(keys, vals, splitRows.Count, new UpsertDeleteMutator(), sb.GetByteSize() + splitRows.Count * sizeof(int));
                        }
                        finally { sb.Dispose(); }
                    }
                    else if (b % 3 == 1 && deleteCursor + 32 < seedKey)
                    {
                        var delRows = new List<(long, string?)>(32);
                        for (int i = 0; i < 32; i++)
                        {
                            long dk = deleteCursor++;
                            // Seed loop incremented seedKey before formatting $"{pad}_{seedKey}".
                            delRows.Add((dk * 100L, $"{pad}_{dk + 1}"));
                        }
                        var db = CreateKeyBatch(alloc, delRows);
                        try
                        {
                            for (int i = 0; i < delRows.Count; i++)
                            {
                                var delOp = await tree.RMWNoResult(
                                    new ColumnRowReference { referenceBatch = db, RowIndex = i },
                                    default,
                                    static (_, _, found) => found ? (default, GenericWriteOperation.Delete) : (default, GenericWriteOperation.None));
                                Assert.Equal(GenericWriteOperation.Delete, delOp);
                            }
                            long firstDeletedKey = deleteCursor - delRows.Count;
                            using var seededKeyBatch = CreateKeyBatch(alloc, new[] { (firstDeletedKey * 100L, (string?)$"{pad}_{firstDeletedKey + 1}") });
                            var seededKey = new ColumnRowReference { referenceBatch = seededKeyBatch, RowIndex = 0 };
                            var afterDelOp = await tree.RMWNoResult(
                                seededKey,
                                default,
                                static (_, _, found) => found ? (default, GenericWriteOperation.Delete) : (default, GenericWriteOperation.None));
                            Assert.Equal(GenericWriteOperation.None, afterDelOp);
                        }
                        finally { db.Dispose(); }
                    }
                }

                await Task.WhenAll(prodTask, consumeTask);

                Assert.True(stage.InternalCascadesForTests > 0, "Expected per-stage height >= 2 internal cascades to execute.");
                Assert.True(upper.WriteAcquisitions > acqAfterSeed, $"Expected post-seed upper write acquisitions (> {acqAfterSeed}), got {upper.WriteAcquisitions}.");
                Assert.True(totalCanceledEmitted > 0, "Expected canceled rows (including cascade-canceled pairs) to be reported on chunkWriter.");
                Assert.Equal(0, stage.TotalStagedRows);
                Assert.Equal(0, stage.InFlightBytes);
                Assert.Equal(0, upper.ActiveReadersForTests);
                Assert.False(upper.WriterHeldForTests);

                var expectedNonZero = expected.Where(kv => kv.Value != 0).ToDictionary(kv => kv.Key, kv => kv.Value);
                Assert.Equal(expectedNonZero.Count, actual.Count);
                foreach (var kv in expectedNonZero)
                {
                    Assert.True(actual.TryGetValue(kv.Key, out int w), $"Missing key {kv.Key}");
                    Assert.Equal(kv.Value, w);
                }
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task MultiLevelCascading_TreeClearedBeforeCascade_FallsBackCleanlyWithExactParity()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_ml_shrink_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p")) });
                var mem = new StreamMemoryManager("ml_shrink");
                using var smMeter = new Meter($"sm_ml_shrink_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "ml_shrink",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("ml_shrink_op");
                var alloc = GlobalMemoryManager.Instance;
                var tree = await client.GetOrCreateTree(
                    "t",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        KeySerializer = new ColumnStoreSerializer(2, alloc),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = alloc,
                        UseByteBasedPageSizes = true
                    });

                var upper = new BEpsilonUpperLevelLock();
                var host = (IBPlusTreeUpperLevelGuardHost)tree;
                host.UpperLevelGuard = upper;

                var inserter = tree.CreateBulkInserter();
                string pad = new string('q', 96);
                long seedKey = 0;
                while (host.RoutingDepth < 3 && seedKey < 10_000)
                {
                    var rows = new List<(long, string?)>(64);
                    for (int i = 0; i < 64; i++) rows.Add((seedKey++ * 100L, $"{pad}_{seedKey}"));
                    var batch = CreateKeyBatch(alloc, rows);
                    try
                    {
                        var keys = new ColumnRowReference[rows.Count];
                        var vals = new int[rows.Count];
                        for (int i = 0; i < rows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                        await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally { batch.Dispose(); }
                }
                Assert.True(host.RoutingDepth >= 3);

                await using var stage = new BEpsilonTreeStage(
                    client,
                    alloc,
                    new List<int> { 0 },
                    2,
                    "ml_shrink",
                    keepZeroWeightTombstones: false,
                    alignChunksToKeyOrder: false,
                    rootFlushBytes: 16 * 1024,
                    l1FlushBytes: 8 * 1024,
                    globalMaxBufferedBytes: 64L * 1024 * 1024,
                    bufferPageTargetBytes: 4 * 1024,
                    scheduler: TaskScheduler.Default,
                    emitChunkRows: 64);
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)tree);
                stage.SetUpperLevelCascadeGuard(upper, host);
                stage.SetMultiLevelBufferingForTests(true);

                var expected = new Dictionary<long, int>();
                var batchRows = new List<(long Key, string Payload, int Weight)>(200);
                for (int i = 0; i < 200; i++)
                {
                    long k = i * 500L + 7;
                    batchRows.Add((k, $"{pad}_s_{i}", 1));
                    expected[k] = 1;
                }
                var wb = CreateWeightedKeyBatch(alloc, batchRows);
                wb.Rent(1);
                try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                finally { wb.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                await upper.EnterReadAsync();
                try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                finally { upper.ExitRead(); }
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, alloc, CancellationToken.None);

                // Clear the tree (Depth 3 -> Depth 0) BEFORE cascading the buffered height-2 buckets!
                await tree.Clear();
                Assert.Equal(0, host.RoutingDepth);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prodTask = stage.RunContinuousElevatorProducerAsync(ch.Writer, alloc, CancellationToken.None);
                var actual = new Dictionary<long, int>();
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null)
                    {
                        try
                        {
                            for (int r = 0; r < item.Chunk.Count; r++)
                            {
                                long k = item.Chunk.EventBatchData.Columns[0].GetValueAt(r, default).AsLong;
                                actual[k] = actual.GetValueOrDefault(k) + item.Chunk.Weights[r];
                            }
                        }
                        finally { item.Chunk.Return(); }
                    }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prodTask;

                Assert.Equal(expected.Count, actual.Count);
                foreach (var kv in expected)
                {
                    Assert.Equal(kv.Value, actual[kv.Key]);
                }
                Assert.Equal(0, stage.TotalStagedRows);
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public void TreeScaledDiskBudget_ScalesFromLiveTopology_ResetsAndIgnoresLifetimeChurn()
        {
            const long sixGb = 6144L * 1024 * 1024;
            const long twentyFourGb = 24L * 1024 * 1024 * 1024;
            var autoBuckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4L * 1024 * 1024,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: 240 * 1024);
            Assert.Equal(sixGb, autoBuckets.EffectiveMaxBufferedBytes);

            // Lifetime churn with no live buckets must never inflate the dynamic cap.
            autoBuckets.RecordDrainedLeafBytes(80L * 1024 * 1024 * 1024);
            Assert.Equal(sixGb, autoBuckets.EffectiveMaxBufferedBytes);

            // Live internal topology scales past 16 GiB (128 live L2 -> 24 GiB) up to the 256 GiB dynamic ceiling.
            var alloc = GlobalMemoryManager.Instance;
            var wb = CreateWeightedKeyBatch(alloc, Enumerable.Range(0, 128).Select(i => ((long)i, $"p_{i}", 1)).ToList());
            wb.Rent(1);
            var foldedIdx = new PrimitiveList<int>(alloc, 128);
            var foldedW = new PrimitiveList<int>(alloc, 128);
            for (int i = 0; i < 128; i++) { foldedIdx.Add(i); foldedW.Add(1); }
            using var entry = new BEpsilonIncomingBatch(wb, wb.EventBatchData, foldedIdx, foldedW, 128, 128 * 64);
            var slices = new List<BEpsilonMemSlice> { new(entry, 0, 128) };
            var routed = Enumerable.Range(0, 128).Select(i => (0, (long)(1000 + i), -1L, i, 1)).ToList();
            var spillWork = new List<BEpsilonSpillWorkItem>();
            autoBuckets.PrepareChildSpillWorkForCascade(
                slices,
                routed,
                Enumerable.Range(0, 128).Select(i => (long)(1000 + i)).ToList(),
                parentId: 1,
                childHeight: 2,
                totalRoutedBytes: 128 * 64,
                spillWork,
                out _);
            Assert.Equal(twentyFourGb, autoBuckets.EffectiveMaxBufferedBytes);

            autoBuckets.ResetForNextWatermark();
            Assert.Equal(sixGb, autoBuckets.EffectiveMaxBufferedBytes);

            // Explicit cap must always stay pinned regardless of live topology or drained bytes.
            const long explicitCap = 512L * 1024 * 1024;
            var cappedBuckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4L * 1024 * 1024,
                globalMaxBufferedBytes: explicitCap,
                bufferPageTargetBytes: 240 * 1024);
            cappedBuckets.RecordDrainedLeafBytes(8L * 1024 * 1024 * 1024);
            Assert.Equal(explicitCap, cappedBuckets.EffectiveMaxBufferedBytes);
        }

        [Fact]
        public async Task StreamMergeMemoryBudget_CapsAcross100ConcurrentOperators_AndRespectsMaxProcessMemory()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_merge_budget_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p")) });
                var mem = new StreamMemoryManager("merge_budget");
                using var smMeter = new Meter($"sm_merge_budget_{Guid.NewGuid():N}");
                const long maxProcessMem = 512L * 1024 * 1024; // 512 MB -> 12.5% = 64 MB shared stream merge budget
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        MaxProcessMemory = maxProcessMem,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "merge_budget",
                    mem);
                await sm.InitializeAsync();

                var clients = Enumerable.Range(0, 100)
                    .Select(i => (IStreamMergeMemoryBudget)sm.GetOrCreateClient($"op_{i}"))
                    .ToArray();

                Assert.Equal(maxProcessMem / 8, clients[0].MergeMemoryBudgetBytes);

                // All 100 operators simultaneously try to acquire 16 MB: at most 4 (64 MB total) can succeed.
                const long req = 16L * 1024 * 1024;
                int granted = 0;
                var held = new int[100];
                Parallel.For(0, 100, i =>
                {
                    if (clients[i].TryAcquireMergeMemory(req))
                    {
                        Interlocked.Increment(ref granted);
                        held[i] = 1;
                    }
                });

                Assert.Equal(4, granted);
                Assert.Equal(64L * 1024 * 1024, clients[0].MergeMemoryInUseBytes);

                for (int i = 0; i < 100; i++)
                {
                    if (held[i] == 1)
                    {
                        clients[i].ReleaseMergeMemory(req);
                    }
                }
                Assert.Equal(0, clients[0].MergeMemoryInUseBytes);

                // Without MaxProcessMemory, budget scales from excess cache headroom above MinCachePageCount (25%, max 256 MB):
                // small cache near MinCachePageCount rejects large single-pass bursts instead of overshooting cache RAM.
                using var smallStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p_small")) });
                using var smallMeter = new Meter($"sm_merge_small_{Guid.NewGuid():N}");
                using var smallSm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = smallStorage,
                        CachePageCount = 1_500,
                        MinCachePageCount = 1_000,
                        DefaultBPlusTreePageSizeBytes = 32 * 1024,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp_small") }
                    },
                    NullLoggerFactory.Instance,
                    smallMeter,
                    "merge_small",
                    new StreamMemoryManager("merge_small"));
                await smallSm.InitializeAsync();
                var smallClient = (IStreamMergeMemoryBudget)smallSm.GetOrCreateClient("op_small");
                Assert.Equal(125L * 32 * 1024, smallClient.MergeMemoryBudgetBytes); // 4 MB
                Assert.False(smallClient.TryAcquireMergeMemory(32L * 1024 * 1024));
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public void DetachInternalAndRouteChildren_MustNotOrphanCommittedPagesOnHeight2Bucket()
        {
            var alloc = GlobalMemoryManager.Instance;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4 * 1024,
                globalMaxBufferedBytes: 64L * 1024 * 1024,
                bufferPageTargetBytes: 4 * 1024);

            // Simulate Stage 1 attaching slices to height-2 bucket 100 while Stage 2 concurrently
            // commits disk pages to the same bucket 100 before Stage 1 calls DetachInternalAndRouteChildren.
            var wb = CreateWeightedKeyBatch(alloc, new[] { (10L, "a", 1), (20L, "b", 1) });
            wb.Rent(1);
            var foldedIdx = new PrimitiveList<int>(alloc, 2);
            var foldedW = new PrimitiveList<int>(alloc, 2);
            foldedIdx.Add(0);
            foldedIdx.Add(1);
            foldedW.Add(1);
            foldedW.Add(1);
            var entry = new BEpsilonIncomingBatch(wb, wb.EventBatchData, foldedIdx, foldedW, 2, 128);
            try
            {
                var slices = new List<BEpsilonMemSlice> { new BEpsilonMemSlice(entry, 0, 2) };
                var routed = new List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)>
                {
                    (0, 100L, -1L, 0, 2)
                };
                var frontier = new List<BEpsilonBucket>();
                var frontierSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, routed, parentId: 1L, childHeight: 2, frontier, frontierSet);
                Assert.Single(frontier);
                var height2Bucket = frontier[0];

                // Stage 2 commits a disk page into height2Bucket while Stage 1 is routing height2Bucket's MemSlices.
                var cascadeWork = new List<BEpsilonSpillWorkItem>
                {
                    new BEpsilonSpillWorkItem(height2Bucket, new List<BEpsilonMemSlice>(), 0, 10)
                };
                var committedPages = new[] { new List<BEpsilonBufferPageRef> { new BEpsilonBufferPageRef(999L, 0) } };
                buckets.CommitSpilledPages(cascadeWork, committedPages, new long[] { 0 }, new long[] { 4096 }, isFinalWatermarkFlush: false);
                Assert.Single(height2Bucket.Pages);

                // Stage 1 finishes routing height2Bucket and calls DetachInternalAndRouteChildren.
                var childRouted = new List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)>
                {
                    (0, 200L, -1L, 0, 2)
                };
                var orderedGroupIds = new List<long>();
                buckets.DetachInternalAndRouteChildren(
                    height2Bucket,
                    childRouted,
                    new List<long> { 200L },
                    resolvedParentId: 100L,
                    childHeight: 1,
                    nextFrontier: null,
                    nextFrontierSet: null,
                    orderedGroupIdsOut: orderedGroupIds);

                // Under watermark flush, the committed page 999 on height-2 bucket 100 must still be drainable!
                buckets.MarkDrainingToWatermark();
                var stolen = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(stolen);
                Assert.Contains(stolen!.Pages, p => p.PageId == 999L);
            }
            finally
            {
                entry.Dispose();
            }
        }

        private sealed class UnannotatedBoundaryComparer : IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer>
        {
            public void FindBoundriesForSingleBatch(
                in ColumnRowReference repKey,
                ReadOnlySpan<int> sortedLookup,
                in ColumnKeyStorageContainer keyContainer,
                Span<int> lowerBounds,
                Span<int> upperBounds,
                Span<int> lookupBuffer)
            {
            }
        }

        [Fact]
        public void SupportsConcurrentRouting_DefaultsToFalseForUnannotatedComparers()
        {
            IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer> comparer = new UnannotatedBoundaryComparer();
            Assert.False(comparer.SupportsConcurrentRouting);
        }

        [Fact]
        public async Task UpperLevelGuard_CountBasedGenericWrite_AcquiresAndReleasesOnSplitAndMerge_AndSurvivesGuardSwap()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_count_guard_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p")) });
                var mem = new StreamMemoryManager("count_guard");
                using var smMeter = new Meter($"sm_count_guard_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 512,
                        MinCachePageCount = 64,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "count_guard",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("count_tree");

                var tree = await client.GetOrCreateTree("t_count", new BPlusTreeOptions<long, long, ListKeyContainer<long>, ListValueContainer<long>>
                {
                    Comparer = new BPlusTreeListComparer<long>(Comparer<long>.Default),
                    KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                    ValueSerializer = new ValueListSerializer<long>(new LongSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    BucketSize = 8,
                    UseByteBasedPageSizes = false
                });

                var host = (IBPlusTreeUpperLevelGuardHost)tree;
                var guard1 = new BEpsilonUpperLevelLock();
                host.UpperLevelGuard = guard1;

                // Trigger count-based internal splits (depth >= 2) and verify guard acquires & releases cleanly.
                for (long i = 0; i < 200; i++)
                {
                    await tree.Upsert(i, i * 10);
                }
                Assert.True(guard1.WriteAcquisitions > 0, "Count-based internal splits must acquire guard1.");
                Assert.False(guard1.WriterHeldForTests);

                // Delete most keys to trigger count-based internal merges and root shrink.
                long acqBeforeDeletes = guard1.WriteAcquisitions;
                for (long i = 0; i < 195; i++)
                {
                    await tree.Delete(i);
                }
                Assert.True(guard1.WriteAcquisitions > acqBeforeDeletes, "Count-based internal merges/root shrink must acquire guard1.");
                Assert.False(guard1.WriterHeldForTests);

                // Nulling UpperLevelGuard while write is parked waiting for a reader must still release guard1.
                for (long i = 0; i < 200; i++)
                {
                    await tree.Upsert(i, i);
                }
                await guard1.EnterReadAsync();
                var writeTask = Task.Run(async () =>
                {
                    for (long i = 200; i < 400; i++)
                    {
                        await tree.Upsert(i, i);
                    }
                });
                var deadline = System.Diagnostics.Stopwatch.GetTimestamp() + System.Diagnostics.Stopwatch.Frequency * 5;
                while (guard1.WritersWaitingForTests == 0 && !writeTask.IsCompleted && System.Diagnostics.Stopwatch.GetTimestamp() < deadline)
                {
                    await Task.Yield();
                }
                Assert.True(guard1.WritersWaitingForTests > 0, "Writer must park on guard1 before swapping UpperLevelGuard to null.");
                // Swap guard to null while writer is parked waiting on guard1.
                host.UpperLevelGuard = null;
                guard1.ExitRead();
                await writeTask.WaitAsync(Timeout);
                Assert.False(guard1.WriterHeldForTests);
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task ProductionMergeBudget_RealPreparedMerge_ReleasesLeaseOnCompletionAndCancellation()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_prod_lease_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p")) });
                var mem = new StreamMemoryManager("prod_lease");
                using var smMeter = new Meter($"sm_prod_lease_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 20_000,
                        MinCachePageCount = 1_000,
                        DefaultBPlusTreePageSizeBytes = 32 * 1024,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "prod_lease",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("prod_lease_op");
                var budget = (IStreamMergeMemoryBudget)client;
                var alloc = GlobalMemoryManager.Instance;

                var stage = new BEpsilonTreeStage(
                    client,
                    alloc,
                    new List<int> { 0, 1 },
                    2,
                    "prod_lease",
                    keepZeroWeightTombstones: false,
                    alignChunksToKeyOrder: false,
                    rootFlushBytes: 256 * 1024,
                    l1FlushBytes: 32L * 1024 * 1024,
                    globalMaxBufferedBytes: 64L * 1024 * 1024,
                    bufferPageTargetBytes: 128 * 1024,
                    scheduler: TaskScheduler.Default,
                    emitChunkRows: 512);

                // Seed a Depth-2 tree so RoutePlanAsync routes all 40 flushes into ONE single L1 bucket (>32 pages, >4 MB).
                var routerTree = await client.GetOrCreateTree(
                    "prod_lease_router",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        KeySerializer = new ColumnStoreSerializer(2, alloc),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = alloc,
                        PageSizeBytes = 1024,
                        UseByteBasedPageSizes = true
                    });
                var inserter = routerTree.CreateBulkInserter();
                string seedPad = new string('z', 200);
                for (int b = 0; b < 40 && ((IBPlusTreeUpperLevelGuardHost)routerTree).RoutingDepth < 2; b++)
                {
                    var seedRows = Enumerable.Range(0, 64).Select(r => ((long)((b * 64 + r) * 1_000_000L), (string?)$"{seedPad}_{b}_{r}")).ToList();
                    var sb = CreateKeyBatch(alloc, seedRows);
                    try
                    {
                        var keys = new ColumnRowReference[seedRows.Count];
                        var vals = new int[seedRows.Count];
                        for (int i = 0; i < seedRows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = sb, RowIndex = i }; vals[i] = 1; }
                        await inserter.ApplyBatch(keys, vals, seedRows.Count, new UpsertDeleteMutator(), sb.GetByteSize() + seedRows.Count * sizeof(int));
                    }
                    finally { sb.Dispose(); }
                }
                Assert.True(((IBPlusTreeUpperLevelGuardHost)routerTree).RoutingDepth >= 2);
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)routerTree);

                string pad = new string('x', 200);
                async Task StageSingleLargeBucketAsync(int baseOffset)
                {
                    // All keys are in [0..500_000), so every flush routes to the leftmost L1 child bucket.
                    // 40 flushes x ~140 KB = ~5.6 MB and >= 40 pages (>32 pages and >4 MB baseDirectBytes).
                    for (int p = 0; p < 40; p++)
                    {
                        var rows = Enumerable.Range(0, 600).Select(r => ((long)(baseOffset + p * 600 + r), $"{pad}_{p}_{r}", 1)).ToList();
                        var wb = CreateWeightedKeyBatch(alloc, rows);
                        wb.Rent(1);
                        try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                        finally { wb.Return(); }
                        var plan = stage.DetachLiveBatchesToPlan();
                        plan = await stage.RoutePlanAsync(plan, CancellationToken.None);
                        Assert.False(plan.DirectLeafFallback);
                        await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: p == 39, alloc, CancellationToken.None);
                    }
                }

                // 1. Normal completion: must observe a real merge lease (> 0) and release to 0 on completion.
                await StageSingleLargeBucketAsync(0);
                var chComplete = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prodComplete = stage.RunContinuousElevatorProducerAsync(chComplete.Writer, alloc, CancellationToken.None);
                bool sawLeaseOnComplete = false;
                long drainedCompleteRows = 0;
                await foreach (var item in chComplete.Reader.ReadAllAsync())
                {
                    sawLeaseOnComplete |= budget.MergeMemoryInUseBytes > 0;
                    if (item.Chunk != null)
                    {
                        drainedCompleteRows += item.Chunk.Count;
                        item.Chunk.Return();
                    }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prodComplete;
                Assert.True(sawLeaseOnComplete, "Normal completion must observe a real merge lease from PrepareBucketAsync.");
                Assert.Equal(40 * 600, drainedCompleteRows);
                Assert.Equal(0, budget.MergeMemoryInUseBytes);
                Assert.Equal(0, stage.InFlightBytes);
                stage.ResetForNextWatermark();

                // 2. Mid-drain cancellation: must observe a real merge lease (> 0) and release to 0 on cancellation.
                await StageSingleLargeBucketAsync(100_000);
                using var cts = new CancellationTokenSource();
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prodTask = stage.RunContinuousElevatorProducerAsync(ch.Writer, alloc, cts.Token);
                int chunksRead = 0;
                bool sawMergeLease = false;
                try
                {
                    await foreach (var item in ch.Reader.ReadAllAsync())
                    {
                        sawMergeLease |= budget.MergeMemoryInUseBytes > 0;
                        item.Chunk?.Return();
                        if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                        if (++chunksRead == 2)
                        {
                            cts.Cancel();
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                }
                try { await prodTask; } catch (OperationCanceledException) { }

                Assert.True(sawMergeLease, "The production lease test must observe a real merge lease before asserting its release.");
                Assert.Equal(0, budget.MergeMemoryInUseBytes);
                Assert.Equal(0, stage.InFlightBytes);
                await stage.ClearOnAbortAsync();

                // 3. Budget-exhausted competing fallback: external holder saturates budget, stage falls back to Pass-1 streaming cleanly.
                long fullBudget = budget.MergeMemoryBudgetBytes;
                Assert.True(budget.TryAcquireMergeMemory(fullBudget));
                try
                {
                    await StageSingleLargeBucketAsync(200_000);
                    var chFallback = BEpsilonTreeStage.CreateContinuousChunkChannel();
                    var prodFallback = stage.RunContinuousElevatorProducerAsync(chFallback.Writer, alloc, CancellationToken.None);
                    long fallbackRows = 0;
                    await foreach (var item in chFallback.Reader.ReadAllAsync())
                    {
                        if (item.Chunk != null)
                        {
                            fallbackRows += item.Chunk.Count;
                            item.Chunk.Return();
                        }
                        if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                    }
                    await prodFallback;
                    Assert.Equal(40 * 600, fallbackRows);
                    Assert.Equal(fullBudget, budget.MergeMemoryInUseBytes);
                    Assert.Equal(0, stage.InFlightBytes);
                }
                finally
                {
                    budget.ReleaseMergeMemory(fullBudget);
                }
                Assert.Equal(0, budget.MergeMemoryInUseBytes);
                await stage.ClearOnAbortAsync();
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public void SelectiveProbeBarrier_StealsOverlappingInternalBucketWithoutFullFlush()
        {
            var alloc = GlobalMemoryManager.Instance;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4 * 1024,
                globalMaxBufferedBytes: 64L * 1024 * 1024,
                bufferPageTargetBytes: 4 * 1024,
                trackKeyBounds: true);

            // Populate 5 distinct height-2 buckets with disjoint key ranges so 1 overlap is < 25% of 5.
            var wb = CreateWeightedKeyBatch(alloc, Enumerable.Range(0, 5).Select(i => ((long)(i * 100), $"k_{i}", 1)).ToList());
            wb.Rent(1);
            var foldedIdx = new PrimitiveList<int>(alloc, 5);
            var foldedW = new PrimitiveList<int>(alloc, 5);
            for (int i = 0; i < 5; i++) { foldedIdx.Add(i); foldedW.Add(1); }
            using var entry = new BEpsilonIncomingBatch(wb, wb.EventBatchData, foldedIdx, foldedW, 5, 5 * 64);

            var slices = new List<BEpsilonMemSlice> { new(entry, 0, 5) };
            var routed = Enumerable.Range(0, 5).Select(i => (0, (long)(100 + i), -1L, i, 1)).ToList();
            var spillWork = new List<BEpsilonSpillWorkItem>();
            buckets.PrepareChildSpillWorkForCascade(
                slices,
                routed,
                Enumerable.Range(0, 5).Select(i => (long)(100 + i)).ToList(),
                parentId: 1,
                childHeight: 2,
                totalRoutedBytes: 5 * 64,
                spillWork,
                out _);
            var pages = spillWork.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(500 + idx, 0) }).ToArray();
            var minKeys = spillWork.Select((_, idx) => (IDataValue[]?)new IDataValue[] { new Int64Value(idx * 100) }).ToArray();
            var maxKeys = spillWork.Select((_, idx) => (IDataValue[]?)new IDataValue[] { new Int64Value(idx * 100 + 50) }).ToArray();
            buckets.CommitSpilledPages(spillWork, pages, new long[spillWork.Count], spillWork.Select(_ => 1024L).ToArray(), false, minKeys, maxKeys);

            // Probe overlaps only bucket 1 (key 120): must selectively steal ONLY bucket 1 without forcing full flush.
            var probeCol = Column.Create(alloc);
            probeCol.Add(new Int64Value(120));
            using var probeBatch = new EventBatchData(new IColumn[] { probeCol });
            var stolen = new List<BEpsilonWorkItem>();
            bool stole = buckets.TryStealOverlappingBuckets(
                probeBatch,
                new[] { 0 },
                new[] { 0 },
                new DataValueContainer(),
                stolen,
                out bool shouldFullFlush,
                out var waitTask);

            Assert.Null(waitTask);
            Assert.False(shouldFullFlush);
            Assert.True(stole);
            var stolenItem = Assert.Single(stolen);
            Assert.Equal(501L, Assert.Single(stolenItem.Pages).PageId);
            Assert.Equal(4, buckets.BucketCountForTests);
            buckets.ReleaseInFlightBytes(stolenItem.ByteSize, stolenItem);
        }

        [Fact]
        public void SelectiveProbeBarrier_InFlightCascadePendingSpillOnDisjointBucket_DoesNotForceFullFlush()
        {
            var alloc = GlobalMemoryManager.Instance;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4 * 1024,
                globalMaxBufferedBytes: 64L * 1024 * 1024,
                bufferPageTargetBytes: 4 * 1024,
                trackKeyBounds: true);

            // Create 5 distinct height-2 buckets [0..50]..[400..450] + 1 height-3 cascade bucket [900..950].
            var wb = CreateWeightedKeyBatch(alloc, Enumerable.Range(0, 6).Select(i => ((long)(i * 100), $"k_{i}", 1)).ToList());
            wb.Rent(1);
            var foldedIdx = new PrimitiveList<int>(alloc, 6);
            var foldedW = new PrimitiveList<int>(alloc, 6);
            for (int i = 0; i < 6; i++) { foldedIdx.Add(i); foldedW.Add(1); }
            using var entry = new BEpsilonIncomingBatch(wb, wb.EventBatchData, foldedIdx, foldedW, 6, 6 * 64);

            var bSlices = new List<BEpsilonMemSlice> { new(entry, 0, 5) };
            var bRouted = Enumerable.Range(0, 5).Select(i => (0, (long)(100 + i), -1L, i, 1)).ToList();
            var bWork = new List<BEpsilonSpillWorkItem>();
            buckets.PrepareChildSpillWorkForCascade(bSlices, bRouted, Enumerable.Range(0, 5).Select(i => (long)(100 + i)).ToList(), 1, 2, 5 * 64, bWork, out _);
            var bPages = bWork.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(500 + idx, 0) }).ToArray();
            var bMin = bWork.Select((_, idx) => (IDataValue[]?)new IDataValue[] { new Int64Value(idx * 100) }).ToArray();
            var bMax = bWork.Select((_, idx) => (IDataValue[]?)new IDataValue[] { new Int64Value(idx * 100 + 50) }).ToArray();
            buckets.CommitSpilledPages(bWork, bPages, new long[5], bWork.Select(_ => 1024L).ToArray(), false, bMin, bMax);

            // Stage & take a disjoint height-3 cascade bucket [900..950] so it is in flight.
            var h3Slices = new List<BEpsilonMemSlice> { new(entry, 5, 1) };
            var h3Routed = new List<(int, long, long, int, int)> { (0, 900L, -1L, 0, 1) };
            var h3Work = new List<BEpsilonSpillWorkItem>();
            buckets.PrepareChildSpillWorkForCascade(h3Slices, h3Routed, new List<long> { 900L }, 1, 3, 64, h3Work, out _);
            buckets.CommitSpilledPages(
                h3Work,
                new[] { new List<BEpsilonBufferPageRef> { new(999L, 0) } },
                new long[] { 0 },
                new long[] { 1024L },
                false,
                new IDataValue[]?[] { new IDataValue[] { new Int64Value(900) } },
                new IDataValue[]?[] { new IDataValue[] { new Int64Value(950) } });

            buckets.MarkDrainingToWatermark();
            var inFlightCascade = buckets.TryTakeNextBucketImmediate();
            Assert.NotNull(inFlightCascade);
            Assert.Equal(3, inFlightCascade!.HeightAboveLeaves);

            // While that cascade [900..950] is in flight, it prepares a pending cascade spill into a disjoint child bucket (901).
            var pendingChildWork = new List<BEpsilonSpillWorkItem>();
            buckets.PrepareChildSpillWorkForCascade(h3Slices, new List<(int, long, long, int, int)> { (0, 901L, -1L, 0, 1) }, new List<long> { 901L }, 900L, 2, 64, pendingChildWork, out long pb);

            // Probe for key 120 (overlaps ONLY bucket 101, completely disjoint from [900..950]):
            // must selectively steal bucket 101 without setting shouldFullFlush = true!
            var probeCol = Column.Create(alloc);
            probeCol.Add(new Int64Value(120));
            using var probeBatch = new EventBatchData(new IColumn[] { probeCol });
            var stolen = new List<BEpsilonWorkItem>();
            bool stole = buckets.TryStealOverlappingBuckets(
                probeBatch,
                new[] { 0 },
                new[] { 0 },
                new DataValueContainer(),
                stolen,
                out bool shouldFullFlush,
                out var waitTask);

            Assert.Null(waitTask);
            Assert.False(shouldFullFlush);
            Assert.True(stole);
            var stolenItem = Assert.Single(stolen);
            Assert.Equal(501L, Assert.Single(stolenItem.Pages).PageId);

            // Opposite direction 1: a probe overlapping the in-flight cascade [900..950] MUST wait (not steal).
            var overlapCol = Column.Create(alloc);
            overlapCol.Add(new Int64Value(925));
            using var overlapBatch = new EventBatchData(new IColumn[] { overlapCol });
            var overlapStolen = new List<BEpsilonWorkItem>();
            bool overlapStole = buckets.TryStealOverlappingBuckets(
                overlapBatch,
                new[] { 0 },
                new[] { 0 },
                new DataValueContainer(),
                overlapStolen,
                out bool overlapFullFlush,
                out var overlapWaitTask);

            Assert.False(overlapStole);
            Assert.False(overlapFullFlush);
            Assert.NotNull(overlapWaitTask);
            Assert.False(overlapWaitTask!.IsCompleted);
            Assert.Empty(overlapStolen);

            buckets.RollbackPendingSpillBytes(pb, pendingChildWork);
            buckets.ReleaseInFlightBytes(stolenItem.ByteSize, stolenItem);
            buckets.ReleaseInFlightBytes(inFlightCascade.ByteSize, inFlightCascade);
            Assert.True(overlapWaitTask.IsCompletedSuccessfully);

            // Opposite direction 2: a foreground (non-cascade) pending spill on a bucket MUST force a full flush.
            var fgSlices = new List<BEpsilonMemSlice> { new(entry, 2, 1) };
            var fgRouted = new List<(int, long, long, int, int)> { (0, 102L, -1L, 0, 1) };
            buckets.AttachRoutedInternalSlices(fgSlices, fgRouted, 1L, 2, new List<BEpsilonBucket>(), new HashSet<long>());
            var fgSpillWork = new List<BEpsilonSpillWorkItem>();
            buckets.RefreshOrderAndDetachSpillWork(new List<long>(), fgSpillWork, out long fgPendingBytes);
            Assert.NotEmpty(fgSpillWork);

            var fgStolen = new List<BEpsilonWorkItem>();
            bool fgStole = buckets.TryStealOverlappingBuckets(
                probeBatch,
                new[] { 0 },
                new[] { 0 },
                new DataValueContainer(),
                fgStolen,
                out bool fgFullFlush,
                out var fgWaitTask);

            Assert.False(fgStole);
            Assert.True(fgFullFlush);
            Assert.Null(fgWaitTask);
            Assert.Empty(fgStolen);

            buckets.RollbackPendingSpillBytes(fgPendingBytes, fgSpillWork);
        }

        [Fact]
        public void CommitSpilledPages_IdentityAwareWhenBucketDetachedAndReplaced_DoesNotOrphanPages()
        {
            var alloc = GlobalMemoryManager.Instance;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4 * 1024,
                globalMaxBufferedBytes: 64L * 1024 * 1024,
                bufferPageTargetBytes: 4 * 1024);

            var wb = CreateWeightedKeyBatch(alloc, new[] { (1L, "a", 1), (2L, "b", 1) });
            wb.Rent(1);
            var foldedIdx = new PrimitiveList<int>(alloc, 2);
            var foldedW = new PrimitiveList<int>(alloc, 2);
            foldedIdx.Add(0); foldedIdx.Add(1);
            foldedW.Add(1); foldedW.Add(1);
            using var entry = new BEpsilonIncomingBatch(wb, wb.EventBatchData, foldedIdx, foldedW, 2, 128);

            // Create bucket 100 (instance A) via PrepareChildSpillWorkForCascade, then remove A via Rollback
            // and create a new bucket 100 (instance B) before committing A's work item.
            var slices = new List<BEpsilonMemSlice> { new(entry, 0, 2) };
            var routed = new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 2) };
            var workA = new List<BEpsilonSpillWorkItem>();
            buckets.PrepareChildSpillWorkForCascade(slices, routed, new List<long> { 100L }, 1, 2, 128, workA, out long pbA);
            var instanceA = workA[0].Target;
            buckets.RollbackPendingSpillBytes(pbA, workA);

            // Recreate bucket 100 as a distinct instance B.
            var workB = new List<BEpsilonSpillWorkItem>();
            buckets.PrepareChildSpillWorkForCascade(slices, routed, new List<long> { 100L }, 1, 2, 128, workB, out _);
            var instanceB = workB[0].Target;
            Assert.NotSame(instanceA, instanceB);

            // Commit pages targeting stale instanceA: identity-aware commit must merge page 777 into active instanceB.
            var staleWork = new List<BEpsilonSpillWorkItem> { new(instanceA, new List<BEpsilonMemSlice>(), 0, 2, fromCascade: true) };
            buckets.CommitSpilledPages(staleWork, new[] { new List<BEpsilonBufferPageRef> { new(777L, 0) } }, new long[] { 0 }, new long[] { 1024L }, false);
            buckets.CommitSpilledPages(workB, new[] { new List<BEpsilonBufferPageRef> { new(888L, 0) } }, new long[] { 0 }, new long[] { 1024L }, true);

            var taken = buckets.TryTakeNextBucketImmediate();
            Assert.NotNull(taken);
            Assert.Contains(taken!.Pages, p => p.PageId == 777L);
            Assert.Contains(taken.Pages, p => p.PageId == 888L);
        }

        private sealed class SyntheticDepth3GateRouter :
            IBPlusTreeKeyRouter<ColumnRowReference>,
            IBPlusTreeUpperLevelGuardHost
        {
            public int RootChildCount { get; set; }
            public int RoutingDepth => 3;
            public bool SupportsConcurrentRouting => true;
            public IBPlusTreeUpperLevelGuard? UpperLevelGuard { get; set; }

            public bool TryRouteSingleLevelBatchFromCache(
                long nodeId,
                ReadOnlySpan<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren,
                out long resolvedNodeId,
                out int depth,
                out int childCount,
                out long missingPageId)
            {
                outputSlices.Clear();
                orderedChildren?.Clear();
                missingPageId = -1;
                if (nodeId < 0)
                {
                    resolvedNodeId = 1;
                    depth = 3;
                    childCount = RootChildCount;
                    for (int c = 0; c < RootChildCount; c++) orderedChildren?.Add(100 + c);
                    for (int s = 0; s < inputSlices.Length; s++)
                    {
                        outputSlices.Add((s, 100 + (s % RootChildCount), -1, 0, inputSlices[s].Length));
                    }
                    return true;
                }
                // Height-2 node -> 2 L1 children.
                resolvedNodeId = nodeId;
                depth = 2;
                childCount = 2;
                long c0 = nodeId * 10 + 1;
                long c1 = nodeId * 10 + 2;
                orderedChildren?.Add(c0);
                orderedChildren?.Add(c1);
                for (int s = 0; s < inputSlices.Length; s++)
                {
                    outputSlices.Add((s, c0, -1, 0, inputSlices[s].Length));
                }
                return true;
            }

            public ValueTask WarmRoutingNodeAsync(long pageId) => ValueTask.CompletedTask;

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                TryRouteSingleLevelBatchFromCache(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int childCount, out _);
                return ValueTask.FromResult((resolved, depth, childCount));
            }
        }

        [Fact]
        public async Task MultiLevelCascading_Natural32ChildGate_ActivatesWithoutTestOverride()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_nat_gate_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                });
                var mem = new StreamMemoryManager("nat_gate");
                using var smMeter = new Meter($"sm_nat_gate_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "nat_gate",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("nat_gate_op");
                var alloc = GlobalMemoryManager.Instance;

                var upper = new BEpsilonUpperLevelLock();
                var router = new SyntheticDepth3GateRouter { RootChildCount = 31, UpperLevelGuard = upper };

                await using var stage = new BEpsilonTreeStage(
                    client, alloc, new List<int> { 0 }, 2, "nat_gate",
                    keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                    rootFlushBytes: 16 * 1024, l1FlushBytes: 8 * 1024,
                    globalMaxBufferedBytes: 64L * 1024 * 1024, bufferPageTargetBytes: 4 * 1024,
                    scheduler: TaskScheduler.Default, emitChunkRows: 64);
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upper, router);
                // NOTE: Deliberately do NOT call stage.SetMultiLevelBufferingForTests(true)!

                async Task<long> StageAndDrainAsync(int batchCount)
                {
                    long emitted = 0;
                    for (int b = 0; b < batchCount; b++)
                    {
                        var rows = Enumerable.Range(0, 64).Select(i => ((long)(b * 1000 + i), $"p_{b}_{i}", 1)).ToList();
                        var wb = CreateWeightedKeyBatch(alloc, rows);
                        wb.Rent(1);
                        try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                        finally { wb.Return(); }
                        var plan = stage.DetachLiveBatchesToPlan();
                        await upper.EnterReadAsync();
                        try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                        finally { upper.ExitRead(); }
                        await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: b == batchCount - 1, alloc, CancellationToken.None);
                    }
                    var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                    var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, alloc, CancellationToken.None);
                    await foreach (var item in ch.Reader.ReadAllAsync())
                    {
                        if (item.Chunk != null) { emitted += item.Chunk.Count; item.Chunk.Return(); }
                        if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                    }
                    await prod;
                    stage.ResetForNextWatermark();
                    return emitted;
                }

                // Exact boundary check: 31 root children stays flat (0 internal cascades).
                long phase1Rows = await StageAndDrainAsync(4);
                Assert.Equal(4 * 64, phase1Rows);
                Assert.Equal(0, stage.InternalCascadesForTests);

                // Crossing to 32 root children activates true multi-level buffering naturally without test overrides!
                router.RootChildCount = 32;
                long phase2Rows = await StageAndDrainAsync(4);
                Assert.Equal(4 * 64, phase2Rows);
                Assert.True(stage.InternalCascadesForTests > 0, "Natural >= 32 root-child gate must trigger multi-level internal cascades without test overrides.");
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task WarmRoutingNodeAsync_DeletedCheckpointedNode_IsNotReadmittedToCache()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_warm_del_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                });
                var mem = new StreamMemoryManager("warm_del");
                using var smMeter = new Meter($"sm_warm_del_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "warm_del",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("warm_del_op");
                var alloc = GlobalMemoryManager.Instance;
                var tree = await client.GetOrCreateTree(
                    "t_warm_del",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        KeySerializer = new ColumnStoreSerializer(2, alloc),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = alloc,
                        UseByteBasedPageSizes = true
                    });

                var host = (IBPlusTreeUpperLevelGuardHost)tree;
                var router = (IBPlusTreeKeyRouter<ColumnRowReference>)tree;
                var inserter = tree.CreateBulkInserter();
                string pad = new string('w', 96);
                var seeded = new List<(long Key, string? Payload)>();
                long seedKey = 0;
                while (host.RoutingDepth < 3 && seedKey < 10_000)
                {
                    var rows = new List<(long, string?)>(64);
                    for (int i = 0; i < 64; i++)
                    {
                        long k = seedKey++ * 100L;
                        string p = $"{pad}_{seedKey}";
                        rows.Add((k, p));
                        seeded.Add((k, p));
                    }
                    var batch = CreateKeyBatch(alloc, rows);
                    try
                    {
                        var keys = new ColumnRowReference[rows.Count];
                        var vals = new int[rows.Count];
                        for (int i = 0; i < rows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                        await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally { batch.Dispose(); }
                }
                Assert.True(host.RoutingDepth >= 3);

                // Ensure root has >= 3 height-2 children so deleting the rightmost subtree preserves Depth >= 2.
                var probe = CreateKeyBatch(alloc, new[] { (0L, (string?)"a") });
                var orderedChildren = new List<long>();
                try
                {
                    var indices = new[] { 0 };
                    byte[] idxBytes = MemoryMarshal.AsBytes(indices.AsSpan()).ToArray();
                    while (orderedChildren.Count < 3 && seedKey < 20_000)
                    {
                        var rows = new List<(long, string?)>(64);
                        for (int i = 0; i < 64; i++)
                        {
                            long k = seedKey++ * 100L;
                            string p = $"{pad}_{seedKey}";
                            rows.Add((k, p));
                            seeded.Add((k, p));
                        }
                        var batch = CreateKeyBatch(alloc, rows);
                        try
                        {
                            var keys = new ColumnRowReference[rows.Count];
                            var vals = new int[rows.Count];
                            for (int i = 0; i < rows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                            await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                        }
                        finally { batch.Dispose(); }

                        orderedChildren.Clear();
                        await router.RouteSingleLevelBatchAsync(
                            -1,
                            new[] { (new ColumnRowReference { referenceBatch = probe, RowIndex = 0 }, (ReadOnlyMemory<byte>)idxBytes, 0, 1) },
                            new List<(int, long, long, int, int)>(),
                            orderedChildren);
                    }
                }
                finally { probe.Dispose(); }

                Assert.True(host.RoutingDepth >= 3);
                Assert.True(orderedChildren.Count >= 3, $"Expected >= 3 height-2 children, got {orderedChildren.Count}");

                // Checkpoint so all internal nodes exist in persistent storage.
                await tree.Commit();
                await sm.CheckpointAsync();

                long checkpointedChildId = orderedChildren[orderedChildren.Count - 1];
                var stateClientField = tree.GetType().GetField("m_stateClient", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var stateClient = (FlowtideDotNet.Storage.StateManager.Internal.IStateClient<IBPlusTreeNode, BPlusTreeMetadata>)stateClientField.GetValue(tree)!;
                var isDeletedMethod = stateClient.GetType().GetMethod("IsDeletedForTests", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;

                // Delete keys from the rightmost end until checkpointedChildId merges away and is marked deleted,
                // while keeping the left side of the tree intact so RoutingDepth stays >= 2.
                var delBatch = CreateKeyBatch(alloc, seeded);
                bool deletedChild = false;
                try
                {
                    for (int i = seeded.Count - 1; i >= 0; i--)
                    {
                        await tree.Delete(new ColumnRowReference { referenceBatch = delBatch, RowIndex = i });
                        if ((bool)isDeletedMethod.Invoke(stateClient, new object[] { checkpointedChildId })!)
                        {
                            deletedChild = true;
                            break;
                        }
                    }
                }
                finally { delBatch.Dispose(); }

                Assert.True(deletedChild, $"Expected height-2 child {checkpointedChildId} to be marked deleted after partial rightmost deletes.");
                Assert.True(host.RoutingDepth >= 2, $"Expected RoutingDepth >= 2 so WarmRoutingNodeAsync reaches TryWarmPageAsync, got {host.RoutingDepth}.");
                Assert.False(stateClient.TryGetCachedValue(checkpointedChildId, out var preGhost), "Deleted height-2 node must not be cached before warm.");
                preGhost?.Return();

                // WarmRoutingNodeAsync on the deleted checkpointed node must NOT re-admit it to cache.
                await router.WarmRoutingNodeAsync(checkpointedChildId);
                Assert.False(stateClient.TryGetCachedValue(checkpointedChildId, out var ghost), "WarmRoutingNodeAsync must never re-admit a deleted checkpointed node into the cache.");
                ghost?.Return();
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task CascadeInternalWorkItem_DeniedMergeBudget_RespectsSmallEmitChunkRowsWithExactParity()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_cascade_small_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                });
                var mem = new StreamMemoryManager("cascade_small");
                using var smMeter = new Meter($"sm_cascade_small_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "cascade_small",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("cascade_small_op");
                var budget = (IStreamMergeMemoryBudget)client;
                var alloc = GlobalMemoryManager.Instance;
                var tree = await client.GetOrCreateTree(
                    "t_cs",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        KeySerializer = new ColumnStoreSerializer(2, alloc),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = alloc,
                        UseByteBasedPageSizes = true
                    });

                var upper = new BEpsilonUpperLevelLock();
                var host = (IBPlusTreeUpperLevelGuardHost)tree;
                host.UpperLevelGuard = upper;
                var inserter = tree.CreateBulkInserter();
                string pad = new string('c', 96);
                long seedKey = 0;
                while (host.RoutingDepth < 3 && seedKey < 10_000)
                {
                    var rows = Enumerable.Range(0, 64).Select(_ => (seedKey++ * 100L, (string?)$"{pad}_{seedKey}")).ToList();
                    var batch = CreateKeyBatch(alloc, rows);
                    try
                    {
                        var keys = new ColumnRowReference[rows.Count];
                        var vals = new int[rows.Count];
                        for (int i = 0; i < rows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                        await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally { batch.Dispose(); }
                }

                // Exhaust the entire merge budget so cascade chunk burst lease is denied and must honor emitChunkRows=64.
                long fullBudget = budget.MergeMemoryBudgetBytes;
                Assert.True(fullBudget == 0 || budget.TryAcquireMergeMemory(fullBudget));
                try
                {
                    await using var stage = new BEpsilonTreeStage(
                        client, alloc, new List<int> { 0 }, 2, "cascade_small",
                        keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                        rootFlushBytes: 8 * 1024, l1FlushBytes: 4 * 1024,
                        globalMaxBufferedBytes: 64L * 1024 * 1024, bufferPageTargetBytes: 4 * 1024,
                        scheduler: TaskScheduler.Default, emitChunkRows: 64);
                    stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)tree);
                    stage.SetUpperLevelCascadeGuard(upper, host);
                    stage.SetMultiLevelBufferingForTests(true);

                    var rows = Enumerable.Range(0, 300).Select(i => ((long)(i * 200L + 3), $"{pad}_v_{i}", 1)).ToList();
                    var wb = CreateWeightedKeyBatch(alloc, rows);
                    wb.Rent(1);
                    try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                    finally { wb.Return(); }
                    var plan = stage.DetachLiveBatchesToPlan();
                    await upper.EnterReadAsync();
                    try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                    finally { upper.ExitRead(); }
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, alloc, CancellationToken.None);

                    var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                    var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, alloc, CancellationToken.None);
                    long total = 0;
                    await foreach (var item in ch.Reader.ReadAllAsync())
                    {
                        if (item.Chunk != null) { total += item.Chunk.Count; item.Chunk.Return(); }
                        if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                    }
                    await prod;
                    Assert.Equal(300, total);
                    Assert.True(stage.InternalCascadesForTests > 0);
                    Assert.True(stage.MaxCascadeChunkRowsForTests > 0 && stage.MaxCascadeChunkRowsForTests <= 64,
                        $"Expected denied-budget cascade chunk rows in (0, 64], got {stage.MaxCascadeChunkRowsForTests}.");
                    Assert.Equal(fullBudget, budget.MergeMemoryInUseBytes);
                }
                finally
                {
                    if (fullBudget > 0) budget.ReleaseMergeMemory(fullBudget);
                }
                Assert.Equal(0, budget.MergeMemoryInUseBytes);
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        private sealed class GuardHostColdOnceRouter : IBPlusTreeKeyRouter<ColumnRowReference>, IBPlusTreeUpperLevelGuardHost
        {
            private readonly BEpsilonUpperLevelLock _upper;
            private bool _height2Cold = true;
            private long _rootFirstKey;
            private long _coldChunkFirstKey;
            private bool _expectWarmRootRetry;
            public int WarmCalls { get; private set; }
            public int RootTryCalls { get; private set; }
            public int Height2Misses { get; private set; }
            public bool WarmObservedZeroReaders { get; private set; } = true;
            public bool WarmRetriedSameChunkFromRoot { get; private set; }

            public GuardHostColdOnceRouter(BEpsilonUpperLevelLock upper)
            {
                _upper = upper;
                UpperLevelGuard = upper;
            }

            public IBPlusTreeUpperLevelGuard? UpperLevelGuard { get; set; }
            public int RoutingDepth => 3;
            public bool SupportsConcurrentRouting => true;

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                TryRouteSingleLevelBatchFromCache(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int childCount, out _);
                return ValueTask.FromResult((resolved, depth, childCount));
            }

            public bool TryRouteSingleLevelBatchFromCache(
                long nodeId,
                ReadOnlySpan<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren,
                out long resolvedNodeId,
                out int depth,
                out int childCount,
                out long missingPageId)
            {
                outputSlices.Clear();
                orderedChildren?.Clear();
                if (nodeId == -1 || nodeId == 10L)
                {
                    RootTryCalls++;
                    var firstSlice = inputSlices[0];
                    int firstRow = MemoryMarshal.Cast<byte, int>(firstSlice.SortedIndicesBytes.Span)[firstSlice.Offset];
                    _rootFirstKey = firstSlice.BatchRepKey.referenceBatch.Columns[0].GetValueAt(firstRow, default).AsLong;
                    if (_expectWarmRootRetry)
                    {
                        WarmRetriedSameChunkFromRoot = _rootFirstKey == _coldChunkFirstKey;
                        _expectWarmRootRetry = false;
                    }
                    resolvedNodeId = 10L;
                    depth = 3;
                    childCount = 2;
                    missingPageId = -1;
                    orderedChildren?.Add(20L);
                    orderedChildren?.Add(21L);
                    for (int i = 0; i < inputSlices.Length; i++)
                    {
                        var slice = inputSlices[i];
                        var idxSpan = MemoryMarshal.Cast<byte, int>(slice.SortedIndicesBytes.Span).Slice(slice.Offset, slice.Length);
                        int split = 0;
                        while (split < slice.Length && slice.BatchRepKey.referenceBatch.Columns[0].GetValueAt(idxSpan[split], default).AsLong < 150)
                        {
                            split++;
                        }
                        if (split > 0) outputSlices.Add((i, 20L, -1L, 0, split));
                        if (split < slice.Length) outputSlices.Add((i, 21L, 20L, split, slice.Length - split));
                    }
                    return true;
                }

                if (nodeId == 20L || nodeId == 21L)
                {
                    if (_height2Cold)
                    {
                        Height2Misses++;
                        _coldChunkFirstKey = _rootFirstKey;
                        resolvedNodeId = nodeId;
                        depth = 2;
                        childCount = 0;
                        missingPageId = nodeId;
                        return false;
                    }
                    resolvedNodeId = nodeId;
                    depth = 2;
                    childCount = 1;
                    missingPageId = -1;
                    long l1Child = nodeId == 20L ? 100L : 101L;
                    orderedChildren?.Add(l1Child);
                    for (int i = 0; i < inputSlices.Length; i++)
                    {
                        outputSlices.Add((i, l1Child, -1L, 0, inputSlices[i].Length));
                    }
                    return true;
                }

                resolvedNodeId = nodeId;
                depth = 1;
                childCount = 0;
                missingPageId = -1;
                return true;
            }

            public ValueTask WarmRoutingNodeAsync(long pageId)
            {
                WarmCalls++;
                if (_upper.ActiveReadersForTests != 0)
                {
                    WarmObservedZeroReaders = false;
                }
                _height2Cold = false;
                _expectWarmRootRetry = true;
                return ValueTask.CompletedTask;
            }
        }

        [Fact]
        public async Task RouteAndSpillCascadedChunk_GuardHostColdMiss_WarmsOutsideLockAndRestartsFromRoot()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_cascade_cold_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                });
                var mem = new StreamMemoryManager("cascade_cold");
                using var smMeter = new Meter($"sm_cascade_cold_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "cascade_cold",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("cascade_cold_op");
                var alloc = GlobalMemoryManager.Instance;
                var upper = new BEpsilonUpperLevelLock();
                var router = new GuardHostColdOnceRouter(upper);

                await using var stage = new BEpsilonTreeStage(
                    client, alloc, new List<int> { 0 }, 2, "cascade_cold",
                    keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                    rootFlushBytes: 4 * 1024, l1FlushBytes: 4 * 1024,
                    globalMaxBufferedBytes: 64L * 1024 * 1024, bufferPageTargetBytes: 4 * 1024,
                    scheduler: TaskScheduler.Default, emitChunkRows: 64);
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upper, router);
                stage.SetMultiLevelBufferingForTests(true);

                var expected = new Dictionary<long, long>();
                var rows = Enumerable.Range(0, 300).Select(i => ((long)i, $"v_{i}", (i % 3) + 1)).ToList();
                foreach (var (k, _, w) in rows) expected[k] = expected.GetValueOrDefault(k) + w;

                var wb = CreateWeightedKeyBatch(alloc, rows);
                wb.Rent(1);
                try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                finally { wb.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                await upper.EnterReadAsync();
                try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                finally { upper.ExitRead(); }
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, alloc, CancellationToken.None);

                int rootCallsBeforeCascade = router.RootTryCalls;
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, alloc, CancellationToken.None);
                var observed = new Dictionary<long, long>();
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null)
                    {
                        for (int r = 0; r < item.Chunk.Count; r++)
                        {
                            long k = item.Chunk.EventBatchData.Columns[0].GetValueAt(r, default).AsLong;
                            observed[k] = observed.GetValueOrDefault(k) + item.Chunk.Weights[r];
                        }
                        item.Chunk.Return();
                    }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prod;

                Assert.Equal(expected, observed);
                Assert.True(stage.InternalCascadesForTests > 0);
                Assert.True(router.Height2Misses >= 1, "Cascade must hit the injected cold height-2 miss.");
                Assert.True(router.WarmCalls >= 1, "Cascade must warm the cold node outside the upper read lock.");
                Assert.True(router.WarmObservedZeroReaders, "WarmRoutingNodeAsync must run with 0 active upper-level readers.");
                Assert.True(router.WarmRetriedSameChunkFromRoot, "The first root route after warming must retry the same cold chunk.");
                Assert.True(router.RootTryCalls >= rootCallsBeforeCascade + 2, "Cascade must restart from root after warming.");
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task WarmRoutingNodeAsync_OwedBackgroundCommitPage_CommitsAndBecomesRoutable()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_owed_warm_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                });
                var mem = new StreamMemoryManager("owed_warm");
                using var smMeter = new Meter($"sm_owed_warm_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        BackgroundCommit = true,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "owed_warm",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("owed_warm_op");
                var alloc = GlobalMemoryManager.Instance;
                var tree = await client.GetOrCreateTree(
                    "t_owed",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        KeySerializer = new ColumnStoreSerializer(2, alloc),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = alloc,
                        UseByteBasedPageSizes = true
                    });

                var host = (IBPlusTreeUpperLevelGuardHost)tree;
                var router = (IBPlusTreeKeyRouter<ColumnRowReference>)tree;
                var inserter = tree.CreateBulkInserter();
                string pad = new string('o', 96);
                long nextKey = 0;
                while (host.RoutingDepth < 3 && nextKey < 10_000)
                {
                    var rows = Enumerable.Range(0, 64).Select(_ => (nextKey++ * 100L, (string?)$"{pad}_{nextKey}")).ToList();
                    var batch = CreateKeyBatch(alloc, rows);
                    try
                    {
                        var keys = new ColumnRowReference[rows.Count];
                        var vals = new int[rows.Count];
                        for (int i = 0; i < rows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                        await inserter.ApplyBatch(keys, vals, rows.Count, new UpsertDeleteMutator(), batch.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally { batch.Dispose(); }
                }
                Assert.True(host.RoutingDepth >= 3);
                await tree.Commit();
                await sm.CheckpointAsync();

                // Insert enough new keys to modify at least one height-2 child of root.
                var moreRows = Enumerable.Range(0, 64).Select(_ => (nextKey++ * 100L, (string?)$"{pad}_{nextKey}")).ToList();
                var moreBatch = CreateKeyBatch(alloc, moreRows);
                try
                {
                    var keys = new ColumnRowReference[moreRows.Count];
                    var vals = new int[moreRows.Count];
                    for (int i = 0; i < moreRows.Count; i++) { keys[i] = new ColumnRowReference { referenceBatch = moreBatch, RowIndex = i }; vals[i] = 1; }
                    await inserter.ApplyBatch(keys, vals, moreRows.Count, new UpsertDeleteMutator(), moreBatch.GetByteSize() + moreRows.Count * sizeof(int));
                }
                finally { moreBatch.Dispose(); }

                var orderedChildren = new List<long>();
                var probe = CreateKeyBatch(alloc, new[] { (0L, (string?)"a") });
                try
                {
                    var indices = new[] { 0 };
                    byte[] idxBytes = MemoryMarshal.AsBytes(indices.AsSpan()).ToArray();
                    await router.RouteSingleLevelBatchAsync(
                        -1,
                        new[] { (new ColumnRowReference { referenceBatch = probe, RowIndex = 0 }, (ReadOnlyMemory<byte>)idxBytes, 0, 1) },
                        new List<(int, long, long, int, int)>(),
                        orderedChildren);
                }
                finally { probe.Dispose(); }

                var stateClientField = tree.GetType().GetField("m_stateClient", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var stateClient = (FlowtideDotNet.Storage.StateManager.Internal.IStateClient<IBPlusTreeNode, BPlusTreeMetadata>)stateClientField.GetValue(tree)!;
                var modifiedKeysProp = stateClient.GetType().GetProperty("ModifiedKeysForTests", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var modifiedKeys = new HashSet<long>((List<long>)modifiedKeysProp.GetValue(stateClient)!);
                long owedNodeId = orderedChildren.First(id => modifiedKeys.Contains(id));

                // Pause the background commit walk on its very first page so owedNodeId remains pending/owed.
                var walkStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseWalk = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                int hookHit = 0;
                sm.PageWriteHookForTests = async (_, _) =>
                {
                    if (Interlocked.Exchange(ref hookHit, 1) == 0)
                    {
                        walkStarted.TrySetResult(true);
                        await releaseWalk.Task.ConfigureAwait(false);
                    }
                };

                var isOwedMethod = stateClient.GetType().GetMethod("IsOwedForTests", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;

                try
                {
                    await tree.Commit();
                    await walkStarted.Task.WaitAsync(Timeout);

                    // While owed to the background commit, TryGetCachedValue refuses the page and it is still pending.
                    Assert.True((bool)isOwedMethod.Invoke(stateClient, new object[] { owedNodeId })!,
                        "Expected height-2 node to still be owed to the paused background commit.");
                    Assert.False(stateClient.TryGetCachedValue(owedNodeId, out var refused));
                    refused?.Return();

                    // WarmRoutingNodeAsync must flush the pending checkpoint copy so the node leaves Pending and becomes routable.
                    await router.WarmRoutingNodeAsync(owedNodeId);
                    Assert.False((bool)isOwedMethod.Invoke(stateClient, new object[] { owedNodeId })!,
                        "WarmRoutingNodeAsync must actually flush the pending page out of CommitGeneration.Pending.");
                    Assert.True(stateClient.TryGetCachedValue(owedNodeId, out var warmed),
                        "WarmRoutingNodeAsync must make a page owed to an in-flight background commit routable.");
                    warmed?.Return();
                }
                finally
                {
                    releaseWalk.TrySetResult(true);
                    sm.PageWriteHookForTests = null;
                }
                await sm.CheckpointAsync();
            }
            finally
            {
                if (Directory.Exists(runDir))
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
            }
        }
    }

    [CollectionDefinition(nameof(BEpsilonConcurrentRoutingStressCollection), DisableParallelization = true)]
    public sealed class BEpsilonConcurrentRoutingStressCollection
    {
    }

    [Collection(nameof(BEpsilonConcurrentRoutingStressCollection))]
    public class BEpsilonConcurrentRoutingComparerTests
    {
        private static EventBatchData CreateKeyBatch(IMemoryAllocator alloc, IReadOnlyList<(long Key, string? Payload)> rows)
        {
            var c0 = Column.Create(alloc);
            var c1 = Column.Create(alloc);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                if (rows[i].Payload == null) c1.Add(NullValue.Instance);
                else c1.Add(new StringValue(rows[i].Payload!));
            }
            return new EventBatchData(new IColumn[] { c0, c1 });
        }

        private static async Task AssertComparerConcurrentRoutingThreadSafeAsync<TKeyContainer>(
            IBatchKeyBoundaryComparer<ColumnRowReference, TKeyContainer> comparer,
            Func<IMemoryAllocator, TKeyContainer> createKeyContainer,
            int iterations)
            where TKeyContainer : IKeyContainer<ColumnRowReference>, IDisposable
        {
            Assert.True(comparer.SupportsConcurrentRouting);
            var alloc = GlobalMemoryManager.Instance;
            var keyRows = Enumerable.Range(0, 64)
                .Select(i => ((long)(i * 10), i % 8 == 0 ? (string?)null : $"k_{i:D4}"))
                .ToList();
            var keyBatch = CreateKeyBatch(alloc, keyRows);
            var keyContainer = createKeyContainer(alloc);
            var batchNonNull = CreateKeyBatch(alloc, Enumerable.Range(0, 64).Select(i => ((long)(i * 10), (string?)$"k_{i:D4}")).ToList());
            var batchWithNulls = CreateKeyBatch(alloc, Enumerable.Range(0, 64).Select(i => ((long)(i * 10), i % 2 == 0 ? (string?)null : $"k_{i:D4}")).ToList());

            try
            {
                for (int i = 0; i < keyRows.Count; i++)
                {
                    keyContainer.Add(new ColumnRowReference { referenceBatch = keyBatch, RowIndex = i });
                }

                var sortedLookup = Enumerable.Range(0, 64).ToArray();
                var expectedLo1 = new int[64];
                var expectedHi1 = new int[64];
                var expectedLo2 = new int[64];
                var expectedHi2 = new int[64];
                var scratch = new int[64];
                comparer.FindBoundriesForSingleBatch(new ColumnRowReference { referenceBatch = batchNonNull, RowIndex = 0 }, sortedLookup, keyContainer, expectedLo1, expectedHi1, scratch);
                comparer.FindBoundriesForSingleBatch(new ColumnRowReference { referenceBatch = batchWithNulls, RowIndex = 0 }, sortedLookup, keyContainer, expectedLo2, expectedHi2, scratch);

                var barrier = new Barrier(2);
                var t1 = Task.Run(() =>
                {
                    var lo = new int[64];
                    var hi = new int[64];
                    var buf = new int[64];
                    var rep = new ColumnRowReference { referenceBatch = batchNonNull, RowIndex = 0 };
                    barrier.SignalAndWait();
                    for (int iter = 0; iter < iterations; iter++)
                    {
                        comparer.FindBoundriesForSingleBatch(rep, sortedLookup, keyContainer, lo, hi, buf);
                        Assert.True(lo.AsSpan().SequenceEqual(expectedLo1), $"Reader 1 lowerBounds corrupted at iter {iter}");
                        Assert.True(hi.AsSpan().SequenceEqual(expectedHi1), $"Reader 1 upperBounds corrupted at iter {iter}");
                    }
                });
                var t2 = Task.Run(() =>
                {
                    var lo = new int[64];
                    var hi = new int[64];
                    var buf = new int[64];
                    var rep = new ColumnRowReference { referenceBatch = batchWithNulls, RowIndex = 0 };
                    barrier.SignalAndWait();
                    for (int iter = 0; iter < iterations; iter++)
                    {
                        comparer.FindBoundriesForSingleBatch(rep, sortedLookup, keyContainer, lo, hi, buf);
                        Assert.True(lo.AsSpan().SequenceEqual(expectedLo2), $"Reader 2 lowerBounds corrupted at iter {iter}");
                        Assert.True(hi.AsSpan().SequenceEqual(expectedHi2), $"Reader 2 upperBounds corrupted at iter {iter}");
                    }
                });
                await Task.WhenAll(t1, t2);
            }
            finally
            {
                keyContainer.Dispose();
                keyBatch.Dispose();
                batchNonNull.Dispose();
                batchWithNulls.Dispose();
            }
        }

        [Fact]
        public Task ConcurrentRoutingReaders_SharedRoutingBoundarySearch_MustBeThreadSafe()
            => AssertComparerConcurrentRoutingThreadSafeAsync(
                new MergeJoinInsertComparer(new List<int> { 0, 1 }, 2),
                alloc => new ColumnKeyStorageContainer(2, alloc),
                iterations: 5000);

        [Fact]
        public async Task ConcurrentRoutingReaders_AggregateAndBulkWindowComparers_MustBeThreadSafe()
        {
            // BulkWindowInsertComparer without sortLayoutColumns falls back to per-row compare and must report SupportsConcurrentRouting == false.
            IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer> nonBulkWindow =
                new BulkWindowInsertComparer(null, new[] { 0 }, new[] { 1 });
            Assert.False(nonBulkWindow.SupportsConcurrentRouting);

            await Task.WhenAll(
                AssertComparerConcurrentRoutingThreadSafeAsync(
                    new AggregateInsertComparer(2),
                    alloc => new AggregateKeyStorageContainer(2, alloc),
                    iterations: 2000),
                AssertComparerConcurrentRoutingThreadSafeAsync(
                    new BulkWindowInsertComparer(
                        null,
                        new[] { 0 },
                        new[] { 1 },
                        new[] { 0, 1 },
                        new[] { SortColumnDirection.AscendingNullsFirst, SortColumnDirection.AscendingNullsFirst }),
                    alloc => new ColumnKeyStorageContainer(2, alloc),
                    iterations: 2000));
        }
    }
}
