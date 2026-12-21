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
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // Separator moves under the upper-level guard, both borrow directions, a restore
    public class SeparatorGuardTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();

        public void Dispose()
        {
            _fixture.Dispose();
            foreach (var directory in new[] { "./data/temp/guard_restore", "./data/temp/guard_restore_spill" })
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // Entered by the writer around changes to the upper levels
        private sealed class WatchedGuard(int waitEvery = 3) : IBPlusTreeUpperLevelGuard
        {
            public bool Held { get; private set; }

            public int Entered { get; private set; }

            public int EnteredLater { get; private set; }

            public ValueTask EnterUpperWriteAsync()
            {
                Assert.False(Held);
                Entered++;
                if (waitEvery > 0 && Entered % waitEvery == 0)
                {
                    // As when a router is still reading
                    var waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    Waiting = waiting;
                    _arrivals.Release();
                    return new ValueTask(waiting.Task);
                }
                Held = true;
                return ValueTask.CompletedTask;
            }

            // Set while the writer waits for the test's grant
            public volatile TaskCompletionSource? Waiting;

            // One count per wait the writer started
            private readonly SemaphoreSlim _arrivals = new(0);
            private Task? _arrival;

            // The same task until an arrival was taken
            public Task Arrival() => _arrival ??= _arrivals.WaitAsync();

            public void Grant()
            {
                var waiting = Waiting!;
                _arrival = null;
                Waiting = null;
                EnteredLater++;
                Held = true;
                waiting.SetResult();
            }

            public void ExitUpperWrite()
            {
                Assert.True(Held);
                Held = false;
            }
        }

        private sealed class Watch
        {
            public WatchedGuard? Guard;
            public int MovesUnderGuard;
            public int MovesOutsideGuard;
            public int BuiltUnderGuard;
            public int BuiltOutsideGuard;
            public int UpdatesUnderGuard;

            public void Moved(bool update = false)
            {
                if (Guard != null && Guard.Held)
                {
                    MovesUnderGuard++;
                    if (update)
                    {
                        UpdatesUnderGuard++;
                    }
                }
                else
                {
                    MovesOutsideGuard++;
                }
            }

            public void Built()
            {
                if (Guard != null && Guard.Held)
                {
                    BuiltUnderGuard++;
                }
                else
                {
                    BuiltOutsideGuard++;
                }
            }
        }

        // Keys of 32 bytes that note each separator moved in
        private sealed class WatchedKeys(Watch watch) : ListKeyContainer<long>, ISeparatorKeyContainer<long>
        {
            public override int GetByteSize() => Count * 32;

            public override int GetByteSize(int start, int end) => (end - start + 1) * 32;

            public void InsertSeparatorFrom(int destinationIndex, IKeyContainer<long> source, int sourceIndex)
            {
                watch.Moved();
                Insert_Internal(destinationIndex, source.Get(sourceIndex));
            }

            public void UpdateSeparatorFrom(int destinationIndex, IKeyContainer<long> source, int sourceIndex)
            {
                watch.Moved(update: true);
                Update(destinationIndex, source.Get(sourceIndex));
            }

            public void AddSeparatorFrom(IKeyContainer<long> source, int sourceIndex)
            {
                watch.Moved();
                Add(source.Get(sourceIndex));
            }

            public void AddSeparatorRangeFrom(IKeyContainer<long> source, int start, int count)
            {
                watch.Moved();
                AddRangeFrom(source, start, count);
            }
        }

        private sealed class WatchedSerializer(Watch watch) : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
        {
            private readonly KeyListSerializer<long> inner = new(new LongSerializer());

            public ListKeyContainer<long> CreateEmpty() => new WatchedKeys(watch);

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => inner.InitializeAsync(context);

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => inner.CheckpointAsync(context);

            public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values) => inner.Serialize(writer, values);

            public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader)
            {
                var read = inner.Deserialize(ref reader);
                var keys = new WatchedKeys(watch);
                for (int i = 0; i < read.Count; i++)
                {
                    keys.Add(read.Get(i));
                }
                return keys;
            }
        }

        // The largest value below the right leaf's first row
        private sealed class GapComparer(Watch watch) : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
        {
            private readonly LongGroupComparer _inner = new(1);

            public bool SeekNextPageForValue => _inner.SeekNextPageForValue;

            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);

            public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);

            public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);

            public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

            public string SeparatorFingerprint => "test";

            public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
            {
                reason = "";
                return true;
            }

            public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                watch.Built();
                destination.Insert_Internal(destinationIndex, rightMin - 1);
            }

            public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                watch.Built();
                destination.Update(destinationIndex, rightMin - 1);
            }
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        public async Task EveryMoveOfAStoredSeparatorRunsUnderTheGuard(int seed)
        {
            var watch = new Watch();
            var tree = await _fixture.LongTree($"guard_moves_{seed}", byteSized: true, 256, new GapComparer(watch), new WatchedSerializer(watch));
            var guard = new WatchedGuard();
            watch.Guard = guard;
            ((IBPlusTreeUpperLevelGuardHost)tree).UpperLevelGuard = guard;

            var model = new SortedDictionary<long, string>();
            var random = new Random(seed);
            int deepest = 0;
            for (int op = 0; op < 20000; op++)
            {
                int phase = op / 5000;
                long key = random.Next(4000) * 5L;
                Task write;
                if (random.Next(100) < (phase == 1 ? 85 : 30))
                {
                    write = tree.Delete(key).AsTask();
                    model.Remove(key);
                }
                else
                {
                    write = tree.Upsert(key, $"{key}:{op}").AsTask();
                    model[key] = $"{key}:{op}";
                }
                await Granted(write, guard, watch);
                if (op % 997 == 0 || op == 19999)
                {
                    var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                    report.AssertSound();
                    Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
                    deepest = Math.Max(deepest, report.Depth);
                }
            }

            Assert.True(deepest >= 3, deepest.ToString());
            // Internal splits, borrows and merges: all inside the guard
            Assert.True(watch.MovesUnderGuard > 20, watch.MovesUnderGuard.ToString());
            Assert.Equal(0, watch.MovesOutsideGuard);
            // Entered at once, and after a wait
            Assert.True(guard.Entered > 10 && guard.EnteredLater > 3, $"{guard.Entered} {guard.EnteredLater}");
            // A leaf's boundary is built with only the pages' own locks
            Assert.True(watch.BuiltOutsideGuard > 20, watch.BuiltOutsideGuard.ToString());
            Assert.Equal(0, watch.BuiltUnderGuard);
        }

        // Grants each wait the writer reaches, once nothing moved
        private static async Task Granted(Task write, WatchedGuard guard, Watch watch)
        {
            try
            {
                while (!write.IsCompleted)
                {
                    var arrival = guard.Arrival();
                    await Task.WhenAny(write, arrival);
                    if (arrival.IsCompleted)
                    {
                        // The writer waits: nothing moved before the grant
                        Assert.False(guard.Held);
                        Assert.Equal(0, watch.MovesOutsideGuard);
                        guard.Grant();
                    }
                }
                await write;
                Assert.False(guard.Held);
            }
            catch when (guard.Waiting != null)
            {
                // A failed check: let the writer end before the tree goes
                guard.Waiting.TrySetCanceled();
                try
                {
                    await write;
                }
                catch (OperationCanceledException)
                {
                }
                throw;
            }
        }

        // Borrows, merges and root shrinks also move under the guard
        [Theory]
        [InlineData(4, 1)]
        [InlineData(6, 1)]
        [InlineData(4, 0)]
        public async Task ATreeThatShrinksMovesSeparatorsOnlyUnderTheGuard(int seed, int waitEvery)
        {
            var watch = new Watch();
            var tree = await _fixture.LongTree($"guard_shrink_{seed}_{waitEvery}", byteSized: true, 256, new GapComparer(watch), new WatchedSerializer(watch));
            var guard = new WatchedGuard(waitEvery);
            watch.Guard = guard;
            ((IBPlusTreeUpperLevelGuardHost)tree).UpperLevelGuard = guard;

            var random = new Random(seed);
            var keys = Enumerable.Range(0, 3000).Select(i => i * 5L).OrderBy(_ => random.Next()).ToList();
            foreach (var key in keys)
            {
                await Granted(tree.Upsert(key, $"{key}").AsTask(), guard, watch);
            }
            var grown = await BPlusTreeInvariantChecker.CheckAsync(tree);
            grown.AssertSound();
            int movesAfterGrowth = watch.MovesUnderGuard;
            int enteredAfterGrowth = guard.Entered;

            var kept = keys.OrderBy(_ => random.Next()).Take(10).ToHashSet();
            foreach (var key in keys.OrderBy(_ => random.Next()))
            {
                if (!kept.Contains(key))
                {
                    await Granted(tree.Delete(key).AsTask(), guard, watch);
                }
            }

            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            report.AssertSound();
            Assert.Equal(kept.OrderBy(x => x), report.Rows.Select(x => x.Key));
            // The root shrank, pages merged and borrowed
            Assert.True(grown.Depth >= 3 && report.Depth < grown.Depth, $"{grown.Depth} {report.Depth}");
            Assert.True(guard.Entered > enteredAfterGrowth + 5, $"{guard.Entered} {enteredAfterGrowth}");
            Assert.True(watch.MovesUnderGuard > movesAfterGrowth, $"{watch.MovesUnderGuard} {movesAfterGrowth}");
            Assert.True(watch.UpdatesUnderGuard > 0, watch.UpdatesUnderGuard.ToString());
            Assert.Equal(0, watch.MovesOutsideGuard);
            Assert.Equal(0, watch.BuiltUnderGuard);
            if (waitEvery > 0)
            {
                Assert.Equal(guard.Entered, guard.EnteredLater);
            }
        }

        private static InternalNode<long, string, ListKeyContainer<long>> Page(BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, long id, long firstKey, int keys, long firstChild)
        {
            var page = new InternalNode<long, string, ListKeyContainer<long>>(id, tree.m_options.KeySerializer.CreateEmpty(), GlobalMemoryManager.Instance);
            for (int i = 0; i < keys; i++)
            {
                page.keys.Add(firstKey + i * 10);
                page.children.Add(firstChild + i);
            }
            page.children.Add(firstChild + keys);
            return page;
        }

        private static (List<long> Keys, List<long> Children) InOrder(InternalNode<long, string, ListKeyContainer<long>> left, InternalNode<long, string, ListKeyContainer<long>> parent, InternalNode<long, string, ListKeyContainer<long>> right)
        {
            var keys = new List<long>();
            var children = new List<long>();
            for (int i = 0; i < left.keys.Count; i++)
            {
                keys.Add(left.keys.Get(i));
            }
            keys.Add(parent.keys.Get(0));
            for (int i = 0; i < right.keys.Count; i++)
            {
                keys.Add(right.keys.Get(i));
            }
            for (int i = 0; i < left.children.Count; i++)
            {
                children.Add(left.children[i]);
            }
            for (int i = 0; i < right.children.Count; i++)
            {
                children.Add(right.children[i]);
            }
            return (keys, children);
        }

        // One separator comes down, one goes up, none lost
        [Theory]
        [InlineData(9, 40)]
        [InlineData(40, 9)]
        public async Task AnInternalBorrowKeepsEverySeparatorAndChildInOrder(int leftKeys, int rightKeys)
        {
            var watch = new Watch();
            var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await _fixture.LongTree($"guard_borrow_{leftKeys}", byteSized: true, 2048, new GapComparer(watch), new WatchedSerializer(watch));
            var left = Page(tree, 1001, 10, leftKeys, 5000);
            var right = Page(tree, 1002, 10000, rightKeys, 6000);
            var parent = new InternalNode<long, string, ListKeyContainer<long>>(1000, tree.m_options.KeySerializer.CreateEmpty(), GlobalMemoryManager.Instance);
            parent.keys.Add(9000);
            parent.children.Add(1001);
            parent.children.Add(1002);
            var before = InOrder(left, parent, right);

            int index = 0;
            tree.DistributeBetweenNodesInternalBasedOnBytes(in left, in right, in index, in parent);

            var after = InOrder(left, parent, right);
            Assert.Equal(before.Keys, after.Keys);
            Assert.Equal(before.Children, after.Children);
            Assert.Equal(left.keys.Count + 1, left.children.Count);
            Assert.Equal(right.keys.Count + 1, right.children.Count);
            // The lender gave pages away, the boundary moved
            Assert.True(leftKeys < rightKeys ? left.keys.Count > leftKeys : right.keys.Count > rightKeys, $"{left.keys.Count} {right.keys.Count}");
            Assert.NotEqual(9000, parent.keys.Get(0));
            // Both pages are built anew: five moves, all as stored
            Assert.Equal(5, watch.MovesOutsideGuard);
        }

        [Fact]
        public async Task AnInternalMergeTakesTheParentsSeparatorBetweenThePages()
        {
            var watch = new Watch();
            var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await _fixture.LongTree("guard_merge", byteSized: true, 2048, new GapComparer(watch), new WatchedSerializer(watch));
            var left = Page(tree, 1001, 10, 5, 5000);
            var right = Page(tree, 1002, 10000, 6, 6000);
            var parent = new InternalNode<long, string, ListKeyContainer<long>>(1000, tree.m_options.KeySerializer.CreateEmpty(), GlobalMemoryManager.Instance);
            parent.keys.Add(9000);
            var before = InOrder(left, parent, right);

            tree.MergeInternalNodesIntoLeft(left, right, parent.keys, 0);

            var merged = new List<long>();
            for (int i = 0; i < left.keys.Count; i++)
            {
                merged.Add(left.keys.Get(i));
            }
            Assert.Equal(before.Keys, merged);
            var children = new List<long>();
            for (int i = 0; i < left.children.Count; i++)
            {
                children.Add(left.children[i]);
            }
            Assert.Equal(before.Children, children);
            Assert.Equal(2, watch.MovesOutsideGuard);
        }

        private static async Task<(StateManagerSync<object> Manager, IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> Tree)> Open(FileCachePersistentStorage storage, string name, Watch watch)
        {
            var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}_spill" }
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = await manager.GetOrCreateClient("node1").GetOrCreateTree("tree", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
            {
                BucketSize = 8,
                PageSizeBytes = 256,
                Comparer = new GapComparer(watch),
                SeparatorMode = SeparatorMode.Truncated,
                KeySerializer = new WatchedSerializer(watch),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                UseByteBasedPageSizes = true,
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
            return (manager, tree);
        }

        // Built separators are stored, read back and built on
        [Fact]
        public async Task ATreeWithBuiltSeparatorsIsRestoredAndWrittenOn()
        {
            string name = "guard_restore";
            if (Directory.Exists($"./data/temp/{name}"))
            {
                Directory.Delete($"./data/temp/{name}", true);
            }
            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}" });
            var watch = new Watch();
            var model = new SortedDictionary<long, string>();
            {
                var (manager, tree) = await Open(storage, name, watch);
                for (long i = 0; i < 600; i++)
                {
                    await tree.Upsert(i * 5, $"{i}");
                    model[i * 5] = $"{i}";
                }
                Assert.Contains(await StaleSeparatorTree.Separators(tree), x => x % 5 != 0);
                await tree.Commit();
                await manager.CheckpointAsync();
                manager.Dispose();
            }

            var (restored, again) = await Open(storage, name, watch);
            using (restored)
            {
                var report = await BPlusTreeInvariantChecker.CheckAsync(again);
                report.AssertSound();
                Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
                Assert.Contains(await StaleSeparatorTree.Separators(again), x => x % 5 != 0);

                // Rows between the old ones, then most rows gone
                var random = new Random(5);
                for (int op = 0; op < 6000; op++)
                {
                    long key = random.Next(3000);
                    if (random.Next(100) < 60)
                    {
                        await again.Delete(key);
                        model.Remove(key);
                    }
                    else
                    {
                        await again.Upsert(key, $"again {op}");
                        model[key] = $"again {op}";
                    }
                }
                report = await BPlusTreeInvariantChecker.CheckAsync(again);
                report.AssertSound();
                Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
            }
        }
    }
}
