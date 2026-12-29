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
    // A tree whose comparer builds separators that are no row's key
    public class SeparatorContractTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();

        public void Dispose() => _fixture.Dispose();

        // The largest value below the right page's first row
        private sealed class GapSeparatorComparer : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
        {
            private readonly LongGroupComparer _inner = new(1);

            public int Inserted { get; private set; }

            public int Updated { get; private set; }

            // Separators built that differ from the left page's last key
            public int NotARowKey { get; private set; }

            public bool SeekNextPageForValue => _inner.SeekNextPageForValue;

            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);

            public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);

            public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);

            public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

            private long Separator(long leftMax, long rightMin)
            {
                Assert.True(leftMax < rightMin, $"{leftMax} {rightMin}");
                NotARowKey += rightMin - 1 != leftMax ? 1 : 0;
                return rightMin - 1;
            }

            public string SeparatorFingerprint => "test";

            public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
            {
                reason = "";
                return true;
            }

            public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Inserted++;
                destination.Insert_Internal(destinationIndex, Separator(leftMax, rightMin));
            }

            public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Updated++;
                destination.Update(destinationIndex, Separator(leftMax, rightMin));
            }
        }

        private static async Task SameAsModel(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, SortedDictionary<long, string> model)
        {
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            report.AssertSound();
            Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
        }

        [Theory]
        [InlineData(1, 512)]
        [InlineData(2, 512)]
        [InlineData(3, 1024)]
        public async Task ATreeWithItsOwnSeparatorsStaysSoundThroughRandomWrites(int seed, int pageSizeBytes)
        {
            var comparer = new GapSeparatorComparer();
            var tree = await _fixture.LongTree($"contract_random_{seed}", byteSized: true, pageSizeBytes, comparer);
            var model = new SortedDictionary<long, string>();
            var random = new Random(seed);
            int deepest = 0;
            for (int op = 0; op < 20000; op++)
            {
                int phase = op / 5000;
                // Sparse keys: gaps between neighbours for a separator to sit in
                long key = random.Next(4000) * 5L;
                if (random.Next(100) < (phase == 1 ? 85 : 30))
                {
                    await tree.Delete(key);
                    model.Remove(key);
                }
                else
                {
                    await tree.Upsert(key, $"{key}:{op}");
                    model[key] = $"{key}:{op}";
                }
                if (op % 499 == 0)
                {
                    await SameAsModel(tree, model);
                    deepest = Math.Max(deepest, (await BPlusTreeInvariantChecker.CheckAsync(tree)).Depth);
                }
            }
            await SameAsModel(tree, model);
            Assert.True(deepest >= 2, deepest.ToString());
            // Splits and borrows between leaves both went through the comparer
            Assert.True(comparer.Inserted > 10, comparer.Inserted.ToString());
            Assert.True(comparer.Updated > 10, comparer.Updated.ToString());
            Assert.True(comparer.NotARowKey > 10, comparer.NotARowKey.ToString());
            // In the tree: separators that name no row ever written
            var separators = await StaleSeparatorTree.Separators(tree);
            Assert.Contains(separators, x => x % 5 != 0);
        }

        [Fact]
        public async Task EverySearchFindsItsRowsOverSeparatorsThatAreNoRowsKey()
        {
            var comparer = new GapSeparatorComparer();
            var tree = await _fixture.LongTree("contract_search", byteSized: true, 256, comparer);
            var rows = new SortedSet<long>();
            var random = new Random(7);
            for (int op = 0; op < 6000; op++)
            {
                long key = random.Next(1500) * 5L;
                if (random.Next(100) < 30)
                {
                    await tree.Delete(key);
                    rows.Remove(key);
                }
                else
                {
                    await tree.Upsert(key, $"{key}");
                    rows.Add(key);
                }
            }
            (await BPlusTreeInvariantChecker.CheckAsync(tree)).AssertSound();
            Assert.Contains(await StaleSeparatorTree.Separators(tree), x => x % 5 != 0);

            var probes = Enumerable.Range(-3, 7510).Select(x => (long)x).ToArray();
            foreach (long probe in probes)
            {
                Assert.Equal(rows.Contains(probe), (await tree.GetValue(probe)).found);
            }
            foreach (long probe in probes.Where(x => x % 3 == 0))
            {
                using var forward = tree.CreateIterator();
                await forward.Seek(probe);
                long? first = null;
                await foreach (var page in forward)
                {
                    foreach (var row in page)
                    {
                        first = row.Key;
                        break;
                    }
                    if (first != null)
                    {
                        break;
                    }
                }
                var above = rows.GetViewBetween(probe, long.MaxValue);
                Assert.True((above.Count > 0 ? above.Min : (long?)null) == first, $"forward {probe}");

                using var backward = tree.CreateBackwardIterator();
                await backward.Seek(probe);
                long? last = null;
                await foreach (var page in backward)
                {
                    foreach (var row in page)
                    {
                        last = row.Key;
                        break;
                    }
                    if (last != null)
                    {
                        break;
                    }
                }
                var below = rows.GetViewBetween(long.MinValue, probe);
                Assert.True((below.Count > 0 ? below.Max : (long?)null) == last, $"backward {probe}");
            }

            using var searcher = tree.CreateBulkSearcher(comparer);
            var found = new List<long>();
            await searcher.Start(probes, probes.Length);
            while (await searcher.MoveNextLeaf())
            {
                foreach (var result in searcher.CurrentResults)
                {
                    if (result.Found)
                    {
                        found.Add(searcher.CurrentLeaf.keys.Get(result.LowerBound));
                    }
                }
            }
            Assert.Equal(rows, found);
        }

        // Emptied to one leaf, cleared, and grown again
        [Fact]
        public async Task ATreeWithItsOwnSeparatorsCollapsesAndRegrows()
        {
            var comparer = new GapSeparatorComparer();
            var tree = await _fixture.LongTree("contract_collapse", byteSized: true, 256, comparer);
            var model = new SortedDictionary<long, string>();
            async Task Grow()
            {
                for (long i = 0; i < 600; i++)
                {
                    await tree.Upsert(i * 5, $"{i}");
                    model[i * 5] = $"{i}";
                }
                await SameAsModel(tree, model);
                Assert.True((await BPlusTreeInvariantChecker.CheckAsync(tree)).Depth >= 2);
            }

            await Grow();
            var random = new Random(3);
            foreach (var key in model.Keys.OrderBy(_ => random.Next()).ToList())
            {
                await tree.Delete(key);
                model.Remove(key);
                if (model.Count % 53 == 0)
                {
                    await SameAsModel(tree, model);
                }
            }
            var empty = await BPlusTreeInvariantChecker.CheckAsync(tree);
            empty.AssertSound();
            Assert.Equal((0, 1), (empty.Depth, empty.LeafPages));

            await Grow();
            await tree.Clear();
            model.Clear();
            await SameAsModel(tree, model);
            await Grow();
        }

        // Its write path would never ask the comparer
        [Fact]
        public async Task ATreeSizedByKeyCountRefusesAComparerThatBuildsSeparators()
        {
            await Assert.ThrowsAsync<NotSupportedException>(async () => await _fixture.LongTree("contract_count", byteSized: false, comparer: new GapSeparatorComparer()));
        }

        // Without one a separator is the left page's last key
        [Fact]
        public async Task ATreeWithoutASeparatorComparerKeepsFullKeySeparators()
        {
            var tree = await _fixture.LongTree("contract_default", byteSized: true, 256);
            for (long i = 0; i < 400; i++)
            {
                await tree.Upsert(i * 5, $"{i * 5}");
            }
            (await BPlusTreeInvariantChecker.CheckAsync(tree)).AssertSound();
            Assert.All(await StaleSeparatorTree.Separators(tree), x => Assert.Equal(0, x % 5));
        }

        // Tracks synthetic separator metadata and forbids Get() on internal pages
        private sealed class TaggedKeyContainer : IKeyContainer<long>, ISeparatorKeyContainer<long>
        {
            internal readonly List<long> Keys = new();
            internal readonly List<long> Tags = new();
            internal bool IsInternal;

            public int Count => Keys.Count;

            public void InsertSeparatorWithTag(int index, long key, long tag)
            {
                IsInternal = true;
                Keys.Insert(index, key);
                Tags.Insert(index, tag);
            }

            public void UpdateSeparatorWithTag(int index, long key, long tag)
            {
                IsInternal = true;
                Keys[index] = key;
                Tags[index] = tag;
            }

            public void Add(long key)
            {
                if (IsInternal) throw new InvalidOperationException("Internal container must use AddSeparatorFrom.");
                Keys.Add(key);
                Tags.Add(0);
            }

            public void Insert(int index, long key)
            {
                if (IsInternal) throw new InvalidOperationException("Internal container must use InsertSeparator.");
                Keys.Insert(index, key);
                Tags.Insert(index, 0);
            }

            public void Insert_Internal(int index, long key)
            {
                throw new InvalidOperationException("Internal container must use InsertSeparator or InsertSeparatorFrom.");
            }

            public void Update(int index, long key)
            {
                if (IsInternal) throw new InvalidOperationException("Internal container must use UpdateSeparator or UpdateSeparatorFrom.");
                Keys[index] = key;
            }

            public long Get(in int index)
            {
                if (IsInternal)
                {
                    throw new InvalidOperationException("Internal separator container must not be read via Get(index).");
                }
                return Keys[index];
            }

            public void AddRangeFrom(IKeyContainer<long> container, int start, int count)
            {
                var src = (TaggedKeyContainer)container;
                if (IsInternal || src.IsInternal)
                {
                    throw new InvalidOperationException("Internal container must use AddSeparatorRangeFrom.");
                }
                for (int i = 0; i < count; i++)
                {
                    Keys.Add(src.Keys[start + i]);
                    Tags.Add(0);
                }
            }

            public void InsertSeparatorFrom(int destinationIndex, IKeyContainer<long> source, int sourceIndex)
            {
                var src = (TaggedKeyContainer)source;
                IsInternal = true;
                Keys.Insert(destinationIndex, src.Keys[sourceIndex]);
                Tags.Insert(destinationIndex, src.Tags[sourceIndex]);
            }

            public void UpdateSeparatorFrom(int destinationIndex, IKeyContainer<long> source, int sourceIndex)
            {
                var src = (TaggedKeyContainer)source;
                IsInternal = true;
                Keys[destinationIndex] = src.Keys[sourceIndex];
                Tags[destinationIndex] = src.Tags[sourceIndex];
            }

            public void AddSeparatorFrom(IKeyContainer<long> source, int sourceIndex)
            {
                var src = (TaggedKeyContainer)source;
                IsInternal = true;
                Keys.Add(src.Keys[sourceIndex]);
                Tags.Add(src.Tags[sourceIndex]);
            }

            public void AddSeparatorRangeFrom(IKeyContainer<long> source, int start, int count)
            {
                var src = (TaggedKeyContainer)source;
                IsInternal = true;
                for (int i = 0; i < count; i++)
                {
                    Keys.Add(src.Keys[start + i]);
                    Tags.Add(src.Tags[start + i]);
                }
            }

            public void RemoveAt(int index)
            {
                Keys.RemoveAt(index);
                Tags.RemoveAt(index);
            }

            public void RemoveRange(int start, int count)
            {
                Keys.RemoveRange(start, count);
                Tags.RemoveRange(start, count);
            }

            public int BinarySearch(long key, IComparer<long> comparer) => Keys.BinarySearch(key, comparer);
            public int GetByteSize() => Count * 32;
            public int GetByteSize(int start, int end) => (end - start + 1) * 32;
            public void InsertFrom(long[] keys, ReadOnlySpan<int> sortedLookup, ReadOnlySpan<int> targetPositions, Span<int> lookupBuffer) => throw new NotImplementedException();
            public void DeleteBatch(ReadOnlySpan<int> positions) => throw new NotImplementedException();
            public void Dispose() { }
        }

        private sealed class TaggedKeySerializer : IBPlusTreeKeySerializer<long, TaggedKeyContainer>
        {
            public TaggedKeyContainer CreateEmpty() => new();
            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => Task.CompletedTask;
            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => Task.CompletedTask;
            public void Serialize(in IBufferWriter<byte> writer, in TaggedKeyContainer values) => throw new NotImplementedException();
            public TaggedKeyContainer Deserialize(ref SequenceReader<byte> reader) => throw new NotImplementedException();
        }

        private sealed class TaggedSeparatorComparer : IBplusTreeComparer<long, TaggedKeyContainer>, IBPlusTreeSeparatorComparer<long, TaggedKeyContainer>
        {
            private long _nextTag = 1;
            public bool SeekNextPageForValue => false;

            public int CompareTo(in long x, in long y) => x.CompareTo(y);

            public int CompareTo(in long key, in TaggedKeyContainer keyContainer, in int index)
                => key.CompareTo(keyContainer.Keys[index]);

            public int FindIndex(in long key, in TaggedKeyContainer keyContainer)
                => keyContainer.Keys.BinarySearch(key);

            public FindBoundriesResult FindBoundries(in long key, in TaggedKeyContainer keyContainer, int startIndex, int endIndex)
            {
                int idx = keyContainer.Keys.BinarySearch(startIndex, endIndex - startIndex + 1, key, Comparer<long>.Default);
                return new FindBoundriesResult(idx, idx);
            }

            public string SeparatorFingerprint => "test";

            public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, TaggedKeyContainer> searchComparer, SeparatorSearchPath path, out string reason)
            {
                reason = "";
                return true;
            }

            public void InsertSeparator(TaggedKeyContainer destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Assert.True(leftMax < rightMin);
                destination.InsertSeparatorWithTag(destinationIndex, rightMin - 1, _nextTag++);
            }

            public void UpdateSeparator(TaggedKeyContainer destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Assert.True(leftMax < rightMin);
                destination.UpdateSeparatorWithTag(destinationIndex, rightMin - 1, _nextTag++);
            }
        }

        // Separators keep their tags; internal pages are never read by Get
        [Fact]
        public async Task InternalSeparatorTransfersPreserveMetadataWithoutCallingGet()
        {
            string dir = $"./data/temp/contract_tagged_{Guid.NewGuid():N}";
            try
            {
                using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = dir });
                using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{dir}_spill" }
                }, NullLoggerFactory.Instance, new Meter("contract_tagged"), "contract_tagged", GlobalMemoryManager.Instance);
                await stateManager.InitializeAsync();

                var client = stateManager.GetOrCreateClient("node1");
                var tree = await client.GetOrCreateTree("tree", new BPlusTreeOptions<long, string, TaggedKeyContainer, ListValueContainer<string>>()
                {
                    BucketSize = 8,
                    PageSizeBytes = 512,
                    Comparer = new TaggedSeparatorComparer(),
                    SeparatorMode = SeparatorMode.Truncated,
                    KeySerializer = new TaggedKeySerializer(),
                    ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                    UseByteBasedPageSizes = true,
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UsePreviousPointers = true
                });

                // Enough inserts for leaf splits and a root split
                for (long i = 0; i < 600; i++)
                {
                    await tree.Upsert(i * 5, $"{i * 5}");
                }
                // Deletes from both ends until pages merge
                for (long i = 0; i < 250; i++)
                {
                    await tree.Delete(i * 5);
                }
                for (long i = 599; i >= 350; i--)
                {
                    await tree.Delete(i * 5);
                }

                // Every surviving internal separator must still carry its non-zero synthetic tag
                var typed = (BPlusTree<long, string, TaggedKeyContainer, ListValueContainer<string>>)tree;
                var pending = new Queue<long>();
                int internalPages = 0;
                pending.Enqueue(typed.m_stateClient.Metadata!.Root);
                while (pending.Count > 0)
                {
                    var node = (await typed.m_stateClient.GetValue(pending.Dequeue()))!;
                    if (node is InternalNode<long, string, TaggedKeyContainer> inner)
                    {
                        internalPages++;
                        Assert.True(inner.keys.IsInternal);
                        Assert.All(inner.keys.Tags, tag => Assert.True(tag > 0));
                        for (int i = 0; i < inner.children.Count; i++)
                        {
                            pending.Enqueue(inner.children[i]);
                        }
                    }
                    node.Return();
                }
                Assert.True(internalPages > 0);
                // Lookups route through the tagged separators
                for (long i = 250; i < 350; i++)
                {
                    Assert.True((await tree.GetValue(i * 5)).found);
                }

                var expected = Enumerable.Range(250, 100).Select(i => i * 5L).ToArray();
                using var forward = tree.CreateIterator();
                await forward.Seek(1249);
                var ascending = new List<long>();
                await foreach (var page in forward)
                {
                    foreach (var row in page) ascending.Add(row.Key);
                }
                Assert.Equal(expected, ascending);

                using var backward = tree.CreateBackwardIterator();
                await backward.Seek(1750);
                var descending = new List<long>();
                await foreach (var page in backward)
                {
                    foreach (var row in page) descending.Add(row.Key);
                }
                Assert.Equal(expected.Reverse(), descending);

                using var searcher = tree.CreateBulkSearcher(new TaggedSeparatorComparer());
                var probes = Enumerable.Range(0, 601).Select(i => i * 5L).ToArray();
                await searcher.Start(probes, probes.Length);
                var found = new List<long>();
                while (await searcher.MoveNextLeaf())
                {
                    foreach (var result in searcher.CurrentResults)
                    {
                        if (result.Found) found.Add(searcher.CurrentLeaf.keys.Get(result.LowerBound));
                    }
                }
                Assert.Equal(expected, found);
            }
            finally
            {
                if (Directory.Exists(dir)) Directory.Delete(dir, true);
                if (Directory.Exists($"{dir}_spill")) Directory.Delete($"{dir}_spill", true);
            }
        }
    }
}
