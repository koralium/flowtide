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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // A columnar tree under a separator mode, with the join comparers
    public class ColumnTreeSeparatorModeTests : IDisposable
    {
        private readonly string _directory = $"./data/temp/column_separator_mode_{Guid.NewGuid():N}";
        private readonly FileCachePersistentStorage _storage;
        private readonly List<IDisposable> _managers = new List<IDisposable>();

        public ColumnTreeSeparatorModeTests()
        {
            _storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = _directory });
        }

        public void Dispose()
        {
            foreach (var manager in _managers)
            {
                manager.Dispose();
            }
            _storage.Dispose();
            foreach (var directory in new[] { _directory, _directory + "_spill" })
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        private async Task<StateManagerSync<object>> Manager()
        {
            var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = _directory + "_spill" }
            }, NullLoggerFactory.Instance, new Meter("column_separator_mode"), "column_separator_mode", GlobalMemoryManager.Instance);
            _managers.Add(manager);
            await manager.InitializeAsync();
            return manager;
        }

        // Three columns, keyed on the given ones first
        private static async Task<ColumnTree> Open(StateManagerSync<object> manager, List<int> keyColumns, SeparatorMode? mode)
        {
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
            {
                Comparer = new MergeJoinInsertComparer(keyColumns, 3),
                SeparatorMode = mode,
                KeySerializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UseByteBasedPageSizes = true,
                PageSizeBytes = 1024,
            });
            return (ColumnTree)tree;
        }

        // Row i holds (i % 50, i, i * 3)
        private static EventBatchData Rows(int from, int to)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            for (int i = from; i < to; i++)
            {
                columns[0].Add(new Int64Value(i % 50));
                columns[1].Add(new Int64Value(i));
                columns[2].Add(new Int64Value(i * 3));
            }
            return new EventBatchData(columns);
        }

        private static async Task Fill(ColumnTree tree, int from, int to)
        {
            using var rows = Rows(from, to);
            for (int i = 0; i < to - from; i++)
            {
                await tree.Upsert(new ColumnRowReference() { referenceBatch = rows, RowIndex = i }, 1);
            }
        }

        private static async Task<int> Count(ColumnTree tree)
        {
            int count = 0;
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    count++;
                }
            }
            return count;
        }

        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task AColumnarTreeRecordsItsLayoutAndIsReopenedWithIt(SeparatorMode mode)
        {
            var first = await Manager();
            var tree = await Open(first, new List<int> { 1 }, mode);
            await Fill(tree, 0, 3000);
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 1);
            Assert.Equal(mode, tree.m_separatorMode);
            Assert.Equal("columns;kind=merge-join-insert;comparer=1;separator=1;physical=3;order=1,0,2", tree.m_stateClient.Metadata.SeparatorFingerprint);
            await tree.Commit();
            await first.CheckpointAsync();
            first.Dispose();
            _managers.Remove(first);

            // The same key order opens it, mode asked or not
            var second = await Manager();
            var again = await Open(second, new List<int> { 1 }, null);
            Assert.Equal(SeparatorMode.Lengths, again.m_separatorMode);
            Assert.Equal(3000, await Count(again));
            await Fill(again, 3000, 4000);
            Assert.Equal(4000, await Count(again));
            await again.Commit();
            await second.CheckpointAsync();
            second.Dispose();
            _managers.Remove(second);

            // Another key order is another layout
            var third = await Manager();
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () => await Open(third, new List<int> { 0 }, null));
            Assert.Contains("order=1,0,2", failure.Message);
            Assert.Contains("order=0,1,2", failure.Message);
        }

        [Fact]
        public async Task TheJoinSearchComparersReadAPrefixOfTheKey()
        {
            var tree = await Open(await Manager(), new List<int> { 1 }, SeparatorMode.Truncated);
            await Fill(tree, 0, 3000);
            using var probe = Rows(1500, 1501);
            var key = new ColumnRowReference() { referenceBatch = probe, RowIndex = 0 };

            // The tree's key column, read from the probe
            var search = new MergeJoinSearchComparer(new List<int> { 1 }, new List<int> { 1 });
            using (var iterator = tree.CreateIterator())
            {
                await iterator.Seek(key, search);
                long? first = null;
                await foreach (var page in iterator)
                {
                    first = KeyColumn(page.First().Key);
                    break;
                }
                Assert.Equal(1500, first);
            }
            Assert.Equal(new long[] { 1500, 1501, 1502 }, await Found(tree.CreateBulkSearcher(search)));
            var ranged = new MultiJoinSearchComparer(new List<int> { 1, 0 }, new List<int> { 1, 0 }, new List<JoinComparisonType> { JoinComparisonType.Equal, JoinComparisonType.GreaterThanOrEqual });
            Assert.Equal(new long[] { 1500, 1501, 1502 }, await Found(tree.CreateBulkSearcher(ranged)));
        }

        private static long KeyColumn(ColumnRowReference row)
        {
            return row.referenceBatch.Columns[1].GetValueAt(row.RowIndex, default).AsLong;
        }

        // The key column of each row found
        private static async Task<List<long>> Found<TComparer>(IBplusTreeBulkSearch<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>, TComparer> searcher)
            where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>
        {
            using var probe = Rows(1500, 1503);
            var probes = Enumerable.Range(0, 3).Select(i => new ColumnRowReference() { referenceBatch = probe, RowIndex = i }).ToArray();
            var found = new List<long>();
            using (searcher)
            {
                await searcher.Start(probes, probes.Length);
                while (await searcher.MoveNextLeaf())
                {
                    foreach (var result in searcher.CurrentResults)
                    {
                        if (result.Found)
                        {
                            found.Add(KeyColumn(searcher.CurrentLeaf.keys.Get(result.LowerBound)));
                        }
                    }
                }
            }
            return found;
        }

        // Deletes merge leaves; boundaries are rebuilt
        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task RowsSurviveMergesUnderAMode(SeparatorMode mode)
        {
            var tree = await Open(await Manager(), new List<int> { 1 }, mode);
            await Fill(tree, 0, 3000);
            using var rows = Rows(0, 3000);
            var kept = new List<int>();
            for (int i = 0; i < 3000; i++)
            {
                // Runs of deletes next to rows that stay
                if (i % 7 == 0 || (i > 400 && i < 2600 && i % 5 != 0))
                {
                    await tree.Delete(new ColumnRowReference() { referenceBatch = rows, RowIndex = i });
                }
                else
                {
                    kept.Add(i);
                }
            }
            var read = new List<long>();
            using (var iterator = tree.CreateIterator())
            {
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    foreach (var row in page)
                    {
                        read.Add(KeyColumn(row.Key));
                    }
                }
            }
            Assert.Equal(kept.Select(x => (long)x), read);
            foreach (var i in kept)
            {
                Assert.True((await tree.GetValue(new ColumnRowReference() { referenceBatch = rows, RowIndex = i })).found, i.ToString());
            }
        }

        [Fact]
        public async Task ASearchOnAnotherColumnIsRefused()
        {
            var tree = await Open(await Manager(), new List<int> { 1 }, SeparatorMode.Truncated);
            await Fill(tree, 0, 3000);
            using var probe = Rows(1500, 1501);
            var key = new ColumnRowReference() { referenceBatch = probe, RowIndex = 0 };

            // The tree's first key position is column 1, not column 0
            var other = new MergeJoinSearchComparer(new List<int> { 0 }, new List<int> { 0 });
            using (var iterator = tree.CreateIterator())
            {
                var failure = await Assert.ThrowsAsync<NotSupportedException>(async () => await iterator.Seek(key, other));
                Assert.Contains("column 0 at position 0", failure.Message);
            }
            Assert.Throws<NotSupportedException>(() => tree.CreateBulkSearcher(other));

            // An inequality in a seek of one key
            var greater = new MergeJoinSearchComparer(new List<int> { 1 }, new List<int> { 1 }, new List<JoinComparisonType> { JoinComparisonType.GreaterThan });
            using (var iterator = tree.CreateIterator())
            {
                await Assert.ThrowsAsync<NotSupportedException>(async () => await iterator.Seek(key, greater));
            }
            using (tree.CreateBulkSearcher(greater))
            {
            }

            // A comparer that does not say what it compares
            var unknown = new ColumnComparer(3);
            var refusal = Assert.Throws<NotSupportedException>(() => tree.CreateBulkSearcher(unknown));
            Assert.Contains("ColumnComparer", refusal.Message);
        }

        [Fact]
        public async Task ATreeOfFullKeysTakesAnySearchAsBefore()
        {
            var tree = await Open(await Manager(), new List<int> { 1 }, null);
            await Fill(tree, 0, 3000);
            Assert.Equal(SeparatorMode.FullKeys, tree.m_separatorMode);
            Assert.Null(tree.m_stateClient.Metadata!.SeparatorFingerprint);
            using (tree.CreateBulkSearcher(new ColumnComparer(3)))
            {
            }
            using (tree.CreateBulkSearcher(new MergeJoinSearchComparer(new List<int> { 0 }, new List<int> { 0 })))
            {
            }
        }

        // Fuller leaves lend rows; Truncated rebuilds the moved boundary
        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task RowsMovedByABorrowAreFoundUnderAMode(SeparatorMode mode)
        {
            var tree = await Open(await Manager(), new List<int> { 1 }, mode);
            using var rows = Rows(0, 3000);
            // A shuffled fill leaves many leaves over half full
            var order = Enumerable.Range(0, 3000).ToArray();
            new Random(7).Shuffle(order);
            foreach (var i in order)
            {
                await tree.Upsert(new ColumnRowReference() { referenceBatch = rows, RowIndex = i }, 1);
            }
            var kept = new List<int>();
            for (int i = 0; i < 3000; i++)
            {
                // Runs of deletes between full neighbours
                if (i % 300 >= 100 && i % 300 < 160)
                {
                    await tree.Delete(new ColumnRowReference() { referenceBatch = rows, RowIndex = i });
                }
                else
                {
                    kept.Add(i);
                }
            }
            var read = new List<long>();
            using (var iterator = tree.CreateIterator())
            {
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    foreach (var row in page)
                    {
                        read.Add(KeyColumn(row.Key));
                    }
                }
            }
            Assert.Equal(kept.Select(x => (long)x), read);
            foreach (var i in kept)
            {
                Assert.True((await tree.GetValue(new ColumnRowReference() { referenceBatch = rows, RowIndex = i })).found, i.ToString());
            }
        }

        // The sink's changed keys after borrows: one row each, or none
        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task TheSinksFirstMatchSearchFindsEachKeyUnderAMode(SeparatorMode mode)
        {
            var tree = await Open(await Manager(), new List<int> { 1 }, mode);
            using var rows = Rows(0, 3000);
            var order = Enumerable.Range(0, 3000).ToArray();
            new Random(7).Shuffle(order);
            foreach (var i in order)
            {
                await tree.Upsert(new ColumnRowReference() { referenceBatch = rows, RowIndex = i }, 1);
            }
            var deleted = new HashSet<long>();
            for (int i = 0; i < 3000; i++)
            {
                if (i % 300 >= 100 && i % 300 < 160)
                {
                    await tree.Delete(new ColumnRowReference() { referenceBatch = rows, RowIndex = i });
                    deleted.Add(i);
                }
            }

            // Keys hold the tree's key column alone, in order
            var keyColumn = new Column(GlobalMemoryManager.Instance);
            var searched = Enumerable.Range(0, 1000).Select(i => (long)i * 3).ToList();
            foreach (var value in searched)
            {
                keyColumn.Add(new Int64Value(value));
            }
            using var keys = new EventBatchData(new IColumn[] { keyColumn });
            var probes = Enumerable.Range(0, searched.Count).Select(i => new ColumnRowReference() { referenceBatch = keys, RowIndex = i }).ToArray();
            var sorted = Enumerable.Range(0, searched.Count).ToArray();
            var found = new List<long>();
            var missing = new List<long>();
            using (var searcher = tree.CreateFirstMatchBulkSearcher(new WriteTreeBulkSearchComparer(new List<int> { 1 })))
            {
                await searcher.Start(probes, probes.Length, sorted);
                while (await searcher.MoveNextLeaf())
                {
                    foreach (var result in searcher.CurrentResults)
                    {
                        if (result.Found)
                        {
                            found.Add(KeyColumn(searcher.CurrentLeaf.keys.Get(result.LowerBound)));
                        }
                        else if (!result.ContinuesToNextLeaf)
                        {
                            missing.Add(searched[result.KeyIndex]);
                        }
                    }
                }
            }
            Assert.Equal(searched.Where(x => !deleted.Contains(x)), found);
            Assert.Equal(searched.Where(deleted.Contains), missing.OrderBy(x => x));
        }

        [Fact]
        public async Task WriteTreeSearchComparerSeekOnOutputTreeWorksInSeparatorMode()
        {
            var tree = await Open(await Manager(), new List<int> { 1 }, SeparatorMode.Truncated);
            await Fill(tree, 0, 3000);
            using var probe = Rows(1500, 1501);
            var key = new ColumnRowReference() { referenceBatch = probe, RowIndex = 0 };

            // Same construction as ColumnGroupedWriteOperator.InitializeOrRestore for m_tree
            var searchComparer = new WriteTreeSearchComparer(
                new List<KeyValuePair<int, ReferenceSegment?>> { new(1, default) },
                new List<KeyValuePair<int, ReferenceSegment?>> { new(1, default) });
            using var iterator = tree.CreateIterator();
            await iterator.Seek(key, searchComparer);
            Assert.False(searchComparer.noMatch);
        }

        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task ZeroColumnLayoutIsRefusedInCompactMode(SeparatorMode mode)
        {
            var manager = await Manager();
            await Assert.ThrowsAsync<NotSupportedException>(async () =>
                await manager.GetOrCreateClient("zero").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int>(), 0),
                        SeparatorMode = mode,
                        KeySerializer = new ColumnStoreSerializer(0, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = 1024,
                    }));
        }
    }
}
