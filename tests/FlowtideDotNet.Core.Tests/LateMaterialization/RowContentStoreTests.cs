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
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Reflection;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class RowContentStoreTests
    {
        private sealed record Row(long Key, long Kept, string Text, long Number, int Weight = 1);

        private static RowStoreHostLayout Layout(bool byContent)
        {
            return new RowStoreHostLayout(4, byContent ? [0, 1] : [0], [0, 1], [2, 3])
            {
                DeferredPositions = [2, 3],
                StoredColumnOfPosition = [0, 1]
            };
        }

        private static Task<RowContentStore> Store(RowHeapTests.Stream stream, bool byContent = true, bool keyed = false)
        {
            return RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(byContent), new RowHeapOptions(), GlobalMemoryManager.Instance, keyed);
        }

        [Fact]
        public async Task AKeyedStoreFindsARowAgainWithoutReadingItBack()
        {
            using var stream = await Open();
            using var store = await Store(stream, keyed: true);

            var first = await Apply(store, new Row(1, 10, "a", 100), new Row(1, 10, "a", 100), new Row(1, 11, "a", 100));
            var changed = await Apply(store, new Row(1, 10, "a", 100, -1), new Row(1, 10, "b", 100));
            var gone = await Apply(store, new Row(1, 10, "a", 100, -1));
            var back = await Apply(store, new Row(1, 10, "b", 100));

            Assert.Equal(first[0], first[1]);
            Assert.NotEqual(first[0], first[2]);
            Assert.Equal(first[0], changed[0]);
            Assert.NotEqual(first[0], changed[1]);
            Assert.Equal(first[0], gone[0]);
            Assert.Equal(changed[1], back[0]);
            Assert.Equal(0, store.VerifiedRows);
            await Checkpoint(stream, store);
            await Checkpoint(stream, store);
            Assert.False(store.Store.Heap.IsLive(first[0]));
            Assert.True(store.Store.Heap.IsLive(changed[1]));
        }

        [Fact]
        public async Task AKeyedStoreIsNotOpenedOverAContentStore()
        {
            using var stream = await Open();
            using (var store = await Store(stream))
            {
                await Apply(store, new Row(1, 10, "a", 100));
                await Checkpoint(stream, store);
            }

            await Assert.ThrowsAsync<InvalidOperationException>(() => Store(stream, keyed: true));
        }

        private static async Task<List<ulong>> Apply(RowContentStore store, params Row[] rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var row in rows)
            {
                batch.Columns[0].Add(new Int64Value(row.Key));
                batch.Columns[1].Add(new Int64Value(row.Kept));
                batch.Columns[2].Add(new StringValue(row.Text));
                batch.Columns[3].Add(new Int64Value(row.Number));
                weights.Add(row.Weight);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            var result = new List<ulong>();
            for (int i = 0; i < rows.Length; i++)
            {
                result.Add((ulong)references.GetValueAt(i, default).AsLong);
            }
            return result;
        }

        private static async Task Checkpoint(RowHeapTests.Stream stream, RowContentStore store)
        {
            await store.BeginCheckpointAsync();
            await store.CheckpointAsync();
            await stream.Manager.CheckpointAsync();
        }

        [Fact]
        public async Task EqualRowsShareOneReferenceAndOtherRowsGetTheirOwn()
        {
            using var stream = await Open();
            using var store = await Store(stream);

            var first = await Apply(store, new Row(1, 10, "a", 100), new Row(1, 10, "a", 100), new Row(2, 20, "b", 200), new Row(1, 10, "other", 100), new Row(1, 11, "a", 100));
            var again = await Apply(store, new Row(1, 10, "a", 100));

            Assert.Equal(first[0], first[1]);
            Assert.Equal(4, first.Distinct().Count());
            Assert.Equal(first[0], again[0]);
            Assert.Equal(4, store.Store.RowCount);
            Assert.Equal(1, store.VerifiedRows);
        }

        private static async Task<List<ulong>> ApplyValues(RowContentStore store, params IDataValue[] values)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var value in values)
            {
                batch.Columns[0].Add(new Int64Value(1));
                batch.Columns[1].Add(new Int64Value(10));
                batch.Columns[2].Add(value);
                batch.Columns[3].Add(new Int64Value(100));
                weights.Add(1);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            var result = new List<ulong>();
            for (int i = 0; i < values.Length; i++)
            {
                result.Add((ulong)references.GetValueAt(i, default).AsLong);
            }
            return result;
        }

        private static ListValue Numbers(params long[] numbers)
        {
            return new ListValue(numbers.Select(x => (IDataValue)new Int64Value(x)).ToList());
        }

        public static TheoryData<int> ValuePairs => new TheoryData<int>(Enumerable.Range(0, 7));

        private static (IDataValue Left, IDataValue Right, bool Same) ValuePair(int pair)
        {
            return pair switch
            {
                0 => (new DoubleValue(double.NaN), new DoubleValue(double.NaN), true),
                1 => (new DoubleValue(0.0), new DoubleValue(-0.0), true),
                2 => (new DecimalValue(1.0m), new DecimalValue(1.00m), true),
                3 => (NullValue.Instance, NullValue.Instance, true),
                4 => (Numbers(1, 2), Numbers(1, 2), true),
                5 => (Numbers(1, 2), Numbers(1, 3), false),
                _ => (new DoubleValue(1.5), new DoubleValue(2.5), false)
            };
        }

        [Theory]
        [MemberData(nameof(ValuePairs))]
        public async Task ValuesTheComparerCallsEqualShareOneReference(int pair)
        {
            var (left, right, same) = ValuePair(pair);
            Assert.Equal(same, DataValueComparer.Instance.Compare(left, right) == 0);
            using var stream = await Open();
            using var store = await Store(stream);

            var together = await ApplyValues(store, left, right);
            var later = await ApplyValues(store, right);
            var first = await ApplyValues(store, left);

            Assert.Equal(same, together[0] == together[1]);
            Assert.Equal(together[1], later[0]);
            Assert.Equal(together[0], first[0]);
            Assert.Equal(same ? 1 : 2, store.Store.RowCount);
        }

        [Fact]
        public async Task ARowIsFreedAfterEveryCopyOfItIsRemoved()
        {
            using var stream = await Open();
            using var store = await Store(stream);
            var added = await Apply(store, new Row(1, 10, "a", 100), new Row(1, 10, "a", 100));

            var one = await Apply(store, new Row(1, 10, "a", 100, -1));
            await Checkpoint(stream, store);
            await Checkpoint(stream, store);
            Assert.True(store.Store.Heap.IsLive(added[0]));

            var two = await Apply(store, new Row(1, 10, "a", 100, -1));
            Assert.Equal(added[0], one[0]);
            Assert.Equal(added[0], two[0]);
            Assert.True(store.Store.Heap.IsLive(added[0]));
            await Checkpoint(stream, store);
            await Checkpoint(stream, store);

            Assert.False(store.Store.Heap.IsLive(added[0]));
        }

        [Fact]
        public async Task ARowThatComesBackAfterItWasRemovedGetsANewReference()
        {
            using var stream = await Open();
            using var store = await Store(stream);
            var added = await Apply(store, new Row(1, 10, "a", 100));
            await Apply(store, new Row(1, 10, "a", 100, -1));

            var back = await Apply(store, new Row(1, 10, "a", 100));

            Assert.NotEqual(added[0], back[0]);
            Assert.True(store.Store.Heap.IsLive(back[0]));
        }

        [Fact]
        public async Task ARemovalThatComesFirstIsMetByItsRow()
        {
            using var stream = await Open();
            using var store = await Store(stream);

            var removed = await Apply(store, new Row(1, 10, "a", 100, -1));
            Assert.True(store.Store.Heap.IsLive(removed[0]));
            var added = await Apply(store, new Row(1, 10, "a", 100));
            var later = await Apply(store, new Row(1, 10, "a", 100));

            Assert.Equal(removed[0], added[0]);
            Assert.NotEqual(removed[0], later[0]);
        }

        [Fact]
        public async Task ARowAddedAndRemovedInOneBatchCanStillBeFetched()
        {
            using var stream = await Open();
            using var store = await Store(stream);

            var both = await Apply(store, new Row(1, 10, "a", 100), new Row(1, 10, "a", 100, -1));
            Assert.Equal(both[0], both[1]);
            Assert.True(store.Store.Heap.IsLive(both[0]));
            var later = await Apply(store, new Row(1, 10, "a", 100));

            Assert.NotEqual(both[0], later[0]);
        }

        [Fact]
        public async Task RowsUnderOneHashAreToldApartByTheirValues()
        {
            using var stream = await Open();
            using var store = await Store(stream);
            store.HashHookForTests = _ => 7;

            var first = await Apply(store, new Row(1, 10, "a", 100), new Row(1, 10, "b", 100), new Row(1, 10, "c", 100), new Row(1, 10, "b", 100));
            Assert.Equal(3, first.Distinct().Count());
            Assert.Equal(first[1], first[3]);

            var found = await Apply(store, new Row(1, 10, "c", 100), new Row(1, 10, "a", 100));
            Assert.Equal(first[2], found[0]);
            Assert.Equal(first[0], found[1]);
            Assert.True(store.Collisions > 0);

            await Apply(store, new Row(1, 10, "a", 100, -2));
            var behind = await Apply(store, new Row(1, 10, "c", 100), new Row(1, 10, "b", 100, -2));
            Assert.Equal(first[2], behind[0]);
            Assert.Equal(first[1], behind[1]);

            var taken = await Apply(store, new Row(1, 10, "d", 100));
            var still = await Apply(store, new Row(1, 10, "c", 100, -3), new Row(1, 10, "d", 100));
            Assert.Equal(first[2], still[0]);
            Assert.Equal(taken[0], still[1]);
        }

        [Fact]
        public async Task NetZeroCollisionLeaderIsCollectedAfterCoveringCheckpoints()
        {
            using var stream = await Open();
            using var store = await Store(stream);
            store.HashHookForTests = _ => 7;

            var first = await Apply(store,
                new Row(1, 10, "a", 100),
                new Row(1, 10, "a", 100, -1),
                new Row(1, 10, "b", 100));
            Assert.Equal(first[0], first[1]);
            Assert.NotEqual(first[0], first[2]);
            await Apply(store, new Row(1, 10, "b", 100, -1));
            await Checkpoint(stream, store);
            await Checkpoint(stream, store);

            Assert.False(store.Store.Heap.IsLive(first[2]));
            Assert.False(store.Store.Heap.IsLive(first[0]));
        }

        [Fact]
        public async Task RetiredCollidingRowsDoNotAccumulateIndexEntries()
        {
            using var stream = await Open();
            using var store = await Store(stream);
            store.HashHookForTests = _ => 7;
            var field = typeof(RowContentStore).GetField("_tree", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)field.GetValue(store)!;
            int firstCount = -1;
            int lastCount = -1;

            for (int cycle = 0; cycle < 5; cycle++)
            {
                await Apply(store, new Row(1, 10, "a", 100), new Row(1, 10, "b", 100));
                await Apply(store, new Row(1, 10, "a", 100, -1), new Row(1, 10, "b", 100, -1));
                await Checkpoint(stream, store);
                await Checkpoint(stream, store);
                int count = 0;
                using var iterator = tree.CreateIterator();
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    foreach (var entry in page)
                    {
                        count++;
                    }
                }
                if (cycle == 0)
                {
                    firstCount = count;
                }
                lastCount = count;
            }

            Assert.True(lastCount <= firstCount, $"The empty store retained {firstCount} identity entries after one churn cycle and {lastCount} after five.");
        }

        [Fact]
        public async Task IdentitiesAreFoundWhenTheIndexDoesNotFitTheCache()
        {
            using var stream = await Open(cachePages: 100);
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(true), new RowHeapOptions() { WriteQueueCapacity = 2 }, GlobalMemoryManager.Instance);
            var random = new Random(11);
            var keys = Enumerable.Range(0, 60_000).OrderBy(_ => random.Next()).ToArray();
            var first = new Dictionary<long, ulong>();
            for (int at = 0; at < keys.Length; at += 2_000)
            {
                var rows = keys.Skip(at).Take(2_000).Select(k => new Row(k, k % 7, "text" + k, k * 3)).ToArray();
                var references = await Apply(store, rows);
                for (int i = 0; i < rows.Length; i++)
                {
                    first.Add(rows[i].Key, references[i]);
                }
                if (at % 10_000 == 0)
                {
                    await Checkpoint(stream, store);
                }
            }
            Assert.Equal(60_000, first.Values.Distinct().Count());
            await Checkpoint(stream, store);

            var again = keys.OrderBy(_ => random.Next()).Take(3_000).ToArray();
            for (int at = 0; at < again.Length; at += 300)
            {
                var rows = again.Skip(at).Take(300).Select(k => new Row(k, k % 7, "text" + k, k * 3, -1)).ToArray();
                var references = await Apply(store, rows);
                for (int i = 0; i < rows.Length; i++)
                {
                    Assert.Equal(first[rows[i].Key], references[i]);
                }
            }
            Assert.Equal(3_000, store.VerifiedRows);
            Assert.True(store.VerifyColdLoads > 0);
        }

        [Fact]
        public async Task TheIdentitiesAreThereAfterARestart()
        {
            var provider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider();
            List<ulong> added;
            using (var stream = await Open(provider))
            {
                using var store = await Store(stream);
                added = await Apply(store, new Row(1, 10, "a", 100), new Row(2, 20, "b", 200));
                await Checkpoint(stream, store);
            }
            using (var stream = await Open(provider))
            {
                using var store = await Store(stream);

                var again = await Apply(store, new Row(2, 20, "b", 200), new Row(1, 10, "a", 100, -1));

                Assert.Equal(added[1], again[0]);
                Assert.Equal(added[0], again[1]);
            }
        }

        [Fact]
        public async Task AnotherLayoutThanTheStoredOneIsRefused()
        {
            var provider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider();
            using (var stream = await Open(provider))
            {
                using var store = await Store(stream);
                await Apply(store, new Row(1, 10, "a", 100));
                await Checkpoint(stream, store);
            }
            using (var stream = await Open(provider))
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() => Store(stream, byContent: false));
            }
        }
    }
}
