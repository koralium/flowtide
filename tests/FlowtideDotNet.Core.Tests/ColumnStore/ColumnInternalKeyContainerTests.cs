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
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // An internal page's key container carries a length per separator
    public class ColumnInternalKeyContainerTests : IDisposable
    {
        // The key's first columns in order, as many positions as asked
        private static ColumnSeparatorLayout TestLayout(int positions, int columns)
        {
            return new ColumnSeparatorLayout("test", Enumerable.Range(0, positions).Select(p => p % columns).ToArray(), columns);
        }

        private readonly string _directory = $"./data/temp/column_internal_keys_{Guid.NewGuid():N}";
        private readonly FileCachePersistentStorage _storage;
        private readonly List<IDisposable> _managers = new List<IDisposable>();

        public ColumnInternalKeyContainerTests()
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

        // Rows (i, i * 3) for the given numbers
        private static EventBatchData Rows(params int[] numbers)
        {
            var first = new Column(GlobalMemoryManager.Instance);
            var second = new Column(GlobalMemoryManager.Instance);
            foreach (var i in numbers)
            {
                first.Add(new Int64Value(i));
                second.Add(new Int64Value(i * 3));
            }
            return new EventBatchData(new IColumn[] { first, second });
        }

        private static ColumnKeyStorageContainer Keys(bool withLengths, params int[] numbers)
        {
            ColumnKeyStorageContainer keys = withLengths
                ? new ColumnSeparatorKeyContainer(2, TestLayout(2, 2), GlobalMemoryManager.Instance)
                : new ColumnKeyStorageContainer(2, GlobalMemoryManager.Instance);
            using var rows = Rows(numbers);
            for (int i = 0; i < numbers.Length; i++)
            {
                keys.Add(new ColumnRowReference() { referenceBatch = rows, RowIndex = i });
            }
            return keys;
        }

        private static ISeparatorKeyContainer<ColumnRowReference> Mover(ColumnKeyStorageContainer keys)
        {
            return Assert.IsAssignableFrom<ISeparatorKeyContainer<ColumnRowReference>>(keys);
        }

        private static long[] First(ColumnKeyStorageContainer keys)
        {
            return Enumerable.Range(0, keys.Count).Select(i => keys._data.Columns[0].GetValueAt(i, default).AsLong).ToArray();
        }

        private static byte[] Raws(ColumnKeyStorageContainer keys)
        {
            var lengths = keys.SeparatorLengths!;
            Assert.Equal(keys.Count, lengths.Count);
            return Enumerable.Range(0, lengths.Count).Select(lengths.GetRaw).ToArray();
        }

        [Fact]
        public void KeysAddedAsKeysAreFull()
        {
            using var keys = Keys(true, 10, 20, 30);
            Assert.Equal(new byte[] { 0, 0, 0 }, Raws(keys));
            Assert.Equal(2, keys.SeparatorLengths!.MaxLength);
            using var plain = Keys(false, 10, 20, 30);
            Assert.Null(plain.SeparatorLengths);
            // One byte of length per separator
            Assert.Equal(plain.GetByteSize() + 3, keys.GetByteSize());
            Assert.Equal(plain.GetByteSize(0, 1) + 2, keys.GetByteSize(0, 1));
        }

        [Fact]
        public void KeyOperationsWriteFullLengths()
        {
            using var keys = Keys(true, 10, 20, 30);
            keys.SeparatorLengths!.Update(1, 1);
            using var rows = Rows(15, 25, 35);
            keys.Insert_Internal(1, new ColumnRowReference() { referenceBatch = rows, RowIndex = 0 });
            Assert.Equal(new byte[] { 0, 0, 1, 0 }, Raws(keys));
            keys.Add(new ColumnRowReference() { referenceBatch = rows, RowIndex = 2 });
            Assert.Equal(new byte[] { 0, 0, 1, 0, 0 }, Raws(keys));
            // A key written over a shortened separator is full again
            keys.Update(2, new ColumnRowReference() { referenceBatch = rows, RowIndex = 1 });
            Assert.Equal(new byte[] { 0, 0, 0, 0, 0 }, Raws(keys));
            Assert.Equal(new long[] { 10, 15, 25, 30, 35 }, First(keys));
        }

        [Fact]
        public void RemovalsDropTheirLengths()
        {
            using var keys = Keys(true, 10, 20, 30, 40, 50);
            keys.SeparatorLengths!.Update(1, 1);
            keys.SeparatorLengths.Update(3, 1);
            keys.RemoveAt(0);
            Assert.Equal(new byte[] { 1, 0, 1, 0 }, Raws(keys));
            keys.RemoveRange(1, 2);
            Assert.Equal(new byte[] { 1, 0 }, Raws(keys));
            Assert.Equal(new long[] { 20, 50 }, First(keys));
            keys.DeleteBatch(new[] { 0 });
            Assert.Equal(new byte[] { 0 }, Raws(keys));
            Assert.Equal(0, keys.SeparatorLengths.ShortenedCount);
        }

        [Fact]
        public void SeparatorsMoveBetweenPagesWithTheirLengths()
        {
            using var source = Keys(true, 10, 20, 30, 40);
            source.SeparatorLengths!.Update(1, 1);
            source.SeparatorLengths.Update(2, 1);
            using var destination = Keys(true, 1, 2);

            Mover(destination).InsertSeparatorFrom(1, source, 1);
            Assert.Equal(new long[] { 1, 20, 2 }, First(destination));
            Assert.Equal(new byte[] { 0, 1, 0 }, Raws(destination));

            Mover(destination).AddSeparatorFrom(source, 0);
            Mover(destination).AddSeparatorRangeFrom(source, 2, 2);
            Assert.Equal(new long[] { 1, 20, 2, 10, 30, 40 }, First(destination));
            Assert.Equal(new byte[] { 0, 1, 0, 0, 1, 0 }, Raws(destination));

            Mover(destination).UpdateSeparatorFrom(0, source, 2);
            Mover(destination).UpdateSeparatorFrom(1, source, 3);
            Assert.Equal(new long[] { 30, 40, 2, 10, 30, 40 }, First(destination));
            Assert.Equal(new byte[] { 1, 0, 0, 0, 1, 0 }, Raws(destination));
            // A full key brings its value, a shortened one a placeholder
            Assert.Equal(120, destination._data.Columns[1].GetValueAt(1, default).AsLong);
            Assert.Equal(ColumnSeparatorPlaceholders.For(destination._data.Columns[1]).AsLong, destination._data.Columns[1].GetValueAt(0, default).AsLong);
        }

        [Fact]
        public void KeysFromAPageWithoutLengthsArriveFull()
        {
            using var leaf = Keys(false, 10, 20, 30);
            using var destination = Keys(true, 1);
            Mover(destination).AddSeparatorRangeFrom(leaf, 0, 2);
            Mover(destination).InsertSeparatorFrom(0, leaf, 2);
            destination.AddRangeFrom(leaf, 1, 1);
            Assert.Equal(new long[] { 30, 1, 10, 20, 20 }, First(destination));
            Assert.Equal(new byte[] { 0, 0, 0, 0, 0 }, Raws(destination));
        }

        [Fact]
        public void ThePlainContainerIsNotASeparatorMover()
        {
            using var plain = Keys(false, 10, 20, 30);
            Assert.IsNotAssignableFrom<ISeparatorKeyContainer<ColumnRowReference>>(plain);
            Assert.Null(plain.SeparatorLengths);
        }

        [Fact]
        public void ASeparatorIsNotMovedOntoItsOwnPageOrFromAnotherKey()
        {
            using var keys = Keys(true, 10, 20, 30);
            keys.SeparatorLengths!.Update(1, 1);
            var other = new ColumnSeparatorKeyContainer(2, TestLayout(3, 2), GlobalMemoryManager.Instance);
            using var rows = Rows(5);
            other.Add(new ColumnRowReference() { referenceBatch = rows, RowIndex = 0 });
            // Refused before a column or a length is touched
            Assert.Throws<InvalidOperationException>(() => Mover(keys).InsertSeparatorFrom(0, other, 0));
            Assert.Throws<InvalidOperationException>(() => Mover(keys).UpdateSeparatorFrom(0, other, 0));
            Assert.Throws<InvalidOperationException>(() => Mover(keys).AddSeparatorRangeFrom(other, 0, 1));
            // The page itself is never the source
            Assert.Throws<InvalidOperationException>(() => Mover(keys).InsertSeparatorFrom(0, keys, 0));
            Assert.Throws<InvalidOperationException>(() => Mover(keys).UpdateSeparatorFrom(0, keys, 1));
            Assert.Throws<InvalidOperationException>(() => Mover(keys).AddSeparatorRangeFrom(keys, 0, 1));
            Assert.Equal(new long[] { 10, 20, 30 }, First(keys));
            Assert.Equal(new byte[] { 0, 1, 0 }, Raws(keys));
            Assert.Equal(3, keys._data.Columns[0].Count);
            other.Dispose();
        }

        private async Task<StateManagerSync<object>> Manager(int cachePages = 1000000)
        {
            var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = cachePages,
                MinCachePageCount = Math.Min(1000, cachePages),
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = _directory + "_spill" }
            }, NullLoggerFactory.Instance, new Meter("column_internal_keys"), "column_internal_keys", GlobalMemoryManager.Instance);
            _managers.Add(manager);
            await manager.InitializeAsync();
            return manager;
        }

        // Two columns, keyed on the second then the first
        private static async Task<ColumnTree> Open(StateManagerSync<object> manager, SeparatorMode? mode, ColumnStoreSerializer? serializer = null)
        {
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
            {
                Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2),
                SeparatorMode = mode,
                KeySerializer = serializer ?? new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UseByteBasedPageSizes = true,
                PageSizeBytes = 256,
            });
            return (ColumnTree)tree;
        }

        // Inserts in a scattered order, then deletes runs: splits, borrows, merges
        private static async Task<SortedSet<int>> Churn(ColumnTree tree, int seed, SortedSet<int>? model = null, int ops = 9000)
        {
            model ??= new SortedSet<int>();
            var random = new Random(seed);
            using var rows = Rows(Enumerable.Range(0, 6000).ToArray());
            for (int op = 0; op < ops; op++)
            {
                int i = random.Next(6000);
                var key = new ColumnRowReference() { referenceBatch = rows, RowIndex = i };
                if (random.Next(100) < (op > ops * 5 / 9 ? 70 : 20))
                {
                    await tree.Delete(key);
                    model.Remove(i);
                }
                else
                {
                    await tree.Upsert(key, i);
                    model.Add(i);
                }
            }
            return model;
        }

        // Internal pages carry lengths, leaves none
        private static async Task<int> Walk(ColumnTree tree, bool lengths, SortedSet<int> model, bool fullLengths = false)
        {
            int internalPages = 0;
            var read = new List<long>();
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    internalPages++;
                    if (lengths)
                    {
                        var held = inner.keys.SeparatorLengths;
                        Assert.NotNull(held);
                        Assert.Equal(inner.keys.Count, held.Count);
                        Assert.Equal(2, held.PositionCount);
                        if (fullLengths)
                        {
                            Assert.Equal(0, held.ShortenedCount);
                        }
                        if (tree.m_separatorMode != SeparatorMode.Truncated && held.ShortenedCount == 0)
                        {
                            Assert.Equal(inner.keys.Count == 0 ? 0 : 2, held.MaxLength);
                            Assert.Equal(0UL, held.LengthMask);
                        }
                        else
                        {
                            // Cut separators hold the first position alone
                            Assert.InRange(held.MaxLength, 1, 2);
                            Assert.Equal(held.ShortenedCount > 0 ? 2UL : 0UL, held.LengthMask);
                        }
                        Assert.Equal(inner.keys._data.GetByteSize() + inner.keys.Count, inner.keys.GetByteSize());
                    }
                    else
                    {
                        Assert.Null(inner.keys.SeparatorLengths);
                    }
                    for (int i = inner.children.Count - 1; i >= 0; i--)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                else
                {
                    var leaf = (LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)node;
                    Assert.Null(leaf.keys.SeparatorLengths);
                    read.AddRange(First(leaf.keys));
                }
                node.Return();
            }
            Assert.Equal(model.Select(x => (long)x), read);
            return internalPages;
        }

        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task InternalPagesOfAModedTreeCarryLengthsThroughWritesAndAReload(SeparatorMode mode)
        {
            var first = await Manager();
            var tree = await Open(first, mode);
            var model = await Churn(tree, 3);
            Assert.True(await Walk(tree, true, model, fullLengths: mode == SeparatorMode.Lengths) > 1);
            await tree.Commit();
            await first.CheckpointAsync();
            first.Dispose();
            _managers.Remove(first);

            // Read back as full keys, with lengths again
            var again = await Open(await Manager(), mode);
            Assert.True(await Walk(again, true, model, fullLengths: mode == SeparatorMode.Lengths) > 1);
            model = await Churn(again, 4, model);
            await Walk(again, true, model, fullLengths: mode == SeparatorMode.Lengths);
        }

        // Plain pages first, then pages with lengths beside them
        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task ATreeOfFullKeysReopenedWithAModeReadsBothPageTypes(SeparatorMode mode)
        {
            var first = await Manager();
            var plain = await Open(first, SeparatorMode.FullKeys);
            var model = await Churn(plain, 5);
            Assert.True(await Walk(plain, false, model) > 1);
            await plain.Commit();
            await first.CheckpointAsync();
            first.Dispose();
            _managers.Remove(first);

            var second = await Manager();
            var moded = await Open(second, mode);
            Assert.True(await Walk(moded, true, model) > 1);
            model = await Churn(moded, 6, model, ops: 3000);
            await Walk(moded, true, model);
            await moded.Commit();
            await second.CheckpointAsync();
            second.Dispose();
            _managers.Remove(second);

            var third = await Open(await Manager(20), mode);
            Assert.True(await Walk(third, true, model) > 1);
        }

        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task LengthsFollowTheTreeDownToOneLeafAndUpAgain(SeparatorMode mode)
        {
            var tree = await Open(await Manager(), mode);
            var model = await Churn(tree, 8);
            using var rows = Rows(Enumerable.Range(0, 6000).ToArray());
            foreach (var i in model.ToArray())
            {
                await tree.Delete(new ColumnRowReference() { referenceBatch = rows, RowIndex = i });
            }
            model.Clear();
            Assert.Equal(0, tree.m_stateClient.Metadata!.Depth);
            Assert.Equal(0, await Walk(tree, true, model));

            model = await Churn(tree, 9);
            Assert.True(await Walk(tree, true, model) > 1);
            await tree.Clear();
            model = await Churn(tree, 10);
            Assert.True(await Walk(tree, true, model) > 1);
        }

        [Fact]
        public async Task ATreeOfFullKeysCarriesNoLengths()
        {
            var tree = await Open(await Manager(), null);
            var model = await Churn(tree, 5);
            Assert.True(await Walk(tree, false, model) > 1);
        }

        // The same request: full keys below the recorded layout, lengths above
        [Fact]
        public async Task AFullKeysRequestOverARecordedLayoutCarriesLengths()
        {
            var first = await Manager();
            var tree = await Open(first, SeparatorMode.Truncated);
            var model = await Churn(tree, 6);
            await tree.Commit();
            await first.CheckpointAsync();
            first.Dispose();
            _managers.Remove(first);

            var again = await Open(await Manager(), null);
            Assert.Equal(SeparatorMode.Lengths, again.m_separatorMode);
            Assert.True(await Walk(again, true, model) > 1);
        }

        // A mixed-type page: column zero is a union
        private static ColumnKeyStorageContainer MixedKeys(bool withLengths)
        {
            ColumnKeyStorageContainer keys = withLengths
                ? new ColumnSeparatorKeyContainer(2, TestLayout(2, 2), GlobalMemoryManager.Instance)
                : new ColumnKeyStorageContainer(2, GlobalMemoryManager.Instance);
            var first = new Column(GlobalMemoryManager.Instance);
            var second = new Column(GlobalMemoryManager.Instance);
            first.Add(new Int64Value(5));
            second.Add(new Int64Value(15));
            first.Add(new StringValue("s"));
            second.Add(new Int64Value(16));
            using var rows = new EventBatchData(new IColumn[] { first, second });
            keys.Add(new ColumnRowReference() { referenceBatch = rows, RowIndex = 0 });
            keys.Add(new ColumnRowReference() { referenceBatch = rows, RowIndex = 1 });
            return keys;
        }

        // A moved separator keeps the page's column type
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void AMovedSeparatorKeepsTheDestinationColumnType(bool sourceHasLengths)
        {
            const bool withLengths = true;
            using var source = MixedKeys(sourceHasLengths);
            Assert.Equal(ArrowTypeId.Union, source._data.Columns[0].Type);
            using var destination = Keys(withLengths, 1, 2);
            Assert.Equal(ArrowTypeId.Int64, destination._data.Columns[0].Type);
            Mover(destination).InsertSeparatorFrom(1, source, 0);
            Mover(destination).AddSeparatorFrom(source, 0);
            Assert.Equal(new long[] { 1, 5, 2, 5 }, First(destination));
            Assert.Equal(ArrowTypeId.Int64, destination._data.Columns[0].Type);
        }

        // Sums weights; zero deletes the key
        private readonly struct SumMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            {
                if (exists)
                {
                    incomingData += existingData;
                    return incomingData == 0 ? GenericWriteOperation.Delete : GenericWriteOperation.Upsert;
                }
                return incomingData == 0 ? GenericWriteOperation.None : GenericWriteOperation.Upsert;
            }
        }

        // Bulk batches: N-way presplits, bulk deletes, then a reload
        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task BulkBatchesKeepLengthsInStepOnInternalPages(SeparatorMode mode)
        {
            var first = await Manager();
            var tree = await Open(first, mode);
            var inserter = tree.CreateBulkInserter();
            var model = new SortedSet<int>();
            var random = new Random(21);
            for (int round = 0; round < 12; round++)
            {
                var numbers = new HashSet<int>();
                while (numbers.Count < 700)
                {
                    numbers.Add(random.Next(20000));
                }
                var picked = numbers.ToArray();
                using var rows = Rows(picked);
                var keys = Enumerable.Range(0, picked.Length).Select(i => new ColumnRowReference() { referenceBatch = rows, RowIndex = i }).ToArray();
                var weights = new int[picked.Length];
                for (int i = 0; i < picked.Length; i++)
                {
                    // Later rounds delete what is present
                    weights[i] = round > 6 && model.Contains(picked[i]) ? -1 : (model.Contains(picked[i]) ? 0 : 1);
                }
                await inserter.ApplyBatch(keys, (int[])weights.Clone(), keys.Length, new SumMutator(), rows.GetByteSize() + keys.Length * sizeof(int));
                for (int i = 0; i < picked.Length; i++)
                {
                    if (weights[i] == 1)
                    {
                        model.Add(picked[i]);
                    }
                    else if (weights[i] == -1)
                    {
                        model.Remove(picked[i]);
                    }
                }
                await Walk(tree, true, model, fullLengths: mode == SeparatorMode.Lengths);
            }
            Assert.True(await Walk(tree, true, model, fullLengths: mode == SeparatorMode.Lengths) > 1);
            await tree.Commit();
            await first.CheckpointAsync();
            first.Dispose();
            _managers.Remove(first);

            var again = await Open(await Manager(), mode);
            Assert.True(await Walk(again, true, model, fullLengths: mode == SeparatorMode.Lengths) > 1);
        }

        [Fact]
        public void ASerializerToldFullKeysMakesPlainInternalPages()
        {
            var serializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            Assert.Equal(3, serializer.InternalPageType);
            serializer.UseSeparators(SeparatorMode.Truncated, new MergeJoinInsertComparer(new List<int> { 1 }, 2));
            Assert.Equal(4, serializer.InternalPageType);
            using var keys = serializer.CreateEmptyInternal();
            Assert.NotNull(keys.SeparatorLengths);

            // Told full keys again: internal pages are plain
            serializer.UseSeparators(SeparatorMode.FullKeys, null);
            Assert.Equal(3, serializer.InternalPageType);
            using var plain = serializer.CreateEmptyInternal();
            Assert.Null(plain.SeparatorLengths);
        }

        // A small cache: internal pages are evicted and read back
        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task InternalPagesReadBackAfterEvictionCarryLengths(SeparatorMode mode)
        {
            var tree = await Open(await Manager(20), mode);
            var model = await Churn(tree, 11, ops: 1800);
            Assert.True(await Walk(tree, true, model) > 1);
            model = await Churn(tree, 12, model, 1800);
            Assert.True(await Walk(tree, true, model) > 1);
            Assert.True(tree.CacheMisses > 0);
        }

        // Moves, removals and a round trip give back every byte
        [Fact]
        public void SeparatorContainersGiveBackTheirMemory()
        {
            var allocator = new TrackingAllocator();
            using (var rows = Rows(Enumerable.Range(0, 300).ToArray()))
            {
                var source = new ColumnSeparatorKeyContainer(2, TestLayout(2, 2), allocator);
                var destination = new ColumnSeparatorKeyContainer(2, TestLayout(2, 2), allocator);
                for (int i = 0; i < 300; i++)
                {
                    source.Add(new ColumnRowReference() { referenceBatch = rows, RowIndex = i });
                }
                source.SeparatorLengths!.Update(3, 1);
                Mover(destination).AddSeparatorRangeFrom(source, 0, 150);
                Mover(destination).InsertSeparatorFrom(0, source, 200);
                Mover(destination).UpdateSeparatorFrom(1, source, 3);
                source.RemoveRange(0, 150);
                destination.DeleteBatch(new[] { 2, 5, 9 });
                destination.RemoveAt(0);

                var serializer = new ColumnSeparatorStoreSerializer(2, allocator);
                serializer.UseSeparators(SeparatorMode.Lengths, new MergeJoinInsertComparer(new List<int> { 1 }, 2));
                var writer = new ArrayBufferWriter<byte>();
                serializer.SerializeInternal(writer, source, serializer.InternalPageType);
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
                var read = serializer.DeserializeInternal(ref reader, serializer.InternalPageType);
                Assert.Equal(150, read.SeparatorLengths!.Count);
                read.Dispose();
                source.Dispose();
                destination.Dispose();
            }
            Assert.Equal(0, allocator.ActiveBytes);
        }

        // A failed lengths attach gives back the page it read
        [Fact]
        public void AFailedLengthsAttachGivesBackThePageItRead()
        {
            var writer = new ArrayBufferWriter<byte>();
            using (var keys = Keys(false, Enumerable.Range(0, 100).ToArray()))
            {
                new ColumnStoreSerializer(2, GlobalMemoryManager.Instance).Serialize(writer, keys);
            }
            var bytes = writer.WrittenMemory.ToArray();

            // A plain read's calls; the next is the lengths list
            var counting = new TrackingAllocator();
            var plainReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
            new ColumnStoreSerializer(2, counting).Deserialize(ref plainReader).Dispose();
            Assert.Equal(0, counting.ActiveBytes);

            var failing = new TrackingAllocator() { FailAt = counting.Calls + 1 };
            var serializer = new ColumnSeparatorStoreSerializer(2, failing);
            serializer.UseSeparators(SeparatorMode.Lengths, new MergeJoinInsertComparer(new List<int> { 1 }, 2));
            var thrown = Assert.Throws<InsufficientMemoryException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
                // The page was written as full keys, the older format
                serializer.DeserializeInternal(ref reader, 3);
            });
            Assert.Contains(nameof(ColumnSeparatorLengths), thrown.StackTrace);
            Assert.Equal(0, failing.ActiveBytes);

            // The half-built container's finalizer frees nothing twice
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            Assert.Equal(0, failing.ActiveBytes);
        }

        // OOM during type-4 lengths growth must not leak earlier lengths allocation
        [Fact]
        public void AFailedTypeFourLengthsAttachGivesBackAllAllocatedMemory()
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2);
            var writerSerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            writerSerializer.UseSeparators(SeparatorMode.Truncated, comparer);
            var writer = new ArrayBufferWriter<byte>();
            using (var keys = (ColumnSeparatorKeyContainer)writerSerializer.CreateEmptyInternal())
            using (var rows = Rows(Enumerable.Range(0, 100).ToArray()))
            {
                for (int i = 0; i < 100; i++)
                {
                    keys.InsertShortened(i, new ColumnRowReference() { referenceBatch = rows, RowIndex = i }, 1);
                }
                writerSerializer.SerializeInternal(writer, keys, writerSerializer.InternalPageType);
            }
            var bytes = writer.WrittenMemory.ToArray();

            var counting = new TrackingAllocator();
            var countSerializer = new ColumnSeparatorStoreSerializer(2, counting);
            countSerializer.UseSeparators(SeparatorMode.Truncated, comparer);
            var countReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
            countSerializer.DeserializeInternal(ref countReader, 4).Dispose();
            Assert.Equal(0, counting.ActiveBytes);

            // Fail on the last allocation, in the lengths
            var failing = new TrackingAllocator() { FailAt = counting.Calls };
            var serializer = new ColumnSeparatorStoreSerializer(2, failing);
            serializer.UseSeparators(SeparatorMode.Truncated, comparer);
            var thrown = Assert.Throws<InsufficientMemoryException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
                serializer.DeserializeInternal(ref reader, 4);
            });
            Assert.Contains(nameof(ColumnSeparatorLengths), thrown.StackTrace);
            Assert.Equal(0, failing.ActiveBytes);
        }

        // Counts native bytes; can fail one chosen call
        private sealed class TrackingAllocator : IMemoryAllocator
        {
            private long _activeBytes;
            public long ActiveBytes => Interlocked.Read(ref _activeBytes);
            public int Calls;
            public int FailAt = -1;

            private void Called()
            {
                if (++Calls == FailAt)
                {
                    throw new InsufficientMemoryException("Injected.");
                }
            }

            public IMemoryOwner<byte> Allocate(int size, int alignment)
            {
                Called();
                return GlobalMemoryManager.Instance.Allocate(size, alignment);
            }

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
            {
                Called();
                return GlobalMemoryManager.Instance.Realloc(memory, size, alignment);
            }

            public void RegisterAllocationToMetrics(int size) => Interlocked.Add(ref _activeBytes, size);

            public void RegisterFreeToMetrics(int size) => Interlocked.Add(ref _activeBytes, -size);

            public FlowtideMemory AllocateMemory(int size)
            {
                Called();
                var memory = ((IMemoryAllocator)GlobalMemoryManager.Instance).AllocateMemory(size);
                Interlocked.Add(ref _activeBytes, memory.Length);
                return memory;
            }

            public void Realloc(ref FlowtideMemory memory, int size)
            {
                Called();
                int before = memory.Length;
                ((IMemoryAllocator)GlobalMemoryManager.Instance).Realloc(ref memory, size);
                Interlocked.Add(ref _activeBytes, memory.Length - before);
            }

            public void Free(ref FlowtideMemory memory)
            {
                int before = memory.Length;
                ((IMemoryAllocator)GlobalMemoryManager.Instance).Free(ref memory);
                Interlocked.Add(ref _activeBytes, -before);
            }
        }

        [Fact]
        public void FailedSeparatorKeyContainerConstructionDoesNotCrashFinalizer()
        {
            static void TriggerFailedConstruction()
            {
                Assert.Throws<ArgumentOutOfRangeException>(() => new ColumnSeparatorKeyContainer(2, TestLayout(0, 2), GlobalMemoryManager.Instance));
            }

            TriggerFailedConstruction();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }
    }
}
