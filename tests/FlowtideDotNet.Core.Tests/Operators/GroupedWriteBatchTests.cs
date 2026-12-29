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

using FlowtideDotNet.Base;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators
{
    // A keyed sink against a dictionary, batch after batch
    public class GroupedWriteBatchTests : OperatorTestBase, IDisposable
    {
        private readonly string _directory = $"./data/groupedWriteBatchTests/{Guid.NewGuid():N}";
        private FileCachePersistentStorage? _storage;
        private long _checkpoint;

        protected override StateManagerOptions CreateStateManagerOptions()
        {
            _storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/persistent" });
            return new StateManagerOptions()
            {
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/tmp" }
            };
        }

        void IDisposable.Dispose()
        {
            Dispose();
            _storage?.Dispose();
            try
            {
                Directory.Delete(_directory, true);
            }
            catch (IOException)
            {
                // A file may still be closing
            }
        }

        private sealed class RecordingSink : ColumnGroupedWriteOperator
        {
            public Task ReceiveDirect(StreamEventBatch batch) => OnRecieve(batch, 1);

            public RecordingSink(WriteRelation relation)
                : base(ExecutionMode.OnCheckpoint, relation, new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 })
            {
            }

            // What the destination holds, by key
            public Dictionary<long, string> Destination { get; } = new Dictionary<long, string>();

            public List<string> Uploads { get; } = new List<string>();

            public override string DisplayName => "recording sink";

            protected override void Checkpoint(long checkpointTime)
            {
            }

            protected override ValueTask<IReadOnlyList<int>> GetPrimaryKeyColumns()
            {
                return ValueTask.FromResult<IReadOnlyList<int>>(new List<int>() { 0 });
            }

            protected override async Task UploadChanges(IAsyncEnumerable<ColumnWriteOperation> rows, Watermark watermark, bool isInitialData, CancellationToken cancellationToken)
            {
                await foreach (var row in rows)
                {
                    long key = row.EventBatchData.Columns[0].GetValueAt(row.Index, default).AsLong;
                    if (row.IsDeleted)
                    {
                        Uploads.Add($"delete {key}");
                        Destination.Remove(key);
                    }
                    else
                    {
                        var value = row.EventBatchData.Columns[1].GetValueAt(row.Index, default);
                        string text = value.IsNull ? "NULL" : value.AsString.ToString();
                        Uploads.Add($"upsert {key}");
                        Destination[key] = text;
                    }
                }
            }
        }

        private sealed class CountingTreeClient(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner) : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>
        {
            public int LeafReads { get; private set; }
            public BPlusTreeMetadata? Metadata { get => inner.Metadata; set => inner.Metadata = value; }
            public int BPlusTreePageSize => inner.BPlusTreePageSize;
            public int BPlusTreePageSizeBytes => inner.BPlusTreePageSizeBytes;
            public long CacheMisses => inner.CacheMisses;
            public int MaxHeldPages => inner.MaxHeldPages;
            public long GetNewPageId() => inner.GetNewPageId();
            public bool AddOrUpdate(in long key, IBPlusTreeNode value) => inner.AddOrUpdate(key, value);
            public Task WaitForNotFullAsync() => inner.WaitForNotFullAsync();
            public ValueTask<IBPlusTreeNode?> GetValue(in long key) => CountRead(inner.GetValue(key));
            private async ValueTask<IBPlusTreeNode?> CountRead(ValueTask<IBPlusTreeNode?> read)
            {
                var node = await read;
                if (node is LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)
                {
                    LeafReads++;
                }
                return node;
            }
            public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value)
            {
                bool found = inner.TryGetCachedValue(key, out value);
                if (found && value is LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)
                {
                    LeafReads++;
                }
                return found;
            }
            public ValueTask Commit() => inner.Commit();
            public void Delete(in long key) => inner.Delete(key);
            public ValueTask Reset(bool clearMetadata) => inner.Reset(clearMetadata);
            public ValueTask<bool> PrepareClearAsync() => inner.PrepareClearAsync();
            public bool IsStored(long pageId) => inner.IsStored(pageId);
            public ValueTask ClearAsync(List<long>? storedPages) => inner.ClearAsync(storedPages);
            public Task InitializeSerializerAsync() => inner.InitializeSerializerAsync();
        }

        private sealed class FailingInserter : IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
        {
            public int LeafHitCount => 0;
            public int[] SortAndGetIndices(ColumnRowReference[] keys, int keyLength) => throw new NotSupportedException();
            public ValueTask ApplyBatch<TMutator>(ColumnRowReference[] keys, int[] values, int keyLength, TMutator mutator, int totalBatchByteSize)
                where TMutator : IRowMutator<ColumnRowReference, int> => ValueTask.FromException(new IOException("Injected bulk write failure"));
            public ValueTask ApplyBatch<TMutator>(ColumnRowReference[] keys, int[] values, int keyLength, int[] sortedIndices, int[] duplicateTags, TMutator mutator, int totalBatchByteSize)
                where TMutator : IRowMutator<ColumnRowReference, int> => ValueTask.FromException(new IOException("Injected bulk write failure"));
        }

        private static StreamMessage<StreamEventBatch> Message(List<(int weight, long key, string text)> rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            var keys = Column.Create(allocator);
            var texts = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator);
            var iterations = new PrimitiveList<uint>(allocator);
            foreach (var (weight, key, text) in rows)
            {
                keys.Add(new Int64Value(key));
                texts.Add(new StringValue(text));
                weights.Add(weight);
                iterations.Add(0);
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { keys, texts })));
            // The operator returns the sender's rent
            batch.Data.Rent(1);
            return new StreamMessage<StreamEventBatch>(batch, 1);
        }

        private async Task<RecordingSink> CreateSink()
        {
            var sink = new RecordingSink(new WriteRelation()
            {
                Input = new ReadRelation()
                {
                    NamedTable = new NamedTable() { Names = new List<string>() { "a" } },
                    BaseSchema = new NamedStruct()
                    {
                        Names = new List<string>() { "k", "v" },
                        Struct = new Struct() { Types = new List<SubstraitBaseType>() { new AnyType(), new AnyType() } }
                    }
                },
                NamedObject = new NamedTable() { Names = new List<string>() { "out" } },
                TableSchema = new NamedStruct() { Names = new List<string>() { "k", "v" } }
            });
            await InitializeOperator(sink);
            return sink;
        }

        private async Task Checkpoint(RecordingSink sink)
        {
            _checkpoint++;
            await SendCheckpoint(sink, _checkpoint);
            var done = EgressWaitForCheckpointDone();
            if (await Task.WhenAny(done, sink.Completion) != done)
            {
                await sink.Completion;
                throw new InvalidOperationException("The sink completed before its checkpoint was done");
            }
        }

        [Theory]
        [InlineData(1, 40, 7)]
        [InlineData(2, 3000, 250)]
        [InlineData(3, 20000, 1000)]
        public async Task RandomBatchesLeaveTheDestinationWithTheRowsThatAreLeft(int seed, int keys, int batchSize)
        {
            var sink = await CreateSink();
            var random = new Random(seed);
            // The row each key has now, as the stream sent it
            var current = new Dictionary<long, string>();
            int version = 0;
            for (int round = 0; round < 12; round++)
            {
                var changedKeys = new HashSet<long>();
                int batches = 1 + random.Next(4);
                for (int b = 0; b < batches; b++)
                {
                    var rows = new List<(int, long, string)>();
                    while (rows.Count < batchSize)
                    {
                        long key = random.Next(keys);
                        int kind = random.Next(10);
                        if (kind != 0)
                        {
                            // Only a row with weight changes its key
                            changedKeys.Add(key);
                        }
                        if (kind == 0)
                        {
                            // A row without weight, of a key that may not exist
                            rows.Add((0, key, "nothing"));
                        }
                        else if (current.TryGetValue(key, out var old) && kind < 4)
                        {
                            rows.Add((-1, key, old));
                            current.Remove(key);
                        }
                        else if (current.TryGetValue(key, out old))
                        {
                            // The old row goes, a new one comes, in one batch
                            string text = $"text {key} version {++version} {new string('x', random.Next(60))}";
                            rows.Add((-1, key, old));
                            rows.Add((1, key, text));
                            current[key] = text;
                        }
                        else
                        {
                            string text = $"text {key} version {++version}";
                            rows.Add((1, key, text));
                            current[key] = text;
                            if (kind == 9)
                            {
                                // Comes and goes at once: the row cancels
                                rows.Add((-1, key, text));
                                current.Remove(key);
                            }
                        }
                    }
                    await sink.SendAsync(Message(rows));
                }
                sink.Uploads.Clear();
                await Checkpoint(sink);

                Assert.Equal(current.OrderBy(x => x.Key).Select(x => $"{x.Key}={x.Value}"), sink.Destination.OrderBy(x => x.Key).Select(x => $"{x.Key}={x.Value}"));
                // Uploads: touched keys only, each once, in key order
                var uploaded = sink.Uploads.Select(x => long.Parse(x.Split(' ')[1])).ToList();
                Assert.Equal(uploaded.Distinct().Count(), uploaded.Count);
                // Every changed key and no other, in key order
                Assert.Equal(changedKeys.OrderBy(x => x), uploaded);
            }
        }

        [Fact]
        public async Task ZeroWeightRowsDoNotVisitUnchangedOutputLeaves()
        {
            var sink = await CreateSink();
            string text = new string('x', 512);
            await sink.SendAsync(Message(Enumerable.Range(0, 2048).Select(i => (1, (long)i, text)).ToList()));
            await Checkpoint(sink);
            var rows = Enumerable.Range(0, 2048).Select(i => (i == 0 ? 1 : 0, (long)i, text)).ToList();
            var message = Message(rows);
            try
            {
                await sink.ReceiveDirect(message.Data);
                var field = typeof(ColumnGroupedWriteOperator).GetField("_treeInserter", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var inserter = field.GetValue(sink)!;
                int visited = (int)inserter.GetType().GetProperty("LeafHitCount")!.GetValue(inserter)!;
                Assert.Equal(1, visited);
            }
            finally
            {
                message.Data.Data.Return();
                await sink.DisposeAsync();
            }
        }

        [Theory]
        [InlineData(0)]
        [InlineData(7)]
        public async Task UploadStopsReadingAfterTheFirstRowOfAChangedKey(int precedingRows)
        {
            var sink = await CreateSink();
            string text = new string('x', 4096);
            var input = Enumerable.Range(0, precedingRows).Select(i => (1, 0L, $"{i:D4}{text}"))
                .Concat(Enumerable.Range(0, 200).Select(i => (1, 1L, $"{i:D4}{text}"))).ToList();
            await sink.SendAsync(Message(input));
            await Checkpoint(sink);
            var message = Message([(1, 1, $"0000{text}")]);
            try
            {
                await sink.ReceiveDirect(message.Data);
                var tree = typeof(ColumnGroupedWriteOperator).GetField("m_tree", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(sink)!;
                if (precedingRows != 0)
                {
                    var typedTree = (IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)tree;
                    using var iterator = typedTree.CreateIterator();
                    await iterator.SeekFirst();
                    await foreach (var page in iterator)
                    {
                        // The first match occupies the leaf's last slot
                        Assert.Equal(precedingRows + 1, page.Keys.Count);
                        Assert.NotEqual(0, page.CurrentPage.next);
                        for (int i = 0; i < precedingRows; i++)
                        {
                            Assert.Equal(0, page.Keys._data.Columns[0].GetValueAt(i, default).AsLong);
                        }
                        Assert.Equal(1, page.Keys._data.Columns[0].GetValueAt(precedingRows, default).AsLong);
                        break;
                    }
                }
                var clientField = tree.GetType().GetField("m_stateClient", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var client = new CountingTreeClient((IStateClient<IBPlusTreeNode, BPlusTreeMetadata>)clientField.GetValue(tree)!);
                clientField.SetValue(tree, client);
                var method = typeof(ColumnGroupedWriteOperator).GetMethod("GetChangedRows", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var rows = (IAsyncEnumerable<ColumnWriteOperation>)method.Invoke(sink, null)!;
                int count = 0;
                await foreach (var row in rows)
                {
                    Assert.False(row.IsDeleted);
                    Assert.Equal($"0000{text}", row.EventBatchData.Columns[1].GetValueAt(row.Index, default).AsString.ToString());
                    count++;
                }
                Assert.Equal(1, count);
                Assert.Equal(1, client.LeafReads);
            }
            finally
            {
                message.Data.Data.Return();
                await sink.DisposeAsync();
            }
        }

        [Fact]
        public async Task UploadStopsReadingWhenAChangedKeyStartsAtTheEndOfALeaf()
        {
            var sink = await CreateSink();
            string text = new string('x', 4096);
            var load = new List<(int, long, string)>();
            for (long key = 0; key < 16; key++)
            {
                for (int i = 0; i < 30 + key; i++)
                {
                    load.Add((1, key, $"{i:D4}{text}"));
                }
            }
            await sink.SendAsync(Message(load));
            await Checkpoint(sink);

            var tree = (IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)typeof(ColumnGroupedWriteOperator).GetField("m_tree", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(sink)!;
            // The keys of each leaf, in order
            var leaves = new List<List<long>>();
            using (var iterator = tree.CreateIterator())
            {
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    var leafKeys = new List<long>();
                    foreach (var kv in page)
                    {
                        leafKeys.Add(kv.Key.referenceBatch.Columns[0].GetValueAt(kv.Key.RowIndex, default).AsLong);
                    }
                    leaves.Add(leafKeys);
                }
            }
            // A key whose first row ends a leaf and goes on
            long changed = -1;
            int fullLeavesAfter = 0;
            for (int j = 1; j + 1 < leaves.Count && changed < 0; j++)
            {
                long last = leaves[j][^1];
                long before = leaves[j].Count > 1 ? leaves[j][^2] : leaves[j - 1][^1];
                if (before != last && leaves[j + 1][0] == last)
                {
                    changed = last;
                    for (int n = j + 1; n < leaves.Count && leaves[n][^1] == last; n++)
                    {
                        fullLeavesAfter++;
                    }
                }
            }
            Assert.True(changed >= 0, $"No key starts at the end of a leaf in {leaves.Count} leaves");
            Assert.True(fullLeavesAfter >= 2, $"Key {changed} fills only {fullLeavesAfter} leaves after its first");

            var message = Message([(1, changed, $"0000{text}")]);
            try
            {
                await sink.ReceiveDirect(message.Data);
                var clientField = tree.GetType().GetField("m_stateClient", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var client = new CountingTreeClient((IStateClient<IBPlusTreeNode, BPlusTreeMetadata>)clientField.GetValue(tree)!);
                clientField.SetValue(tree, client);
                var method = typeof(ColumnGroupedWriteOperator).GetMethod("GetChangedRows", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var rows = (IAsyncEnumerable<ColumnWriteOperation>)method.Invoke(sink, null)!;
                int count = 0;
                await foreach (var row in rows)
                {
                    Assert.False(row.IsDeleted);
                    Assert.Equal($"0000{text}", row.EventBatchData.Columns[1].GetValueAt(row.Index, default).AsString.ToString());
                    count++;
                }
                Assert.Equal(1, count);
                // Found in its own leaf, no other is read
                Assert.Equal(1, client.LeafReads);
            }
            finally
            {
                message.Data.Data.Return();
                await sink.DisposeAsync();
            }
        }

        [Theory]
        [InlineData("_treeInserter")]
        [InlineData("_modifiedInserter")]
        public async Task FailedBulkReceiveReturnsTheIncomingRent(string inserterField)
        {
            var sink = await CreateSink();
            var message = Message([(1, 1, "a")]);
            var column = (Column)message.Data.Data.EventBatchData.Columns[0];
            var counter = typeof(Column).GetField("_rentCounter", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            typeof(ColumnGroupedWriteOperator).GetField(inserterField, System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.SetValue(sink, new FailingInserter());
            try
            {
                Assert.True(await sink.SendAsync(message));
                await Assert.ThrowsAsync<IOException>(async () => await sink.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
                await sink.DisposeAsync();
                Assert.Equal(0, (int)counter.GetValue(column)!);
                GC.KeepAlive(sink);
            }
            finally
            {
                if ((int)counter.GetValue(column)! > 0)
                {
                    message.Data.Data.Return();
                }
            }
        }

        [Fact]
        public async Task AKeyWhoseRowsCancelInAnEmptyTreeIsSentAsADelete()
        {
            var sink = await CreateSink();
            await sink.SendAsync(Message([(1, 5, "a"), (-1, 5, "a")]));
            await Checkpoint(sink);
            Assert.Equal(["delete 5"], sink.Uploads);
            Assert.Empty(sink.Destination);
        }

        [Fact]
        public async Task ABatchOfRowsWithoutWeightUploadsNothing()
        {
            var sink = await CreateSink();
            await sink.SendAsync(Message([(1, 1, "a")]));
            await Checkpoint(sink);
            sink.Uploads.Clear();
            await sink.SendAsync(Message([(0, 1, "a"), (0, 2, "b")]));
            await Checkpoint(sink);
            Assert.Empty(sink.Uploads);
            Assert.Equal("a", sink.Destination[1]);
        }

        [Fact]
        public async Task ARowWithoutWeightBesideOneWithWeightMarksNoKey()
        {
            var sink = await CreateSink();
            await sink.SendAsync(Message([(1, 1, "a"), (0, 2, "b"), (0, 1, "a")]));
            await Checkpoint(sink);
            Assert.Equal(["upsert 1"], sink.Uploads);
            Assert.Equal(["1=a"], sink.Destination.Select(x => $"{x.Key}={x.Value}"));
        }

        [Fact]
        public async Task AColumnOfNothingButNullsIsWrittenAsNulls()
        {
            var sink = await CreateSink();
            var allocator = GlobalMemoryManager.Instance;
            var keys = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator);
            var iterations = new PrimitiveList<uint>(allocator);
            for (long key = 1; key <= 3; key++)
            {
                keys.Add(new Int64Value(key));
                weights.Add(1);
                iterations.Add(0);
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { keys, AlwaysNullColumn.Instance })));
            batch.Data.Rent(1);
            await sink.SendAsync(new StreamMessage<StreamEventBatch>(batch, 1));
            await Checkpoint(sink);
            Assert.Equal(["1=NULL", "2=NULL", "3=NULL"], sink.Destination.OrderBy(x => x.Key).Select(x => $"{x.Key}={x.Value}"));
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        public async Task RemovedKeysThatEndedTheirLeavesAreSentAsDeletes(int everyNthLeaf)
        {
            var sink = await CreateSink();
            string text = new string('x', 4096);
            await sink.SendAsync(Message(Enumerable.Range(0, 96).Select(i => (1, (long)i, text)).ToList()));
            await Checkpoint(sink);

            var tree = (IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)typeof(ColumnGroupedWriteOperator).GetField("m_tree", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(sink)!;
            // The key that ends each leaf but the last
            var leafEnds = new List<long>();
            using (var iterator = tree.CreateIterator())
            {
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    if (page.CurrentPage.next != 0)
                    {
                        leafEnds.Add(page.Keys._data.Columns[0].GetValueAt(page.Keys.Count - 1, default).AsLong);
                    }
                }
            }
            Assert.True(leafEnds.Count >= 4, $"Only {leafEnds.Count + 1} leaves");

            // Their routes now end past their leaf's last row
            var removed = leafEnds.Where((_, i) => i % everyNthLeaf == 0).ToList();
            sink.Uploads.Clear();
            await sink.SendAsync(Message(removed.Select(k => (-1, k, text)).ToList()));
            await Checkpoint(sink);

            Assert.Equal(removed.Select(k => $"delete {k}"), sink.Uploads);
            Assert.Equal(Enumerable.Range(0, 96).Select(i => (long)i).Except(removed), sink.Destination.Keys.OrderBy(x => x));
        }
    }
}
