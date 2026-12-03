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
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public class GroupedWriteCompositeKeyTests : OperatorTestBase, IDisposable
    {
        private readonly string _directory = $"./data/groupedWriteCompositeKeyTests/{Guid.NewGuid():N}";
        private FileCachePersistentStorage? _storage;
        private long _checkpoint;

        protected override StateManagerOptions CreateStateManagerOptions()
        {
            _storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/persistent" });
            return new StateManagerOptions()
            {
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/tmp" },
                // Small pages, so keys span leaves and leaves merge
                DefaultBPlusTreePageSizeBytes = 2048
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

        private readonly record struct Key(long A, string? B);

        private sealed class KeySink : ColumnGroupedWriteOperator
        {
            public KeySink(WriteRelation relation, ExecutionMode mode = ExecutionMode.OnCheckpoint)
                : base(mode, relation, new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 })
            {
            }

            public List<(Key key, bool deleted, string? text)> Uploads { get; } = new();

            public override string DisplayName => "key sink";

            protected override void Checkpoint(long checkpointTime)
            {
            }

            // Key is column 2 then column 1
            protected override ValueTask<IReadOnlyList<int>> GetPrimaryKeyColumns()
            {
                return ValueTask.FromResult<IReadOnlyList<int>>(new List<int>() { 2, 1 });
            }

            protected override async Task UploadChanges(IAsyncEnumerable<ColumnWriteOperation> rows, Watermark watermark, bool isInitialData, CancellationToken cancellationToken)
            {
                await foreach (var row in rows)
                {
                    long a = row.EventBatchData.Columns[1].GetValueAt(row.Index, default).AsLong;
                    var bValue = row.EventBatchData.Columns[2].GetValueAt(row.Index, default);
                    string? b = bValue.Type == ArrowTypeId.Null ? null : bValue.AsString.ToString();
                    string? text = row.IsDeleted ? null : row.EventBatchData.Columns[0].GetValueAt(row.Index, default).AsString.ToString();
                    Uploads.Add((new Key(a, b), row.IsDeleted, text));
                }
            }
        }

        private static StreamMessage<StreamEventBatch> Message(List<(int weight, Key key, string text)> rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            var texts = Column.Create(allocator);
            var aColumn = Column.Create(allocator);
            var bColumn = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator);
            var iterations = new PrimitiveList<uint>(allocator);
            foreach (var (weight, key, text) in rows)
            {
                texts.Add(new StringValue(text));
                aColumn.Add(new Int64Value(key.A));
                if (key.B == null)
                {
                    bColumn.Add(NullValue.Instance);
                }
                else
                {
                    bColumn.Add(new StringValue(key.B));
                }
                weights.Add(weight);
                iterations.Add(0);
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { texts, aColumn, bColumn })));
            batch.Data.Rent(1);
            return new StreamMessage<StreamEventBatch>(batch, 1);
        }

        private async Task<KeySink> CreateSink(ExecutionMode mode = ExecutionMode.OnCheckpoint)
        {
            var sink = new KeySink(new WriteRelation()
            {
                Input = new ReadRelation()
                {
                    NamedTable = new NamedTable() { Names = new List<string>() { "a" } },
                    BaseSchema = new NamedStruct()
                    {
                        Names = new List<string>() { "v", "a", "b" },
                        Struct = new Struct() { Types = new List<SubstraitBaseType>() { new AnyType(), new AnyType(), new AnyType() } }
                    }
                },
                NamedObject = new NamedTable() { Names = new List<string>() { "out" } },
                TableSchema = new NamedStruct() { Names = new List<string>() { "v", "a", "b" } }
            }, mode);
            await InitializeOperator(sink);
            return sink;
        }

        private async Task Checkpoint(KeySink sink)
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

        // Nulls first, then ordinal, then the number
        private static int CompareKeys(Key x, Key y)
        {
            if (x.B == null && y.B != null)
            {
                return -1;
            }
            if (x.B != null && y.B == null)
            {
                return 1;
            }
            int compare = string.CompareOrdinal(x.B, y.B);
            return compare != 0 ? compare : x.A.CompareTo(y.A);
        }

        [Theory]
        [InlineData(11, 300, 60)]
        [InlineData(12, 2000, 400)]
        [InlineData(13, 6000, 1000)]
        public async Task KeysWithManyRowsAcrossSmallLeavesUploadOnceInOrder(int seed, int keyCount, int batchSize)
        {
            var sink = await CreateSink();
            var random = new Random(seed);
            // Weight of each full row the stream holds
            var weights = new Dictionary<(Key key, string text), int>();
            var rowsByKey = new Dictionary<Key, List<string>>();
            int version = 0;

            Key RandomKey()
            {
                long a = random.Next(keyCount / 10 + 1);
                string? b = random.Next(50) == 0 ? null : $"b{random.Next(10):D3}";
                return new Key(a, b);
            }

            void Change(List<(int, Key, string)> rows, int weight, Key key, string text)
            {
                rows.Add((weight, key, text));
                if (weight == 0)
                {
                    return;
                }
                weights.TryGetValue((key, text), out var w);
                w += weight;
                if (!rowsByKey.TryGetValue(key, out var list))
                {
                    list = new List<string>();
                    rowsByKey[key] = list;
                }
                if (w == 0)
                {
                    weights.Remove((key, text));
                    list.Remove(text);
                }
                else
                {
                    if (!weights.ContainsKey((key, text)))
                    {
                        list.Add(text);
                    }
                    weights[(key, text)] = w;
                }
            }

            for (int round = 0; round < 10; round++)
            {
                var marked = new HashSet<Key>();
                int batches = 1 + random.Next(3);
                for (int b = 0; b < batches; b++)
                {
                    var rows = new List<(int, Key, string)>();
                    while (rows.Count < batchSize)
                    {
                        var key = RandomKey();
                        rowsByKey.TryGetValue(key, out var live);
                        int kind = random.Next(12);
                        string text = $"t{++version:D7} {new string('x', random.Next(40, 120))}";
                        if (kind == 0)
                        {
                            Change(rows, 0, key, text);
                            continue;
                        }
                        marked.Add(key);
                        if (live != null && live.Count > 0 && kind < 5)
                        {
                            // One live row of the key goes
                            Change(rows, -1, key, live[random.Next(live.Count)]);
                        }
                        else if (live != null && live.Count > 0 && kind < 7)
                        {
                            // Every row of the key goes
                            foreach (var old in live.ToList())
                            {
                                while (weights.ContainsKey((key, old)))
                                {
                                    Change(rows, -1, key, old);
                                }
                            }
                        }
                        else if (kind == 7)
                        {
                            // The same row twice in one batch
                            Change(rows, 1, key, text);
                            Change(rows, 1, key, text);
                        }
                        else if (kind == 8)
                        {
                            // Comes and goes in one batch
                            Change(rows, 1, key, text);
                            Change(rows, -1, key, text);
                        }
                        else
                        {
                            // Another row for the key
                            Change(rows, 1, key, text);
                        }
                    }
                    await sink.SendAsync(Message(rows));
                }
                sink.Uploads.Clear();
                await Checkpoint(sink);

                var uploaded = sink.Uploads;
                // Each marked key once, nothing else
                Assert.Equal(marked.Count, uploaded.Count);
                Assert.Equal(marked.OrderBy(x => x.A).ThenBy(x => x.B, StringComparer.Ordinal), uploaded.Select(x => x.key).OrderBy(x => x.A).ThenBy(x => x.B, StringComparer.Ordinal));
                for (int i = 1; i < uploaded.Count; i++)
                {
                    Assert.True(CompareKeys(uploaded[i - 1].key, uploaded[i].key) < 0, $"Upload {i} out of key order: {uploaded[i - 1].key} then {uploaded[i].key}");
                }
                foreach (var (key, deleted, text) in uploaded)
                {
                    rowsByKey.TryGetValue(key, out var live);
                    bool hasRow = live != null && live.Count > 0;
                    if (key.B == null)
                    {
                        // A null key part is never found
                        Assert.True(deleted, $"Key {key} with a null part was not sent as a delete");
                        continue;
                    }
                    Assert.True(hasRow != deleted, $"Key {key}: rows left {live?.Count ?? 0}, sent as {(deleted ? "delete" : "upsert")}");
                    if (!deleted)
                    {
                        Assert.Contains(text, live!);
                    }
                }
            }
        }

        [Fact]
        public async Task ASendAfterARestartWithNoChangedKeysLeftDoesNotFail()
        {
            var sink = await CreateSink(ExecutionMode.OnWatermark);
            // First checkpoint sends the empty initial data
            await Checkpoint(sink);
            await sink.SendAsync(Message([(1, new Key(1, "b001"), "a"), (1, new Key(2, "b001"), "b")]));
            // Not sent yet, a checkpoint does not send in this mode
            await Checkpoint(sink);
            Assert.Empty(sink.Uploads);

            // Opened again from that checkpoint, the changed keys are gone
            await ReinitializeOperator(sink);
            await SendWatermark(sink, new Dictionary<string, AbstractWatermarkValue>() { { "w", LongWatermarkValue.Create(1) } });
            await Checkpoint(sink);
            Assert.False(sink.Completion.IsFaulted);
        }

        [Fact]
        public async Task ASendAfterARestartWithNoChangedKeysLeftDoesNotFailAfterEarlierSends()
        {
            var sink = await CreateSink(ExecutionMode.OnWatermark);
            await Checkpoint(sink);
            await sink.SendAsync(Message([(1, new Key(1, "b001"), "a")]));
            // An earlier send with changed keys
            await SendWatermark(sink, new Dictionary<string, AbstractWatermarkValue>() { { "w", LongWatermarkValue.Create(1) } });
            await sink.SendAsync(Message([(1, new Key(2, "b001"), "b")]));
            await Checkpoint(sink);
            Assert.Single(sink.Uploads);

            // Opened again from that checkpoint, the changed keys are gone
            await ReinitializeOperator(sink);
            sink.Uploads.Clear();
            await SendWatermark(sink, new Dictionary<string, AbstractWatermarkValue>() { { "w", LongWatermarkValue.Create(2) } });
            await Checkpoint(sink);
            Assert.False(sink.Completion.IsFaulted);
        }
    }
}
