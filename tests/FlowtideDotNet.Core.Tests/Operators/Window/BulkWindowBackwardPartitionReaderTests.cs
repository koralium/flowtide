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
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Window.Bulk;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.Operators.Window
{
    // The rows before an anchor, wherever the anchor falls
    public class BulkWindowBackwardPartitionReaderTests : IAsyncLifetime
    {
        private StateManagerSync<object>? _stateManager;
        private FileCachePersistentStorage? _storage;
        private readonly string _directory = $"./data/temp/window_backward_reader_{Guid.NewGuid():N}";
        private IBPlusTree<ColumnRowReference, BulkWindowValue, ColumnKeyStorageContainer, BulkWindowValueContainer>? _tree;
        private readonly SortedDictionary<long, int> _weights = new SortedDictionary<long, int>();

        private static BulkWindowInsertComparer Comparer() => new BulkWindowInsertComparer(null, new List<int>() { 0 }, new List<int>() { 1 });

        public async Task InitializeAsync()
        {
            _storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = _directory });
            _stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = _directory + "_spill" }
            }, NullLoggerFactory.Instance, new Meter("window_backward_reader"), "window_backward_reader", GlobalMemoryManager.Instance);
            await _stateManager.InitializeAsync();
            _tree = await _stateManager.GetOrCreateClient("window").GetOrCreateTree("persistent_v1",
                new BPlusTreeOptions<ColumnRowReference, BulkWindowValue, ColumnKeyStorageContainer, BulkWindowValueContainer>()
                {
                    Comparer = Comparer(),
                    KeySerializer = new ColumnStoreSerializer(2, GlobalMemoryManager.Instance),
                    ValueSerializer = new BulkWindowValueContainerSerializer(1, GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    // Small pages: the middle partition spans many leaves
                    PageSizeBytes = 512,
                    UsePreviousPointers = true
                });
            // a and c around b; every seventh b row weighs nothing
            foreach (var (partition, count) in new[] { ("a", 40), ("b", 400), ("c", 40) })
            {
                for (long i = 0; i < count; i++)
                {
                    int weight = partition == "b" && i % 7 == 3 ? 0 : 1;
                    var row = Row(partition, i * 10);
                    await _tree.Upsert(row, new BulkWindowValue() { weight = weight });
                    row.referenceBatch.Dispose();
                    if (partition == "b")
                    {
                        _weights[i * 10] = weight;
                    }
                }
            }
        }

        public Task DisposeAsync()
        {
            _stateManager?.Dispose();
            // The manager leaves a storage it was given to its owner
            _storage?.Dispose();
            foreach (var directory in new[] { _directory, _directory + "_spill" })
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
            return Task.CompletedTask;
        }

        private static ColumnRowReference Row(string partition, long order)
        {
            var partitionColumn = Column.Create(GlobalMemoryManager.Instance);
            partitionColumn.Add(new StringValue(partition));
            var orderColumn = Column.Create(GlobalMemoryManager.Instance);
            orderColumn.Add(new Int64Value(order));
            return new ColumnRowReference() { referenceBatch = new EventBatchData(new Column[] { partitionColumn, orderColumn }), RowIndex = 0 };
        }

        private async Task<List<long>> RowsBefore(long anchor, string partition = "b")
        {
            using var reader = new BulkWindowBackwardPartitionReader(_tree!, Comparer(), new List<int>() { 0 });
            var anchorRow = Row(partition, anchor);
            try
            {
                await reader.Reset(anchorRow);
                var rows = new List<long>();
                while (await reader.MoveNextRow())
                {
                    Assert.Equal(partition, reader.Batch.Columns[0].GetValueAt(reader.RowIndex, default).AsString.ToString());
                    Assert.True(reader.Weight > 0);
                    rows.Add(reader.Batch.Columns[1].GetValueAt(reader.RowIndex, default).AsLong);
                }
                return rows;
            }
            finally
            {
                anchorRow.referenceBatch.Dispose();
            }
        }

        private List<long> Expected(long anchor)
        {
            return _weights.Where(x => x.Key < anchor && x.Value > 0).Select(x => x.Key).Reverse().ToList();
        }

        // The first row of each leaf starting inside b
        private async Task<List<long>> LeafStartsInB()
        {
            var starts = new List<long>();
            using var iterator = _tree!.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                if (page.Keys.Count > 0 && page.Keys.Data.Columns[0].GetValueAt(0, default).AsString.ToString() == "b")
                {
                    starts.Add(page.Keys.Data.Columns[1].GetValueAt(0, default).AsLong);
                }
            }
            return starts;
        }

        [Fact]
        public async Task AnAnchorThatIsARowReadsEveryRowBeforeIt()
        {
            foreach (long anchor in new long[] { 0, 10, 1500, 3990 })
            {
                Assert.Equal(Expected(anchor), await RowsBefore(anchor));
            }
        }

        [Fact]
        public async Task AnAnchorBetweenRowsReadsEveryRowBeforeIt()
        {
            foreach (long anchor in new long[] { 5, 1505, 3995 })
            {
                Assert.Equal(Expected(anchor), await RowsBefore(anchor));
            }
        }

        // The seek then starts in the leaf before: the same rows
        [Fact]
        public async Task AnAnchorJustBeforeALeafsFirstRowReadsEveryRowBeforeIt()
        {
            var starts = await LeafStartsInB();
            Assert.True(starts.Count > 10, starts.Count.ToString());
            foreach (long start in starts)
            {
                // The leaf's first row itself, and a missing key before it
                Assert.Equal(Expected(start), await RowsBefore(start));
                Assert.Equal(Expected(start - 1), await RowsBefore(start - 1));
            }
        }

        [Fact]
        public async Task AnAnchorBelowOrAboveThePartitionStaysInsideIt()
        {
            Assert.Empty(await RowsBefore(-5));
            Assert.Equal(Expected(long.MaxValue), await RowsBefore(100000));
            Assert.Equal(400 - 57, (await RowsBefore(100000)).Count);
        }

        // Below every row of the tree there is nothing
        [Fact]
        public async Task AnAnchorBelowTheWholeTreeReadsNothing()
        {
            Assert.Empty(await RowsBefore(-5, "a"));
            Assert.Empty(await RowsBefore(0, "a"));
            Assert.Equal([0L], await RowsBefore(5, "a"));
        }

        // Whole leaves lose their rows: the reader crosses the gap
        [Fact]
        public async Task AnAnchorAfterLeavesThatLostTheirRowsReadsEveryRowBeforeIt()
        {
            var starts = await LeafStartsInB();
            long from = starts[3];
            long to = starts[6];
            foreach (var order in _weights.Keys.Where(x => x >= from && x < to).ToList())
            {
                var row = Row("b", order);
                await _tree!.Delete(row);
                row.referenceBatch.Dispose();
                _weights.Remove(order);
            }
            foreach (long anchor in new long[] { from - 1, from, from + 5, to - 1, to, to + 10, 3995 })
            {
                Assert.Equal(Expected(anchor), await RowsBefore(anchor));
            }
        }

        [Fact]
        public async Task AnAnchorAroundEmptyLeavesReadsEveryRowBeforeIt()
        {
            var starts = await LeafStartsInB();
            Assert.True(starts.Count > 6, starts.Count.ToString());
            long from = starts[3];
            long to = starts[5];
            var emptied = new List<long>();
            using (var iterator = _tree!.CreateIterator())
            {
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    if (page.Keys.Count == 0 || page.Keys.Data.Columns[0].GetValueAt(0, default).AsString.ToString() != "b")
                    {
                        continue;
                    }
                    long first = page.Keys.Data.Columns[1].GetValueAt(0, default).AsLong;
                    if (first < from || first >= to)
                    {
                        continue;
                    }
                    for (int i = 0; i < page.Keys.Count; i++)
                    {
                        Assert.Equal("b", page.Keys.Data.Columns[0].GetValueAt(i, default).AsString.ToString());
                        Assert.True(_weights.Remove(page.Keys.Data.Columns[1].GetValueAt(i, default).AsLong));
                    }
                    emptied.Add(page.CurrentPage.Id);
                    page.EnterWriteLock();
                    try
                    {
                        page.Keys.RemoveRange(0, page.Keys.Count);
                        page.Values.RemoveRange(0, page.Values.Count);
                    }
                    finally
                    {
                        page.ExitWriteLock();
                    }
                    await page.SavePage(false);
                }
            }
            Assert.Equal(2, emptied.Count);

            var linkedEmptyPages = new List<long>();
            using (var iterator = _tree!.CreateIterator())
            {
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    if (!emptied.Contains(page.CurrentPage.Id))
                    {
                        continue;
                    }
                    Assert.Equal(0, page.Keys.Count);
                    Assert.Equal(0, page.Values.Count);
                    if (page.CurrentPage.Id == emptied[0])
                    {
                        Assert.NotEqual(0, page.CurrentPage.previous);
                        Assert.Equal(emptied[1], page.CurrentPage.next);
                    }
                    else
                    {
                        Assert.Equal(emptied[0], page.CurrentPage.previous);
                        Assert.NotEqual(0, page.CurrentPage.next);
                    }
                    linkedEmptyPages.Add(page.CurrentPage.Id);
                }
            }
            Assert.Equal(emptied, linkedEmptyPages);
            foreach (long anchor in new long[] { from - 1, from, from + 5, to - 1, to, to + 10, 3995 })
            {
                Assert.Equal(Expected(anchor), await RowsBefore(anchor));
            }
        }

    }
}
