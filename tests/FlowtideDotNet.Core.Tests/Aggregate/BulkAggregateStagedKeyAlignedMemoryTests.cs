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
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;
using System.Collections;

namespace FlowtideDotNet.Core.Tests.Aggregate
{
    public class BulkAggregateStagedKeyAlignedMemoryTests
    {
        [Fact]
        public async Task SingleHotGroupDrainMustNotMaterializeItsEntireSpilledGeneration()
        {
            // Model a spilled generation using one live source page at a time.
            await using var pages = new SingleGroupPages(pageCount: 256, rowsPerPage: 32, payloadBytes: 1024);
            var allocator = new TrackingAllocator();
            var cursor = new StagedTree.KeyAlignedCursor();
            EventBatchWeighted? chunk = null;
            try
            {
                chunk = await StagedTree.ReadKeyAlignedSortedChunk(
                    pages, new[] { 0 }, columnCount: 2, maxPages: 1,
                    allocator, cursor, CancellationToken.None);
                Assert.NotNull(chunk);
                Assert.True(cursor.LastGroupContinues);
            }
            finally
            {
                chunk?.Return();
            }

            Assert.Equal(0L, allocator.ActiveBytes);
            Assert.True(allocator.PeakBytes <= 256 * 1024,
                $"One-page draining copied {allocator.PeakBytes:N0} native bytes from {pages.PagesRead} source pages before aggregate processing could begin. A group may exceed the page cache; drain memory must be bounded independently of its generation's size.");
        }

        [Fact]
        public async Task ReadKeyAlignedSortedChunk_MultiPageSingleGroupDrainsInBoundedChunksAndClearsFlagAtEof()
        {
            await using var pages = new SingleGroupPages(pageCount: 5, rowsPerPage: 16, payloadBytes: 64);
            var allocator = new TrackingAllocator();
            var cursor = new StagedTree.KeyAlignedCursor();

            var chunkCounts = new List<int>();
            var continuingFlags = new List<bool>();
            while (true)
            {
                var chunk = await StagedTree.ReadKeyAlignedSortedChunk(
                    pages, new[] { 0 }, columnCount: 2, maxPages: 1,
                    allocator, cursor, CancellationToken.None);
                if (chunk == null)
                {
                    break;
                }
                try
                {
                    chunkCounts.Add(chunk.Count);
                    continuingFlags.Add(cursor.LastGroupContinues);
                }
                finally
                {
                    chunk.Return();
                }
            }

            Assert.Equal(new[] { 32, 32, 16 }, chunkCounts);
            Assert.Equal(new[] { true, true, false }, continuingFlags);
            Assert.Equal(0L, allocator.ActiveBytes);
        }

        [Fact]
        public async Task ReadKeyAlignedSortedChunk_MultiColumnAndNullKeyBoundaries()
        {
            // Page 1: (null, null) x2, (null, "a") x2
            // Page 2: (null, "a") x2 (continues across boundary), (1, null) x2
            // Page 3: (1, null) x1 (continues across boundary), (1, "b") x2
            var pageData = new List<(long? k0, string? k1, long v)[]>
            {
                new (long?, string?, long)[] { (null, null, 1), (null, null, 2), (null, "a", 3), (null, "a", 4) },
                new (long?, string?, long)[] { (null, "a", 5), (null, "a", 6), (1, null, 7), (1, null, 8) },
                new (long?, string?, long)[] { (1, null, 9), (1, "b", 10), (1, "b", 11) },
            };

            await using var pages = new CustomMultiKeyPages(pageData);
            var allocator = new TrackingAllocator();
            var cursor = new StagedTree.KeyAlignedCursor();
            var keyOrder = new[] { 0, 1 };

            var chunkRowCounts = new List<int>();
            var chunkValues = new List<List<long>>();
            while (true)
            {
                var chunk = await StagedTree.ReadKeyAlignedSortedChunk(
                    pages, keyOrder, columnCount: 3, maxPages: 1,
                    allocator, cursor, CancellationToken.None);
                if (chunk == null)
                {
                    break;
                }
                try
                {
                    Assert.False(cursor.LastGroupContinues);
                    chunkRowCounts.Add(chunk.Count);
                    var vals = new List<long>(chunk.Count);
                    for (int i = 0; i < chunk.Count; i++)
                    {
                        vals.Add(chunk.EventBatchData.Columns[2].GetValueAt(i, default).AsLong);
                    }
                    chunkValues.Add(vals);
                }
                finally
                {
                    chunk.Return();
                }
            }

            // Chunk 1: page 1 (4 rows) + matching (null,"a") prefix on page 2 (2 rows) = 6 rows (vals 1..6)
            // Chunk 2: remainder of page 2 ((1,null) x2) + matching (1,null) on page 3 (1 row) = 3 rows (vals 7..9)
            // Chunk 3: remainder of page 3 ((1,"b") x2) = 2 rows (vals 10..11)
            Assert.Equal(new[] { 6, 3, 2 }, chunkRowCounts);
            Assert.Equal(new long[] { 1, 2, 3, 4, 5, 6 }, chunkValues[0]);
            Assert.Equal(new long[] { 7, 8, 9 }, chunkValues[1]);
            Assert.Equal(new long[] { 10, 11 }, chunkValues[2]);
            Assert.Equal(0L, allocator.ActiveBytes);
        }

        [Fact]
        public async Task ReadKeyAlignedSortedChunk_MidReadCancellationLeavesZeroNativeLeaks()
        {
            using var cts = new CancellationTokenSource();
            await using var pages = new SingleGroupPages(pageCount: 10, rowsPerPage: 16, payloadBytes: 256, onMoveNext: pageIndex =>
            {
                if (pageIndex == 1)
                {
                    cts.Cancel();
                }
            });
            var allocator = new TrackingAllocator();
            var cursor = new StagedTree.KeyAlignedCursor();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                await StagedTree.ReadKeyAlignedSortedChunk(
                    pages, new[] { 0 }, columnCount: 2, maxPages: 2,
                    allocator, cursor, cts.Token);
            });

            Assert.Equal(0L, allocator.ActiveBytes);
        }

        private sealed class TrackingAllocator : IMemoryAllocator
        {
            public long ActiveBytes { get; private set; }
            public long PeakBytes { get; private set; }

            public IMemoryOwner<byte> Allocate(int size, int alignment) => GlobalMemoryManager.Instance.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => GlobalMemoryManager.Instance.Realloc(memory, size, alignment);

            public void RegisterAllocationToMetrics(int size)
            {
                ActiveBytes += size;
                PeakBytes = Math.Max(PeakBytes, ActiveBytes);
            }

            public void RegisterFreeToMetrics(int size) => ActiveBytes -= size;
        }

        private sealed class SingleGroupPages : IAsyncEnumerator<IBPlusTreePageIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>
        {
            private readonly int _pageCount;
            private readonly int _rowsPerPage;
            private readonly string _payload;
            private readonly Action<int>? _onMoveNext;
            private TestPage? _current;

            public int PagesRead { get; private set; }
            public IBPlusTreePageIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> Current => _current!;

            public SingleGroupPages(int pageCount, int rowsPerPage, int payloadBytes, Action<int>? onMoveNext = null)
            {
                _pageCount = pageCount;
                _rowsPerPage = rowsPerPage;
                _payload = new string('p', payloadBytes);
                _onMoveNext = onMoveNext;
            }

            public ValueTask<bool> MoveNextAsync()
            {
                _current?.Dispose();
                _current = null;
                if (PagesRead == _pageCount)
                {
                    return ValueTask.FromResult(false);
                }

                IColumn[] columns = new IColumn[]
                {
                    Column.Create(GlobalMemoryManager.Instance),
                    Column.Create(GlobalMemoryManager.Instance)
                };
                var values = new MultiJoinWeightContainer(GlobalMemoryManager.Instance);
                for (int row = 0; row < _rowsPerPage; row++)
                {
                    columns[0].Add(new Int64Value(1));
                    columns[1].Add(new StringValue(_payload + (PagesRead * _rowsPerPage + row).ToString("D8")));
                    values.Insert(row, new MultiJoinWeight(1));
                }
                _current = new TestPage(new ColumnKeyStorageContainer(2, new EventBatchData(columns), _rowsPerPage), values);
                PagesRead++;
                _onMoveNext?.Invoke(PagesRead);
                return ValueTask.FromResult(true);
            }

            public ValueTask DisposeAsync()
            {
                _current?.Dispose();
                _current = null;
                return ValueTask.CompletedTask;
            }
        }

        private sealed class CustomMultiKeyPages : IAsyncEnumerator<IBPlusTreePageIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>
        {
            private readonly List<(long? k0, string? k1, long v)[]> _pages;
            private int _index;
            private TestPage? _current;

            public IBPlusTreePageIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> Current => _current!;

            public CustomMultiKeyPages(List<(long? k0, string? k1, long v)[]> pages)
            {
                _pages = pages;
            }

            public ValueTask<bool> MoveNextAsync()
            {
                _current?.Dispose();
                _current = null;
                if (_index >= _pages.Count)
                {
                    return ValueTask.FromResult(false);
                }
                var rows = _pages[_index++];
                IColumn[] columns = new IColumn[]
                {
                    Column.Create(GlobalMemoryManager.Instance),
                    Column.Create(GlobalMemoryManager.Instance),
                    Column.Create(GlobalMemoryManager.Instance)
                };
                var values = new MultiJoinWeightContainer(GlobalMemoryManager.Instance);
                for (int r = 0; r < rows.Length; r++)
                {
                    if (rows[r].k0.HasValue) columns[0].Add(new Int64Value(rows[r].k0!.Value));
                    else columns[0].Add(NullValue.Instance);

                    if (rows[r].k1 != null) columns[1].Add(new StringValue(rows[r].k1!));
                    else columns[1].Add(NullValue.Instance);

                    columns[2].Add(new Int64Value(rows[r].v));
                    values.Insert(r, new MultiJoinWeight(1));
                }
                _current = new TestPage(new ColumnKeyStorageContainer(3, new EventBatchData(columns), rows.Length), values);
                return ValueTask.FromResult(true);
            }

            public ValueTask DisposeAsync()
            {
                _current?.Dispose();
                _current = null;
                return ValueTask.CompletedTask;
            }
        }

        private sealed class TestPage : IBPlusTreePageIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>, IDisposable
        {
            public ColumnKeyStorageContainer Keys { get; }
            public MultiJoinWeightContainer Values { get; }
            public LeafNode<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CurrentPage => throw new NotSupportedException();

            public TestPage(ColumnKeyStorageContainer keys, MultiJoinWeightContainer values)
            {
                Keys = keys;
                Values = values;
            }

            public ValueTask SavePage(bool checkForResize) => throw new NotSupportedException();
            public void EnterWriteLock() => throw new NotSupportedException();
            public void ExitWriteLock() => throw new NotSupportedException();
            public IEnumerator<KeyValuePair<ColumnRowReference, MultiJoinWeight>> GetEnumerator() => throw new NotSupportedException();
            IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

            public void Dispose()
            {
                Keys.Dispose();
                Values.Dispose();
            }
        }
    }
}
