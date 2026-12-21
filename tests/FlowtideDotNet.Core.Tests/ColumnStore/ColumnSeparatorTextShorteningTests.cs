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
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Text;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnSeparatorTextShorteningTests
    {
        // A number, then a text or binary value, then a payload
        private static EventBatchData Row(long first, object? second)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            columns[0].Add(new Int64Value(first));
            switch (second)
            {
                case string text:
                    columns[1].Add(new StringValue(text));
                    break;
                case byte[] bytes:
                    columns[1].Add(new BinaryValue(bytes));
                    break;
                default:
                    columns[1].Add(NullValue.Instance);
                    break;
            }
            columns[2].Add(new Int64Value(7));
            return new EventBatchData(columns);
        }

        private static ColumnSeparatorKeyContainer Page(MergeJoinInsertComparer comparer)
        {
            var serializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, comparer);
            return (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
        }

        private static byte[] Stored(ColumnSeparatorKeyContainer page, int index)
        {
            var value = page._data.Columns[1].GetValueAt(index, default);
            return value.Type == ArrowTypeId.String ? value.AsString.Span.ToArray() : value.AsBinary.ToArray();
        }

        // The stored text sorts between the two keys
        [Theory]
        [InlineData("apple", "banana", "b")]
        [InlineData("abc-with-a-long-tail", "abd-with-a-long-tail", "abd")]
        // One byte past the shared part is the whole right text
        [InlineData("customer-0001", "customer-0002", "customer-0001")]
        // The left text starts the right one: nothing shorter separates
        [InlineData("ab", "abc", "ab")]
        // Two byte letters: cut after the whole letter
        [InlineData("a\u00e91", "a\u00f62zzz", "a\u00f6")]
        // A cut inside a three byte letter saves nothing
        [InlineData("a\u00e9", "a\u20aczzz", "a\u00e9")]
        [InlineData("a\u20acx-and-more", "a\u20adyyyy", "a\u20ad")]
        public void TheDecidingTextIsCutToWhatSeparates(string left, string right, string expected)
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 3);
            using var page = Page(comparer);
            using var leftRow = Row(1, left);
            using var rightRow = Row(1, right);
            var leftKey = new ColumnRowReference { referenceBatch = leftRow, RowIndex = 0 };
            var rightKey = new ColumnRowReference { referenceBatch = rightRow, RowIndex = 0 };

            comparer.InsertSeparator(page, 0, in leftKey, in rightKey);

            var stored = Stored(page, 0);
            Assert.Equal(expected, Encoding.UTF8.GetString(stored));
            Assert.True(Encoding.UTF8.GetBytes(left).AsSpan().SequenceCompareTo(stored) <= 0);
            Assert.True(stored.AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(right)) < 0);
            // The number and the text are held, the payload is not
            Assert.Equal(2, page.SeparatorLengths!.GetLength(0));
            // The left key routes left, the right key right
            Assert.True(comparer.CompareTo(in leftKey, page, 0) <= 0);
            Assert.True(comparer.CompareTo(in rightKey, page, 0) > 0);

            // An update writes the same
            comparer.UpdateSeparator(page, 0, in leftKey, in rightKey);
            Assert.Equal(expected, Encoding.UTF8.GetString(Stored(page, 0)));
        }

        [Fact]
        public void BinaryValuesAreCutByTheByte()
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 3);
            using var page = Page(comparer);
            using var leftRow = Row(1, new byte[] { 1, 2, 3, 4 });
            using var rightRow = Row(1, new byte[] { 1, 0xC5, 0x80, 7, 8 });
            var leftKey = new ColumnRowReference { referenceBatch = leftRow, RowIndex = 0 };
            var rightKey = new ColumnRowReference { referenceBatch = rightRow, RowIndex = 0 };

            comparer.InsertSeparator(page, 0, in leftKey, in rightKey);

            // Binary has no letters: any byte is a cut
            Assert.Equal(new byte[] { 1, 0xC5 }, Stored(page, 0));
        }

        // Whole unless two texts decide
        [Theory]
        [InlineData(1, null, 1, "text")]
        [InlineData(1, "one-long-text", 2, "another-long-text")]
        public void OtherSeparatorsKeepTheLeftKey(long leftNumber, string? leftText, long rightNumber, string rightText)
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 3);
            using var page = Page(comparer);
            using var leftRow = Row(leftNumber, leftText);
            using var rightRow = Row(rightNumber, rightText);
            var leftKey = new ColumnRowReference { referenceBatch = leftRow, RowIndex = 0 };
            var rightKey = new ColumnRowReference { referenceBatch = rightRow, RowIndex = 0 };

            comparer.InsertSeparator(page, 0, in leftKey, in rightKey);

            if (leftNumber != rightNumber)
            {
                // The number decides: the text is not held at all
                Assert.Equal(1, page.SeparatorLengths!.GetLength(0));
                return;
            }
            Assert.Equal(ArrowTypeId.Null, page._data.Columns[1].GetTypeAt(0, default));
        }

        [Fact]
        public void SwitchedOffTheLeftTextIsStoredWhole()
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 3) { ShortenDecidingText = false };
            using var page = Page(comparer);
            using var leftRow = Row(1, "apple");
            using var rightRow = Row(1, "banana");

            comparer.InsertSeparator(page, 0, new ColumnRowReference { referenceBatch = leftRow, RowIndex = 0 }, new ColumnRowReference { referenceBatch = rightRow, RowIndex = 0 });

            Assert.Equal("apple", Encoding.UTF8.GetString(Stored(page, 0)));
        }

        [Fact]
        public void FullLengthReplacementPreservesUncomparedColumn()
        {
            // Column 2 is uncompared (FirstPosition[2] == NoPosition)
            var layout = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 3);
            using var page = new ColumnSeparatorKeyContainer(3, layout, GlobalMemoryManager.Instance);
            using var row = Row(1, "apple");
            var key = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
            var replacement = new DataValueContainer { _type = ArrowTypeId.String, _stringValue = new StringValue("b") };

            // positions == PositionCount -> raw == 0 (full separator), must write every physical column
            page.InsertShortened(0, key, positions: 2, replacedColumn: 1, replacement: replacement);

            Assert.Equal(0, page.SeparatorLengths!.GetRaw(0));
            Assert.False(page.IsOmitted(2, 0));
            Assert.Equal("b", Encoding.UTF8.GetString(Stored(page, 0)));
            Assert.Equal(ArrowTypeId.Int64, page._data.Columns[2].GetTypeAt(0, default));
            Assert.Equal(7L, page._data.Columns[2].GetValueAt(0, default).AsLong);

            // UpdateShortened has the same raw == 0 full-separator path
            page.UpdateShortened(0, key, positions: 2, replacedColumn: 1, replacement: replacement);
            Assert.Equal(ArrowTypeId.Int64, page._data.Columns[2].GetTypeAt(0, default));
            Assert.Equal(7L, page._data.Columns[2].GetValueAt(0, default).AsLong);
        }

        private static async Task<ColumnTree> Open(StateManagerSync<object> manager, string name, bool shorten)
        {
            return (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree(name,
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    // The text first, then the number
                    Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 3) { ShortenDecidingText = shorten },
                    SeparatorMode = SeparatorMode.Truncated,
                    KeySerializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = 2048
                });
        }

        private static async Task<(long internalBytes, List<(string text, long number, int value)> rows)> Read(ColumnTree tree)
        {
            long internalBytes = 0;
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    internalBytes += inner.GetByteSize();
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                node.Return();
            }
            var rows = new List<(string, long, int)>();
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    rows.Add((row.Key.referenceBatch.Columns[1].GetValueAt(row.Key.RowIndex, default).AsString.ToString(), row.Key.referenceBatch.Columns[0].GetValueAt(row.Key.RowIndex, default).AsLong, row.Value));
                }
            }
            return (internalBytes, rows);
        }

        // Texts that differ early: same rows, smaller internal pages
        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        public async Task ATreeOfTextKeysReadsTheSameWithShorterSeparators(int seed)
        {
            string directory = $"./data/temp/text_shortening_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("text_shortening");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "text_shortening", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var shortened = await Open(manager, "shortened", true);
                var whole = await Open(manager, "whole", false);
                var model = new SortedDictionary<(string, long), int>(Comparer<(string, long)>.Create((x, y) =>
                {
                    int text = string.CompareOrdinal(x.Item1, y.Item1);
                    return text != 0 ? text : x.Item2.CompareTo(y.Item2);
                }));
                var random = new Random(seed);
                for (int step = 1; step <= 9000; step++)
                {
                    // Letters with accents too; long tails after the part that differs
                    string text = $"{(char)('a' + random.Next(20))}{(random.Next(4) == 0 ? "\u00e9" : "k")}{random.Next(40):D2}-" + new string('t', 30 + random.Next(20));
                    long number = random.Next(5);
                    using var row = Row(number, text);
                    var key = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
                    bool delete = step is > 4000 and < 6000 && random.Next(2) == 0;
                    foreach (var tree in new[] { shortened, whole })
                    {
                        if (delete)
                        {
                            await tree.Delete(key);
                        }
                        else
                        {
                            await tree.Upsert(key, step);
                        }
                    }
                    if (delete)
                    {
                        model.Remove((text, number));
                    }
                    else
                    {
                        model[(text, number)] = step;
                    }
                    if (step % 97 == 0)
                    {
                        var found = await shortened.GetValue(key);
                        Assert.Equal(!delete, found.found);
                    }
                }
                var a = await Read(shortened);
                var b = await Read(whole);
                Assert.Equal(model.Select(x => (x.Key.Item1, x.Key.Item2, x.Value)), a.rows);
                Assert.Equal(a.rows, b.rows);
                Assert.True(a.internalBytes < b.internalBytes * 0.75, $"{a.internalBytes} bytes of internal pages for {b.internalBytes}");
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }
    }
}
