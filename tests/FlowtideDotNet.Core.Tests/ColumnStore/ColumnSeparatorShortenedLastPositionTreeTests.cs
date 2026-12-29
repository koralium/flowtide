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
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Text compared last: full separators with a cut last value
    public class ColumnSeparatorShortenedLastPositionTreeTests
    {
        // Counts separators rebuilt after leaves trade rows
        private sealed class UpdateCountingComparer : MergeJoinInsertComparer, IBPlusTreeSeparatorComparer<ColumnRowReference, ColumnKeyStorageContainer>
        {
            public static int Updates;

            public UpdateCountingComparer() : base(new List<int> { 0, 2 }, 3)
            {
            }

            void IBPlusTreeSeparatorComparer<ColumnRowReference, ColumnKeyStorageContainer>.UpdateSeparator(ColumnKeyStorageContainer destination, int destinationIndex, in ColumnRowReference leftMax, in ColumnRowReference rightMin)
            {
                Interlocked.Increment(ref Updates);
                UpdateSeparator(destination, destinationIndex, in leftMax, in rightMin);
            }
        }

        private static EventBatchData Row(long number, byte[] text, bool binary)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            columns[0].Add(new Int64Value(number));
            if (binary)
            {
                columns[1].Add(new BinaryValue(text));
            }
            else
            {
                columns[1].Add(new StringValue(text));
            }
            columns[2].Add(new Int64Value(7));
            return new EventBatchData(columns);
        }

        private static async Task<ColumnTree> Open(StateManagerSync<object> manager, string name, SeparatorMode mode, bool shorten)
        {
            return (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree(name,
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    // The number, the payload, then the text
                    Comparer = shorten ? new UpdateCountingComparer() : new MergeJoinInsertComparer(new List<int> { 0, 2 }, 3) { ShortenDecidingText = false },
                    SeparatorMode = mode,
                    KeySerializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = 512
                });
        }

        private static async Task<List<string>> Scan(ColumnTree tree)
        {
            var rows = new List<string>();
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    var text = row.Key.referenceBatch.Columns[1].GetValueAt(row.Key.RowIndex, default).AsBinary.ToArray();
                    rows.Add($"{row.Key.referenceBatch.Columns[0].GetValueAt(row.Key.RowIndex, default).AsLong}:{Convert.ToHexString(text)}={row.Value}");
                }
            }
            return rows;
        }

        // Full separators whose text is no key's text
        private static async Task<int> CutFullSeparators(ColumnTree tree, HashSet<string> written)
        {
            int count = 0;
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    for (int i = 0; i < inner.keys.Count; i++)
                    {
                        if (inner.keys.SeparatorLengths!.GetLength(i) == 3)
                        {
                            var number = inner.keys._data.Columns[0].GetValueAt(i, default).AsLong;
                            var text = inner.keys._data.Columns[1].GetValueAt(i, default).AsBinary.ToArray();
                            if (!written.Contains($"{number}:{Convert.ToHexString(text)}"))
                            {
                                count++;
                            }
                        }
                    }
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                node.Return();
            }
            return count;
        }

        private static byte[] Text(Random random)
        {
            // Shared starts, letters of several bytes, then a long tail
            var parts = new[] { "a", "ab", "\u00e9", "\u20ac", "z", "\u00ff" };
            var text = parts[random.Next(parts.Length)] + parts[random.Next(parts.Length)] + random.Next(30).ToString("D2") + new string('t', 20 + random.Next(20));
            var bytes = System.Text.Encoding.UTF8.GetBytes(text);
            if (random.Next(8) == 0)
            {
                // A top byte as well
                bytes[random.Next(bytes.Length)] = 0xFF;
            }
            return bytes;
        }

        [Theory]
        [InlineData(false, 1)]
        [InlineData(true, 2)]
        public async Task CutLastValuesReadTheSameThroughDeletesAndARollback(bool binary, int seed)
        {
            Interlocked.Exchange(ref UpdateCountingComparer.Updates, 0);
            string directory = $"./data/temp/last_position_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("last_position");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "last_position", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var cut = await Open(manager, "cut", SeparatorMode.Truncated, true);
                var full = await Open(manager, "full", SeparatorMode.FullKeys, false);
                var random = new Random(seed);
                var written = new HashSet<string>();
                var live = new List<(long number, byte[] text)>();
                List<string>? saved = null;
                List<(long number, byte[] text)>? savedLive = null;
                int cutSeen = 0;
                for (int step = 1; step <= 12000; step++)
                {
                    long number = random.Next(3);
                    var text = Text(random);
                    // Deletes of live keys empty leaves: borrows and merges
                    bool delete = live.Count > 0 && step > 3000 && (step < 8000 ? random.Next(4) != 0 : random.Next(4) == 0);
                    if (delete)
                    {
                        int at = random.Next(live.Count);
                        (number, text) = live[at];
                        live[at] = live[^1];
                        live.RemoveAt(live.Count - 1);
                    }
                    using var row = Row(number, text, binary);
                    var key = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
                    foreach (var tree in new[] { cut, full })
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
                    if (!delete && written.Add($"{number}:{Convert.ToHexString(text)}"))
                    {
                        live.Add((number, text));
                    }
                    if (step == 4000 || step == 9000)
                    {
                        await cut.Commit();
                        await full.Commit();
                        await manager.CheckpointAsync();
                        saved = await Scan(full);
                        savedLive = live.ToList();
                        cutSeen = Math.Max(cutSeen, await CutFullSeparators(cut, written));
                    }
                    if (step == 6500 || step == 11000)
                    {
                        // Writes since the checkpoint are dropped
                        await manager.InitializeAsync();
                        cut = await Open(manager, "cut", SeparatorMode.Truncated, true);
                        full = await Open(manager, "full", SeparatorMode.FullKeys, false);
                        Assert.Equal(saved!, await Scan(full));
                        Assert.Equal(saved!, await Scan(cut));
                        live = savedLive!.ToList();
                    }
                    if (step % 53 == 0)
                    {
                        // A key and a probe one byte longer
                        var a = await cut.GetValue(key);
                        var b = await full.GetValue(key);
                        Assert.True(a.found == b.found && a.value == b.value, $"step {step}: cut {a}, full {b}");
                        using var longer = Row(number, text.Concat(new byte[] { 0x00 }).ToArray(), binary);
                        var longerKey = new ColumnRowReference { referenceBatch = longer, RowIndex = 0 };
                        Assert.Equal((await full.GetValue(longerKey)).found, (await cut.GetValue(longerKey)).found);
                    }
                }
                Assert.Equal(await Scan(full), await Scan(cut));
                Assert.True(cutSeen > 0, "No full separator held a cut value");
                Assert.True(Volatile.Read(ref UpdateCountingComparer.Updates) > 0, "No separator was rebuilt by a borrow");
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
