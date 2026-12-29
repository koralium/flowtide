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
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnSeparatorShortenedFenceTests
    {
        // Byte tokens: edges, letters of 2-4 bytes, broken ones
        private static readonly byte[][] Tokens =
        {
            new byte[] { 0x00 }, new byte[] { 0x01 }, new byte[] { (byte)'a' }, new byte[] { (byte)'b' }, new byte[] { 0x7F },
            new byte[] { 0xC3, 0xA9 }, new byte[] { 0xC3, 0xB6 }, new byte[] { 0xE2, 0x82, 0xAC }, new byte[] { 0xE2, 0x82, 0xAD },
            new byte[] { 0xF0, 0x9F, 0x98, 0x80 }, new byte[] { 0xFF }, new byte[] { 0x80 }, new byte[] { 0xC3 }
        };

        private static byte[] Bytes(Random random)
        {
            var bytes = new List<byte>();
            int count = random.Next(5);
            for (int i = 0; i < count; i++)
            {
                bytes.AddRange(Tokens[random.Next(Tokens.Length)]);
            }
            return bytes.ToArray();
        }

        // Kind: 0 string, 1 binary, 2 null
        private sealed record Key(long First, int Kind, byte[] Text, long Last);

        private static IDataValue Value(Key key)
        {
            return key.Kind switch
            {
                0 => new StringValue(key.Text),
                1 => new BinaryValue(key.Text),
                _ => NullValue.Instance
            };
        }

        private static EventBatchData Batch(IReadOnlyList<Key> keys)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            foreach (var key in keys)
            {
                columns[0].Add(new Int64Value(key.First));
                columns[1].Add(Value(key));
                columns[2].Add(new Int64Value(key.Last));
            }
            return new EventBatchData(columns);
        }

        private static ColumnSeparatorKeyContainer Page(MergeJoinInsertComparer comparer)
        {
            var serializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, comparer);
            return (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
        }

        private static int Child(int index) => index < 0 ? ~index : index;

        // Every probe lands in a child whose fences hold it
        [Theory]
        [InlineData(false, 0, 1)]
        [InlineData(false, 1, 2)]
        [InlineData(false, 2, 3)]
        [InlineData(true, 0, 4)]
        [InlineData(true, 1, 5)]
        [InlineData(true, 2, 6)]
        public void ShortenedTextSeparatorsRouteEveryKeyBetweenItsFences(bool textLast, int kinds, int seed)
        {
            // Text in the middle: cut separators; text last: full ones
            var comparer = new MergeJoinInsertComparer(textLast ? new List<int> { 0, 2 } : new List<int> { 0 }, 3);
            var random = new Random(seed);
            int cut = 0;
            int cutFull = 0;
            for (int round = 0; round < 60; round++)
            {
                var drawn = new List<Key>();
                for (int i = 0; i < 40; i++)
                {
                    int kind = kinds == 0 ? 0 : kinds == 1 ? 1 : random.Next(3);
                    drawn.Add(new Key(random.Next(2), kind, Bytes(random), random.Next(2)));
                }
                using var drawnBatch = Batch(drawn);
                var order = Enumerable.Range(0, drawn.Count).ToList();
                order.Sort((x, y) => comparer.CompareTo(new ColumnRowReference { referenceBatch = drawnBatch, RowIndex = x }, new ColumnRowReference { referenceBatch = drawnBatch, RowIndex = y }));
                var keys = new List<Key>();
                for (int i = 0; i < order.Count; i++)
                {
                    if (i > 0 && comparer.CompareTo(new ColumnRowReference { referenceBatch = drawnBatch, RowIndex = order[i - 1] }, new ColumnRowReference { referenceBatch = drawnBatch, RowIndex = order[i] }) == 0)
                    {
                        continue;
                    }
                    keys.Add(drawn[order[i]]);
                }
                using var keyBatch = Batch(keys);
                ColumnRowReference KeyAt(int i) => new ColumnRowReference { referenceBatch = keyBatch, RowIndex = i };

                // The keys, and every start of each right text
                var probes = new List<Key>(keys);
                for (int i = 1; i < keys.Count; i++)
                {
                    var right = keys[i];
                    for (int length = 0; length <= right.Text.Length; length++)
                    {
                        probes.Add(right with { Text = right.Text.AsSpan(0, length).ToArray(), Last = random.Next(2) });
                        probes.Add(right with { Text = right.Text.AsSpan(0, length).ToArray().Concat(new byte[] { 0xFF, 0xFF }).ToArray(), Last = random.Next(2) });
                    }
                }
                using var probeBatch = Batch(probes);
                var sorted = Enumerable.Range(0, probes.Count).ToList();
                sorted.Sort((x, y) => comparer.CompareTo(new ColumnRowReference { referenceBatch = probeBatch, RowIndex = x }, new ColumnRowReference { referenceBatch = probeBatch, RowIndex = y }));

                foreach (bool update in new[] { false, true })
                {
                    using var page = Page(comparer);
                    for (int i = 0; i + 1 < keys.Count; i++)
                    {
                        var left = KeyAt(i);
                        var right = KeyAt(i + 1);
                        if (update)
                        {
                            // A separator rewritten in place
                            comparer.InsertSeparator(page, i, in right, in right);
                            comparer.UpdateSeparator(page, i, in left, in right);
                        }
                        else
                        {
                            comparer.InsertSeparator(page, i, in left, in right);
                        }
                    }
                    if (page.Count == 0)
                    {
                        continue;
                    }
                    for (int i = 0; i < page.Count; i++)
                    {
                        var left = KeyAt(i);
                        var right = KeyAt(i + 1);
                        var stored = page._data.Columns[1].GetValueAt(i, default);
                        if ((stored.Type == ArrowTypeId.String || stored.Type == ArrowTypeId.Binary) && keys[i].Kind != 2 && page.SeparatorLengths!.GetLength(i) > (textLast ? 2 : 1) && stored.AsBinary.Length < keys[i].Text.Length)
                        {
                            cut++;
                            if (page.SeparatorLengths!.GetLength(i) == 3)
                            {
                                cutFull++;
                            }
                        }
                        Assert.True(comparer.CompareTo(in left, page, i) <= 0, $"round {round}: left key above separator {i}");
                        Assert.True(comparer.CompareTo(in right, page, i) > 0, $"round {round}: right key at or below separator {i}");
                    }

                    var lookup = sorted.ToArray();
                    var lower = new int[lookup.Length];
                    var upper = new int[lookup.Length];
                    var buffer = new int[lookup.Length * 4 + 64];
                    var probeKeys = new ColumnRowReference[] { new ColumnRowReference { referenceBatch = probeBatch, RowIndex = 0 } };
                    ((IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>)comparer).FindBoundriesBulk(probeKeys, lookup, page, lower, upper, buffer);
                    for (int s = 0; s < lookup.Length; s++)
                    {
                        var probe = new ColumnRowReference { referenceBatch = probeBatch, RowIndex = lookup[s] };
                        int child = Child(comparer.FindIndex(in probe, page));
                        Assert.True(child == Child(lower[s]), $"round {round}, update {update}: bulk child {Child(lower[s])}, scalar {child}");
                        // Earlier children hold smaller keys, later ones larger
                        for (int j = 0; j < keys.Count; j++)
                        {
                            int cmp = comparer.CompareTo(KeyAt(j), in probe);
                            if (j < child)
                            {
                                Assert.True(cmp < 0, $"round {round}, update {update}: key {j} of an earlier child is not below probe {lookup[s]} in child {child}");
                            }
                            else if (j > child)
                            {
                                Assert.True(cmp > 0, $"round {round}, update {update}: key {j} of a later child is not above probe {lookup[s]} in child {child}");
                            }
                        }
                    }

                    // A prefix search finds the first child of its prefix
                    var search = new MergeJoinSearchComparer(textLast ? new List<int> { 0, 2 } : new List<int> { 0, 1 }, textLast ? new List<int> { 0, 2 } : new List<int> { 0, 1 });
                    for (int s = 0; s < lookup.Length; s++)
                    {
                        var probe = new ColumnRowReference { referenceBatch = probeBatch, RowIndex = lookup[s] };
                        if (!textLast && probes[lookup[s]].Kind == 2)
                        {
                            // A null text matches nothing
                            continue;
                        }
                        int child = Child(search.FindIndex(in probe, page));
                        for (int j = 0; j < child && j < keys.Count; j++)
                        {
                            Assert.True(search.CompareTo(in probe, KeyAt(j)) > 0, $"round {round}, update {update}: key {j} with the probe's prefix lies left of child {child}");
                        }
                    }
                }
            }
            // Values were cut, full separators too when text is last
            Assert.True(cut > 0, "No separator value was cut");
            Assert.True(!textLast || cutFull > 0, "No full separator was cut");
        }
    }
}
