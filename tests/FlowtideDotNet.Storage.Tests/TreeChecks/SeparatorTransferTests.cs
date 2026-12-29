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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // Separators keep what only the separator operations carry
    public class SeparatorTransferTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();
        private readonly Xunit.Abstractions.ITestOutputHelper _output;

        public SeparatorTransferTests(Xunit.Abstractions.ITestOutputHelper output)
        {
            _output = output;
        }

        public void Dispose() => _fixture.Dispose();

        private sealed class Counts
        {
            public int Built;
            public int InsertFrom;
            public int UpdateFrom;
            public int AddFrom;
            public int AddRangeFrom;
        }

        // A mark per key that only separator moves keep
        private sealed class MarkedKeys(Counts counts) : ListKeyContainer<long>, IKeyContainer<long>, ISeparatorKeyContainer<long>
        {
            public readonly List<bool> Marks = new List<bool>();

            public override int GetByteSize() => Count * 32;

            public override int GetByteSize(int start, int end) => (end - start + 1) * 32;

            private static List<bool> MarksOf(IKeyContainer<long> source) => ((MarkedKeys)source).Marks;

            void IKeyContainer<long>.Add(long key)
            {
                base.Add(key);
                Marks.Add(false);
            }

            void IKeyContainer<long>.Insert(int index, long key)
            {
                base.Insert(index, key);
                Marks.Insert(index, false);
            }

            void IKeyContainer<long>.Insert_Internal(int index, long key)
            {
                base.Insert_Internal(index, key);
                Marks.Insert(index, false);
            }

            void IKeyContainer<long>.Update(int index, long key)
            {
                base.Update(index, key);
                Marks[index] = false;
            }

            void IKeyContainer<long>.RemoveAt(int index)
            {
                base.RemoveAt(index);
                Marks.RemoveAt(index);
            }

            void IKeyContainer<long>.RemoveRange(int start, int count)
            {
                base.RemoveRange(start, count);
                Marks.RemoveRange(start, count);
            }

            void IKeyContainer<long>.AddRangeFrom(IKeyContainer<long> source, int start, int count)
            {
                base.AddRangeFrom(source, start, count);
                Marks.AddRange(Enumerable.Repeat(false, count));
            }

            void ISeparatorKeyContainer<long>.InsertSeparatorFrom(int destinationIndex, IKeyContainer<long> source, int sourceIndex)
            {
                counts.InsertFrom++;
                base.Insert_Internal(destinationIndex, source.Get(sourceIndex));
                Marks.Insert(destinationIndex, MarksOf(source)[sourceIndex]);
            }

            void ISeparatorKeyContainer<long>.UpdateSeparatorFrom(int destinationIndex, IKeyContainer<long> source, int sourceIndex)
            {
                counts.UpdateFrom++;
                base.Update(destinationIndex, source.Get(sourceIndex));
                Marks[destinationIndex] = MarksOf(source)[sourceIndex];
            }

            void ISeparatorKeyContainer<long>.AddSeparatorFrom(IKeyContainer<long> source, int sourceIndex)
            {
                counts.AddFrom++;
                base.Add(source.Get(sourceIndex));
                Marks.Add(MarksOf(source)[sourceIndex]);
            }

            void ISeparatorKeyContainer<long>.AddSeparatorRangeFrom(IKeyContainer<long> source, int start, int count)
            {
                counts.AddRangeFrom++;
                base.AddRangeFrom(source, start, count);
                Marks.AddRange(MarksOf(source).GetRange(start, count));
            }

            public void InsertBuilt(int index, long key)
            {
                base.Insert_Internal(index, key);
                Marks.Insert(index, true);
            }

            public void UpdateBuilt(int index, long key)
            {
                base.Update(index, key);
                Marks[index] = true;
            }
        }

        // Pages never leave memory here; a reload would lose marks
        private sealed class MarkedKeySerializer(Counts counts) : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
        {
            private readonly KeyListSerializer<long> inner = new(new LongSerializer());

            public ListKeyContainer<long> CreateEmpty() => new MarkedKeys(counts);

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => inner.InitializeAsync(context);

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => inner.CheckpointAsync(context);

            public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values) => inner.Serialize(writer, values);

            public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => throw new NotSupportedException("marks are not stored");
        }

        // Builds marked separators, the largest value below the right row
        private sealed class MarkingComparer(Counts counts) : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
        {
            private readonly LongGroupComparer _inner = new(1);

            public bool SeekNextPageForValue => _inner.SeekNextPageForValue;

            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);

            public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);

            public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);

            public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

            public string SeparatorFingerprint => "test";

            public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
            {
                reason = "";
                return true;
            }

            public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Assert.True(leftMax < rightMin, $"{leftMax} {rightMin}");
                counts.Built++;
                ((MarkedKeys)destination).InsertBuilt(destinationIndex, rightMin - 1);
            }

            public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Assert.True(leftMax < rightMin, $"{leftMax} {rightMin}");
                counts.Built++;
                ((MarkedKeys)destination).UpdateBuilt(destinationIndex, rightMin - 1);
            }
        }

        // Separators that lost their mark on the way, by page
        private static async Task<List<string>> Unmarked(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree)
        {
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            var lost = new List<string>();
            var pending = new Queue<long>();
            pending.Enqueue(typed.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await typed.m_stateClient.GetValue(pending.Dequeue()))!;
                if (node is InternalNode<long, string, ListKeyContainer<long>> inner)
                {
                    var keys = (MarkedKeys)inner.keys;
                    Assert.Equal(keys.Count, keys.Marks.Count);
                    for (int i = 0; i < keys.Count; i++)
                    {
                        if (!keys.Marks[i])
                        {
                            lost.Add($"page {inner.Id} separator {i} ({keys.Get(i)})");
                        }
                    }
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Enqueue(inner.children[i]);
                    }
                }
                node.Return();
            }
            return lost;
        }

        // Random writes, then runs of neighbours deleted: internal pages borrow
        [Theory]
        [InlineData(1, 512)]
        [InlineData(2, 256)]
        [InlineData(3, 512)]
        public async Task EveryInternalMoveKeepsTheSeparatorAsStored(int seed, int pageSizeBytes)
        {
            var counts = new Counts();
            var tree = await _fixture.LongTree($"transfer_marks_{seed}", byteSized: true, pageSizeBytes, new MarkingComparer(counts), new MarkedKeySerializer(counts));
            var model = new SortedDictionary<long, string>();
            var random = new Random(seed);
            int deepest = 0;
            async Task Check()
            {
                Assert.Empty(await Unmarked(tree));
                var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                report.AssertSound();
                Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
                deepest = Math.Max(deepest, report.Depth);
            }
            for (int op = 0; op < 8000; op++)
            {
                long key = random.Next(4000) * 5L;
                await tree.Upsert(key, $"{key}:{op}");
                model[key] = $"{key}:{op}";
            }
            await Check();
            for (int round = 0; round < 300; round++)
            {
                // A run of neighbours goes, its page shrinks
                long start = random.Next(4000) * 5L;
                long width = random.Next(40, 160) * 5L;
                foreach (var key in model.Keys.Where(x => x >= start && x < start + width).ToList())
                {
                    await tree.Delete(key);
                    model.Remove(key);
                }
                for (int i = 0; i < 40; i++)
                {
                    long key = random.Next(4000) * 5L;
                    await tree.Upsert(key, $"{key}:{round}");
                    model[key] = $"{key}:{round}";
                }
                if (round % 30 == 0)
                {
                    await Check();
                }
            }
            await Check();
            _output.WriteLine($"depth {deepest}, built {counts.Built}, insert {counts.InsertFrom}, update {counts.UpdateFrom}, add {counts.AddFrom}, add range {counts.AddRangeFrom}");
            // Internal split, borrows and merges all moved separators
            Assert.True(deepest >= 2, deepest.ToString());
            Assert.True(counts.InsertFrom > 0, $"internal splits {counts.InsertFrom}");
            Assert.True(counts.UpdateFrom > 0, $"internal borrows {counts.UpdateFrom}");
            Assert.True(counts.AddFrom > counts.UpdateFrom, $"internal merges {counts.AddFrom - counts.UpdateFrom}");
        }

        // The largest value below the right page's first row
        private sealed class GapPrimitiveComparer : PrimitiveListComparer<long>, IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>>
        {
            public int Built { get; private set; }

            public string SeparatorFingerprint => "test";

            public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, PrimitiveListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
            {
                reason = "";
                return true;
            }

            public void InsertSeparator(PrimitiveListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Assert.True(leftMax < rightMin, $"{leftMax} {rightMin}");
                Built++;
                destination.Insert_Internal(destinationIndex, rightMin - 1);
            }

            public void UpdateSeparator(PrimitiveListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Assert.True(leftMax < rightMin, $"{leftMax} {rightMin}");
                Built++;
                destination.Update(destinationIndex, rightMin - 1);
            }
        }

        // A negative value deletes the row, any other is written
        private struct WriteOrDelete : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 16 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                if (incomingData < 0)
                {
                    return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
                }
                return GenericWriteOperation.Upsert;
            }
        }

        private static async Task<List<long>> PrimitiveSeparators(IBPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> tree)
        {
            var typed = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)tree;
            var separators = new List<long>();
            var pending = new Queue<long>();
            pending.Enqueue(typed.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await typed.m_stateClient.GetValue(pending.Dequeue()))!;
                if (node is InternalNode<long, long, PrimitiveListKeyContainer<long>> inner)
                {
                    for (int i = 0; i < inner.keys.Count; i++)
                    {
                        separators.Add(inner.keys.Get(i));
                    }
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Enqueue(inner.children[i]);
                    }
                }
                node.Return();
            }
            return separators;
        }

        // Batches and single writes, some exactly on a built separator
        [Theory]
        [InlineData(1, 256)]
        [InlineData(2, 512)]
        public async Task BatchAndSingleWritesStaySoundOverBuiltSeparators(int seed, int pageSizeBytes)
        {
            var comparer = new GapPrimitiveComparer();
            var tree = await _fixture.PrimitiveTree($"transfer_batch_{seed}", pageSizeBytes, comparer);
            var inserter = tree.CreateBulkInserter();
            var model = new SortedDictionary<long, long>();
            var random = new Random(seed);
            int onSeparator = 0;
            int deepest = 0;
            for (int batch = 0; batch < 600; batch++)
            {
                var separators = await PrimitiveSeparators(tree);
                var keys = new List<long>();
                int count = random.Next(1, 120);
                for (int i = 0; i < count; i++)
                {
                    if (separators.Count > 0 && random.Next(8) == 0)
                    {
                        keys.Add(separators[random.Next(separators.Count)]);
                        onSeparator++;
                    }
                    else
                    {
                        keys.Add(random.Next(3000) * 5L);
                    }
                }
                int deletePercent = batch % 200 >= 150 ? 80 : 25;
                var writes = keys.Distinct().ToDictionary(x => x, x => random.Next(100) < deletePercent ? -1L : batch * 100000L + x);
                var values = keys.Select(x => writes[x]).ToArray();
                foreach (var (key, value) in writes)
                {
                    if (value < 0)
                    {
                        model.Remove(key);
                    }
                    else
                    {
                        model[key] = value;
                    }
                }
                await inserter.ApplyBatch(keys.ToArray(), values, keys.Count, new WriteOrDelete(), keys.Count * 16);

                // A single write, on a separator when there is one
                long single = separators.Count > 0 && random.Next(2) == 0 ? separators[random.Next(separators.Count)] : random.Next(3000) * 5L;
                if (random.Next(100) < deletePercent)
                {
                    await tree.Delete(single);
                    model.Remove(single);
                }
                else
                {
                    await tree.Upsert(single, batch);
                    model[single] = batch;
                }

                if (batch % 25 == 0)
                {
                    var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                    report.AssertSound();
                    Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
                    deepest = Math.Max(deepest, report.Depth);
                }
            }
            var last = await BPlusTreeInvariantChecker.CheckAsync(tree);
            last.AssertSound();
            Assert.Equal(model.Select(x => (x.Key, x.Value)), last.Rows.Select(x => (x.Key, x.Value)));
            foreach (var key in model.Keys.Take(500))
            {
                Assert.True((await tree.GetValue(key)).found, key.ToString());
            }
            _output.WriteLine($"depth {deepest}, built {comparer.Built}, writes on a separator {onSeparator}");
            Assert.True(deepest >= 2, deepest.ToString());
            Assert.True(comparer.Built > 10, comparer.Built.ToString());
            Assert.True(onSeparator > 100, onSeparator.ToString());
            // Batches grew the tree: the layout is still recorded
            Assert.Equal("test", ((BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)tree).m_stateClient.Metadata!.SeparatorFingerprint);
        }
    }
}
