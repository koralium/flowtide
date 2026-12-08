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
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class RowContentStoreModelTests
    {
        private sealed record Row(long Key, long Kept, string? Text, long Number, int Weight);

        private static RowStoreHostLayout Layout(bool byContent)
        {
            return new RowStoreHostLayout(4, byContent ? [0, 1] : [0], [0, 1], [2, 3])
            {
                DeferredPositions = [2, 3],
                StoredColumnOfPosition = [0, 1]
            };
        }

        private static Task<RowContentStore> Store(RowHeapTests.Stream stream, bool byContent)
        {
            return RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(byContent), new RowHeapOptions(), GlobalMemoryManager.Instance);
        }

        // As an own store: rows known by stored values
        private static Task<RowContentStore> ByValues(RowHeapTests.Stream stream)
        {
            var layout = new RowStoreHostLayout(4, [], [0, 1], [2, 3])
            {
                DeferredPositions = [2, 3],
                StoredColumnOfPosition = [0, 1]
            };
            return RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);
        }

        private static IDataValue TextValue(string? text)
        {
            return text == null ? NullValue.Instance : new StringValue(text);
        }

        private static async Task<List<ulong>> Apply(RowContentStore store, IReadOnlyList<Row> rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var row in rows)
            {
                batch.Columns[0].Add(new Int64Value(row.Key));
                batch.Columns[1].Add(new Int64Value(row.Kept));
                batch.Columns[2].Add(TextValue(row.Text));
                batch.Columns[3].Add(new Int64Value(row.Number));
                weights.Add(row.Weight);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            var result = new List<ulong>();
            for (int i = 0; i < rows.Count; i++)
            {
                result.Add((ulong)references.GetValueAt(i, default).AsLong);
            }
            return result;
        }

        private static async Task AssertFetches(RowContentStore store, IReadOnlyList<ulong> references, IReadOnlyList<(string? Text, long Number)> expected, string context)
        {
            if (references.Count == 0)
            {
                return;
            }
            using var reader = store.Store.CreateReader();
            var columns = await Gather(reader, references.Select(x => (ulong?)x).ToArray(), [0, 1]);
            try
            {
                for (int i = 0; i < references.Count; i++)
                {
                    var text = columns[0].GetValueAt(i, default);
                    var number = columns[1].GetValueAt(i, default);
                    Assert.True(DataValueComparer.Instance.Compare(TextValue(expected[i].Text), text) == 0, $"{context}: reference {references[i]} fetched text '{text}', expected '{expected[i].Text}'");
                    Assert.True(DataValueComparer.Instance.Compare(new Int64Value(expected[i].Number), number) == 0, $"{context}: reference {references[i]} fetched number {number}, expected {expected[i].Number}");
                }
            }
            finally
            {
                foreach (var column in columns)
                {
                    column.Dispose();
                }
            }
        }

        private static async Task Checkpoint(RowHeapTests.Stream stream, RowContentStore store)
        {
            await store.BeginCheckpointAsync();
            await store.CheckpointAsync();
            await stream.Manager.CheckpointAsync();
        }

        private static readonly string?[] Texts = ["a", "b", "c", "d", "e", null];

        private static readonly int[] Weights = [1, 1, 1, -1, -1, 2, -2, 3];

        // Model: identity -> (weight, reference); every row's reference must fetch its own values
        [Theory]
        [InlineData(0, 1)]
        [InlineData(0, 2)]
        [InlineData(1, 3)]
        [InlineData(1, 4)]
        [InlineData(3, 5)]
        [InlineData(3, 6)]
        [InlineData(3, 7)]
        [InlineData(2, 8)]
        [InlineData(2, 9)]
        [InlineData(5, 10)]
        public async Task RandomBatchesKeepOneLiveReferencePerContent(int hashModulus, int seed)
        {
            var random = new Random(seed);
            var provider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider();
            var stream = await Open(provider);
            var store = await ByValues(stream);
            Func<ulong, ulong>? hook = hashModulus == 0 ? null : h => h % (ulong)hashModulus;
            store.HashHookForTests = hook;
            var live = new Dictionary<(long, long, string?, long), (long Weight, ulong Reference)>();
            var retired = new HashSet<ulong>();
            var savedLive = new Dictionary<(long, long, string?, long), (long Weight, ulong Reference)>();
            var savedRetired = new HashSet<ulong>();
            try
            {
                for (int step = 0; step < 120; step++)
                {
                    int action = random.Next(20);
                    if (action == 0)
                    {
                        await Checkpoint(stream, store);
                        savedLive = new Dictionary<(long, long, string?, long), (long Weight, ulong Reference)>(live);
                        savedRetired = new HashSet<ulong>(retired);
                        continue;
                    }
                    if (action == 1)
                    {
                        store.Dispose();
                        stream.Dispose();
                        stream = await Open(provider);
                        store = await ByValues(stream);
                        store.HashHookForTests = hook;
                        live = new Dictionary<(long, long, string?, long), (long Weight, ulong Reference)>(savedLive);
                        retired = new HashSet<ulong>(savedRetired);
                        continue;
                    }
                    int count = random.Next(1, 9);
                    var rows = new List<Row>();
                    for (int i = 0; i < count; i++)
                    {
                        rows.Add(new Row(1, random.Next(2) == 0 ? 10 : 11, Texts[random.Next(Texts.Length)], random.Next(2), Weights[random.Next(Weights.Length)]));
                    }
                    var references = await Apply(store, rows);
                    string context = $"seed {seed} step {step} rows [{string.Join(", ", rows)}]";

                    // Every row's reference reads back the row's own stored values
                    await AssertFetches(store, references, rows.Select(x => (x.Text, x.Number)).ToList(), context);

                    var byIdentity = new Dictionary<(long, long, string?, long), (long Sum, ulong Reference)>();
                    for (int i = 0; i < rows.Count; i++)
                    {
                        // Key and kept column are no part of a row's identity
                        var id = (0L, 0L, rows[i].Text, rows[i].Number);
                        if (byIdentity.TryGetValue(id, out var seen))
                        {
                            Assert.True(seen.Reference == references[i], $"{context}: equal rows got references {seen.Reference} and {references[i]}");
                            byIdentity[id] = (seen.Sum + rows[i].Weight, seen.Reference);
                        }
                        else
                        {
                            byIdentity[id] = (rows[i].Weight, references[i]);
                        }
                    }
                    Assert.True(byIdentity.Values.Select(x => x.Reference).Distinct().Count() == byIdentity.Count, $"{context}: different rows share a reference");
                    foreach (var (id, (sum, reference)) in byIdentity)
                    {
                        if (live.TryGetValue(id, out var before))
                        {
                            Assert.True(before.Reference == reference, $"{context}: live identity {id} had reference {before.Reference}, got {reference}");
                        }
                        else
                        {
                            Assert.False(retired.Contains(reference), $"{context}: identity {id} got retired reference {reference}");
                            Assert.DoesNotContain(live, x => x.Value.Reference == reference);
                        }
                        long weight = (live.TryGetValue(id, out var old) ? old.Weight : 0) + sum;
                        if (weight == 0)
                        {
                            live.Remove(id);
                            retired.Add(reference);
                        }
                        else
                        {
                            live[id] = (weight, reference);
                        }
                    }
                    Assert.True(live.Values.Select(x => x.Reference).Distinct().Count() == live.Count, $"{context}: two live identities share a reference");
                    var liveList = live.ToList();
                    await AssertFetches(store, liveList.Select(x => x.Value.Reference).ToList(), liveList.Select(x => (x.Key.Item3, x.Key.Item4)).ToList(), context + " (live)");
                }
            }
            finally
            {
                store.Dispose();
                stream.Dispose();
            }
        }

        public static IEnumerable<object[]> BarrierSeeds()
        {
            foreach (var modulus in new[] { 0, 1, 2, 3, 7 })
            {
                for (int seed = 100; seed < 112; seed++)
                {
                    yield return [modulus, seed];
                }
            }
        }

        // Batches between the barrier and the save, crashes on either side of it
        [Theory]
        [MemberData(nameof(BarrierSeeds))]
        public async Task BatchesAcrossBarriersAndCrashesKeepOneLiveReferencePerContent(int hashModulus, int seed)
        {
            var random = new Random(seed);
            var provider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider();
            var stream = await Open(provider);
            var store = await ByValues(stream);
            Func<ulong, ulong>? hook = hashModulus == 0 ? null : h => h % (ulong)hashModulus;
            store.HashHookForTests = hook;
            var live = new Dictionary<(long, long, string?, long), (long Weight, ulong Reference)>();
            var retired = new HashSet<ulong>();
            var savedLive = new Dictionary<(long, long, string?, long), (long Weight, ulong Reference)>();
            var savedRetired = new HashSet<ulong>();
            Dictionary<(long, long, string?, long), (long Weight, ulong Reference)>? atBarrier = null;
            HashSet<ulong>? retiredAtBarrier = null;
            int[] weights = [1, 1, -1, -1, 2, -2, 0, 3, -3];
            try
            {
                for (int step = 0; step < 200; step++)
                {
                    int action = random.Next(24);
                    if (action == 0 && atBarrier == null)
                    {
                        await store.BeginCheckpointAsync();
                        atBarrier = new Dictionary<(long, long, string?, long), (long Weight, ulong Reference)>(live);
                        retiredAtBarrier = new HashSet<ulong>(retired);
                        continue;
                    }
                    if (action == 1 && atBarrier != null)
                    {
                        await store.CheckpointAsync();
                        await stream.Manager.CheckpointAsync();
                        savedLive = atBarrier;
                        savedRetired = retiredAtBarrier!;
                        atBarrier = null;
                        retiredAtBarrier = null;
                        continue;
                    }
                    if (action == 2)
                    {
                        store.Dispose();
                        stream.Dispose();
                        stream = await Open(provider);
                        store = await ByValues(stream);
                        store.HashHookForTests = hook;
                        live = new Dictionary<(long, long, string?, long), (long Weight, ulong Reference)>(savedLive);
                        retired = new HashSet<ulong>(savedRetired);
                        atBarrier = null;
                        retiredAtBarrier = null;
                        continue;
                    }
                    int count = random.Next(1, 12);
                    var rows = new List<Row>();
                    for (int i = 0; i < count; i++)
                    {
                        rows.Add(new Row(random.Next(2), 10, Texts[random.Next(Texts.Length)], random.Next(2), weights[random.Next(weights.Length)]));
                    }
                    var references = await Apply(store, rows);
                    string context = $"seed {seed} step {step} rows [{string.Join(", ", rows)}]";
                    await AssertFetches(store, references, rows.Select(x => (x.Text, x.Number)).ToList(), context);

                    var byIdentity = new Dictionary<(long, long, string?, long), (long Sum, ulong Reference)>();
                    for (int i = 0; i < rows.Count; i++)
                    {
                        // Key and kept column are no part of a row's identity
                        var id = (0L, 0L, rows[i].Text, rows[i].Number);
                        if (byIdentity.TryGetValue(id, out var seen))
                        {
                            Assert.True(seen.Reference == references[i], $"{context}: equal rows got references {seen.Reference} and {references[i]}");
                            byIdentity[id] = (seen.Sum + rows[i].Weight, seen.Reference);
                        }
                        else
                        {
                            byIdentity[id] = (rows[i].Weight, references[i]);
                        }
                    }
                    Assert.True(byIdentity.Values.Select(x => x.Reference).Distinct().Count() == byIdentity.Count, $"{context}: different rows share a reference");
                    foreach (var (id, (sum, reference)) in byIdentity)
                    {
                        if (live.TryGetValue(id, out var before))
                        {
                            Assert.True(before.Reference == reference, $"{context}: live identity {id} had reference {before.Reference}, got {reference}");
                        }
                        else
                        {
                            Assert.False(retired.Contains(reference), $"{context}: identity {id} got retired reference {reference}");
                            Assert.DoesNotContain(live, x => x.Value.Reference == reference);
                        }
                        long weight = (live.TryGetValue(id, out var old) ? old.Weight : 0) + sum;
                        if (weight == 0)
                        {
                            live.Remove(id);
                            retired.Add(reference);
                        }
                        else
                        {
                            live[id] = (weight, reference);
                        }
                    }
                    Assert.True(live.Values.Select(x => x.Reference).Distinct().Count() == live.Count, $"{context}: two live identities share a reference");
                    var liveList = live.ToList();
                    await AssertFetches(store, liveList.Select(x => x.Value.Reference).ToList(), liveList.Select(x => (x.Key.Item3, x.Key.Item4)).ToList(), context + " (live)");
                }
            }
            finally
            {
                store.Dispose();
                stream.Dispose();
            }
        }

        // BeforeSaveCheckpoint runs on the thread pool while the next batch is applied
        [Fact]
        public async Task TheCheckpointCommitWaitsForTheBatchThatIsBeingApplied()
        {
            using var stream = await Open();
            using var store = await Store(stream, true);
            await Apply(store, [new Row(1, 10, "a", 100, 1), new Row(2, 10, "b", 100, 1)]);
            await Apply(store, [new Row(1, 10, "a", 100, -1)]);
            await store.BeginCheckpointAsync();
            using var entered = new ManualResetEventSlim(false);
            using var release = new ManualResetEventSlim(false);
            int calls = 0;
            store.HashHookForTests = h =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    entered.Set();
                    Assert.True(release.Wait(TimeSpan.FromSeconds(30)));
                }
                return h;
            };

            var apply = Task.Run(() => Apply(store, [new Row(3, 10, "c", 100, 1), new Row(2, 10, "b", 100, -1)]));
            Assert.True(entered.Wait(TimeSpan.FromSeconds(30)));
            var commit = Task.Run(() => store.CheckpointAsync());
            Assert.True(SpinWait.SpinUntil(() => store.WaitersForTests == 1 || commit.IsCompleted, TimeSpan.FromSeconds(30)));
            bool ranDuringApply = commit.IsCompleted && !apply.IsCompleted;
            release.Set();
            await apply;
            await commit;

            Assert.False(ranDuringApply, "the checkpoint commit released rows and checkpointed the heap while a batch was being applied");
        }

        // Added and removed in one batch, with another row under its hash
        [Fact]
        public async Task ARowThatNetsZeroInFrontOfACollidedRowIsFreed()
        {
            using var stream = await Open();
            using var store = await Store(stream, true);
            store.HashHookForTests = _ => 7;

            var refs = await Apply(store, [new Row(1, 10, "a", 100, 1), new Row(1, 10, "a", 100, -1), new Row(1, 10, "b", 100, 1)]);
            await Checkpoint(stream, store);
            await Checkpoint(stream, store);

            Assert.True(store.Store.Heap.IsLive(refs[2]));
            Assert.False(store.Store.Heap.IsLive(refs[0]), "the row that netted zero is never freed");
        }

        [Fact]
        public async Task ARowThatNetsZeroAloneIsFreed()
        {
            using var stream = await Open();
            using var store = await Store(stream, true);

            var refs = await Apply(store, [new Row(1, 10, "a", 100, 1), new Row(1, 10, "a", 100, -1)]);
            await Checkpoint(stream, store);
            await Checkpoint(stream, store);

            Assert.False(store.Store.Heap.IsLive(refs[0]));
        }

        // An update of a stored column under one identity, as a source sends it
        [Fact]
        public async Task GivenIdentityColumnsAnUpdatedRowFetchesItsNewValues()
        {
            using var stream = await Open();
            using var store = await Store(stream, false);

            var added = await Apply(store, [new Row(1, 10, "a", 100, 1)]);
            var updated = await Apply(store, [new Row(1, 10, "a", 100, -1), new Row(1, 10, "b", 100, 1)]);

            await AssertFetches(store, [updated[1]], [("b", 100)], "the update's new row");
        }
    }
}
