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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // The mode a tree runs as and the layout recorded
    public class SeparatorModeTests : IDisposable
    {
        private readonly string _directory = $"./data/temp/separator_mode_{Guid.NewGuid():N}";
        private readonly FileCachePersistentStorage _storage;
        private readonly List<IDisposable> _managers = new List<IDisposable>();

        public SeparatorModeTests()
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

        // Builds the largest value below the right leaf's first row
        private sealed class ModeComparer(string fingerprint) : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
        {
            private readonly LongGroupComparer _inner = new(1);

            public int Built;
            public int Asked;
            public object? Refused;
            public readonly List<SeparatorSearchPath> Paths = new List<SeparatorSearchPath>();
            public readonly List<SeparatorSearchPath> OwnPaths = new List<SeparatorSearchPath>();

            public bool SeekNextPageForValue => _inner.SeekNextPageForValue;

            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);

            public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);

            public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);

            public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

            public string SeparatorFingerprint => fingerprint;

            public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
            {
                if (ReferenceEquals(searchComparer, this))
                {
                    OwnPaths.Add(path);
                    reason = "";
                    return true;
                }
                Asked++;
                Paths.Add(path);
                reason = "refused by the test";
                return !ReferenceEquals(searchComparer, Refused);
            }

            public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Built++;
                destination.Insert_Internal(destinationIndex, rightMin - 1);
            }

            public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                Built++;
                destination.Update(destinationIndex, rightMin - 1);
            }
        }

        private static BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>> Options(IBplusTreeComparer<long, ListKeyContainer<long>> comparer, SeparatorMode? mode, bool eligible = false, bool byteSized = true)
        {
            return new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
            {
                BucketSize = 8,
                PageSizeBytes = 256,
                Comparer = comparer,
                SeparatorMode = mode,
                SeparatorEligible = eligible,
                KeySerializer = new TreeCheckFixture.SizedLongKeySerializer(),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                UseByteBasedPageSizes = byteSized,
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            };
        }

        // A second manager on the storage reads the checkpoint
        private async Task<StateManagerSync<object>> Manager(SeparatorMode? managerMode = null)
        {
            var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = _storage,
                SeparatorModeOverride = managerMode,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = _directory + "_spill" }
            }, NullLoggerFactory.Instance, new Meter("separator_mode"), "separator_mode", GlobalMemoryManager.Instance);
            _managers.Add(manager);
            await manager.InitializeAsync();
            return manager;
        }

        private static async Task<BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Open(StateManagerSync<object> manager, IBplusTreeComparer<long, ListKeyContainer<long>> comparer, SeparatorMode? mode, bool eligible = false, bool byteSized = true)
        {
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree", Options(comparer, mode, eligible, byteSized));
            return (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
        }

        private static async Task Fill(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, long from, long to)
        {
            for (long i = from; i < to; i++)
            {
                await tree.Upsert(i * 5, $"{i}");
            }
        }

        private async Task Close(StateManagerSync<object> manager, IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree)
        {
            await tree.Commit();
            await manager.CheckpointAsync();
            manager.Dispose();
            _managers.Remove(manager);
        }

        [Theory]
        [InlineData(null, SeparatorMode.FullKeys, false, false)]
        [InlineData(SeparatorMode.FullKeys, SeparatorMode.FullKeys, false, false)]
        [InlineData(SeparatorMode.Lengths, SeparatorMode.Lengths, true, false)]
        [InlineData(SeparatorMode.Truncated, SeparatorMode.Truncated, true, true)]
        public async Task ANewTreeRunsAsTheModeAskedFor(SeparatorMode? asked, SeparatorMode runs, bool recorded, bool built)
        {
            var comparer = new ModeComparer("layout-1");
            var tree = await Open(await Manager(), comparer, asked);
            await Fill(tree, 0, 600);

            Assert.Equal(runs, tree.m_separatorMode);
            Assert.Equal(recorded ? "layout-1" : null, tree.m_stateClient.Metadata!.SeparatorFingerprint);
            Assert.Equal(built, comparer.Built > 0);
            // Only a built separator falls between two rows
            Assert.Equal(built, (await StaleSeparatorTree.Separators(tree)).Any(x => x % 5 != 0));
            (await BPlusTreeInvariantChecker.CheckAsync(tree)).AssertSound();
        }

        // A recorded layout keeps the tree out of full keys
        [Theory]
        [InlineData(null, SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.FullKeys, SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Lengths, SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated, SeparatorMode.Truncated)]
        public async Task ATreeWithARecordedLayoutIsOpenedWithIt(SeparatorMode? asked, SeparatorMode runs)
        {
            var first = await Manager();
            var written = await Open(first, new ModeComparer("layout-1"), SeparatorMode.Truncated);
            await Fill(written, 0, 600);
            await Close(first, written);

            var comparer = new ModeComparer("layout-1");
            var tree = await Open(await Manager(), comparer, asked);
            Assert.Equal(runs, tree.m_separatorMode);
            Assert.Equal("layout-1", tree.m_stateClient.Metadata!.SeparatorFingerprint);
            // The built separators are still there and still route
            Assert.Contains(await StaleSeparatorTree.Separators(tree), x => x % 5 != 0);
            await Fill(tree, 600, 900);
            Assert.Equal(runs == SeparatorMode.Truncated, comparer.Built > 0);
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            report.AssertSound();
            Assert.Equal(900, report.Rows.Count);
        }

        [Theory]
        [InlineData(null)]
        [InlineData(SeparatorMode.FullKeys)]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task AnotherLayoutIsRefusedWhateverModeIsAsked(SeparatorMode? asked)
        {
            var first = await Manager();
            var written = await Open(first, new ModeComparer("layout-1"), SeparatorMode.Lengths);
            await Fill(written, 0, 100);
            await Close(first, written);

            var second = await Manager();
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () => await Open(second, new ModeComparer("layout-2"), asked));
            Assert.Contains("layout-1", failure.Message);
            Assert.Contains("layout-2", failure.Message);
        }

        [Fact]
        public async Task AComparerThatBuildsNoneCannotOpenARecordedLayout()
        {
            var first = await Manager();
            var written = await Open(first, new ModeComparer("layout-1"), SeparatorMode.Truncated);
            await Fill(written, 0, 100);
            await Close(first, written);

            var second = await Manager();
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await Open(second, new LongGroupComparer(1), null));
        }

        // Full keys are valid separators of any layout
        [Fact]
        public async Task ATreeOfFullKeysTakesAModeLater()
        {
            var first = await Manager();
            var written = await Open(first, new ModeComparer("layout-1"), null);
            await Fill(written, 0, 600);
            Assert.Null(written.m_stateClient.Metadata!.SeparatorFingerprint);
            await Close(first, written);

            var second = await Manager();
            var comparer = new ModeComparer("layout-1");
            var tree = await Open(second, comparer, SeparatorMode.Truncated);
            Assert.Equal(SeparatorMode.Truncated, tree.m_separatorMode);
            Assert.Equal("layout-1", tree.m_stateClient.Metadata!.SeparatorFingerprint);
            await Fill(tree, 600, 900);
            Assert.True(comparer.Built > 0);
            await Close(second, tree);

            // The mark was stored with the checkpoint
            var again = await Open(await Manager(), new ModeComparer("layout-1"), null);
            Assert.Equal(SeparatorMode.Lengths, again.m_separatorMode);
            var report = await BPlusTreeInvariantChecker.CheckAsync(again);
            report.AssertSound();
            Assert.Equal(900, report.Rows.Count);
        }

        [Fact]
        public async Task TheLayoutSurvivesRootChangesAndAClear()
        {
            var manager = await Manager();
            var tree = await Open(manager, new ModeComparer("layout-1"), SeparatorMode.Truncated);
            await Fill(tree, 0, 2000);
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 2);
            Assert.Equal("layout-1", tree.m_stateClient.Metadata.SeparatorFingerprint);

            for (long i = 0; i < 2000; i++)
            {
                await tree.Delete(i * 5);
            }
            Assert.Equal(0, tree.m_stateClient.Metadata!.Depth);
            Assert.Equal("layout-1", tree.m_stateClient.Metadata.SeparatorFingerprint);

            await Fill(tree, 0, 600);
            await tree.Clear();
            Assert.Equal("layout-1", tree.m_stateClient.Metadata!.SeparatorFingerprint);
            await Fill(tree, 0, 600);
            Assert.Contains(await StaleSeparatorTree.Separators(tree), x => x % 5 != 0);
            // The cleared tree is stored with its layout
            await Close(manager, tree);
            var second = await Manager();
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await Open(second, new ModeComparer("layout-2"), null));
        }

        // The state manager's mode reaches only trees that take it
        [Theory]
        [InlineData(true, null, SeparatorMode.Truncated)]
        [InlineData(false, null, SeparatorMode.FullKeys)]
        [InlineData(true, SeparatorMode.FullKeys, SeparatorMode.FullKeys)]
        [InlineData(true, SeparatorMode.Lengths, SeparatorMode.Lengths)]
        public async Task TheStateManagersModeAppliesToEligibleTrees(bool eligible, SeparatorMode? own, SeparatorMode runs)
        {
            var tree = await Open(await Manager(SeparatorMode.Truncated), new ModeComparer("layout-1"), own, eligible);
            Assert.Equal(runs, tree.m_separatorMode);
        }

        [Theory]
        [InlineData(true, false)]
        [InlineData(false, true)]
        public async Task AnEligibleTreeThatCannotHoldTheModeKeepsFullKeys(bool builds, bool byteSized)
        {
            IBplusTreeComparer<long, ListKeyContainer<long>> comparer = builds ? new ModeComparer("layout-1") : new LongGroupComparer(1);
            var tree = await Open(await Manager(SeparatorMode.Truncated), comparer, null, eligible: true, byteSized: byteSized);
            Assert.Equal(SeparatorMode.FullKeys, tree.m_separatorMode);
            Assert.Null(tree.m_stateClient.Metadata!.SeparatorFingerprint);
            await Fill(tree, 0, 300);
            (await BPlusTreeInvariantChecker.CheckAsync(tree)).AssertSound();
        }

        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task AModeAskedForByTheTreeIsRefusedWithoutABuilder(SeparatorMode asked)
        {
            var manager = await Manager();
            await Assert.ThrowsAsync<NotSupportedException>(async () => await Open(manager, new LongGroupComparer(1), asked));
            Assert.False(manager.GetOrCreateClient("node").StateExists("tree"));
        }

        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task AModeAskedForByATreeSizedByKeyCountIsRefused(SeparatorMode asked)
        {
            var manager = await Manager();
            await Assert.ThrowsAsync<NotSupportedException>(async () => await Open(manager, new ModeComparer("layout-1"), asked, byteSized: false));
            Assert.False(manager.GetOrCreateClient("node").StateExists("tree"));
        }

        [Fact]
        public void TheProcessDefaultComesAfterTheStateManagersMode()
        {
            var options = Options(new ModeComparer("layout-1"), null, eligible: true);
            Assert.Equal(SeparatorMode.Truncated, SeparatorModes.Requested(options, null, null));
            Assert.Equal(SeparatorMode.FullKeys, SeparatorModes.Requested(options, null, SeparatorMode.FullKeys));
            Assert.Equal(SeparatorMode.Lengths, SeparatorModes.Requested(options, null, SeparatorMode.Lengths));
            Assert.Equal(SeparatorMode.Truncated, SeparatorModes.Requested(options, SeparatorMode.Truncated, SeparatorMode.Lengths));
            options.SeparatorMode = SeparatorMode.FullKeys;
            Assert.Equal(SeparatorMode.FullKeys, SeparatorModes.Requested(options, SeparatorMode.Truncated, SeparatorMode.Lengths));
            // An ineligible tree ignores manager, process, and automatic defaults
            var plain = Options(new ModeComparer("layout-1"), null);
            Assert.Equal(SeparatorMode.FullKeys, SeparatorModes.Requested(plain, null, null));
            Assert.Equal(SeparatorMode.FullKeys, SeparatorModes.Requested(plain, SeparatorMode.Truncated, SeparatorMode.Lengths));
            // A value outside the three modes is refused
            plain.SeparatorMode = (SeparatorMode)7;
            Assert.Throws<ArgumentOutOfRangeException>(() => SeparatorModes.Requested(plain, null, null));
            Assert.Throws<ArgumentOutOfRangeException>(() => SeparatorModes.Requested(Options(new ModeComparer("layout-1"), null, eligible: true), (SeparatorMode)(-2), null));
            Assert.Throws<ArgumentOutOfRangeException>(() => SeparatorModes.SetProcessDefault((SeparatorMode)99));
        }

        [Fact]
        public async Task ASearchComparerIsAskedAboutOnceAndRefusedWhenItCannotRead()
        {
            var comparer = new ModeComparer("layout-1");
            var tree = await Open(await Manager(), comparer, SeparatorMode.Truncated);
            await Fill(tree, 0, 600);

            // Its own comparer is not asked about at search time
            using (var iterator = tree.CreateIterator())
            {
                await iterator.Seek(500);
                await iterator.Seek(500, comparer);
            }
            using (tree.CreateBulkSearcher(comparer))
            {
            }
            Assert.Equal(0, comparer.Asked);

            var search = new LongGroupComparer(1);
            using (var iterator = tree.CreateIterator())
            {
                await iterator.Seek(500, search);
                await iterator.Seek(1000, search);
            }
            Assert.Equal(1, comparer.Asked);
            // Each path asks for itself
            using (tree.CreateBulkSearcher(search))
            {
            }
            using (tree.CreateFirstMatchBulkSearcher(search))
            {
            }
            Assert.Equal(2, comparer.Asked);
            Assert.Equal(new[] { SeparatorSearchPath.ScalarSeek, SeparatorSearchPath.BulkBoundary }, comparer.Paths);
            // The tree's own comparer was asked about at open
            Assert.Equal(new[] { SeparatorSearchPath.ScalarSeek, SeparatorSearchPath.BulkBoundary }, comparer.OwnPaths);

            var refused = new LongGroupComparer(1);
            comparer.Refused = refused;
            using (var iterator = tree.CreateIterator())
            {
                await iterator.Seek(500);
                var failure = await Assert.ThrowsAsync<NotSupportedException>(async () => await iterator.Seek(1000, refused));
                Assert.Contains("refused by the test", failure.Message);
                // The earlier position is still held
                var held = false;
                await foreach (var page in iterator)
                {
                    Assert.Equal(500, page.First().Key);
                    held = true;
                    break;
                }
                Assert.True(held);
            }
            Assert.Throws<NotSupportedException>(() => tree.CreateBulkSearcher(refused));
            Assert.Throws<NotSupportedException>(() => tree.CreateFirstMatchBulkSearcher(refused));
        }

        // Lengths may hold built separators from an earlier Truncated run
        [Fact]
        public async Task ANewTreeInLengthsAsksAboutAForeignSearch()
        {
            var comparer = new ModeComparer("layout-1");
            var tree = await Open(await Manager(), comparer, SeparatorMode.Lengths);
            await Fill(tree, 0, 600);
            var search = new LongGroupComparer(1);
            comparer.Refused = search;
            using (var iterator = tree.CreateIterator())
            {
                await Assert.ThrowsAsync<NotSupportedException>(async () => await iterator.Seek(500, search));
            }
            Assert.Throws<NotSupportedException>(() => tree.CreateBulkSearcher(search));
            Assert.Equal(new[] { SeparatorSearchPath.ScalarSeek, SeparatorSearchPath.BulkBoundary }, comparer.Paths);
        }

        [Fact]
        public void AProcessDefaultIsSetOnce()
        {
            int slot = -1;
            SeparatorModes.SetOnce(ref slot, SeparatorMode.Lengths);
            Assert.Equal((int)SeparatorMode.Lengths, slot);
            // The same mode again is fine, another is refused
            SeparatorModes.SetOnce(ref slot, SeparatorMode.Lengths);
            Assert.Throws<InvalidOperationException>(() => SetOther(ref slot));
            Assert.Equal((int)SeparatorMode.Lengths, slot);
            int untouched = -1;
            Assert.Throws<ArgumentOutOfRangeException>(() => SetUndefined(ref untouched));
            Assert.Equal(-1, untouched);
        }

        private static void SetOther(ref int slot) => SeparatorModes.SetOnce(ref slot, SeparatorMode.Truncated);

        private static void SetUndefined(ref int slot) => SeparatorModes.SetOnce(ref slot, (SeparatorMode)(-2));

        [Fact]
        public async Task ATreeOfFullKeysAsksAboutNoSearch()
        {
            var comparer = new ModeComparer("layout-1");
            var tree = await Open(await Manager(), comparer, null);
            await Fill(tree, 0, 600);
            var search = new LongGroupComparer(1);
            comparer.Refused = search;
            using (var iterator = tree.CreateIterator())
            {
                await iterator.Seek(500, search);
            }
            using (tree.CreateBulkSearcher(search))
            {
            }
            Assert.Equal(0, comparer.Asked);
        }

        [Fact]
        public void MetadataWithoutAFingerprintIsReadAndWrittenAsBefore()
        {
            var old = "{\"BucketLength\":8,\"Root\":3,\"Left\":2,\"PageSizeBytes\":256,\"KeyMetadataPages\":[],\"ValueMetadataPages\":[],\"Depth\":1}";
            var read = System.Text.Json.JsonSerializer.Deserialize<BPlusTreeMetadata>(old)!;
            Assert.Null(read.SeparatorFingerprint);
            Assert.Equal(1, read.Depth);
            Assert.DoesNotContain("SeparatorFingerprint", System.Text.Json.JsonSerializer.Serialize(read));

            var marked = System.Text.Json.JsonSerializer.Serialize(read.WithSeparatorFingerprint("layout-1"));
            Assert.Equal("layout-1", System.Text.Json.JsonSerializer.Deserialize<BPlusTreeMetadata>(marked)!.SeparatorFingerprint);
        }

        [Fact]
        public async Task AnEphemeralTreeTakesAMode()
        {
            var manager = await Manager();
            var comparer = new ModeComparer("layout-1");
            var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await manager.GetOrCreateClient("node").GetOrCreateEphemeralTree("ephemeral", Options(comparer, SeparatorMode.Truncated));
            await Fill(tree, 0, 600);
            Assert.Equal(SeparatorMode.Truncated, tree.m_separatorMode);
            Assert.True(comparer.Built > 0);
            (await BPlusTreeInvariantChecker.CheckAsync(tree)).AssertSound();
        }

        [Fact]
        public async Task AnAppendTreeRefusesAMode()
        {
            var manager = await Manager();
            var client = manager.GetOrCreateClient("node");
            await Assert.ThrowsAsync<NotSupportedException>(async () => await client.GetOrCreateAppendTree("append", Options(new ModeComparer("layout-1"), SeparatorMode.Lengths)));
            Assert.False(client.StateExists("append"));
            // The comparer alone asks for nothing
            await client.GetOrCreateAppendTree("append", Options(new ModeComparer("layout-1"), null, eligible: true));
        }
    }
}
