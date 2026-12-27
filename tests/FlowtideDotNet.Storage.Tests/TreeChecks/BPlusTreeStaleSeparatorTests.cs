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

using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    public class BPlusTreeStaleSeparatorTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();

        public void Dispose()
        {
            _fixture.Dispose();
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task DeletingLeafMaximaLeavesSeparatorsThatNameNoRow(bool byteSized)
        {
            var tree = await _fixture.LongTree($"check_stale_exists_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);

            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            report.AssertSound();
            Assert.Equal(model, report.Rows.Select(x => x.Key));
            var separators = await StaleSeparatorTree.Separators(tree);
            // The tree is deep and most of its separators are stale
            Assert.True(report.Depth >= 2, report.Depth.ToString());
            int stale = separators.Count(x => !model.Contains(x));
            Assert.True(stale > separators.Count / 2, $"{stale} of {separators.Count}");
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AScalarLookupFindsExactlyTheRowsThatExist(bool byteSized)
        {
            var tree = await _fixture.LongTree($"check_stale_get_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var separators = new HashSet<long>(await StaleSeparatorTree.Separators(tree));

            for (long probe = -5; probe <= 3005; probe++)
            {
                var (found, value) = await tree.GetValue(probe);
                Assert.True(found == model.Contains(probe), $"probe {probe}, a separator: {separators.Contains(probe)}");
                if (found)
                {
                    Assert.Equal($"{probe}", value);
                }
                var (keyFound, key) = await tree.GetKey(probe);
                Assert.Equal(found, keyFound);
                Assert.Equal(found ? probe : 0, key);
            }
        }

        // A scalar lookup returns its leaf rent when the callback finishes.
        [Fact]
        public async Task AScalarLookupReturnsItsLeafRent()
        {
            var tree = (FlowtideDotNet.Storage.Tree.Internal.BPlusTree<long, string, FlowtideDotNet.Storage.Tree.ListKeyContainer<long>, FlowtideDotNet.Storage.Tree.ListValueContainer<string>>)await _fixture.LongTree("check_stale_get_rent", true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            async Task<int> LeftmostRents()
            {
                var leaf = (await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Left))!;
                int count = ((FlowtideDotNet.Storage.Tree.Internal.BaseNode<long, FlowtideDotNet.Storage.Tree.ListKeyContainer<long>>)leaf).RentCount;
                leaf.Return();
                return count;
            }
            int before = await LeftmostRents();
            await tree.ReadValue(model.Min, static (found, value) => (found, value));
            await tree.ReadKey(model.Min, static (found, key) => (found, key));
            Assert.Equal(before, await LeftmostRents());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task WritesAtAndAroundAStaleSeparatorKeepTheTreeSound(bool byteSized)
        {
            var tree = await _fixture.LongTree($"check_stale_write_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var rows = new SortedDictionary<long, string>(model.ToDictionary(x => x, x => $"{x}"));

            // The stale key comes back, its neighbours come and go
            foreach (var separator in (await StaleSeparatorTree.Separators(tree)).Distinct())
            {
                foreach (var key in new[] { separator, separator + 1, separator - 1 })
                {
                    await tree.Upsert(key, $"again {key}");
                    rows[key] = $"again {key}";
                }
                await tree.Delete(separator + 1);
                rows.Remove(separator + 1);
            }

            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            report.AssertSound();
            Assert.Equal(rows.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
        }
    }
}
