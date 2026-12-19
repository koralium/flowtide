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
using FlowtideDotNet.Storage.Tree.Internal;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    public class BPlusTreeInvariantCheckerRentTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();

        public void Dispose() => _fixture.Dispose();

        private async Task<BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Tree(string name, bool byteSized = true)
        {
            var tree = await _fixture.LongTree(name, byteSized);
            for (long i = 0; i < 400; i++)
            {
                await tree.Upsert(i * 10, $"{i * 10}");
            }
            return (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
        }

        [Fact]
        public async Task AFullWalkReturnsEveryInternalPageRent()
        {
            var tree = await Tree("checker_rent_internal_rents");
            var pages = new List<(InternalNode<long, string, ListKeyContainer<long>> Page, int Rents)>();
            var pending = new Queue<long>();
            pending.Enqueue(tree.m_stateClient.Metadata!.Root);
            try
            {
                while (pending.TryDequeue(out var id))
                {
                    var node = (await tree.m_stateClient.GetValue(id))!;
                    if (node is InternalNode<long, string, ListKeyContainer<long>> inner)
                    {
                        pages.Add((inner, inner.RentCount));
                        for (int i = 0; i < inner.children.Count; i++)
                        {
                            pending.Enqueue(inner.children[i]);
                        }
                    }
                    else
                    {
                        node.Return();
                    }
                }
                Assert.True(pages.Count > 1);
                (await BPlusTreeInvariantChecker.CheckAsync(tree)).AssertSound();
                foreach (var page in pages)
                {
                    Assert.Equal(page.Rents, page.Page.RentCount);
                }
            }
            finally
            {
                foreach (var page in pages)
                {
                    page.Page.Return();
                }
            }
        }

        [Fact]
        public async Task AMissingChildReadStillReturnsItsParentRent()
        {
            var tree = await Tree("checker_rent_missing_child_rent");
            var root = (InternalNode<long, string, ListKeyContainer<long>>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
            long originalChild = root.children[0];
            int rents = root.RentCount;
            try
            {
                root.children[0] = 987654322;
                var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                Assert.Contains(report.Violations, text => text.Contains("page 987654322 is missing"));
                Assert.Equal(rents, root.RentCount);
            }
            finally
            {
                root.children[0] = originalChild;
                root.Return();
            }
        }
    }
}
