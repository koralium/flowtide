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
    // A tree whose separators name keys that are gone
    internal static class StaleSeparatorTree
    {
        public static async Task<List<long>> LeafMaxima(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree)
        {
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            var maxima = new List<long>();
            long leafId = typed.m_stateClient.Metadata!.Left;
            while (leafId != 0)
            {
                var leaf = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await typed.m_stateClient.GetValue(leafId))!;
                if (leaf.keys.Count > 0)
                {
                    maxima.Add(leaf.keys.Get(leaf.keys.Count - 1));
                }
                leafId = leaf.next;
                leaf.Return();
            }
            return maxima;
        }

        // Every separator of every internal page, sorted
        public static async Task<List<long>> Separators(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree)
        {
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            var separators = new List<long>();
            var pending = new Queue<long>();
            pending.Enqueue(typed.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await typed.m_stateClient.GetValue(pending.Dequeue()))!;
                if (node is InternalNode<long, string, ListKeyContainer<long>> inner)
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
            separators.Sort();
            return separators;
        }

        // Evenly spaced keys, then every leaf's largest deleted, twice
        public static async Task<SortedSet<long>> Fill(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, int rows, long step)
        {
            var model = new SortedSet<long>();
            for (long i = 0; i < rows; i++)
            {
                await tree.Upsert(i * step, $"{i * step}");
                model.Add(i * step);
            }
            for (int pass = 0; pass < 2; pass++)
            {
                foreach (var key in await LeafMaxima(tree))
                {
                    await tree.Delete(key);
                    model.Remove(key);
                }
            }
            return model;
        }
    }
}
