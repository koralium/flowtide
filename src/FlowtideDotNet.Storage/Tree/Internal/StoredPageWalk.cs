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

using FlowtideDotNet.Storage.StateManager.Internal;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal static class StoredPageWalk
    {
        // Adds the stored pages at and below a page, reads no leaf
        public static async ValueTask CollectAsync<K, V, TKeyContainer, TMetadata>(IStateClient<IBPlusTreeNode, TMetadata> client, long pageId, int depth, List<long> storedPages)
            where TKeyContainer : IKeyContainer<K>
        {
            if (client.IsStored(pageId))
            {
                storedPages.Add(pageId);
            }
            if (depth == 0)
            {
                return;
            }
            var node = (await client.GetValue(pageId))!;
            try
            {
                var children = ((InternalNode<K, V, TKeyContainer>)node).children;
                for (int i = 0; i < children.Count; i++)
                {
                    await CollectAsync<K, V, TKeyContainer, TMetadata>(client, children[i], depth - 1, storedPages);
                }
            }
            finally
            {
                node.Return();
            }
        }
    }
}
