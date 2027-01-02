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

namespace FlowtideDotNet.Core.Operators.Write
{
    internal static class ChangedKeyTree
    {
        /// <summary>
        /// True if the tree holds a key. Read after a restore, when only the tree knows if keys waited at the checkpoint.
        /// </summary>
        public static async ValueTask<bool> HasKeys<K, V, TKeyContainer, TValueContainer>(this IBPlusTree<K, V, TKeyContainer, TValueContainer> tree)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                // An empty tree still has its one empty page
                if (page.Keys.Count > 0)
                {
                    return true;
                }
            }
            return false;
        }
    }
}
