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

namespace FlowtideDotNet.Storage.Tree
{
    // Test-only convenience helpers for managed/primitive K and V; never use on trees returning borrowed native references.
    internal static class BPlusTreeTestReadExtensions
    {
        public static ValueTask<(bool found, V? value)> GetValue<K, V, TKeyContainer, TValueContainer>(
            this IBPlusTree<K, V, TKeyContainer, TValueContainer> tree,
            in K key)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            return tree.ReadValue(in key, static (found, value) => (found, value));
        }

        public static ValueTask<(bool found, K? key)> GetKey<K, V, TKeyContainer, TValueContainer>(
            this IBPlusTree<K, V, TKeyContainer, TValueContainer> tree,
            in K key)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            return tree.ReadKey(in key, static (found, k) => (found, k));
        }
    }
}
