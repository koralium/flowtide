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

using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using System.Diagnostics;

namespace FlowtideDotNet.Core.Operators.Write
{
    /// <summary>
    /// Keeps the keys that wait for their watermark over a restart. The sources do not send the waiting rows again.
    /// </summary>
    internal sealed class ChangedKeyCheckpoint
    {
        // The checkpoint the keys were saved in, they are saved again in every checkpoint they wait at
        private IObjectState<long>? _savedVersion;
        // The last checkpoint holds changed keys
        private bool _saved;

        /// <summary>
        /// True if keys waited at the restored checkpoint.
        /// </summary>
        public async ValueTask<bool> Restore<K, V, TKeyContainer, TValueContainer>(
            IBPlusTree<K, V, TKeyContainer, TValueContainer> changedKeys,
            IStateManagerClient stateManagerClient,
            long restoreVersion)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            _savedVersion = await stateManagerClient.GetOrCreateObjectStateAsync<long>("temporary_version");
            _saved = await changedKeys.HasKeys();
            if (_saved && _savedVersion.Value != restoreVersion)
            {
                // Left by an earlier checkpoint: an older version ran since, it does not save the tree
                await changedKeys.Clear();
                return false;
            }
            return _saved;
        }

        /// <summary>
        /// Writes only when keys wait, and once more to remove them.
        /// </summary>
        public async ValueTask Commit<K, V, TKeyContainer, TValueContainer>(
            IBPlusTree<K, V, TKeyContainer, TValueContainer> changedKeys,
            bool hasKeys,
            long checkpointVersion)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            Debug.Assert(_savedVersion != null);
            if (hasKeys || _saved)
            {
                _savedVersion.Value = checkpointVersion;
                await _savedVersion.Commit();
                await changedKeys.Commit();
                _saved = hasKeys;
            }
        }
    }
}
