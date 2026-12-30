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
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Queue;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Base.Tests
{
    /// <summary>
    /// Keeps object states in memory, for a vertex that is initialized without a stream.
    /// </summary>
    internal sealed class ObjectStateClientStub : IStateManagerClient
    {
        private sealed class ObjectState<T> : IObjectState<T>
        {
            public T? Value { get; set; }
            public ValueTask Commit() => ValueTask.CompletedTask;
        }

        private readonly Dictionary<string, object> _states = new Dictionary<string, object>();

        public ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name)
        {
            if (!_states.TryGetValue(name, out var state))
            {
                state = new ObjectState<T>();
                _states.Add(name, state);
            }
            return ValueTask.FromResult((IObjectState<T>)state);
        }

        public bool StateExists(string name) => _states.ContainsKey(name);

        public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V> => throw new NotSupportedException();

        public ValueTask<IAppendTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateAppendTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V> => throw new NotSupportedException();

        public ValueTask<IFlowtideQueue<V, TValueContainer>> GetOrCreateQueue<V, TValueContainer>(string name, FlowtideQueueOptions<V, TValueContainer> options)
            where TValueContainer : IValueContainer<V> => throw new NotSupportedException();

        public IStateManagerClient GetChildManager(string name) => throw new NotSupportedException();
    }
}
