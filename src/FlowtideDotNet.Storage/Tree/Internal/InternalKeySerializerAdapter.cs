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

using System.Buffers;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    /// <summary>
    /// The internal operations of a key serializer, as a key serializer.
    /// One reference to call for an internal page, no test.
    /// </summary>
    internal sealed class InternalKeySerializerAdapter<K, TKeyContainer> : IBPlusTreeKeySerializer<K, TKeyContainer>
        where TKeyContainer : IKeyContainer<K>
    {
        private readonly IBPlusTreeInternalKeySerializer<K, TKeyContainer> _internal;

        private InternalKeySerializerAdapter(IBPlusTreeInternalKeySerializer<K, TKeyContainer> internalKeys)
        {
            _internal = internalKeys;
        }

        // The serializer itself when it has no internal operations
        public static IBPlusTreeKeySerializer<K, TKeyContainer> For(IBPlusTreeKeySerializer<K, TKeyContainer> keySerializer)
        {
            return keySerializer is IBPlusTreeInternalKeySerializer<K, TKeyContainer> internalKeys
                ? new InternalKeySerializerAdapter<K, TKeyContainer>(internalKeys)
                : keySerializer;
        }

        public TKeyContainer CreateEmpty() => _internal.CreateEmptyInternal();

        public TKeyContainer Deserialize(ref SequenceReader<byte> reader) => _internal.DeserializeInternal(ref reader, 3);

        public void Serialize(in IBufferWriter<byte> writer, in TKeyContainer values) => _internal.SerializeInternal(in writer, in values, 3);

        // The serializer it wraps is checkpointed and initialized itself
        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => throw new NotSupportedException();

        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => throw new NotSupportedException();
    }
}
