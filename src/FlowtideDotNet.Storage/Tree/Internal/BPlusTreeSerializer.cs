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

using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Immutable;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal class BPlusTreeSerializer<K, V, TKeyContainer, TValueContainer> : IStateSerializer<IBPlusTreeNode>
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        private readonly IBPlusTreeKeySerializer<K, TKeyContainer> _keySerializer;
        // For internal pages: the same serializer unless it has internal operations
        private readonly IBPlusTreeKeySerializer<K, TKeyContainer> _internalKeySerializer;
        // Null: internal pages are always of type 3
        private readonly IBPlusTreeInternalKeySerializer<K, TKeyContainer>? _internalOperations;
        // What pages are written with; null: plainly, as type 3
        private volatile IBPlusTreeInternalKeySerializer<K, TKeyContainer>? _activeInternalOperations;
        private volatile IBPlusTreeKeySerializer<K, TKeyContainer> _typeThreeKeySerializer;
        private readonly IBplusTreeValueSerializer<V, TValueContainer> _valueSerializer;
        private readonly IMemoryAllocator _memoryAllocator;
        private readonly BPlusTreeSerializerCheckpointContext _serializeContext;

        // A tree of full keys does not use the internal operations
        internal void UseInternalOperations(bool use)
        {
            _activeInternalOperations = use ? _internalOperations : null;
            _typeThreeKeySerializer = use ? _internalKeySerializer : _keySerializer;
        }

        // The key serializer this state's pages are read with
        internal IBPlusTreeKeySerializer<K, TKeyContainer> KeySerializer => _keySerializer;

        public BPlusTreeSerializer(
            IBPlusTreeKeySerializer<K, TKeyContainer> keySerializer,
            IBplusTreeValueSerializer<V, TValueContainer> valueSerializer,
            IMemoryAllocator memoryAllocator
            )
        {
            _keySerializer = keySerializer;
            _internalKeySerializer = InternalKeySerializerAdapter<K, TKeyContainer>.For(keySerializer);
            _internalOperations = keySerializer as IBPlusTreeInternalKeySerializer<K, TKeyContainer>;
            _activeInternalOperations = _internalOperations;
            _typeThreeKeySerializer = _internalKeySerializer;
            _valueSerializer = valueSerializer;
            _memoryAllocator = memoryAllocator;
            _serializeContext = new BPlusTreeSerializerCheckpointContext();
        }

        public async Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata)
            where TMetadata : IStorageMetadata
        {
            if (metadata is StateClientMetadata<BPlusTreeMetadata> treeMetadata &&
                treeMetadata.Metadata != null)
            {
                // Initialize context that will update the list of written page ids.
                _serializeContext.Initialize(treeMetadata.Metadata.KeyMetadataPages, checkpointWriter);
                await _keySerializer.CheckpointAsync(_serializeContext);

                if (_serializeContext.ListUpdated)
                {
                    treeMetadata.Metadata.Updated = true;
                }

                _serializeContext.Initialize(treeMetadata.Metadata.ValueMetadataPages, checkpointWriter);
                await _valueSerializer.CheckpointAsync(_serializeContext);

                if (_serializeContext.ListUpdated)
                {
                    treeMetadata.Metadata.Updated = true;
                }

                return;
            }
        }

        public async Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata
        {
            if (metadata is StateClientMetadata<BPlusTreeMetadata> treeMetadata)
            {
                IReadOnlyList<long> keyMetadataPages;
                IReadOnlyList<long> valueMetadataPages;

                if (treeMetadata.Metadata != null)
                {
                    keyMetadataPages = treeMetadata.Metadata.KeyMetadataPages;
                    valueMetadataPages = treeMetadata.Metadata.ValueMetadataPages;
                }
                else
                {
                    keyMetadataPages = ImmutableList<long>.Empty;
                    valueMetadataPages = ImmutableList<long>.Empty;
                }

                // Initialize the key serializer
                var keyContext = new BPlusTreeSerializerInitializeContext(reader, keyMetadataPages);
                await _keySerializer.InitializeAsync(keyContext);

                // Initialize the value serializer
                var valueContext = new BPlusTreeSerializerInitializeContext(reader, valueMetadataPages);
                await _valueSerializer.InitializeAsync(valueContext);

                return;
            }
        }

        public IBPlusTreeNode Deserialize(ReadOnlySequence<byte> bytes, int length)
        {
            var sequenceReader = new SequenceReader<byte>(bytes);
            if (!sequenceReader.TryRead(out byte typeId))
            {
                throw new Exception("Could not read typeId");
            }

            if (typeId == 2)
            {
                if (!sequenceReader.TryReadLittleEndian(out long id))
                {
                    throw new Exception("Could not read id");
                }

                if (!sequenceReader.TryReadLittleEndian(out long leafNext))
                {
                    throw new Exception("Could not read leafNext");
                }

                if (!sequenceReader.TryReadLittleEndian(out long leafPrevious))
                {
                    throw new Exception("Could not read leafPrevious");
                }

                var keyContainer = _keySerializer.Deserialize(ref sequenceReader);
                TValueContainer valueContainer;
                try
                {
                    valueContainer = _valueSerializer.Deserialize(ref sequenceReader);
                    if (sequenceReader.UnreadSpan.Length > 0)
                    {
                        valueContainer.Dispose();
                        throw new Exception("Did not read all bytes");
                    }
                }
                catch
                {
                    keyContainer.Dispose();
                    throw;
                }

                var leaf = new LeafNode<K, V, TKeyContainer, TValueContainer>(id, keyContainer, valueContainer);
                leaf.next = leafNext;
                leaf.previous = leafPrevious;
                return leaf;
            }
            if (typeId == 3)
            {
                if (!sequenceReader.TryReadLittleEndian(out long id))
                {
                    throw new Exception("Could not read id");
                }

                var keyContainer = _typeThreeKeySerializer.Deserialize(ref sequenceReader);
                try
                {
                    if (!sequenceReader.TryReadLittleEndian(out int childrenByteLength))
                    {
                        throw new Exception("Could not read childrenByteLength");
                    }

                    if (childrenByteLength < 0 ||
                        (childrenByteLength % sizeof(long)) != 0 ||
                        childrenByteLength > sequenceReader.Remaining)
                    {
                        throw new Exception("Invalid childrenByteLength");
                    }

                    var childrenMemory = _memoryAllocator.AllocateMemory(childrenByteLength);
                     if (!sequenceReader.TryCopyTo(childrenMemory.Span.Slice(0, childrenByteLength)))
                    {
                        _memoryAllocator.Free(ref childrenMemory);
                        throw new Exception("Could not read children data");
                    }
                    sequenceReader.Advance(childrenByteLength);

                    if (sequenceReader.UnreadSpan.Length > 0)
                    {
                        _memoryAllocator.Free(ref childrenMemory);
                        throw new Exception("Did not read all bytes");
                    }

                    var childrenList = new PrimitiveList<long>(childrenMemory, childrenByteLength / sizeof(long), _memoryAllocator);

                    var parent = new InternalNode<K, V, TKeyContainer>(id, keyContainer, childrenList);

                    return parent;
                }
                catch
                {
                    keyContainer.Dispose();
                    throw;
                }
            }
            if (typeId == 4)
            {
                return DeserializeOwnFormat(bytes, length);
            }
            throw new NotImplementedException();
        }

        // Type 4: keys in the serializer's format, then children
        private IBPlusTreeNode DeserializeOwnFormat(ReadOnlySequence<byte> bytes, int length)
        {
            if (_internalOperations == null)
            {
                throw new InvalidOperationException("The page holds separators in a format its key serializer does not read.");
            }
            if (length < 1 || length > bytes.Length)
            {
                throw new InvalidOperationException("The page's length is not within its bytes.");
            }
            // The page is its length, whatever the buffer holds after
            var reader = new SequenceReader<byte>(bytes.Slice(0, length));
            reader.Advance(1);
            if (!reader.TryReadLittleEndian(out long id))
            {
                throw new InvalidOperationException("The page ends before its id.");
            }
            var keyContainer = _internalOperations.DeserializeInternal(ref reader, 4);
            try
            {
                if (!reader.TryReadLittleEndian(out int childrenByteLength) ||
                    childrenByteLength < 0 ||
                    (childrenByteLength % sizeof(long)) != 0 ||
                    childrenByteLength != reader.Remaining)
                {
                    // Nothing may follow the children
                    throw new InvalidOperationException("The page's children do not end where the page ends.");
                }
                if (keyContainer.Count < 0 || childrenByteLength / sizeof(long) != (long)keyContainer.Count + 1)
                {
                    throw new InvalidOperationException("The page does not hold one child more than separators.");
                }
                var childrenMemory = _memoryAllocator.AllocateMemory(childrenByteLength);
                PrimitiveList<long> children;
                try
                {
                    if (!reader.TryCopyTo(childrenMemory.Span.Slice(0, childrenByteLength)))
                    {
                        throw new InvalidOperationException("The page ends before its children.");
                    }
                    reader.Advance(childrenByteLength);
                    children = new PrimitiveList<long>(childrenMemory, childrenByteLength / sizeof(long), _memoryAllocator);
                }
                catch
                {
                    // Not yet owned by a list
                    _memoryAllocator.Free(ref childrenMemory);
                    throw;
                }
                try
                {
                    return new InternalNode<K, V, TKeyContainer>(id, keyContainer, children);
                }
                catch
                {
                    children.Dispose();
                    throw;
                }
            }
            catch
            {
                keyContainer.Dispose();
                throw;
            }
        }

        public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length)
        {
            return Deserialize(bytes, length);
        }

        public void Serialize(in IBufferWriter<byte> bufferWriter, in IBPlusTreeNode value)
        {
            if (value is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
            {
                var headerSpan = bufferWriter.GetSpan(25);
                headerSpan[0] = 2;
                BinaryPrimitives.WriteInt64LittleEndian(headerSpan.Slice(1), leaf.Id);
                BinaryPrimitives.WriteInt64LittleEndian(headerSpan.Slice(9), leaf.next);
                BinaryPrimitives.WriteInt64LittleEndian(headerSpan.Slice(17), leaf.previous);
                bufferWriter.Advance(25);

                _keySerializer.Serialize(bufferWriter, leaf.keys);
                _valueSerializer.Serialize(bufferWriter, leaf.values);
                return;
            }
            if (value is InternalNode<K, V, TKeyContainer> parent)
            {
                var headerSpan = bufferWriter.GetSpan(9);
                var internalOperations = _activeInternalOperations;
                if (internalOperations == null)
                {
                    headerSpan[0] = 3;
                    BinaryPrimitives.WriteInt64LittleEndian(headerSpan.Slice(1), parent.Id);
                    bufferWriter.Advance(9);
                    _keySerializer.Serialize(bufferWriter, parent.keys);
                }
                else
                {
                    // Read once: the header and the keys agree
                    byte pageType = internalOperations.InternalPageType;
                    if (pageType != 3 && pageType != 4)
                    {
                        throw new InvalidOperationException($"An internal page of type {pageType} is not known.");
                    }
                    headerSpan[0] = pageType;
                    BinaryPrimitives.WriteInt64LittleEndian(headerSpan.Slice(1), parent.Id);
                    bufferWriter.Advance(9);
                    internalOperations.SerializeInternal(bufferWriter, parent.keys, pageType);
                }

                var childrenLengthSpan = bufferWriter.GetSpan(4);
                var childrenSpan = parent.children.SlicedSpan;
                BinaryPrimitives.WriteInt32LittleEndian(childrenLengthSpan, childrenSpan.Length);
                bufferWriter.Advance(4);
                bufferWriter.Write(childrenSpan);
                return;
            }
            throw new NotImplementedException();
        }

        public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value)
        {
            if (value is IBPlusTreeNode node)
            {
                Serialize(bufferWriter, node);
                return;
            }
            throw new NotImplementedException();
        }

        public void Dispose()
        {
        }

        public void ClearTemporaryAllocations()
        {
        }
    }
}
