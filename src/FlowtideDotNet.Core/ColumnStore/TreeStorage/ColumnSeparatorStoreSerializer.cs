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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    /// <summary>
    /// The key serializer of a tree that may run in a mode.
    /// Told a mode with a layout, internal pages keep lengths.
    /// </summary>
    public class ColumnSeparatorStoreSerializer : ColumnStoreSerializer, IBPlusTreeInternalKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>
    {
        // Key positions of a separator; zero: internal pages hold plain keys
        private int _separatorPositions;

        public ColumnSeparatorStoreSerializer(int columnCount, IMemoryAllocator memoryAllocator)
            : base(columnCount, memoryAllocator)
        {
        }

        // Told at every open; kept across InitializeAsync
        public void UseSeparators(SeparatorMode mode, IBPlusTreeSeparatorComparer<ColumnRowReference, ColumnKeyStorageContainer>? comparer)
        {
            int positions = mode != SeparatorMode.FullKeys && comparer is IColumnSeparatorLayoutSource source
                ? source.SeparatorLayout.PositionCount
                : 0;
            Volatile.Write(ref _separatorPositions, positions);
        }

        public ColumnKeyStorageContainer CreateEmptyInternal()
        {
            int positions = Volatile.Read(ref _separatorPositions);
            return positions > 0 ? new ColumnSeparatorKeyContainer(columnCount, positions, memoryAllocator) : CreateEmpty();
        }

        // This page format holds full keys: every length is full
        public ColumnKeyStorageContainer DeserializeInternal(ref SequenceReader<byte> reader)
        {
            int positions = Volatile.Read(ref _separatorPositions);
            if (positions == 0)
            {
                return Deserialize(ref reader);
            }
            var batchResult = _batchSerializer.Deserialize(ref reader, memoryAllocator);
            try
            {
                return new ColumnSeparatorKeyContainer(batchResult.EventBatch.Columns.Count, batchResult.EventBatch, batchResult.Count, positions, memoryAllocator);
            }
            catch
            {
                batchResult.EventBatch.Dispose();
                throw;
            }
        }

        public void SerializeInternal(in IBufferWriter<byte> writer, in ColumnKeyStorageContainer values)
        {
            var lengths = values.SeparatorLengths;
            if (lengths != null && lengths.ShortenedCount > 0)
            {
                // Its omitted cells would be read back as values
                throw new NotSupportedException("A shortened separator cannot be written in this page format.");
            }
            Serialize(in writer, in values);
        }
    }
}
