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
    /// The key serializer of a tree that may use a mode.
    /// Told a mode with a layout, internal pages keep lengths.
    /// </summary>
    public class ColumnSeparatorStoreSerializer : ColumnStoreSerializer, IBPlusTreeInternalKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>
    {
        // Null: internal pages hold plain keys
        private ColumnSeparatorLayout? _separatorLayout;

        public ColumnSeparatorStoreSerializer(int columnCount, IMemoryAllocator memoryAllocator)
            : base(columnCount, memoryAllocator)
        {
        }

        // Told at every open; kept across InitializeAsync
        public void UseSeparators(SeparatorMode mode, IBPlusTreeSeparatorComparer<ColumnRowReference, ColumnKeyStorageContainer>? comparer)
        {
            var layout = mode != SeparatorMode.FullKeys && comparer is IColumnSeparatorLayoutSource source
                ? source.SeparatorLayout
                : null;
            Volatile.Write(ref _separatorLayout, layout);
        }

        public ColumnKeyStorageContainer CreateEmptyInternal()
        {
            var layout = Volatile.Read(ref _separatorLayout);
            return layout != null ? new ColumnSeparatorKeyContainer(columnCount, layout, memoryAllocator) : CreateEmpty();
        }

        // This page format holds full keys: every length is full
        public ColumnKeyStorageContainer DeserializeInternal(ref SequenceReader<byte> reader)
        {
            var layout = Volatile.Read(ref _separatorLayout);
            if (layout == null)
            {
                return Deserialize(ref reader);
            }
            var batchResult = _batchSerializer.Deserialize(ref reader, memoryAllocator);
            try
            {
                return new ColumnSeparatorKeyContainer(batchResult.EventBatch.Columns.Count, batchResult.EventBatch, batchResult.Count, layout, memoryAllocator);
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
