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

using Apache.Arrow;
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;
using System.Collections.Concurrent;
using System.Reflection;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    internal sealed class ColumnShellPool
    {
        internal const int MaxPoolSize = 512;
        private readonly int _columnCount;
        private readonly ConcurrentQueue<Column[]> _queue = new();
        private int _count;

        public ColumnShellPool(int columnCount)
        {
            _columnCount = columnCount;
        }

        public Column[] Rent()
        {
            if (_queue.TryDequeue(out var shells))
            {
                Interlocked.Decrement(ref _count);
                return shells;
            }
            var created = new Column[_columnCount];
            for (int i = 0; i < _columnCount; i++)
            {
                created[i] = Column.CreatePooled();
            }
            return created;
        }

        public void Return(Column[] shells)
        {
            if (Interlocked.Increment(ref _count) <= MaxPoolSize)
            {
                _queue.Enqueue(shells);
                return;
            }
            Interlocked.Decrement(ref _count);
        }
    }

    public class ColumnStoreSerializer : IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>
    {
        private readonly int columnCount;
        private readonly IMemoryAllocator memoryAllocator;
        private readonly EventBatchBPlusTreeSerializer _batchSerializer;
        private readonly ColumnShellPool _pool;


        public ColumnStoreSerializer(int columnCount, IMemoryAllocator memoryAllocator)
        {
            this.columnCount = columnCount;
            this.memoryAllocator = memoryAllocator;
            _batchSerializer = new EventBatchBPlusTreeSerializer();
            _pool = new ColumnShellPool(columnCount);
        }

        public ColumnKeyStorageContainer CreateEmpty()
        {
            var shells = _pool.Rent();
            for (int i = 0; i < shells.Length; i++)
            {
                shells[i].Assign(memoryAllocator);
            }
            return new ColumnKeyStorageContainer(shells, _pool, 0);
        }

        private static readonly FieldInfo _memoryOwnerField = GetMethodArrowBufferMemoryOwner();
        private static FieldInfo GetMethodArrowBufferMemoryOwner()
        {
            var fieldInfo = typeof(RecordBatch).GetField("_memoryOwner", BindingFlags.NonPublic | BindingFlags.Instance);
            return fieldInfo!;
        }

        public ColumnKeyStorageContainer Deserialize(ref SequenceReader<byte> reader)
        {
            var shells = _pool.Rent();
            bool shellsPopulated = false;
            EventBatchData? fallbackBatch = null;
            try
            {
                var batchResult = _batchSerializer.DeserializeInto(ref reader, memoryAllocator, shells);
                if (ReferenceEquals(batchResult.EventBatch, null))
                {
                    shellsPopulated = true;
                    return new ColumnKeyStorageContainer(shells, _pool, batchResult.Count);
                }
                // Fallback path when deserialized field count differed from columnCount
                fallbackBatch = batchResult.EventBatch;
                var fallbackContainer = new ColumnKeyStorageContainer(fallbackBatch.Columns.Count, fallbackBatch, batchResult.Count);
                _pool.Return(shells);
                return fallbackContainer;
            }
            catch
            {
                fallbackBatch?.Dispose();
                if (shellsPopulated)
                {
                    for (int i = 0; i < shells.Length; i++)
                    {
                        shells[i].DisposeForPool();
                    }
                }
                _pool.Return(shells);
                throw;
            }
        }

        public void Serialize(in IBufferWriter<byte> writer, in ColumnKeyStorageContainer values)
        {
            _batchSerializer.Serialize(writer, values._data, values.Count);
        }

        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context)
        {
            return Task.CompletedTask;
        }

        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context)
        {
            return Task.CompletedTask;
        }
    }
}
