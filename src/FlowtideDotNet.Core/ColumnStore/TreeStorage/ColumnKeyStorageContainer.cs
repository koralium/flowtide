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
using System.Runtime.CompilerServices;

using System.Diagnostics;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    public class ColumnKeyStorageContainer : IKeyContainer<ColumnRowReference>
    {
        private protected readonly int columnCount;
        internal EventBatchData _data;
        private DataValueContainer? _dataValueContainer;
        private readonly Column[]? _pooledShells;
        private readonly ColumnShellPool? _pool;
        private int _disposed;
        private protected int _count;

        public EventBatchData Data => _data;

        private protected DataValueContainer DataValue => _dataValueContainer ?? CreateDataValueContainer();

        [MethodImpl(MethodImplOptions.NoInlining)]
        private DataValueContainer CreateDataValueContainer() => _dataValueContainer = new DataValueContainer();

        public ColumnKeyStorageContainer(int columnCount, IMemoryAllocator memoryAllocator)
        {
            IColumn[] columns = new IColumn[columnCount];
            var memoryManager = memoryAllocator;
            for (int i = 0; i < columnCount; i++)
            {
                columns[i] = Column.Create(memoryManager);
            }
            _data = new EventBatchData(columns);
            this.columnCount = columnCount;
            _count = 0;
        }

        internal ColumnKeyStorageContainer(int columnCount, EventBatchData eventBatchData, int count)
        {
            this.columnCount = columnCount;
            _data = eventBatchData;
            _count = count;
        }

        internal ColumnKeyStorageContainer(Column[] pooledShells, ColumnShellPool pool, int count)
        {
            IColumn[] columns = new IColumn[pooledShells.Length];
            for (int i = 0; i < pooledShells.Length; i++)
            {
                columns[i] = pooledShells[i];
            }
            _data = new EventBatchData(columns);
            this.columnCount = pooledShells.Length;
            _pooledShells = pooledShells;
            _pool = pool;
            _count = count;
        }

        public bool TryGetSharedPageGrowth(in ColumnRowReference added, out int storedGrowth, out int addedGrowth)
        {
            return FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnPageGrowth.TryGet(_data.Columns, added.referenceBatch.Columns, columnCount, out storedGrowth, out addedGrowth);
        }

        public int Count => _count;

        /// <summary>
        /// The length of each separator; null: all full keys.
        /// </summary>
        internal virtual ColumnSeparatorLengths? SeparatorLengths => null;

        public virtual void Add(ColumnRowReference key)
        {
            var dv = DataValue;
            for (int i = 0; i < columnCount; i++)
            {
                key.referenceBatch.Columns[i].GetValueAt(key.RowIndex, dv, default);
                _data.Columns[i].Add(dv);
            }
            _count++;
        }

        public virtual void AddRangeFrom(IKeyContainer<ColumnRowReference> container, int start, int count)
        {
            if (container is ColumnKeyStorageContainer columnKeyStorageContainer)
            {
                for (int i = 0; i < columnCount; i++)
                {
                    _data.Columns[i].InsertRangeFrom(_data.Columns[i].Count, columnKeyStorageContainer._data.Columns[i], start, count);
                }
                _count += count;
            }
            else
            {
                throw new NotImplementedException();
            }
        }

        public int BinarySearch(ColumnRowReference key, IComparer<ColumnRowReference> comparer)
        {
            throw new NotImplementedException();
        }

        ~ColumnKeyStorageContainer()
        {
            if (_data == null)
            {
                return;
            }
            if (_pool != null)
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                {
                    _data.DisposeForPool();
                }
                return;
            }
            _data.Dispose();
        }

        public virtual void Dispose()
        {
            if (_data == null)
            {
                GC.SuppressFinalize(this);
                return;
            }
            if (_pool != null)
            {
                if (Interlocked.Exchange(ref _disposed, 1) != 0)
                {
                    return;
                }
                bool canReturn = _data.DisposeForPool();
                _count = 0;
                GC.SuppressFinalize(this);
                if (canReturn)
                {
                    _pool.Return(_pooledShells!);
                }
                return;
            }
            _data.Dispose();
            GC.SuppressFinalize(this);
        }

        public ColumnRowReference Get(in int index)
        {
            return new ColumnRowReference()
            {
                referenceBatch = _data,
                RowIndex = index
            };
        }

        public virtual void Insert(int index, ColumnRowReference key)
        {
            var dv = DataValue;
            for (int i = 0; i < columnCount; i++)
            {
                key.referenceBatch.Columns[i].GetValueAt(key.RowIndex, dv, default);
                _data.Columns[i].InsertAt(index, dv);
            }
            _count++;
        }

        public virtual void Insert_Internal(int index, ColumnRowReference key)
        {
            var dv = DataValue;
            for (int i = 0; i < columnCount; i++)
            {
                key.referenceBatch.Columns[i].GetValueAt(key.RowIndex, dv, default);
                _data.Columns[i].InsertAt(index, dv);
            }
            _count++;
        }

        public virtual void RemoveAt(int index)
        {
            for (int i = 0; i < columnCount; i++)
            {
                _data.Columns[i].RemoveAt(index);
            }
            _count--;
        }

        public virtual void RemoveRange(int start, int count)
        {
            for (int i = 0; i < columnCount; i++)
            {
                _data.Columns[i].RemoveRange(start, count);
            }
            _count -= count;
        }

        public virtual void Update(int index, ColumnRowReference key)
        {
            var dv = DataValue;
            for (int i = 0; i < columnCount; i++)
            {
                key.referenceBatch.Columns[i].GetValueAt(key.RowIndex, dv, default);
                _data.Columns[i].UpdateAt(index, dv);
            }
        }

        public virtual int GetByteSize()
        {
            return _data.GetByteSize();
        }

        public virtual int GetByteSize(int start, int end)
        {
            return _data.GetByteSize(start, end);
        }

        /// <summary>Bulk-inserts rows referenced by <paramref name="sortedLookup"/> (requires single-batch keys with <c>keys[slot].RowIndex == slot</c>).</summary>
        public void InsertFrom(ColumnRowReference[] keys, ReadOnlySpan<int> sortedLookup, ReadOnlySpan<int> targetPositions, Span<int> lookupBuffer)
        {
            // A batch of keys lands on leaves only
            Debug.Assert(SeparatorLengths == null);
            int count = sortedLookup.Length;
            if (count == 0)
            {
                return;
            }

            var batchReference = keys[sortedLookup[0]].referenceBatch;
#if DEBUG
            for (int j = 0; j < count; j++)
            {
                int keyIdx = sortedLookup[j];
                System.Diagnostics.Debug.Assert(
                    ReferenceEquals(keys[keyIdx].referenceBatch, batchReference),
                    "ColumnKeyStorageContainer.InsertFrom requires all referenced keys to share a single EventBatchData.");
                System.Diagnostics.Debug.Assert(
                    keys[keyIdx].RowIndex == keyIdx,
                    "ColumnKeyStorageContainer.InsertFrom requires keys[slot].RowIndex == slot.");
            }
#endif

            for (int i = 0; i < _data.Columns.Count; i++)
            {
                var column = _data.Columns[i];
                var sourceColumn = batchReference.Columns[i];

                if (sourceColumn is ColumnWithOffset columnWithOffset)
                {
                    var offsets = columnWithOffset.Offsets;
                    for (int j = 0; j < count; j++)
                    {
                        lookupBuffer[j] = offsets[sortedLookup[j]];
                    }
                    ReadOnlySpan<int> lb = lookupBuffer.Slice(0, count);
                    column.InsertFrom(columnWithOffset.InnerColumn, in lb, in targetPositions, ColumnWithOffset.NullValueIndex);
                }
                else
                {
                    column.InsertFrom(sourceColumn, in sortedLookup, in targetPositions, ColumnWithOffset.NullValueIndex);
                }
            }
            _count += count;
        }

        public virtual void DeleteBatch(ReadOnlySpan<int> positions)
        {
            for (int i = 0; i < _data.Columns.Count; i++)
            {
                var column = _data.Columns[i];
                column.DeleteBatch(positions);
            }
            _count -= positions.Length;
        }
    }
}

