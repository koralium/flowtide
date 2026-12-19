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

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    /// <summary>
    /// An internal page's keys, with a length per separator.
    /// Leaves and full-key trees use the plain container.
    /// </summary>
    internal sealed class ColumnSeparatorKeyContainer : ColumnKeyStorageContainer, ISeparatorKeyContainer<ColumnRowReference>
    {
        // Null only when a constructor failed before it was made
        private readonly ColumnSeparatorLengths _lengths;

        public ColumnSeparatorKeyContainer(int columnCount, int positionCount, IMemoryAllocator memoryAllocator)
            : base(columnCount, memoryAllocator)
        {
            _lengths = new ColumnSeparatorLengths(positionCount, memoryAllocator);
        }

        // Read from a page of full keys: all full
        public ColumnSeparatorKeyContainer(int columnCount, EventBatchData data, int count, int positionCount, IMemoryAllocator memoryAllocator)
            : base(columnCount, data, count)
        {
            _lengths = new ColumnSeparatorLengths(positionCount, memoryAllocator);
            _lengths.InsertRangeFrom(0, null, 0, count);
        }

        internal override ColumnSeparatorLengths? SeparatorLengths => _lengths;

        // A key written by a key operation is a full key
        public override void Add(ColumnRowReference key)
        {
            base.Add(key);
            _lengths.Add(0);
        }

        public override void Insert(int index, ColumnRowReference key)
        {
            base.Insert(index, key);
            _lengths.InsertAt(index, 0);
        }

        public override void Insert_Internal(int index, ColumnRowReference key)
        {
            base.Insert_Internal(index, key);
            _lengths.InsertAt(index, 0);
        }

        public override void Update(int index, ColumnRowReference key)
        {
            base.Update(index, key);
            _lengths.Update(index, 0);
        }

        public override void AddRangeFrom(IKeyContainer<ColumnRowReference> container, int start, int count)
        {
            int at = Count;
            ArgumentOutOfRangeException.ThrowIfNegative(count);
            base.AddRangeFrom(container, start, count);
            _lengths.InsertRangeFrom(at, null, 0, count);
        }

        public override void RemoveAt(int index)
        {
            base.RemoveAt(index);
            _lengths.RemoveAt(index);
        }

        public override void RemoveRange(int start, int count)
        {
            _lengths.CheckRange(start, count);
            base.RemoveRange(start, count);
            _lengths.RemoveRange(start, count);
        }

        public override void DeleteBatch(ReadOnlySpan<int> positions)
        {
            _lengths.CheckBatch(positions);
            base.DeleteBatch(positions);
            _lengths.DeleteBatch(positions);
        }

        // One byte of length per separator
        public override int GetByteSize() => base.GetByteSize() + _lengths.GetByteSize();

        public override int GetByteSize(int start, int end) => base.GetByteSize(start, end) + (end - start + 1);

        public override void Dispose()
        {
            try
            {
                base.Dispose();
            }
            finally
            {
                // The finalizer also runs for a half-built container
                _lengths?.Dispose();
            }
        }

        // Another page's lengths; null: it holds full keys
        private ColumnSeparatorLengths? SourceLengths(IKeyContainer<ColumnRowReference> source)
        {
            var lengths = (source as ColumnKeyStorageContainer)?.SeparatorLengths;
            if (!_lengths.Accepts(lengths))
            {
                // Checked before anything is moved
                throw new InvalidOperationException("These separators cannot move to this page.");
            }
            return lengths;
        }

        // Written as a key: the columns keep their representation
        public void InsertSeparatorFrom(int destinationIndex, IKeyContainer<ColumnRowReference> source, int sourceIndex)
        {
            var lengths = SourceLengths(source);
            byte raw = lengths == null ? (byte)0 : lengths.GetRaw(sourceIndex);
            base.Insert_Internal(destinationIndex, source.Get(sourceIndex));
            _lengths.InsertAt(destinationIndex, raw);
        }

        public void UpdateSeparatorFrom(int destinationIndex, IKeyContainer<ColumnRowReference> source, int sourceIndex)
        {
            var lengths = SourceLengths(source);
            byte raw = lengths == null ? (byte)0 : lengths.GetRaw(sourceIndex);
            base.Update(destinationIndex, source.Get(sourceIndex));
            _lengths.Update(destinationIndex, raw);
        }

        public void AddSeparatorFrom(IKeyContainer<ColumnRowReference> source, int sourceIndex)
        {
            InsertSeparatorFrom(Count, source, sourceIndex);
        }

        public void AddSeparatorRangeFrom(IKeyContainer<ColumnRowReference> source, int start, int count)
        {
            var lengths = SourceLengths(source);
            int at = Count;
            _lengths.CheckInsert(at, lengths, start, count);
            if (start < 0 || (long)start + count > source.Count)
            {
                throw new ArgumentOutOfRangeException(nameof(start));
            }
            base.AddRangeFrom(source, start, count);
            _lengths.InsertRangeFrom(at, lengths, start, count);
        }
    }
}
