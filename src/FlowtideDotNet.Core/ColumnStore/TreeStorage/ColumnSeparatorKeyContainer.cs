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
    internal sealed class ColumnSeparatorKeyContainer : ColumnKeyStorageContainer, ISeparatorKeyContainer<ColumnRowReference>, FlowtideDotNet.Storage.Tree.IKeyContainerPrinter
    {
        // Null only when a constructor failed before it was made
        private readonly ColumnSeparatorLengths _lengths;
        // Which positions a column is compared at
        private readonly ColumnSeparatorLayout _layout;
        // Per column: its type shape before the write
        private ulong[]? _shapeBefore;
        private bool _anyWatched;

        public ColumnSeparatorKeyContainer(int columnCount, ColumnSeparatorLayout layout, IMemoryAllocator memoryAllocator)
            : base(columnCount, memoryAllocator)
        {
            _layout = CheckLayout(layout, columnCount);
            _lengths = new ColumnSeparatorLengths(layout.PositionCount, memoryAllocator);
        }

        // Read from a page of full keys: all full
        public ColumnSeparatorKeyContainer(int columnCount, EventBatchData data, int count, ColumnSeparatorLayout layout, IMemoryAllocator memoryAllocator)
            : base(columnCount, data, count)
        {
            try
            {
                _layout = CheckLayout(layout, columnCount);
                _lengths = new ColumnSeparatorLengths(layout.PositionCount, memoryAllocator);
                _lengths.InsertRangeFrom(0, null, 0, count);
            }
            catch
            {
                FailedToAttach();
                throw;
            }
        }

        // Read from a page that stores lengths
        public ColumnSeparatorKeyContainer(int columnCount, EventBatchData data, int count, ColumnSeparatorLayout layout, IMemoryAllocator memoryAllocator, ReadOnlySpan<byte> rawLengths)
            : base(columnCount, data, count)
        {
            try
            {
                _layout = CheckLayout(layout, columnCount);
                _lengths = new ColumnSeparatorLengths(layout.PositionCount, memoryAllocator);
                if (rawLengths.Length != count)
                {
                    throw new ArgumentException("One length per separator.", nameof(rawLengths));
                }
                _lengths.AddRange(rawLengths);
            }
            catch
            {
                FailedToAttach();
                throw;
            }
        }

        // The caller keeps the columns it passed and gives them back
        private void FailedToAttach()
        {
            _lengths?.Dispose();
            GC.SuppressFinalize(this);
        }

        // The positions a separator holds, in key order, and how many
        public string PrintKey(int index)
        {
            int length = _lengths.GetLength(index);
            var text = new System.Text.StringBuilder();
            var order = _layout.PositionToPhysical;
            for (int p = 0; p < length; p++)
            {
                if (p > 0)
                {
                    text.Append(", ");
                }
                text.Append(_data.Columns[order[p]].GetValueAt(index, default).ToString());
            }
            if (length < _lengths.PositionCount)
            {
                text.Append($" ({length} of {_lengths.PositionCount})");
            }
            return text.ToString();
        }

        private static ColumnSeparatorLayout CheckLayout(ColumnSeparatorLayout layout, int columnCount)
        {
            ArgumentNullException.ThrowIfNull(layout);
            if (layout.PhysicalColumnCount != columnCount)
            {
                throw new ArgumentException($"A layout of {layout.PhysicalColumnCount} columns does not fit keys of {columnCount}.", nameof(layout));
            }
            return layout;
        }

        internal override ColumnSeparatorLengths? SeparatorLengths => _lengths;

        /// <summary>
        /// True when the separator does not hold this column's value.
        /// A full key holds every column.
        /// </summary>
        public bool IsOmitted(int column, int index)
        {
            byte raw = _lengths.GetRaw(index);
            return raw != 0 && _layout.FirstPosition[column] >= raw;
        }

        // Every check comes before the columns change

        private void CheckInsertAt(int index)
        {
            if ((uint)index > (uint)Count)
            {
                throw new ArgumentOutOfRangeException(nameof(index));
            }
        }

        private void CheckAt(int index)
        {
            if ((uint)index >= (uint)Count)
            {
                throw new ArgumentOutOfRangeException(nameof(index));
            }
        }

        // A key written by a key operation is a full key

        public override void Add(ColumnRowReference key)
        {
            WatchUntypedColumns();
            base.Add(key);
            _lengths.Add(0);
            Activate();
        }

        public override void Insert(int index, ColumnRowReference key)
        {
            CheckInsertAt(index);
            WatchUntypedColumns();
            base.Insert(index, key);
            _lengths.InsertAt(index, 0);
            Activate();
        }

        public override void Insert_Internal(int index, ColumnRowReference key)
        {
            CheckInsertAt(index);
            WatchUntypedColumns();
            base.Insert_Internal(index, key);
            _lengths.InsertAt(index, 0);
            Activate();
        }

        public override void Update(int index, ColumnRowReference key)
        {
            CheckAt(index);
            WatchUntypedColumns();
            base.Update(index, key);
            _lengths.Update(index, 0);
            Activate();
        }

        // Keys of a page of keys, all full
        public override void AddRangeFrom(IKeyContainer<ColumnRowReference> container, int start, int count)
        {
            int at = Count;
            var source = container as ColumnKeyStorageContainer ?? throw new ArgumentException("Keys of another kind of container.", nameof(container));
            if (ReferenceEquals(source, this) || source._data.Columns.Count != columnCount)
            {
                throw new InvalidOperationException("These keys cannot move to this page.");
            }
            if (start < 0 || count < 0 || (long)start + count > source.Count)
            {
                throw new ArgumentOutOfRangeException(nameof(start));
            }
            if (source.SeparatorLengths != null && source.SeparatorLengths.AnyShortened(start, count))
            {
                throw new InvalidOperationException("A shortened separator moves as a separator, not as a key.");
            }
            WatchUntypedColumns();
            base.AddRangeFrom(container, start, count);
            _lengths.InsertRangeFrom(at, null, 0, count);
            Activate();
        }

        public override void RemoveAt(int index)
        {
            CheckAt(index);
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
                // Null in a container that failed to build
                _lengths?.Dispose();
            }
        }

        /// <summary>
        /// Inserts the first positions of a key as a separator.
        /// A column compared only at later positions gets a placeholder.
        /// </summary>
        public void InsertShortened(int index, ColumnRowReference key, int positions)
        {
            InsertShortened(index, key, positions, -1, null);
        }

        /// <summary>
        /// The same, with one column's value replaced.
        /// </summary>
        public void InsertShortened(int index, ColumnRowReference key, int positions, int replacedColumn, DataValueContainer? replacement)
        {
            byte raw = _lengths.RawLength(positions);
            CheckInsertAt(index);
            if (replacement == null)
            {
                replacedColumn = -1;
            }
            if (raw == 0 && replacedColumn < 0)
            {
                Insert_Internal(index, key);
                return;
            }
            WatchUntypedColumns();
            WriteCells(index, key, raw, insert: true, replacedColumn, replacement);
            _lengths.InsertAt(index, raw);
            _count++;
            Activate();
        }

        /// <summary>
        /// Replaces a separator with the first positions of a key.
        /// </summary>
        public void UpdateShortened(int index, ColumnRowReference key, int positions)
        {
            UpdateShortened(index, key, positions, -1, null);
        }

        /// <summary>
        /// The same, with one column's value replaced.
        /// </summary>
        public void UpdateShortened(int index, ColumnRowReference key, int positions, int replacedColumn, DataValueContainer? replacement)
        {
            byte raw = _lengths.RawLength(positions);
            CheckAt(index);
            if (replacement == null)
            {
                replacedColumn = -1;
            }
            if (raw == 0 && replacedColumn < 0)
            {
                Update(index, key);
                return;
            }
            WatchUntypedColumns();
            WriteCells(index, key, raw, insert: false, replacedColumn, replacement);
            _lengths.Update(index, raw);
            Activate();
        }

        // Values up to the length, placeholders after; length 0 holds every cell
        private void WriteCells(int index, ColumnRowReference key, int length, bool insert, int replacedColumn = -1, DataValueContainer? replacement = null)
        {
            var firstPosition = _layout.FirstPosition;
            for (int c = 0; c < columnCount; c++)
            {
                var column = _data.Columns[c];
                if (length == 0 || firstPosition[c] < length)
                {
                    var value = DataValue;
                    if (c == replacedColumn)
                    {
                        value = replacement!;
                    }
                    else
                    {
                        key.referenceBatch.Columns[c].GetValueAt(key.RowIndex, value, default);
                    }
                    if (insert)
                    {
                        column.InsertAt(index, value);
                    }
                    else
                    {
                        column.UpdateAt(index, value);
                    }
                }
                else
                {
                    WritePlaceholder(column, index, insert);
                }
            }
        }

        // Chosen from this page's column alone; it is never compared
        private static void WritePlaceholder(IColumn column, int index, bool insert)
        {
            var placeholder = ColumnSeparatorPlaceholders.For(column);
            if (insert)
            {
                column.InsertAt(index, placeholder);
            }
            else
            {
                column.UpdateAt(index, placeholder);
            }
        }

        // Notes the untyped columns a write may type
        private void WatchUntypedColumns(bool shortenedComing = false)
        {
            _anyWatched = false;
            if (_lengths.ShortenedCount == 0 && !shortenedComing)
            {
                // No placeholder exists that a new type would leave behind
                return;
            }
            for (int c = 0; c < columnCount; c++)
            {
                // Only an untyped part can leave a null placeholder
                bool untyped = ColumnSeparatorPlaceholders.UntypedCount(_data.Columns[c]) > 0;
                if (untyped || _shapeBefore != null)
                {
                    (_shapeBefore ??= new ulong[columnCount])[c] = untyped ? ColumnSeparatorPlaceholders.Shape(_data.Columns[c]) : 0;
                    _anyWatched |= untyped;
                }
            }
        }

        // A newly typed column or field: omitted cells follow
        private void Activate()
        {
            if (!_anyWatched)
            {
                return;
            }
            _anyWatched = false;
            for (int c = 0; c < columnCount; c++)
            {
                ulong before = _shapeBefore![c];
                if (before == 0)
                {
                    continue;
                }
                var column = _data.Columns[c];
                if (ColumnSeparatorPlaceholders.Shape(column) == before)
                {
                    continue;
                }
                var placeholder = ColumnSeparatorPlaceholders.For(column);
                for (int i = 0; i < Count; i++)
                {
                    if (IsOmitted(c, i))
                    {
                        column.UpdateAt(i, placeholder);
                    }
                }
            }
        }

        // Another page's keys and lengths, checked before anything moves
        private ColumnKeyStorageContainer Source(IKeyContainer<ColumnRowReference> source, int start, int count, out ColumnSeparatorLengths? lengths)
        {
            var from = source as ColumnKeyStorageContainer ?? throw new InvalidOperationException("These separators cannot move to this page.");
            lengths = from.SeparatorLengths;
            bool sameKeys = !ReferenceEquals(from, this)
                && from._data.Columns.Count == columnCount
                && (from is not ColumnSeparatorKeyContainer other || ReferenceEquals(other._layout, _layout) || other._layout.Fingerprint == _layout.Fingerprint);
            if (!sameKeys || !_lengths.Accepts(lengths))
            {
                throw new InvalidOperationException("These separators cannot move to this page.");
            }
            if (start < 0 || count < 0 || (long)start + count > from.Count)
            {
                throw new ArgumentOutOfRangeException(nameof(start));
            }
            return from;
        }

        // A separator of another page: its values, and this page's placeholders
        private void WriteFrom(int index, ColumnKeyStorageContainer source, int sourceIndex, byte raw, bool insert)
        {
            var key = source.Get(sourceIndex);
            if (raw != 0)
            {
                WriteCells(index, key, raw, insert);
                if (insert)
                {
                    _count++;
                }
            }
            else if (insert)
            {
                base.Insert_Internal(index, key);
            }
            else
            {
                base.Update(index, key);
            }
        }

        public void InsertSeparatorFrom(int destinationIndex, IKeyContainer<ColumnRowReference> source, int sourceIndex)
        {
            var from = Source(source, sourceIndex, 1, out var lengths);
            CheckInsertAt(destinationIndex);
            byte raw = lengths == null ? (byte)0 : lengths.GetRaw(sourceIndex);
            WatchUntypedColumns();
            WriteFrom(destinationIndex, from, sourceIndex, raw, insert: true);
            _lengths.InsertAt(destinationIndex, raw);
            Activate();
        }

        public void UpdateSeparatorFrom(int destinationIndex, IKeyContainer<ColumnRowReference> source, int sourceIndex)
        {
            var from = Source(source, sourceIndex, 1, out var lengths);
            CheckAt(destinationIndex);
            byte raw = lengths == null ? (byte)0 : lengths.GetRaw(sourceIndex);
            WatchUntypedColumns();
            WriteFrom(destinationIndex, from, sourceIndex, raw, insert: false);
            _lengths.Update(destinationIndex, raw);
            Activate();
        }

        public void AddSeparatorFrom(IKeyContainer<ColumnRowReference> source, int sourceIndex)
        {
            InsertSeparatorFrom(Count, source, sourceIndex);
        }

        public void AddSeparatorRangeFrom(IKeyContainer<ColumnRowReference> source, int start, int count)
        {
            var from = Source(source, start, count, out var lengths);
            int at = Count;
            bool shortened = lengths != null && lengths.AnyShortened(start, count);
            WatchUntypedColumns(shortened);
            if (!shortened)
            {
                // Full keys move as a range
                base.AddRangeFrom(source, start, count);
                _lengths.InsertRangeFrom(at, null, 0, count);
            }
            else
            {
                for (int i = 0; i < count; i++)
                {
                    byte raw = lengths!.GetRaw(start + i);
                    WriteFrom(at + i, from, start + i, raw, insert: true);
                    _lengths.InsertAt(at + i, raw);
                }
            }
            Activate();
        }
    }
}
