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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.BoundarySearching;
using FlowtideDotNet.Core.ColumnStore.DataColumns;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Collections.Concurrent;

namespace FlowtideDotNet.Core.Operators.Join.MergeJoin
{
    internal class MergeJoinInsertComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>, IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer>, IBPlusTreeSeparatorComparer<ColumnRowReference, ColumnKeyStorageContainer>, ISeparatorSearchForm, IColumnSeparatorLayoutSource, IBPlusTreeCutComparer<ColumnRowReference>
    {
        private DataValueContainer dataValueContainer;
        private readonly ColumnBoundarySearch _columnBoundarySearch;
        private ColumnBoundarySearch? _routingSearchSlot0;
        private ColumnBoundarySearch? _routingSearchSlot1;
        private ConcurrentBag<ColumnBoundarySearch>? _routingSearchOverflow;

        bool IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer>.SupportsConcurrentRouting => true;
        // Its own copy: a caller's list cannot change the order later
        private readonly int[] _order;
        private readonly int _columnCount;
        private ColumnSeparatorLayout? _separatorLayout;

        public IReadOnlyList<int> ColumnOrder { get; }

        public MergeJoinInsertComparer(List<int> comparisonColumns, int columnCount)
        {
            dataValueContainer = new DataValueContainer();
            var order = new List<int>();
            // Add the comparison columns first
            for (int i = 0; i < comparisonColumns.Count; i++)
            {
                order.Add(comparisonColumns[i]);
            }

            // Add the missing columns in the order they appear in the data
            for (int i = 0; i < columnCount; i++)
            {
                if (!order.Contains(i))
                {
                    order.Add(i);
                }
            }
            _order = order.ToArray();
            ColumnOrder = Array.AsReadOnly(_order);
            _columnCount = columnCount;
            _columnBoundarySearch = new ColumnBoundarySearch(_order, _order);
        }

        // The order as run, for hot readers
        internal ReadOnlySpan<int> Order => _order;

        // Built on first use; a full-key tree never asks
        public ColumnSeparatorLayout SeparatorLayout => Volatile.Read(ref _separatorLayout) ?? BuildSeparatorLayout();

        private ColumnSeparatorLayout BuildSeparatorLayout()
        {
            // Two threads may both build: one is kept, fully built
            Interlocked.CompareExchange(ref _separatorLayout, new ColumnSeparatorLayout("merge-join-insert", _order, _columnCount), null);
            return _separatorLayout!;
        }

        public string SeparatorFingerprint => SeparatorLayout.Fingerprint;

        IReadOnlyList<int> ISeparatorSearchForm.SearchTreeColumns => ColumnOrder;

        IReadOnlyList<FlowtideDotNet.Substrait.Relations.JoinComparisonType>? ISeparatorSearchForm.SearchComparisonTypes => null;

        bool ISeparatorSearchForm.SearchesInBulk => true;

        bool ISeparatorSearchForm.SearchesNestedPaths => false;

        public bool TryValidateSeparatorSearch(IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> searchComparer, SeparatorSearchPath path, out string reason)
        {
            if (searchComparer is ISeparatorSearchForm form)
            {
                return SeparatorLayout.TryValidateSearch(form, path, out reason);
            }
            reason = $"{searchComparer.GetType().Name} does not say which key positions it compares";
            return false;
        }

        // The left key up to where the right key differs
        public void InsertSeparator(ColumnKeyStorageContainer destination, int destinationIndex, in ColumnRowReference leftMax, in ColumnRowReference rightMin)
        {
            if (destination is ColumnSeparatorKeyContainer separators)
            {
                int deciding = ((IBPlusTreeCutComparer<ColumnRowReference>)this).DecidingPositions(in leftMax, in rightMin);
                if (TryShortenDeciding(in leftMax, in rightMin, deciding, out int column))
                {
                    separators.InsertShortened(destinationIndex, leftMax, deciding, column, _shortened);
                    ReleaseShortened();
                    return;
                }
                separators.InsertShortened(destinationIndex, leftMax, Math.Min(deciding, _order.Length));
                return;
            }
            destination.Insert_Internal(destinationIndex, leftMax);
        }

        public void UpdateSeparator(ColumnKeyStorageContainer destination, int destinationIndex, in ColumnRowReference leftMax, in ColumnRowReference rightMin)
        {
            if (destination is ColumnSeparatorKeyContainer separators)
            {
                int deciding = ((IBPlusTreeCutComparer<ColumnRowReference>)this).DecidingPositions(in leftMax, in rightMin);
                if (TryShortenDeciding(in leftMax, in rightMin, deciding, out int column))
                {
                    separators.UpdateShortened(destinationIndex, leftMax, deciding, column, _shortened);
                    ReleaseShortened();
                    return;
                }
                separators.UpdateShortened(destinationIndex, leftMax, Math.Min(deciding, _order.Length));
                return;
            }
            destination.Update(destinationIndex, leftMax);
        }

        /// <summary>
        /// False: the deciding text is stored whole.
        /// </summary>
        internal bool ShortenDecidingText { get; init; } = true;

        private readonly DataValueContainer _shortened = new DataValueContainer();

        // Lets go of the right key's memory
        private void ReleaseShortened()
        {
            _shortened._stringValue = default;
            _shortened._binaryValue = default;
        }

        // The right key's text, one byte past the shared part.
        // It sorts between the two keys.
        private bool TryShortenDeciding(in ColumnRowReference leftMax, in ColumnRowReference rightMin, int deciding, out int column)
        {
            column = -1;
            if (!ShortenDecidingText || deciding > _order.Length)
            {
                // Equal keys keep the whole key
                return false;
            }
            column = _order[deciding - 1];
            leftMax.referenceBatch.Columns[column].GetValueAt(leftMax.RowIndex, dataValueContainer, default);
            rightMin.referenceBatch.Columns[column].GetValueAt(rightMin.RowIndex, _yDataValueContainer, default);
            if (dataValueContainer._type != _yDataValueContainer._type)
            {
                return false;
            }
            bool text = dataValueContainer._type == ArrowTypeId.String;
            if (!text && dataValueContainer._type != ArrowTypeId.Binary)
            {
                return false;
            }
            var left = text ? dataValueContainer._stringValue.Span : dataValueContainer._binaryValue.AsBinary;
            var rightMemory = text ? _yDataValueContainer._stringValue.Memory : _yDataValueContainer._binaryValue.Memory;
            var right = rightMemory.Span;
            int length = left.CommonPrefixLength(right) + 1;
            if (text)
            {
                // Never inside a character
                while (length < right.Length && (right[length] & 0xC0) == 0x80)
                {
                    length++;
                }
            }
            if (length >= right.Length || length >= left.Length)
            {
                // It would equal the right key's text, or save nothing
                return false;
            }
            if (text)
            {
                _shortened._type = ArrowTypeId.String;
                _shortened._stringValue = new StringValue(rightMemory.Slice(0, length));
            }
            else
            {
                _shortened._type = ArrowTypeId.Binary;
                _shortened._binaryValue = new BinaryValue(rightMemory.Slice(0, length));
            }
            return true;
        }

        int IBPlusTreeCutComparer<ColumnRowReference>.DecidingPositions(in ColumnRowReference left, in ColumnRowReference right)
        {
            for (int i = 0; i < _order.Length; i++)
            {
                var col = _order[i];
                left.referenceBatch.Columns[col].GetValueAt(left.RowIndex, dataValueContainer, default);
                right.referenceBatch.Columns[col].GetValueAt(right.RowIndex, _yDataValueContainer, default);
                if (FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(dataValueContainer, _yDataValueContainer) != 0)
                {
                    return i + 1;
                }
            }
            return _order.Length + 1;
        }

        bool IBPlusTreeCutComparer<ColumnRowReference>.TryGetSizeSlack(in ColumnRowReference oldRow, in ColumnRowReference newRow, out int slack)
        {
            // Null bits are counted by row, a page rounds them to words
            slack = 0;
            for (int i = 0; i < _columnCount; i++)
            {
                var type = newRow.referenceBatch.Columns[i].Type;
                if (oldRow.referenceBatch.Columns[i].Type != type)
                {
                    // The page's column becomes another type than either
                    return false;
                }
                switch (type)
                {
                    case ArrowTypeId.Null:
                        break;
                    case ArrowTypeId.Int64:
                        // Narrow and wide integers on one page: every row widens
                        if (oldRow.referenceBatch.Columns[i].DataColumn is not IntegerColumn oldIntegers ||
                            newRow.referenceBatch.Columns[i].DataColumn is not IntegerColumn newIntegers ||
                            oldIntegers.BitWidth != newIntegers.BitWidth)
                        {
                            return false;
                        }
                        slack += sizeof(int);
                        break;
                    case ArrowTypeId.Double:
                    case ArrowTypeId.Decimal128:
                    case ArrowTypeId.Timestamp:
                    case ArrowTypeId.String:
                    case ArrowTypeId.Binary:
                    case ArrowTypeId.RowRef:
                        slack += sizeof(int);
                        break;
                    case ArrowTypeId.Boolean:
                        // Its values are bits too
                        slack += 2 * sizeof(int);
                        break;
                    default:
                        // Nested values hold more bits than rows
                        return false;
                }
            }
            return true;
        }

        public bool SeekNextPageForValue => false;

        private readonly DataValueContainer _yDataValueContainer = new DataValueContainer();

        public int CompareTo(in ColumnRowReference x, in ColumnRowReference y)
        {
            for (int i = 0; i < _order.Length; i++)
            {
                var col = _order[i];
                x.referenceBatch.Columns[col].GetValueAt(x.RowIndex, dataValueContainer, default);
                y.referenceBatch.Columns[col].GetValueAt(y.RowIndex, _yDataValueContainer, default);
                int cmp = FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(dataValueContainer, _yDataValueContainer);
                if (cmp != 0)
                {
                    return cmp;
                }
            }
            return 0;
        }

        public int CompareTo(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, in int index)
        {
            var lengths = ColumnSeparatorRouting.Shortened(keyContainer);
            if (lengths != null)
            {
                return CompareToShortened(in key, in keyContainer, index, lengths);
            }
            for (int i = 0; i < _order.Length; i++)
            {
                var col = _order[i];
                key.referenceBatch.Columns[col].GetValueAt(key.RowIndex, dataValueContainer, default);
                keyContainer._data.Columns[col].GetValueAt(index, _yDataValueContainer, default);
                int cmp = FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(dataValueContainer, _yDataValueContainer);
                if (cmp != 0)
                {
                    return cmp;
                }
            }
            return 0;
        }

        // The same comparison against a separator that may be a prefix
        private int CompareToShortened(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, int index, ColumnSeparatorLengths lengths)
        {
            int held = Math.Min(_order.Length, lengths.GetLength(index));
            for (int i = 0; i < held; i++)
            {
                var col = _order[i];
                key.referenceBatch.Columns[col].GetValueAt(key.RowIndex, dataValueContainer, default);
                keyContainer._data.Columns[col].GetValueAt(index, _yDataValueContainer, default);
                int cmp = FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(dataValueContainer, _yDataValueContainer);
                if (cmp != 0)
                {
                    return cmp;
                }
            }
            // A prefix sorts after every key that starts with it
            return held < _order.Length ? -1 : 0;
        }

        public FindBoundriesResult FindBoundries(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, int startIndex, int endIndex)
        {
            var lengths = ColumnSeparatorRouting.Shortened(keyContainer);
            if (lengths != null)
            {
                return FindBoundriesShortened(in key, in keyContainer, startIndex, endIndex, lengths);
            }
            int start = startIndex;
            int end = endIndex;
            for (int i = 0; i < _order.Length; i++)
            {
                var column = _order[i];
                key.referenceBatch.Columns[column].GetValueAt(key.RowIndex, dataValueContainer, default);
                var (low, high) = keyContainer._data.Columns[column].SearchBoundries(dataValueContainer, start, end, default);

                if (low < 0)
                {
                    return new FindBoundriesResult(low, low);
                }
                else
                {
                    start = low;
                    end = high;
                }
            }
            return new FindBoundriesResult(start, end);
        }

        // The same search over separators that may be prefixes
        private FindBoundriesResult FindBoundriesShortened(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, int start, int end, ColumnSeparatorLengths lengths)
        {
            if (start > end)
            {
                // An empty range: the key goes at its start
                return new FindBoundriesResult(~start, ~start);
            }
            int limit = Math.Min(_order.Length, lengths.MaxLength);
            for (int i = 0; i < limit; i++)
            {
                // A separator that ends here sorts after the key
                if (!ColumnSeparatorRouting.Step(lengths, i, start, ref end, out int ended))
                {
                    return new FindBoundriesResult(ended, ended);
                }
                var column = _order[i];
                key.referenceBatch.Columns[column].GetValueAt(key.RowIndex, dataValueContainer, default);
                var (low, high) = keyContainer._data.Columns[column].SearchBoundries(dataValueContainer, start, end, default);
                if (low < 0)
                {
                    return new FindBoundriesResult(low, low);
                }
                start = low;
                end = high;
            }
            if (limit < _order.Length)
            {
                // Tied on every position held: the one separator left ends here
                System.Diagnostics.Debug.Assert(start == end && lengths.GetRaw(end) == limit);
                return new FindBoundriesResult(~end, ~end);
            }
            return new FindBoundriesResult(start, end);
        }

        void IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>.FindBoundriesBulk(
            ReadOnlySpan<ColumnRowReference> keys,
            ReadOnlySpan<int> sortedLookup,
            in ColumnKeyStorageContainer keyContainer,
            Span<int> lowerBounds,
            Span<int> upperBounds,
            Span<int> lookupBuffer)
        {
            var incomingBatch = keys[0].referenceBatch.Columns;
            _columnBoundarySearch.SearchBoundries(keyContainer._data.Columns, incomingBatch, sortedLookup, lowerBounds, upperBounds, 0, keyContainer.Count - 1, false, lookupBuffer, ColumnSeparatorRouting.Shortened(keyContainer));
        }

        private ColumnBoundarySearch RentRoutingSearch()
        {
            var s = Interlocked.Exchange(ref _routingSearchSlot0, null);
            if (s != null)
            {
                return s;
            }
            s = Interlocked.Exchange(ref _routingSearchSlot1, null);
            if (s != null)
            {
                return s;
            }
            var overflow = Volatile.Read(ref _routingSearchOverflow);
            if (overflow != null && overflow.TryTake(out s))
            {
                return s;
            }
            return new ColumnBoundarySearch(_order, _order);
        }

        private void ReturnRoutingSearch(ColumnBoundarySearch s)
        {
            if (Interlocked.CompareExchange(ref _routingSearchSlot0, s, null) == null)
            {
                return;
            }
            if (Interlocked.CompareExchange(ref _routingSearchSlot1, s, null) == null)
            {
                return;
            }
            var overflow = Volatile.Read(ref _routingSearchOverflow);
            if (overflow == null)
            {
                var created = new ConcurrentBag<ColumnBoundarySearch>();
                overflow = Interlocked.CompareExchange(ref _routingSearchOverflow, created, null) ?? created;
            }
            overflow.Add(s);
        }

        void IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer>.FindBoundriesForSingleBatch(
            in ColumnRowReference repKey,
            ReadOnlySpan<int> sortedLookup,
            in ColumnKeyStorageContainer keyContainer,
            Span<int> lowerBounds,
            Span<int> upperBounds,
            Span<int> lookupBuffer)
        {
            // Rent an exclusive ColumnBoundarySearch per concurrent routing reader so neither the drainer
            // nor another upper-read-lock reader (Stage 1 root flush vs Stage 2 cascade) shares mutable state.
            var routingSearch = RentRoutingSearch();
            try
            {
                routingSearch.SearchBoundries(keyContainer._data.Columns, repKey.referenceBatch.Columns, sortedLookup, lowerBounds, upperBounds, 0, keyContainer.Count - 1, false, lookupBuffer, ColumnSeparatorRouting.Shortened(keyContainer));
            }
            finally
            {
                ReturnRoutingSearch(routingSearch);
            }
        }

        public int FindIndex(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer)
        {
            var lengths = ColumnSeparatorRouting.Shortened(keyContainer);
            if (lengths != null)
            {
                return FindIndexShortened(in key, in keyContainer, lengths);
            }
            int index = -1;
            int start = 0;
            int end = keyContainer.Count - 1;
            for (int i = 0; i < _order.Length; i++)
            {
                var column = _order[i];
                // Get value by container to skip boxing for each value
                key.referenceBatch.Columns[column].GetValueAt(key.RowIndex, dataValueContainer, default);
                var (low, high) = keyContainer._data.Columns[column].SearchBoundries(dataValueContainer, start, end, default);

                if (low < 0)
                {
                    return low;
                }
                else
                {
                    index = low;
                    start = low;
                    end = high;
                }
            }
            return index;
        }

        // The same search over a page with shortened separators
        private int FindIndexShortened(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, ColumnSeparatorLengths lengths)
        {
            int index = -1;
            int start = 0;
            int end = keyContainer.Count - 1;
            int limit = Math.Min(_order.Length, lengths.MaxLength);
            for (int i = 0; i < limit; i++)
            {
                // A separator that ends here sorts after the key
                if (!ColumnSeparatorRouting.Step(lengths, i, start, ref end, out int ended))
                {
                    return ended;
                }
                var column = _order[i];
                // Get value by container to skip boxing for each value
                key.referenceBatch.Columns[column].GetValueAt(key.RowIndex, dataValueContainer, default);
                var (low, high) = keyContainer._data.Columns[column].SearchBoundries(dataValueContainer, start, end, default);

                if (low < 0)
                {
                    return low;
                }
                else
                {
                    index = low;
                    start = low;
                    end = high;
                }
            }
            if (limit < _order.Length)
            {
                // Tied on every position held: the one separator left ends here
                System.Diagnostics.Debug.Assert(start == end && lengths.GetRaw(end) == limit);
                return ~end;
            }
            return index;
        }
    }
}
