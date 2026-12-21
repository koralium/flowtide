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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Operators.Join.MultiJoin
{
    internal class MultiJoinSearchComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>, IRouteToLeftmost, ISeparatorSearchForm, IBPlusTreeSearchEnd<ColumnKeyStorageContainer>
    {
        private DataValueContainer dataValueContainer;
        private readonly int[] selfColumns;
        private readonly int[] referenceColumns;
        private readonly JoinComparisonType[]? comparisonTypes;
        private readonly ColumnBoundarySearch _columnBoundarySearch;

        public int start;
        public int end;
        public bool noMatch = false;

        public bool SeekNextPageForValue => true;

        private readonly IReadOnlyList<int> _formColumns;
        private readonly IReadOnlyList<JoinComparisonType>? _formComparisons;

        IReadOnlyList<int> ISeparatorSearchForm.SearchTreeColumns => _formColumns;

        IReadOnlyList<JoinComparisonType>? ISeparatorSearchForm.SearchComparisonTypes => _formComparisons;

        bool ISeparatorSearchForm.SearchesInBulk => true;

        bool ISeparatorSearchForm.SearchesNestedPaths => false;

        bool IBPlusTreeSearchEnd<ColumnKeyStorageContainer>.MatchesEqualOnly => comparisonTypes == null || Array.TrueForAll(comparisonTypes, x => x == JoinComparisonType.Equal);

        bool IBPlusTreeSearchEnd<ColumnKeyStorageContainer>.EndsAtSeparator(in ColumnKeyStorageContainer keys, int index)
        {
            return ColumnSeparatorRouting.EndsWithin(keys, index, selfColumns.Length);
        }

        // A null key finds the rows that hold null there
        public bool MatchNulls { get; init; }

        public bool RouteToLeftmost => comparisonTypes != null && comparisonTypes.Length > 0 &&
                                       (comparisonTypes[0] == JoinComparisonType.LessThan || comparisonTypes[0] == JoinComparisonType.LessThanOrEqual);

        public MultiJoinSearchComparer(List<int> selfColumns, List<int> referenceColumns, List<JoinComparisonType>? comparisonTypes = null)
        {
            dataValueContainer = new DataValueContainer();
            ArgumentNullException.ThrowIfNull(selfColumns);
            ArgumentNullException.ThrowIfNull(referenceColumns);
            if (referenceColumns.Count < selfColumns.Count)
            {
                throw new ArgumentException("Every tree column compared needs a column of the searched key.", nameof(referenceColumns));
            }
            // Copies: a caller's later change must not reach a search
            this.selfColumns = selfColumns.ToArray();
            this.referenceColumns = referenceColumns.ToArray();
            this.comparisonTypes = comparisonTypes?.ToArray();
            _formColumns = Array.AsReadOnly(this.selfColumns);
            _formComparisons = this.comparisonTypes == null ? null : Array.AsReadOnly(this.comparisonTypes);
            _columnBoundarySearch = new ColumnBoundarySearch(this.selfColumns, this.referenceColumns, this.comparisonTypes);
        }
        private readonly DataValueContainer _yDataValueContainer = new DataValueContainer();

        public int CompareTo(in ColumnRowReference x, in ColumnRowReference y)
        {
            // Usually not called for SearchComparer, but implementing similarly if needed
            for (int i = 0; i < selfColumns.Length; i++)
            {
                var col = selfColumns[i];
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
            for (int i = 0; i < selfColumns.Length; i++)
            {
                var col = selfColumns[i];
                key.referenceBatch.Columns[referenceColumns[i]].GetValueAt(key.RowIndex, dataValueContainer, default);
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
            int held = Math.Min(selfColumns.Length, lengths.GetLength(index));
            for (int i = 0; i < held; i++)
            {
                var col = selfColumns[i];
                key.referenceBatch.Columns[referenceColumns[i]].GetValueAt(key.RowIndex, dataValueContainer, default);
                keyContainer._data.Columns[col].GetValueAt(index, _yDataValueContainer, default);
                int cmp = FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(dataValueContainer, _yDataValueContainer);
                if (cmp != 0)
                {
                    return cmp;
                }
            }
            // A prefix sorts after every key that starts with it
            return held < selfColumns.Length ? -1 : 0;
        }

        public int FindIndex(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer)
        {
            var lengths = ColumnSeparatorRouting.Shortened(keyContainer);
            if (lengths != null)
            {
                return FindIndexShortened(in key, in keyContainer, lengths);
            }
            int index = -1;
            start = 0;
            end = keyContainer.Count - 1;
            noMatch = false;
            for (int i = 0; i < selfColumns.Length; i++)
            {
                // Get value by container to skip boxing for each value
                key.referenceBatch.Columns[referenceColumns[i]].GetValueAt(key.RowIndex, dataValueContainer, default);

                if (dataValueContainer._type == ArrowTypeId.Null && !MatchNulls)
                {
                    noMatch = true;
                    return start;
                }
                var (low, high) = keyContainer._data.Columns[selfColumns[i]].SearchBoundries(dataValueContainer, start, end, default);

                if (low < 0)
                {
                    start = low;
                    noMatch = true;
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
            start = 0;
            end = keyContainer.Count - 1;
            noMatch = false;
            int limit = Math.Min(selfColumns.Length, lengths.MaxLength);
            for (int i = 0; i < limit; i++)
            {
                // Get value by container to skip boxing for each value
                key.referenceBatch.Columns[referenceColumns[i]].GetValueAt(key.RowIndex, dataValueContainer, default);

                if (dataValueContainer._type == ArrowTypeId.Null && !MatchNulls)
                {
                    noMatch = true;
                    return start;
                }
                // A separator that ends here sorts after the key
                if (!ColumnSeparatorRouting.Step(lengths, i, start, ref end, out int ended))
                {
                    start = ended;
                    noMatch = true;
                    return ended;
                }
                var (low, high) = keyContainer._data.Columns[selfColumns[i]].SearchBoundries(dataValueContainer, start, end, default);

                if (low < 0)
                {
                    start = low;
                    noMatch = true;
                    return low;
                }
                else
                {
                    index = low;
                    start = low;
                    end = high;
                }
            }
            if (limit < selfColumns.Length)
            {
                // Tied on every position held: the one separator left ends here
                System.Diagnostics.Debug.Assert(start == end && lengths.GetRaw(end) == limit);
                start = ~end;
                noMatch = true;
                return start;
            }
            return index;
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
            _columnBoundarySearch.SearchBoundries(keyContainer._data.Columns, incomingBatch, sortedLookup, lowerBounds, upperBounds, 0, keyContainer.Count - 1, !MatchNulls, lookupBuffer, ColumnSeparatorRouting.Shortened(keyContainer));
        }

        public FindBoundriesResult FindBoundries(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, int startIndex, int endIndex)
        {
            // Leaves only: prefixes are routed elsewhere
            System.Diagnostics.Debug.Assert(ColumnSeparatorRouting.Shortened(keyContainer) == null);
            int currentStart = startIndex;
            int currentEnd = endIndex;
            for (int i = 0; i < selfColumns.Length; i++)
            {
                // Get value by container to skip boxing for each value
                key.referenceBatch.Columns[referenceColumns[i]].GetValueAt(key.RowIndex, dataValueContainer, default);

                if (dataValueContainer._type == ArrowTypeId.Null && !MatchNulls)
                {
                    return new FindBoundriesResult(~currentStart, ~currentStart);
                }
                var (low, high) = keyContainer._data.Columns[selfColumns[i]].SearchBoundries(dataValueContainer, currentStart, currentEnd, default);

                var op = comparisonTypes != null && i < comparisonTypes.Length ? comparisonTypes[i] : JoinComparisonType.Equal;
                int matchStart;
                int matchEnd;

                if (op == JoinComparisonType.Equal)
                {
                    matchStart = low;
                    matchEnd = high;
                }
                else if (op == JoinComparisonType.LessThan)
                {
                    int firstGte = low >= 0 ? low : ~low;
                    matchStart = currentStart;
                    matchEnd = firstGte - 1;
                    if (firstGte <= currentStart)
                    {
                        matchStart = ~currentStart;
                        matchEnd = ~currentStart;
                    }
                }
                else if (op == JoinComparisonType.LessThanOrEqual)
                {
                    int firstGt = low >= 0 ? high + 1 : ~low;
                    matchStart = currentStart;
                    matchEnd = firstGt - 1;
                    if (firstGt <= currentStart)
                    {
                        matchStart = ~currentStart;
                        matchEnd = ~currentStart;
                    }
                }
                else if (op == JoinComparisonType.GreaterThan)
                {
                    int firstGt = low >= 0 ? high + 1 : ~low;
                    matchStart = firstGt;
                    matchEnd = currentEnd;
                    if (firstGt > currentEnd)
                    {
                        matchStart = ~firstGt;
                        matchEnd = ~firstGt;
                    }
                }
                else // GreaterThanOrEqual
                {
                    int firstGte = low >= 0 ? low : ~low;
                    matchStart = firstGte;
                    matchEnd = currentEnd;
                    if (firstGte > currentEnd)
                    {
                        matchStart = ~firstGte;
                        matchEnd = ~firstGte;
                    }
                }

                if (matchStart < 0)
                {
                    return new FindBoundriesResult(matchStart, matchStart);
                }
                else
                {
                    currentStart = matchStart;
                    currentEnd = matchEnd;
                }
            }
            return new FindBoundriesResult(currentStart, currentEnd);
        }
    }
}
