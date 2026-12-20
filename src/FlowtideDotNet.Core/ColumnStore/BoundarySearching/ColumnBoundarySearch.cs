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

using System.Diagnostics;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Substrait.Relations;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace FlowtideDotNet.Core.ColumnStore.BoundarySearching
{
    internal class ColumnBoundarySearch
    {
        private readonly int[] columnStates;
        private readonly SearchBoundriesBulkDelegate[] _savedDelegates;
        private readonly int _columnCount;
        private readonly IReadOnlyList<int> _treeColumnOrder;
        private readonly IReadOnlyList<int> _incomingColumnOrder;
        private readonly IReadOnlyList<JoinComparisonType>? _comparisonTypes;
        private readonly IReadOnlyList<SortColumnDirection>? _directions;

        // Containers here are for fallback where we skip heap allocation on GetValue
        // This is only used for permutations where there is no specialized code
        private readonly DataValueContainer _xContainer;
        private readonly DataValueContainer _yContainer;


        public ColumnBoundarySearch(IReadOnlyList<int> treeColumnOrder, IReadOnlyList<int> incomingColumnOrder, IReadOnlyList<JoinComparisonType>? comparisonTypes = null)
            : this(treeColumnOrder, incomingColumnOrder, null, comparisonTypes)
        {
        }

        public ColumnBoundarySearch(
            IReadOnlyList<int> treeColumnOrder,
            IReadOnlyList<int> incomingColumnOrder,
            IReadOnlyList<SortColumnDirection>? directions,
            IReadOnlyList<JoinComparisonType>? comparisonTypes = null)
        {
            this._columnCount = treeColumnOrder.Count;
            _treeColumnOrder = treeColumnOrder;
            _incomingColumnOrder = incomingColumnOrder;
            _comparisonTypes = comparisonTypes;
            _directions = directions;

            columnStates = new int[_columnCount];

            for (int i = 0; i < columnStates.Length; i++)
            {
                columnStates[i] = -1;
            }

            _xContainer = new DataValueContainer();
            _yContainer = new DataValueContainer();
            _savedDelegates = new SearchBoundriesBulkDelegate[_columnCount];
        }

        public void SearchBoundries(
            IReadOnlyList<IColumn> columns,
            IReadOnlyList<IColumn> inputs,
            ReadOnlySpan<int> inputSortedLookup,
            Span<int> lowerBounds,
            Span<int> upperBounds,
            int start,
            int end,
            bool doNotMatchNull,
            Span<int> buffer,
            ColumnSeparatorLengths? lengths = null)
        {
            lowerBounds.Fill(start);
            upperBounds.Fill(end);
            if (lengths != null && start <= end)
            {
                // An internal page that holds a shortened separator
                SearchShortened(columns, inputs, inputSortedLookup, lowerBounds, upperBounds, doNotMatchNull, buffer, lengths);
                return;
            }

            for (int i = 0; i < _columnCount; i++)
            {
                var treeColumn = columns[_treeColumnOrder[i]];
                var inputColumn = inputs[_incomingColumnOrder[i]];
                var op = _comparisonTypes != null && i < _comparisonTypes.Count ? _comparisonTypes[i] : JoinComparisonType.Equal;

                if (op != JoinComparisonType.Equal)
                {
                    ColumnBoundarySearchDelegates.FallbackMethodWithOperators(treeColumn, inputColumn, inputSortedLookup, lowerBounds, upperBounds, _xContainer, _yContainer, doNotMatchNull, buffer, op);
                }
                else
                {
                    var treeColumnState = treeColumn.GetColumnState();
                    var inputColumnState = inputColumn.GetColumnState();

                    var direction = _directions != null && i < _directions.Count ? _directions[i] : SortColumnDirection.AscendingNullsFirst;
                    if (direction.HasSwappedNulls() &&
                        !CompareColumnStateBuilder.CanContainNull(treeColumnState) &&
                        !CompareColumnStateBuilder.CanContainNull(inputColumnState))
                    {
                        // Only collapse when neither side can hold a null, a null probe still needs placement.
                        direction = direction.NormalizeForNoNulls();
                    }
                    if (direction.IsDescending())
                    {
                        treeColumnState |= CompareColumnState.SortDescending;
                    }
                    if (direction.HasSwappedNulls())
                    {
                        treeColumnState |= CompareColumnState.SortNullsSwapped;
                    }

                    var searchKey = ColumnBoundarySearchDelegates.GetKey(treeColumnState, inputColumnState);
                    if (columnStates[i] != searchKey)
                    {
                        // If the state has changed, we need to get a new delegate for this column
                        _savedDelegates[i] = ResolveDelegate(searchKey, direction);
                        columnStates[i] = searchKey;
                    }
                    _savedDelegates[i](treeColumn, inputColumn, inputSortedLookup, lowerBounds, upperBounds, _xContainer, _yContainer, doNotMatchNull, buffer);
                }
            }
        }

        // The same search over a page with shortened separators
        private void SearchShortened(
            IReadOnlyList<IColumn> columns,
            IReadOnlyList<IColumn> inputs,
            ReadOnlySpan<int> inputSortedLookup,
            Span<int> lowerBounds,
            Span<int> upperBounds,
            bool doNotMatchNull,
            Span<int> buffer,
            ColumnSeparatorLengths lengths)
        {
            // The bounds may be longer than the keys searched
            int keyCount = inputSortedLookup.Length;
            lowerBounds = lowerBounds.Slice(0, keyCount);
            upperBounds = upperBounds.Slice(0, keyCount);
            var raws = lengths.RawLengths;
            int limit = Math.Min(_columnCount, lengths.MaxLength);
            for (int i = 0; i < limit; i++)
            {
                if (i > 0)
                {
                    // Every key placed: no further column is read
                    bool active = lengths.EndsAt(i) ? DropEnded(raws, i, lowerBounds, upperBounds) : lowerBounds.IndexOfAnyInRange(0, int.MaxValue) >= 0;
                    if (!active)
                    {
                        return;
                    }
                }
                var treeColumn = columns[_treeColumnOrder[i]];
                var inputColumn = inputs[_incomingColumnOrder[i]];
                var op = _comparisonTypes != null && i < _comparisonTypes.Count ? _comparisonTypes[i] : JoinComparisonType.Equal;

                if (op != JoinComparisonType.Equal)
                {
                    // An inequality is the last position compared
                    Debug.Assert(i == _columnCount - 1);
                    ColumnBoundarySearchDelegates.FallbackMethodWithOperators(treeColumn, inputColumn, inputSortedLookup, lowerBounds, upperBounds, _xContainer, _yContainer, doNotMatchNull, buffer, op);
                }
                else
                {
                    var treeColumnState = treeColumn.GetColumnState();
                    var inputColumnState = inputColumn.GetColumnState();

                    var direction = _directions != null && i < _directions.Count ? _directions[i] : SortColumnDirection.AscendingNullsFirst;
                    if (direction.HasSwappedNulls() &&
                        !CompareColumnStateBuilder.CanContainNull(treeColumnState) &&
                        !CompareColumnStateBuilder.CanContainNull(inputColumnState))
                    {
                        // Only collapse when neither side can hold a null, a null probe still needs placement.
                        direction = direction.NormalizeForNoNulls();
                    }
                    if (direction.IsDescending())
                    {
                        treeColumnState |= CompareColumnState.SortDescending;
                    }
                    if (direction.HasSwappedNulls())
                    {
                        treeColumnState |= CompareColumnState.SortNullsSwapped;
                    }

                    var searchKey = ColumnBoundarySearchDelegates.GetKey(treeColumnState, inputColumnState);
                    if (columnStates[i] != searchKey)
                    {
                        // If the state has changed, we need to get a new delegate for this column
                        _savedDelegates[i] = ResolveDelegate(searchKey, direction);
                        columnStates[i] = searchKey;
                    }
                    _savedDelegates[i](treeColumn, inputColumn, inputSortedLookup, lowerBounds, upperBounds, _xContainer, _yContainer, doNotMatchNull, buffer);
                }
            }
            if (limit < _columnCount)
            {
                // Tied on every position held: the one separator left ends here
                for (int j = 0; j < lowerBounds.Length; j++)
                {
                    if (lowerBounds[j] >= 0)
                    {
                        // One separator is left and it ends here
                        Debug.Assert(lowerBounds[j] == upperBounds[j] && raws[upperBounds[j]] == limit);
                        int placed = ~upperBounds[j];
                        lowerBounds[j] = placed;
                        upperBounds[j] = placed;
                    }
                }
            }
        }

        // A separator ending here sorts after its tied keys
        private static bool DropEnded(ReadOnlySpan<byte> raws, int position, Span<int> lowerBounds, Span<int> upperBounds)
        {
            bool anyActive = false;
            for (int j = 0; j < lowerBounds.Length; j++)
            {
                int lower = lowerBounds[j];
                if (lower < 0)
                {
                    continue;
                }
                int upper = upperBounds[j];
                if (upper >= lower && raws[upper] == position)
                {
                    if (upper == lower)
                    {
                        // None left: the key sorts before the ended one
                        lowerBounds[j] = ~upper;
                        upperBounds[j] = ~upper;
                        continue;
                    }
                    upperBounds[j] = upper - 1;
                }
                anyActive = true;
            }
            return anyActive;
        }

        private static SearchBoundriesBulkDelegate ResolveDelegate(int searchKey, SortColumnDirection direction)
        {
            if (ColumnBoundarySearchDelegates.TryGetDelegate(searchKey, out var del))
            {
                return del;
            }
            switch (direction)
            {
                case SortColumnDirection.DescendingNullsLast:
                    return ColumnBoundarySearchDelegates.FallbackMethodDirected<DescendingNullsLastValueCompare>;
                case SortColumnDirection.DescendingNullsFirst:
                    return ColumnBoundarySearchDelegates.FallbackMethodDirected<DescendingNullsFirstValueCompare>;
                case SortColumnDirection.AscendingNullsLast:
                    return ColumnBoundarySearchDelegates.FallbackMethodDirected<AscendingNullsLastValueCompare>;
                default:
                    return ColumnBoundarySearchDelegates.FallbackMethod;
            }
        }
    }
}
