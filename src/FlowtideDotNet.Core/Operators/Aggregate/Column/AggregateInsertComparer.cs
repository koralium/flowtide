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
using System.Collections.Concurrent;

namespace FlowtideDotNet.Core.Operators.Aggregate.Column
{
    internal class AggregateInsertComparer : IBplusTreeComparer<ColumnRowReference, AggregateKeyStorageContainer>, IBatchKeyBoundaryComparer<ColumnRowReference, AggregateKeyStorageContainer>
    {
        private DataValueContainer dataValueContainer;
        private readonly int columnCount;
        private readonly List<int> _columnOrder;
        private readonly ColumnBoundarySearch _columnBoundarySearch;
        private ColumnBoundarySearch? _routingSearchSlot0;
        private ColumnBoundarySearch? _routingSearchSlot1;
        private ConcurrentBag<ColumnBoundarySearch>? _routingSearchOverflow;

        bool IBatchKeyBoundaryComparer<ColumnRowReference, AggregateKeyStorageContainer>.SupportsConcurrentRouting => true;

        public bool SeekNextPageForValue => false;

        public AggregateInsertComparer(int columnCount)
        {
            dataValueContainer = new DataValueContainer();
            this.columnCount = columnCount;
            _columnOrder = new List<int>(columnCount);
            for (int i = 0; i < columnCount; i++)
            {
                _columnOrder.Add(i);
            }
            _columnBoundarySearch = new ColumnBoundarySearch(_columnOrder, _columnOrder);
        }

        public int CompareTo(in ColumnRowReference x, in ColumnRowReference y)
        {
            return x.referenceBatch.CompareRows(y.referenceBatch, x.RowIndex, y.RowIndex);
        }

        public int CompareTo(in ColumnRowReference key, in AggregateKeyStorageContainer keyContainer, in int index)
        {
            return keyContainer._data.CompareRows(key.referenceBatch, index, key.RowIndex);
        }

        public int FindIndex(in ColumnRowReference key, in AggregateKeyStorageContainer keyContainer)
        {
            int index = -1;
            int start = 0;
            int end = keyContainer.Count - 1;
            for (int i = 0; i < columnCount; i++)
            {
                // Get value by container to skip boxing for each value
                key.referenceBatch.Columns[i].GetValueAt(key.RowIndex, dataValueContainer, default);
                var (low, high) = keyContainer._data.Columns[i].SearchBoundries(dataValueContainer, start, end, default);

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
            if (columnCount == 0)
            {
                if (keyContainer.Count > 0)
                {
                    return 0;
                }
            }
            return index;
        }

        public FindBoundriesResult FindBoundries(in ColumnRowReference key, in AggregateKeyStorageContainer keyContainer, int startIndex, int endIndex)
        {
            int start = startIndex;
            int end = endIndex;
            for (int i = 0; i < columnCount; i++)
            {
                var column = i;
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
            if (columnCount == 0)
            {
                if (keyContainer.Count > 0)
                {
                    return new FindBoundriesResult(0, 0);
                }
                return new FindBoundriesResult(-1, -1);
            }
            return new FindBoundriesResult(start, end);
        }

        void IBplusTreeComparer<ColumnRowReference, AggregateKeyStorageContainer>.FindBoundriesBulk(ReadOnlySpan<ColumnRowReference> keys, ReadOnlySpan<int> sortedLookup, in AggregateKeyStorageContainer keyContainer, Span<int> lowerBounds, Span<int> upperBounds, Span<int> lookupBuffer)
        {
            if (columnCount == 0)
            {
                if (keyContainer.Count > 0)
                {
                    for (int i = 0; i < lowerBounds.Length; i++)
                    {
                        lowerBounds[i] = 0;
                        upperBounds[i] = 0;
                    }
                }
                else
                {
                    for (int i = 0; i < lowerBounds.Length; i++)
                    {
                        lowerBounds[i] = -1;
                        upperBounds[i] = -1;
                    }
                }
                return;
            }
            if (sortedLookup.Length == 0)
            {
                // No keys routed to this leaf (e.g. a zero-row batch). Nothing to search.
                return;
            }
            var incomingBatch = keys[sortedLookup[0]].referenceBatch.Columns;
            _columnBoundarySearch.SearchBoundries(keyContainer._data.Columns, incomingBatch, sortedLookup, lowerBounds, upperBounds, 0, keyContainer.Count - 1, false, lookupBuffer);
        }

        void IBatchKeyBoundaryComparer<ColumnRowReference, AggregateKeyStorageContainer>.FindBoundriesForSingleBatch(
            in ColumnRowReference repKey,
            ReadOnlySpan<int> sortedLookup,
            in AggregateKeyStorageContainer keyContainer,
            Span<int> lowerBounds,
            Span<int> upperBounds,
            Span<int> lookupBuffer)
        {
            if (keyContainer.Count == 0)
            {
                for (int i = 0; i < lowerBounds.Length; i++)
                {
                    lowerBounds[i] = -1;
                    upperBounds[i] = -1;
                }
                return;
            }
            if (sortedLookup.Length == 0)
            {
                return;
            }
            if (columnCount == 0)
            {
                for (int i = 0; i < lowerBounds.Length; i++)
                {
                    lowerBounds[i] = 0;
                    upperBounds[i] = 0;
                }
                return;
            }
            var routingSearch = RentRoutingSearch();
            try
            {
                routingSearch.SearchBoundries(keyContainer._data.Columns, repKey.referenceBatch.Columns, sortedLookup, lowerBounds, upperBounds, 0, keyContainer.Count - 1, false, lookupBuffer);
            }
            finally
            {
                ReturnRoutingSearch(routingSearch);
            }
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
            return new ColumnBoundarySearch(_columnOrder, _columnOrder);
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
    }
}
