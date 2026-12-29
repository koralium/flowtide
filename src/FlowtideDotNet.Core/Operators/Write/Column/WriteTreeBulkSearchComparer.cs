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

using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Operators.Write.Column
{
    /// <summary>
    /// Finds the rows of many keys in a sink's tree
    /// </summary>
    internal sealed class WriteTreeBulkSearchComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>, ISeparatorSearchForm, IBPlusTreeSearchEnd<ColumnKeyStorageContainer>
    {
        private readonly IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> _inner;
        private readonly ISeparatorSearchForm _innerForm;
        private readonly int _positions;

        public WriteTreeBulkSearchComparer(List<int> treeKeyColumns)
        {
            // The keys searched for hold the key columns alone, in order
            var inner = new MergeJoinSearchComparer(treeKeyColumns, Enumerable.Range(0, treeKeyColumns.Count).ToList());
            _inner = inner;
            _innerForm = inner;
            _positions = treeKeyColumns.Count;
        }

        bool IBPlusTreeSearchEnd<ColumnKeyStorageContainer>.MatchesEqualOnly => true;

        bool IBPlusTreeSearchEnd<ColumnKeyStorageContainer>.EndsAtSeparator(in ColumnKeyStorageContainer keys, int index)
        {
            return ColumnSeparatorRouting.EndsWithin(keys, index, _positions);
        }

        IReadOnlyList<int> ISeparatorSearchForm.SearchTreeColumns => _innerForm.SearchTreeColumns;

        IReadOnlyList<FlowtideDotNet.Substrait.Relations.JoinComparisonType>? ISeparatorSearchForm.SearchComparisonTypes => null;

        bool ISeparatorSearchForm.SearchesInBulk => true;

        bool ISeparatorSearchForm.SearchesNestedPaths => false;

        // A key past its leaf's end may start the next leaf
        public bool SeekNextPageForValue => true;

        // Searched keys are never compared, their page orders them
        public int CompareTo(in ColumnRowReference x, in ColumnRowReference y) => throw new NotSupportedException();

        public int CompareTo(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);

        public int FindIndex(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer) => _inner.FindIndex(in key, in keyContainer);

        public FindBoundriesResult FindBoundries(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, int startIndex, int endIndex)
        {
            return _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
        }

        public void FindBoundriesBulk(ReadOnlySpan<ColumnRowReference> keys, ReadOnlySpan<int> sortedLookup, in ColumnKeyStorageContainer keyContainer, Span<int> lowerBounds, Span<int> upperBounds, Span<int> lookupBuffer)
        {
            if (sortedLookup.Length == 0)
            {
                return;
            }
            if (keyContainer.Count == 0)
            {
                // An empty tree holds no key
                lowerBounds.Slice(0, sortedLookup.Length).Fill(~0);
                upperBounds.Slice(0, sortedLookup.Length).Fill(~0);
                return;
            }
            _inner.FindBoundriesBulk(keys, sortedLookup, in keyContainer, lowerBounds, upperBounds, lookupBuffer);
        }
    }
}
