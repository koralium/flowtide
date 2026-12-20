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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Expressions;

namespace FlowtideDotNet.Core.Operators.Write.Column
{
    internal class WriteTreeSearchComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>, ISeparatorSearchForm
    {
        private DataValueContainer dataValueContainer;
        private readonly KeyValuePair<int, ReferenceSegment?>[] selfColumns;
        private readonly KeyValuePair<int, ReferenceSegment?>[] referenceColumns;
        private readonly IReadOnlyList<int> _formColumns;
        private readonly bool _nestedPaths;

        public int start;
        public int end;
        public bool noMatch = false;

        public bool SeekNextPageForValue => true;

        IReadOnlyList<int> ISeparatorSearchForm.SearchTreeColumns => _formColumns;

        IReadOnlyList<FlowtideDotNet.Substrait.Relations.JoinComparisonType>? ISeparatorSearchForm.SearchComparisonTypes => null;

        // It seeks one key at a time
        bool ISeparatorSearchForm.SearchesInBulk => false;

        bool ISeparatorSearchForm.SearchesNestedPaths => _nestedPaths;

        public ColumnKeyStorageContainer? CurrentContainer { get; private set; }

        public WriteTreeSearchComparer(List<KeyValuePair<int, ReferenceSegment?>> selfColumns, List<KeyValuePair<int, ReferenceSegment?>> referenceColumns)
        {
            dataValueContainer = new DataValueContainer();
            // Copies: a caller's later change must not reach a search
            this.selfColumns = selfColumns.ToArray();
            this.referenceColumns = referenceColumns.ToArray();
            var formColumns = new int[this.selfColumns.Length];
            for (int i = 0; i < formColumns.Length; i++)
            {
                formColumns[i] = this.selfColumns[i].Key;
                _nestedPaths |= this.selfColumns[i].Value != null;
            }
            _formColumns = Array.AsReadOnly(formColumns);
        }

        public int CompareTo(in ColumnRowReference x, in ColumnRowReference y)
        {
            throw new NotImplementedException();
        }

        public int CompareTo(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, in int index)
        {
            throw new NotImplementedException();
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
            CurrentContainer = keyContainer;
            for (int i = 0; i < selfColumns.Length; i++)
            {
                // Get value by container to skip boxing for each value
                key.referenceBatch.Columns[referenceColumns[i].Key].GetValueAt(key.RowIndex, dataValueContainer, referenceColumns[i].Value);

                if (dataValueContainer._type == ArrowTypeId.Null)
                {
                    noMatch = true;
                    return start;
                }
                var (low, high) = keyContainer._data.Columns[selfColumns[i].Key].SearchBoundries(dataValueContainer, start, end, selfColumns[i].Value);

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
            CurrentContainer = keyContainer;
            int limit = Math.Min(selfColumns.Length, lengths.MaxLength);
            for (int i = 0; i < limit; i++)
            {
                // Get value by container to skip boxing for each value
                key.referenceBatch.Columns[referenceColumns[i].Key].GetValueAt(key.RowIndex, dataValueContainer, referenceColumns[i].Value);

                if (dataValueContainer._type == ArrowTypeId.Null)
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
                var (low, high) = keyContainer._data.Columns[selfColumns[i].Key].SearchBoundries(dataValueContainer, start, end, selfColumns[i].Value);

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

        public FindBoundriesResult FindBoundries(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, int startIndex, int length)
        {
            throw new NotImplementedException();
        }
    }
}
