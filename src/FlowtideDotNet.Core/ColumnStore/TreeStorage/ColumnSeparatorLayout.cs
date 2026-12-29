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

using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;
using System.Text;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    /// <summary>
    /// The order a columnar tree compares its key columns in.
    /// A separator holds the key's first positions of this order.
    /// </summary>
    internal sealed class ColumnSeparatorLayout
    {
        // Raise when DataValueComparer or a column kernel orders values differently
        private const int ComparerVersion = 1;
        private const int SeparatorVersion = 1;

        private readonly int[] _positionToPhysical;
        private readonly int[] _firstPosition;
        private readonly string _comparerKind;
        private string? _fingerprint;

        /// <summary>
        /// The first position of a column that is at no position.
        /// </summary>
        public const int NoPosition = int.MaxValue;

        public ColumnSeparatorLayout(string comparerKind, IReadOnlyList<int> positionToPhysical, int physicalColumnCount)
        {
            ArgumentException.ThrowIfNullOrEmpty(comparerKind);
            ArgumentNullException.ThrowIfNull(positionToPhysical);
            ArgumentOutOfRangeException.ThrowIfNegative(physicalColumnCount);
            _comparerKind = comparerKind;
            _positionToPhysical = positionToPhysical.ToArray();
            PhysicalColumnCount = physicalColumnCount;
            _firstPosition = new int[physicalColumnCount];
            Array.Fill(_firstPosition, NoPosition);
            for (int i = 0; i < _positionToPhysical.Length; i++)
            {
                var column = _positionToPhysical[i];
                if ((uint)column >= (uint)physicalColumnCount)
                {
                    throw new ArgumentOutOfRangeException(nameof(positionToPhysical), $"Position {i} names column {column} of {physicalColumnCount}.");
                }
                if (_firstPosition[column] == NoPosition)
                {
                    _firstPosition[column] = i;
                }
            }
        }

        /// <summary>
        /// The column compared at each position; a column may repeat.
        /// </summary>
        public ReadOnlySpan<int> PositionToPhysical => _positionToPhysical;

        /// <summary>
        /// The first position of each column, or NoPosition.
        /// </summary>
        public ReadOnlySpan<int> FirstPosition => _firstPosition;

        public int PositionCount => _positionToPhysical.Length;

        public int PhysicalColumnCount { get; }

        /// <summary>
        /// The same text for the same layout, in every process.
        /// Built on first use; a full-key tree never asks.
        /// </summary>
        public string Fingerprint => Volatile.Read(ref _fingerprint) ?? BuildFingerprint();

        private string BuildFingerprint()
        {
            Interlocked.CompareExchange(ref _fingerprint, Describe(), null);
            return _fingerprint!;
        }

        private string Describe()
        {
            var text = new StringBuilder();
            text.Append("columns;kind=").Append(_comparerKind);
            text.Append(";comparer=").Append(ComparerVersion);
            text.Append(";separator=").Append(SeparatorVersion);
            text.Append(";physical=").Append(PhysicalColumnCount);
            // Ascending with nulls first at every position
            text.Append(";order=");
            for (int i = 0; i < _positionToPhysical.Length; i++)
            {
                if (i > 0)
                {
                    text.Append(',');
                }
                text.Append(_positionToPhysical[i].ToString(System.Globalization.CultureInfo.InvariantCulture));
            }
            return text.ToString();
        }

        /// <summary>
        /// False when the search may misread a separator of this layout.
        /// </summary>
        public bool TryValidateSearch(ISeparatorSearchForm form, SeparatorSearchPath path, out string reason)
        {
            if (form.SearchesNestedPaths)
            {
                reason = "it reads inside a column's value";
                return false;
            }
            if (_positionToPhysical.Length == 0)
            {
                reason = "the tree's key has no positions";
                return false;
            }
            var columns = form.SearchTreeColumns;
            if (columns.Count > _positionToPhysical.Length)
            {
                reason = $"it compares {columns.Count} positions, the tree's key has {_positionToPhysical.Length}";
                return false;
            }
            for (int i = 0; i < columns.Count; i++)
            {
                if (columns[i] != _positionToPhysical[i])
                {
                    reason = $"it compares column {columns[i]} at position {i}, the tree compares column {_positionToPhysical[i]} there";
                    return false;
                }
            }
            if (path == SeparatorSearchPath.BulkBoundary && !form.SearchesInBulk)
            {
                reason = "it has no bulk search of its own";
                return false;
            }
            var comparisons = form.SearchComparisonTypes;
            int count = comparisons == null ? 0 : Math.Min(comparisons.Count, columns.Count);
            for (int i = 0; i < count; i++)
            {
                var comparison = comparisons![i];
                if (comparison == JoinComparisonType.Equal)
                {
                    continue;
                }
                if (comparison < JoinComparisonType.Equal || comparison > JoinComparisonType.GreaterThanOrEqual)
                {
                    reason = $"position {i} has the unknown comparison {(int)comparison}";
                    return false;
                }
                if (path == SeparatorSearchPath.ScalarSeek)
                {
                    reason = $"a seek of one key compares position {i} with {comparison}, not equality";
                    return false;
                }
                // Rows past an inequality are not ordered by later positions
                if (i != columns.Count - 1)
                {
                    reason = $"position {i} compares with {comparison} and is not the last position";
                    return false;
                }
            }
            reason = "";
            return true;
        }
    }
}
