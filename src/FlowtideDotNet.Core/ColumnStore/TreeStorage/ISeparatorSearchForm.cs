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

using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    /// <summary>
    /// What a search comparer reads of a tree's key, by position.
    /// </summary>
    internal interface ISeparatorSearchForm
    {
        /// <summary>
        /// The tree's columns it compares, first position first.
        /// </summary>
        IReadOnlyList<int> SearchTreeColumns { get; }

        /// <summary>
        /// The comparison per position; a missing one is equality.
        /// </summary>
        IReadOnlyList<JoinComparisonType>? SearchComparisonTypes { get; }

        /// <summary>
        /// True when it searches a batch with its own bulk kernel.
        /// </summary>
        bool SearchesInBulk { get; }

        /// <summary>
        /// True when a position reads inside a column's value.
        /// </summary>
        bool SearchesNestedPaths { get; }
    }
}
