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
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // What a search form exposes cannot be written through
    public class SeparatorSearchFormReadOnlyTests
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void ASearchFormsColumnsAndComparisonsAreReadOnly(bool multiJoin)
        {
            var comparisons = new List<JoinComparisonType> { JoinComparisonType.Equal };
            ISeparatorSearchForm form = multiJoin
                ? new MultiJoinSearchComparer(new List<int> { 0 }, new List<int> { 0 }, comparisons)
                : new MergeJoinSearchComparer(new List<int> { 0 }, new List<int> { 0 }, comparisons);

            Assert.Throws<NotSupportedException>(() => ((IList<int>)form.SearchTreeColumns)[0] = 1);
            Assert.Throws<NotSupportedException>(() => ((IList<JoinComparisonType>)form.SearchComparisonTypes!)[0] = JoinComparisonType.GreaterThan);
        }
    }
}
