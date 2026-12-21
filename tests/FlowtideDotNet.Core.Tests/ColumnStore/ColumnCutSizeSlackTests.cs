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
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnCutSizeSlackTests
    {
        private static EventBatchData Row(string first, string second)
        {
            return new EventBatchData(new[] { One(first), One(second) });
        }

        private static IColumn One(string kind)
        {
            var column = new Column(GlobalMemoryManager.Instance);
            switch (kind)
            {
                case "integer":
                    column.Add(new Int64Value(1));
                    break;
                case "string":
                    column.Add(new StringValue("a"));
                    break;
                case "boolean":
                    column.Add(new BoolValue(true));
                    break;
                case "list":
                    column.Add(new ListValue(new Int64Value(1)));
                    break;
                default:
                    column.Add(NullValue.Instance);
                    break;
            }
            return column;
        }

        // One word of bits per column; -1 where the size is not known
        [Theory]
        [InlineData("integer", "string", "integer", "string", 8)]
        [InlineData("integer", "boolean", "integer", "boolean", 12)]
        [InlineData("integer", "null", "integer", "null", 4)]
        [InlineData("integer", "integer", "integer", "string", -1)]
        [InlineData("integer", "null", "integer", "integer", -1)]
        [InlineData("integer", "boolean", "integer", "null", -1)]
        [InlineData("integer", "list", "integer", "list", -1)]
        public void TheSlackFollowsTheColumnTypesOfBothRows(string oldFirst, string oldSecond, string newFirst, string newSecond, int expected)
        {
            using var oldRow = Row(oldFirst, oldSecond);
            using var newRow = Row(newFirst, newSecond);
            IBPlusTreeCutComparer<ColumnRowReference> comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2);
            bool known = comparer.TryGetSizeSlack(
                new ColumnRowReference { referenceBatch = oldRow, RowIndex = 0 },
                new ColumnRowReference { referenceBatch = newRow, RowIndex = 0 },
                out int slack);
            Assert.Equal(expected >= 0, known);
            if (known)
            {
                Assert.Equal(expected, slack);
            }
        }
    }
}
