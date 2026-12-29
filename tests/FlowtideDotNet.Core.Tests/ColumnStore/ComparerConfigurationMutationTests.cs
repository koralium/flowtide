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
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // A caller's lists changed after construction do not change a comparer
    public class ComparerConfigurationMutationTests
    {
        // Columns (10, 20, 30) and (1, 2, 3)
        private static ColumnKeyStorageContainer Keys()
        {
            var first = new Column(GlobalMemoryManager.Instance);
            var second = new Column(GlobalMemoryManager.Instance);
            for (int i = 1; i <= 3; i++)
            {
                first.Add(new Int64Value(i * 10));
                second.Add(new Int64Value(i));
            }
            return new ColumnKeyStorageContainer(2, new EventBatchData(new IColumn[] { first, second }), 3);
        }

        private static EventBatchData Probe(long value)
        {
            var column = new Column(GlobalMemoryManager.Instance);
            column.Add(new Int64Value(value));
            return new EventBatchData(new IColumn[] { column });
        }

        private static int BulkLowerBound(IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> comparer, EventBatchData probe, ColumnKeyStorageContainer keys)
        {
            var probes = new[] { new ColumnRowReference() { referenceBatch = probe, RowIndex = 0 } };
            var lower = new int[1];
            var upper = new int[1];
            var scratch = new int[1];
            comparer.FindBoundriesBulk(probes, new int[] { 0 }, in keys, lower, upper, scratch);
            return lower[0];
        }

        [Fact]
        public void TheInsertComparerKeepsItsColumnOrder()
        {
            var keyColumns = new List<int> { 1 };
            var comparer = new MergeJoinInsertComparer(keyColumns, 3);
            var fingerprint = comparer.SeparatorFingerprint;
            keyColumns[0] = 2;
            keyColumns.Add(0);

            Assert.Equal(new[] { 1, 0, 2 }, comparer.ColumnOrder);
            Assert.Equal(fingerprint, comparer.SeparatorFingerprint);
            Assert.Equal("columns;kind=merge-join-insert;comparer=1;separator=1;physical=3;order=1,0,2", fingerprint);
            // The exposed order cannot be written through
            Assert.Throws<NotSupportedException>(() => ((IList<int>)comparer.ColumnOrder)[0] = 2);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void ASearchComparerKeepsItsColumns(bool multiJoin)
        {
            var treeColumns = new List<int> { 0 };
            var probeColumns = new List<int> { 0 };
            var comparisons = new List<JoinComparisonType> { JoinComparisonType.Equal };
            IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> comparer = multiJoin
                ? new MultiJoinSearchComparer(treeColumns, probeColumns, comparisons)
                : new MergeJoinSearchComparer(treeColumns, probeColumns, comparisons);
            using var keys = Keys();
            using var probe = Probe(20);
            var key = new ColumnRowReference() { referenceBatch = probe, RowIndex = 0 };
            Assert.Equal(1, comparer.FindIndex(in key, in keys));
            Assert.Equal(1, BulkLowerBound(comparer, probe, keys));

            // Column 1 holds no 20; column 7 does not exist
            treeColumns[0] = 1;
            probeColumns[0] = 7;
            comparisons[0] = JoinComparisonType.GreaterThan;
            treeColumns.Add(1);
            probeColumns.Add(0);

            Assert.Equal(1, comparer.FindIndex(in key, in keys));
            Assert.Equal(1, BulkLowerBound(comparer, probe, keys));
            var form = (ISeparatorSearchForm)comparer;
            Assert.Equal(new[] { 0 }, form.SearchTreeColumns);
            Assert.Equal(new[] { JoinComparisonType.Equal }, form.SearchComparisonTypes);
            // Leftmost routing reads the comparer's own comparison types
            Assert.False(((FlowtideDotNet.Storage.Tree.Internal.IRouteToLeftmost)comparer).RouteToLeftmost);
            comparisons[0] = JoinComparisonType.LessThan;
            Assert.False(((FlowtideDotNet.Storage.Tree.Internal.IRouteToLeftmost)comparer).RouteToLeftmost);
            Assert.Equal(1, comparer.FindBoundries(in key, in keys, 0, 2).lowerBounds);
        }

        [Fact]
        public void TheSinksSearchComparersKeepTheirColumns()
        {
            var treeColumns = new List<KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>> { new(0, null) };
            var probeColumns = new List<KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>> { new(0, null) };
            var seek = new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeSearchComparer(treeColumns, probeColumns);
            using var keys = Keys();
            using var probe = Probe(20);
            var key = new ColumnRowReference() { referenceBatch = probe, RowIndex = 0 };
            Assert.Equal(1, seek.FindIndex(in key, in keys));

            treeColumns[0] = new(1, null);
            probeColumns[0] = new(7, null);
            treeColumns.Add(new(1, null));

            Assert.Equal(1, seek.FindIndex(in key, in keys));
            var form = (ISeparatorSearchForm)seek;
            Assert.Equal(new[] { 0 }, form.SearchTreeColumns);
            Assert.False(form.SearchesInBulk);
            Assert.False(form.SearchesNestedPaths);
            Assert.Throws<NotSupportedException>(() => ((IList<int>)form.SearchTreeColumns)[0] = 1);

            var bulkColumns = new List<int> { 0 };
            var bulk = new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeBulkSearchComparer(bulkColumns);
            Assert.Equal(1, BulkLowerBound(bulk, probe, keys));
            bulkColumns[0] = 1;
            bulkColumns.Add(0);
            Assert.Equal(1, BulkLowerBound(bulk, probe, keys));
            Assert.Equal(new[] { 0 }, ((ISeparatorSearchForm)bulk).SearchTreeColumns);
        }
    }
}
