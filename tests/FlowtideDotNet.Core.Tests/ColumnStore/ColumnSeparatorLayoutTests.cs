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
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // The layout's fingerprint, and which searches may read its separators
    public class ColumnSeparatorLayoutTests
    {
        private sealed class Form : ISeparatorSearchForm
        {
            public IReadOnlyList<int> SearchTreeColumns { get; init; } = Array.Empty<int>();

            public IReadOnlyList<JoinComparisonType>? SearchComparisonTypes { get; init; }

            public bool SearchesInBulk { get; init; } = true;

            public bool SearchesNestedPaths { get; init; }
        }

        private static readonly ColumnSeparatorLayout Layout = new ColumnSeparatorLayout("test", new[] { 2, 0, 1, 3 }, 4);

        [Fact]
        public void TheFingerprintIsTheSameForTheSameLayout()
        {
            var again = new ColumnSeparatorLayout("test", new List<int> { 2, 0, 1, 3 }, 4);
            Assert.Equal(Layout.Fingerprint, again.Fingerprint);
            Assert.Equal("columns;kind=test;comparer=1;separator=1;physical=4;order=2,0,1,3", Layout.Fingerprint);
        }

        [Fact]
        public void TheFingerprintFollowsTheOrderAndTheColumnCount()
        {
            Assert.NotEqual(Layout.Fingerprint, new ColumnSeparatorLayout("test", new[] { 0, 2, 1, 3 }, 4).Fingerprint);
            Assert.NotEqual(Layout.Fingerprint, new ColumnSeparatorLayout("test", new[] { 2, 0, 1, 3 }, 5).Fingerprint);
            Assert.NotEqual(Layout.Fingerprint, new ColumnSeparatorLayout("test", new[] { 2, 0, 1 }, 4).Fingerprint);
            // A repeated column is part of the order
            Assert.NotEqual(Layout.Fingerprint, new ColumnSeparatorLayout("test", new[] { 2, 0, 1, 3, 2 }, 4).Fingerprint);
        }

        [Fact]
        public void ARepeatedColumnKeepsItsFirstPosition()
        {
            var layout = new ColumnSeparatorLayout("test", new[] { 1, 0, 1, 2 }, 4);
            Assert.Equal(new[] { 1, 0, 3, ColumnSeparatorLayout.NoPosition }, layout.FirstPosition.ToArray());
            Assert.Equal(new[] { 1, 0, 1, 2 }, layout.PositionToPhysical.ToArray());
            Assert.Equal(4, layout.PositionCount);
        }

        [Fact]
        public void TheLayoutKeepsItsOwnCopyOfTheOrder()
        {
            var order = new List<int> { 2, 0, 1, 3 };
            var layout = new ColumnSeparatorLayout("test", order, 4);
            order[0] = 3;
            order.Add(1);
            Assert.Equal(Layout.Fingerprint, layout.Fingerprint);
            Assert.Equal(new[] { 2, 0, 1, 3 }, layout.PositionToPhysical.ToArray());
        }

        [Fact]
        public void AColumnOutsideTheKeyIsRefused()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => new ColumnSeparatorLayout("test", new[] { 0, 4 }, 4));
            Assert.Throws<ArgumentOutOfRangeException>(() => new ColumnSeparatorLayout("test", new[] { -1 }, 4));
        }

        [Theory]
        [InlineData(SeparatorSearchPath.ScalarSeek)]
        [InlineData(SeparatorSearchPath.BulkBoundary)]
        public void AnEqualityPrefixIsAccepted(SeparatorSearchPath path)
        {
            Assert.True(Layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 2 } }, path, out _));
            Assert.True(Layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 2, 0 } }, path, out _));
            Assert.True(Layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 2, 0, 1, 3 } }, path, out _));
            Assert.True(Layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 2, 0 }, SearchComparisonTypes = new[] { JoinComparisonType.Equal, JoinComparisonType.Equal } }, path, out _));
            // Nothing compared: every separator is passed alike
            Assert.True(Layout.TryValidateSearch(new Form(), path, out _));
        }

        [Theory]
        [InlineData(SeparatorSearchPath.ScalarSeek)]
        [InlineData(SeparatorSearchPath.BulkBoundary)]
        public void AnotherOrderIsRefused(SeparatorSearchPath path)
        {
            Assert.False(Layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 0 } }, path, out var reason));
            Assert.Contains("column 0 at position 0", reason);
            Assert.False(Layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 2, 1 } }, path, out reason));
            Assert.Contains("position 1", reason);
            Assert.False(Layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 2, 0, 1, 3, 2 } }, path, out reason));
            Assert.Contains("5 positions", reason);
        }

        [Theory]
        [InlineData(SeparatorSearchPath.ScalarSeek)]
        [InlineData(SeparatorSearchPath.BulkBoundary)]
        public void ASearchInsideAColumnsValueIsRefused(SeparatorSearchPath path)
        {
            Assert.False(Layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 2 }, SearchesNestedPaths = true }, path, out var reason));
            Assert.Contains("inside a column", reason);
        }

        [Theory]
        [InlineData(JoinComparisonType.LessThan)]
        [InlineData(JoinComparisonType.LessThanOrEqual)]
        [InlineData(JoinComparisonType.GreaterThan)]
        [InlineData(JoinComparisonType.GreaterThanOrEqual)]
        public void ASeekOfOneKeyTakesEqualityOnly(JoinComparisonType comparison)
        {
            var last = new Form { SearchTreeColumns = new[] { 2, 0 }, SearchComparisonTypes = new[] { JoinComparisonType.Equal, comparison } };
            Assert.False(Layout.TryValidateSearch(last, SeparatorSearchPath.ScalarSeek, out var reason));
            Assert.Contains("not equality", reason);
            var first = new Form { SearchTreeColumns = new[] { 2 }, SearchComparisonTypes = new[] { comparison } };
            Assert.False(Layout.TryValidateSearch(first, SeparatorSearchPath.ScalarSeek, out _));
        }

        [Theory]
        [InlineData(JoinComparisonType.LessThan)]
        [InlineData(JoinComparisonType.LessThanOrEqual)]
        [InlineData(JoinComparisonType.GreaterThan)]
        [InlineData(JoinComparisonType.GreaterThanOrEqual)]
        public void ABulkSearchMayEndInOneInequality(JoinComparisonType comparison)
        {
            var last = new Form { SearchTreeColumns = new[] { 2, 0, 1 }, SearchComparisonTypes = new[] { JoinComparisonType.Equal, JoinComparisonType.Equal, comparison } };
            Assert.True(Layout.TryValidateSearch(last, SeparatorSearchPath.BulkBoundary, out _));
            var only = new Form { SearchTreeColumns = new[] { 2 }, SearchComparisonTypes = new[] { comparison } };
            Assert.True(Layout.TryValidateSearch(only, SeparatorSearchPath.BulkBoundary, out _));
            // Not followed by another position
            var middle = new Form { SearchTreeColumns = new[] { 2, 0, 1 }, SearchComparisonTypes = new[] { JoinComparisonType.Equal, comparison, JoinComparisonType.Equal } };
            Assert.False(Layout.TryValidateSearch(middle, SeparatorSearchPath.BulkBoundary, out var reason));
            Assert.Contains("not the last position", reason);
        }

        // Rows past an inequality are not ordered by later positions
        [Theory]
        [InlineData(JoinComparisonType.LessThan)]
        [InlineData(JoinComparisonType.LessThanOrEqual)]
        [InlineData(JoinComparisonType.GreaterThan)]
        [InlineData(JoinComparisonType.GreaterThanOrEqual)]
        public void ALeadingInequalityIsTheOnlyPosition(JoinComparisonType comparison)
        {
            var followed = new Form { SearchTreeColumns = new[] { 2, 0 }, SearchComparisonTypes = new[] { comparison, JoinComparisonType.Equal } };
            Assert.False(Layout.TryValidateSearch(followed, SeparatorSearchPath.BulkBoundary, out _));
            var alone = new Form { SearchTreeColumns = new[] { 2 }, SearchComparisonTypes = new[] { comparison } };
            Assert.True(Layout.TryValidateSearch(alone, SeparatorSearchPath.BulkBoundary, out _));
        }

        [Fact]
        public void ABulkSearchNeedsItsOwnBulkKernel()
        {
            var form = new Form { SearchTreeColumns = new[] { 2, 0 }, SearchesInBulk = false };
            Assert.True(Layout.TryValidateSearch(form, SeparatorSearchPath.ScalarSeek, out _));
            Assert.False(Layout.TryValidateSearch(form, SeparatorSearchPath.BulkBoundary, out var reason));
            Assert.Contains("no bulk search", reason);
        }

        // Comparison types past the compared positions are not read
        [Fact]
        public void ComparisonsBeyondThePositionsAreIgnored()
        {
            var form = new Form { SearchTreeColumns = new[] { 2 }, SearchComparisonTypes = new[] { JoinComparisonType.Equal, JoinComparisonType.GreaterThan } };
            Assert.True(Layout.TryValidateSearch(form, SeparatorSearchPath.ScalarSeek, out _));
        }

        [Fact]
        public void NegativePhysicalColumnCountThrowsArgumentOutOfRange()
        {
            Assert.Throws<ArgumentOutOfRangeException>(() => new ColumnSeparatorLayout("test", Array.Empty<int>(), -1));
        }

        [Fact]
        public void UndefinedComparisonTypeAtLastPositionIsRefused()
        {
            var form = new Form { SearchTreeColumns = new[] { 2 }, SearchComparisonTypes = new[] { (JoinComparisonType)99 } };
            Assert.False(Layout.TryValidateSearch(form, SeparatorSearchPath.BulkBoundary, out _));
        }

        // A comparison list shorter than the positions: the rest is equality
        [Fact]
        public void AShortComparisonListLeavesTheRestAsEquality()
        {
            var form = new Form { SearchTreeColumns = new[] { 2, 0 }, SearchComparisonTypes = new[] { JoinComparisonType.GreaterThan } };
            Assert.False(Layout.TryValidateSearch(form, SeparatorSearchPath.BulkBoundary, out var reason));
            Assert.Contains("not the last position", reason);
            var equal = new Form { SearchTreeColumns = new[] { 2, 0 }, SearchComparisonTypes = new[] { JoinComparisonType.Equal } };
            Assert.True(Layout.TryValidateSearch(equal, SeparatorSearchPath.ScalarSeek, out _));
        }

        [Fact]
        public void ARepeatedColumnIsComparedByPosition()
        {
            var layout = new ColumnSeparatorLayout("test", new[] { 1, 0, 1 }, 2);
            Assert.True(layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 1, 0, 1 } }, SeparatorSearchPath.BulkBoundary, out _));
            Assert.False(layout.TryValidateSearch(new Form { SearchTreeColumns = new[] { 1, 1 } }, SeparatorSearchPath.BulkBoundary, out _));
        }

        // The comparers as the operators build them
        [Fact]
        public void EverySearchTheOperatorsBindIsAccepted()
        {
            var tree = new FlowtideDotNet.Core.Operators.Join.MergeJoin.MergeJoinInsertComparer(new List<int> { 2, 0 }, 4);
            var keys = new List<int> { 2, 0 };
            var probe = new List<int> { 0, 1 };
            var searches = new List<(FlowtideDotNet.Storage.Tree.IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> Comparer, SeparatorSearchPath Path)>
            {
                // The merge join, with and without comparison types
                (new FlowtideDotNet.Core.Operators.Join.MergeJoin.MergeJoinSearchComparer(keys, probe), SeparatorSearchPath.ScalarSeek),
                (new FlowtideDotNet.Core.Operators.Join.MergeJoin.MergeJoinSearchComparer(keys, probe), SeparatorSearchPath.BulkBoundary),
                (new FlowtideDotNet.Core.Operators.Join.MergeJoin.MergeJoinSearchComparer(keys, probe, new List<JoinComparisonType> { JoinComparisonType.Equal, JoinComparisonType.LessThanOrEqual }), SeparatorSearchPath.BulkBoundary),
                (new FlowtideDotNet.Core.Operators.Join.MergeJoin.MergeJoinSearchComparer(new List<int> { 2 }, new List<int> { 0 }, new List<JoinComparisonType> { JoinComparisonType.LessThan }), SeparatorSearchPath.BulkBoundary),
                // The multi join's searcher
                (new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinSearchComparer(keys, probe, null) { MatchNulls = true }, SeparatorSearchPath.BulkBoundary),
                (new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinSearchComparer(keys, probe, new List<JoinComparisonType> { JoinComparisonType.Equal, JoinComparisonType.GreaterThan }), SeparatorSearchPath.BulkBoundary),
                // The sink: one key, and changed keys in bulk
                (new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeSearchComparer(new List<KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>> { new(2, null) }, new List<KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>> { new(0, null) }), SeparatorSearchPath.ScalarSeek),
                (new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeBulkSearchComparer(new List<int> { 2 }), SeparatorSearchPath.BulkBoundary),
                // The tree's own comparer, also the stage's router
                (tree, SeparatorSearchPath.ScalarSeek),
                (tree, SeparatorSearchPath.BulkBoundary),
            };
            foreach (var search in searches)
            {
                Assert.True(tree.TryValidateSeparatorSearch(search.Comparer, search.Path, out var reason), $"{search.Comparer.GetType().Name} {search.Path}: {reason}");
            }
        }

        [Fact]
        public void TheSinksSeekInsideAValueIsRefused()
        {
            var tree = new FlowtideDotNet.Core.Operators.Join.MergeJoin.MergeJoinInsertComparer(new List<int> { 2, 0 }, 4);
            var segment = new FlowtideDotNet.Substrait.Expressions.StructReferenceSegment() { Field = 0 };
            var nested = new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeSearchComparer(new List<KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>> { new(2, segment) }, new List<KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>> { new(0, null) });
            Assert.False(tree.TryValidateSeparatorSearch(nested, SeparatorSearchPath.ScalarSeek, out var reason));
            Assert.Contains("inside a column", reason);
            // It has no bulk kernel of its own
            var plain = new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeSearchComparer(new List<KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>> { new(2, null) }, new List<KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>> { new(0, null) });
            Assert.False(tree.TryValidateSeparatorSearch(plain, SeparatorSearchPath.BulkBoundary, out _));
        }
    }
}
