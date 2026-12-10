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

using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    // A source with a content store: equal values, one reference
    public class DifferentialSourceContentStoreTests
    {
        // t: k, n, text, note. Both texts are content
        private static Plan TextsBehindAContentStore(bool stored)
        {
            var read = Read("t", false);
            if (!stored)
            {
                return Write(read, 4);
            }
            read.ContentStore = new RowStoreDefinition() { Name = "texts", StoredColumns = [2, 3] };
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = read,
                Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "texts", Columns = [0, 1] }],
                Emit = [0, 1, 3, 4]
            }, 4);
        }

        [Fact]
        public async Task ASourceWithAContentStoreGivesThePlainRows()
        {
            await using var pair = new DifferentialPair(TextsBehindAContentStore, () => [Table("t", Row(1, 5, "a", "x"), Row(2, 20, "a", "x"), Row(3, 30, null, "z"), Row(4, 40, null, null))]);
            await pair.StartAsync();
            await pair.Expect("1|5|a|x", "2|20|a|x", "3|30|null|z", "4|40|null|null");

            // A number changes, a text changes, a row comes again
            pair.Change(tables => tables["t"].Upsert(Row(1, 6, "a", "x"), Row(2, 20, "b", "x"), Row(3, 30, null, "z")));
            await pair.Expect("1|6|a|x", "2|20|b|x", "3|30|null|z", "4|40|null|null");

            // The last row with its texts goes, then they come back
            pair.Change(tables => tables["t"].Delete(1));
            await pair.Expect("2|20|b|x", "3|30|null|z", "4|40|null|null");
            pair.Change(tables => tables["t"].Upsert(Row(5, 50, "a", "x"), Row(4, 41, "a", "x")));
            await pair.Expect("2|20|b|x", "3|30|null|z", "4|41|a|x", "5|50|a|x");

            await pair.RestartAsync();
            pair.Change(tables => tables["t"].Delete(5));
            pair.Change(tables => tables["t"].Upsert(Row(6, 60, "b", "x"), Row(2, 21, "c", null)));
            await pair.Expect("2|21|c|null", "3|30|null|z", "4|41|a|x", "6|60|b|x");
        }

        // The read filters on a stored text and reorders
        private static Plan FilteredAndReordered(bool stored)
        {
            var read = Read("t", false);
            read.Filter = Compare(FunctionsComparison.NotEqual, Field(2), new FlowtideDotNet.Substrait.Expressions.Literals.StringLiteral() { Value = "skip" });
            // note, k, text, n
            read.Emit = [3, 0, 2, 1];
            if (!stored)
            {
                return Write(read, 4);
            }
            read.ContentStore = new RowStoreDefinition() { Name = "texts", StoredColumns = [0, 2] };
            // k, n, reference: note and text come back in place
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = read,
                Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "texts", Columns = [0, 1] }],
                Emit = [3, 0, 4, 1]
            }, 4);
        }

        [Fact]
        public async Task AFilterOnAStoredTextAndAnEmitGiveThePlainRows()
        {
            await using var pair = new DifferentialPair(FilteredAndReordered, () => [Table("t", Row(1, 5, "a", "x"), Row(2, 20, "skip", "x"), Row(3, 30, "a", "x"))]);
            await pair.StartAsync();
            await pair.Expect("x|1|a|5", "x|3|a|30");

            // A row starts to pass the filter, another stops
            pair.Change(tables => tables["t"].Upsert(Row(2, 20, "b", "x"), Row(3, 30, "skip", "x")));
            await pair.Expect("x|1|a|5", "x|2|b|20");

            await pair.RestartAsync();
            pair.Change(tables => tables["t"].Upsert(Row(3, 31, "a", "y"), Row(1, 5, "skip", "x")));
            await pair.Expect("x|2|b|20", "y|3|a|31");
        }

        // The text is content, the note is in the row store
        private static Plan ATextInEachStore(bool stored)
        {
            var read = Read("t", false);
            if (!stored)
            {
                return Write(read, 4);
            }
            read.ContentStore = new RowStoreDefinition() { Name = "texts", StoredColumns = [2] };
            read.RowStore = new RowStoreDefinition() { Name = "t", StoredColumns = [3] };
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = read,
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 2, StoreName = "texts", Columns = [0] },
                    new RowStoreFetch() { ReferenceColumn = 3, StoreName = "t", Columns = [0] }
                ],
                Emit = [0, 1, 4, 5]
            }, 4);
        }

        [Fact]
        public async Task ASourceWithBothStoresGivesThePlainRows()
        {
            await using var pair = new DifferentialPair(ATextInEachStore, () => [Table("t", Row(1, 5, "a", "x"), Row(2, 20, "a", "y"), Row(3, 30, "b", null))]);
            await pair.StartAsync();
            await pair.Expect("1|5|a|x", "2|20|a|y", "3|30|b|null");

            pair.Change(tables => tables["t"].Upsert(Row(1, 5, "a", "x2"), Row(2, 20, "c", "y"), Row(3, 31, "b", null)));
            await pair.Expect("1|5|a|x2", "2|20|c|y", "3|31|b|null");

            pair.Change(tables => tables["t"].Delete(1));
            await pair.RestartAsync();
            pair.Change(tables => tables["t"].Upsert(Row(4, 40, "a", "w"), Row(2, 20, "a", "y")));
            await pair.Expect("2|20|a|y", "3|31|b|null", "4|40|a|w");
        }

        // Sums of n by both texts, on the source's reference
        private static Plan SumsByTheTexts(bool stored)
        {
            var read = Read("t", false);
            var sum = new AggregateMeasure()
            {
                Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(1)] }
            };
            if (!stored)
            {
                return Write(new AggregateRelation()
                {
                    Input = read,
                    Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(2), Field(3)] }],
                    Measures = [sum]
                }, 3);
            }
            read.ContentStore = new RowStoreDefinition() { Name = "texts", StoredColumns = [2, 3] };
            var sums = new AggregateRelation()
            {
                Input = read,
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(2)] }],
                Measures = [sum]
            };
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = sums,
                Fetches = [new RowStoreFetch() { ReferenceColumn = 0, StoreName = "texts", Columns = [0, 1] }],
                Emit = [2, 3, 1]
            }, 3);
        }

        [Fact]
        public async Task AnAggregateGroupsOnASourcesContentReference()
        {
            await using var pair = new DifferentialPair(SumsByTheTexts, () => [Table("t", Row(1, 5, "a", "x"), Row(2, 20, "a", "x"), Row(3, 30, "b", "x"), Row(4, 1, null, null), Row(5, 2, null, null))]);
            await pair.StartAsync();
            await pair.Expect("a|x|25", "b|x|30", "null|null|3");

            // A row changes group, a group loses its last row
            pair.Change(tables => tables["t"].Upsert(Row(2, 20, "b", "x")));
            pair.Change(tables => tables["t"].Delete(1));
            await pair.Expect("b|x|50", "null|null|3");

            await pair.RestartAsync();
            pair.Change(tables => tables["t"].Upsert(Row(6, 7, "a", "x"), Row(4, 1, "a", "x")));
            await pair.Expect("a|x|8", "b|x|50", "null|null|2");
        }
    }
}
