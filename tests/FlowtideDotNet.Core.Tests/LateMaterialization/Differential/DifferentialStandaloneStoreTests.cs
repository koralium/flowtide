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

using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    public class DifferentialStandaloneStoreTests
    {
        private static Plan StoreThenFilter(bool stored)
        {
            Relation input = Read("t", false);
            if (stored)
            {
                input = new StoreDataColumnsRelation() { Input = input, RowStore = new RowStoreDefinition() { Name = "s", StoredColumns = [2, 3] } };
            }
            var filter = new FilterRelation()
            {
                Input = input,
                Condition = Compare(FunctionsComparison.GreaterThan, Field(1), new NumericLiteral() { Value = 10 })
            };
            if (!stored)
            {
                return Write(filter, 4);
            }
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = filter,
                Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "s", Columns = [0, 1] }],
                Emit = [0, 1, 3, 4]
            }, 4);
        }

        [Fact]
        public async Task AStoreOfItsOwnGivesThePlainRows()
        {
            await using var pair = new DifferentialPair(StoreThenFilter, () => [Table("t", Row(1, 5, "a", "x"), Row(2, 20, "b", null), Row(3, 30, null, "z"))]);
            await pair.StartAsync();
            await pair.Expect("2|20|b|null", "3|30|null|z");

            pair.Change(tables => tables["t"].Upsert(Row(1, 40, "a2", "x"), Row(2, 20, "b2", "y")));
            await pair.Expect("1|40|a2|x", "2|20|b2|y", "3|30|null|z");

            pair.Change(tables => tables["t"].Delete(2));
            pair.Change(tables => tables["t"].Upsert(Row(3, 31, null, "z")));
            await pair.Expect("1|40|a2|x", "3|31|null|z");

            await pair.RestartAsync();
            pair.Change(tables => tables["t"].Upsert(Row(4, 11, "d", "w"), Row(1, 41, "a3", "x")));
            pair.Change(tables => tables["t"].Delete(3));
            await pair.Expect("1|41|a3|x", "4|11|d|w");
        }

        [Fact]
        public async Task GatheredBatchesAreStoredBeforeACheckpointAndGiveThePlainRows()
        {
            StoreDataColumnsOperator.GatherAlwaysForTests.Value = true;
            long before = Interlocked.Read(ref StoreDataColumnsOperator.GatheredBatchesForTests);
            await using var pair = new DifferentialPair(RowsThatRepeat, () => [Table("t", Row(1, 7, "same", "x"), Row(2, 7, "same", "x"), Row(3, 7, "other", "x"))]);
            await pair.StartAsync();
            await pair.Expect("7|same|x", "7|same|x", "7|other|x");
            Assert.True(Interlocked.Read(ref StoreDataColumnsOperator.GatheredBatchesForTests) > before);

            pair.Change(tables => tables["t"].Delete(1));
            pair.Change(tables => tables["t"].Upsert(Row(4, 7, "same", "x"), Row(5, 8, "new", null)));
            await pair.Expect("7|same|x", "7|same|x", "7|other|x", "8|new|null");

            await pair.RestartAsync();
            pair.Change(tables => tables["t"].Delete(2));
            pair.Change(tables => tables["t"].Delete(4));
            pair.Change(tables => tables["t"].Upsert(Row(6, 9, "late", "y")));
            await pair.Expect("7|other|x", "8|new|null", "9|late|y");
        }

        // A text computed from a fetched column, stored keyed
        private static Plan ComputedThroughAReference(bool stored)
        {
            if (!stored)
            {
                return Write(new ProjectRelation() { Input = Read("t", false), Expressions = [Exclaimed(2)], Emit = [0, 1, 2, 4] }, 4);
            }
            var fetch = new FetchRequiredColumnsRelation()
            {
                Input = Read("t", true),
                Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0] }]
            };
            var project = new ProjectRelation() { Input = fetch, Expressions = [Exclaimed(3)], Emit = [0, 1, 2, 4] };
            var store = new StoreDataColumnsRelation() { Input = project, RowStore = new RowStoreDefinition() { Name = "s", StoredColumns = [3] }, Keyed = true };
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = store,
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0] },
                    new RowStoreFetch() { ReferenceColumn = 3, StoreName = "s", Columns = [0] }
                ],
                Emit = [0, 1, 4, 5]
            }, 4);
        }

        private static ScalarFunction Exclaimed(int field)
        {
            return new ScalarFunction()
            {
                ExtensionUrn = FunctionsString.Urn,
                ExtensionName = FunctionsString.Concat,
                Arguments = [Field(field), new StringLiteral() { Value = "!" }]
            };
        }

        [Fact]
        public async Task AKeyedStoreFollowsAnUpdateOfTheColumnItsValueIsComputedFrom()
        {
            await using var pair = new DifferentialPair(ComputedThroughAReference, () => [Table("t", Row(1, 5, "a", "x"), Row(2, 20, "b", null), Row(3, 30, null, "z"))]);
            await pair.StartAsync();
            await pair.Expect("1|5|a|a!", "2|20|b|b!", "3|30|null|null");

            pair.Change(tables => tables["t"].Upsert(Row(1, 5, "a2", "x"), Row(2, 20, "b", "note only")));
            await pair.Expect("1|5|a2|a2!", "2|20|b|b!", "3|30|null|null");

            pair.Change(tables => tables["t"].Upsert(Row(1, 5, "a", "x")));
            pair.Change(tables => tables["t"].Delete(2));
            await pair.Expect("1|5|a|a!", "3|30|null|null");

            await pair.RestartAsync();
            pair.Change(tables => tables["t"].Upsert(Row(3, 30, "c", "z"), Row(4, 7, "a", null)));
            pair.Change(tables => tables["t"].Upsert(Row(1, 6, "a", "x")));
            await pair.Expect("1|6|a|a!", "3|30|c|c!", "4|7|a|a!");
        }

        // The key is dropped, so rows repeat and are counted
        private static Plan RowsThatRepeat(bool stored)
        {
            Relation input = new ProjectRelation() { Input = Read("t", false), Expressions = [], Emit = [1, 2, 3] };
            if (!stored)
            {
                return Write(input, 3);
            }
            input = new StoreDataColumnsRelation() { Input = input, RowStore = new RowStoreDefinition() { Name = "s", StoredColumns = [1, 2] } };
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = input,
                Fetches = [new RowStoreFetch() { ReferenceColumn = 1, StoreName = "s", Columns = [0, 1] }],
                Emit = [0, 2, 3]
            }, 3);
        }

        [Fact]
        public async Task RowsThatRepeatAreCountedAndLeaveOneByOne()
        {
            await using var pair = new DifferentialPair(RowsThatRepeat, () => [Table("t", Row(1, 7, "same", "x"), Row(2, 7, "same", "x"), Row(3, 7, "other", "x"))]);
            await pair.StartAsync();
            await pair.Expect("7|same|x", "7|same|x", "7|other|x");

            pair.Change(tables => tables["t"].Delete(1));
            await pair.Expect("7|same|x", "7|other|x");

            pair.Change(tables => tables["t"].Upsert(Row(4, 7, "same", "x"), Row(5, 7, "same", "x")));
            await pair.Expect("7|same|x", "7|same|x", "7|same|x", "7|other|x");

            await pair.RestartAsync();
            pair.Change(tables => tables["t"].Delete(2));
            pair.Change(tables => tables["t"].Delete(4));
            pair.Change(tables => tables["t"].Delete(5));
            await pair.Expect("7|other|x");

            pair.Change(tables => tables["t"].Upsert(Row(6, 7, "same", "x")));
            await pair.Expect("7|same|x", "7|other|x");
        }
    }
}
