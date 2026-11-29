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

using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class KeyedStoreRuleTests
    {
        private static ScalarFunction Text(Expression argument, string name = FunctionsString.Concat, string urn = FunctionsString.Urn)
        {
            return new ScalarFunction() { ExtensionUrn = urn, ExtensionName = name, Arguments = [argument, new StringLiteral() { Value = "!" }] };
        }

        private static ProjectRelation Project(Relation input, List<int> emit, params Expression[] expressions)
        {
            return new ProjectRelation() { Input = input, Expressions = expressions.ToList(), Emit = emit };
        }

        // The key, a number, the reference, then the fetched text
        private static FetchRequiredColumnsRelation Fetched()
        {
            return new FetchRequiredColumnsRelation()
            {
                Input = Read("t", true),
                Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0] }]
            };
        }

        [Fact]
        public void AColumnFetchedThroughAKeptReferenceIsDecided()
        {
            Assert.True(KeyedStoreRule.Holds(Project(Fetched(), [0, 2, 4], Text(Field(3))), [2]));
        }

        [Fact]
        public void AColumnFetchedThroughADroppedReferenceIsNotDecided()
        {
            Assert.False(KeyedStoreRule.Holds(Project(Fetched(), [0, 1, 4], Text(Field(3))), [2]));
        }

        [Fact]
        public void AFilterBetweenTheFetchAndTheProjectChangesNothing()
        {
            var filter = new FilterRelation()
            {
                Input = Fetched(),
                Condition = Compare(FunctionsComparison.GreaterThan, Field(1), new NumericLiteral() { Value = 1 }),
                Emit = [0, 2, 3]
            };

            Assert.True(KeyedStoreRule.Holds(Project(filter, [0, 1, 3], Text(Field(2))), [2]));
            Assert.False(KeyedStoreRule.Holds(Project(filter, [0, 3], Text(Field(2))), [1]));
        }

        [Fact]
        public void APlainKeptColumnDoesNotDecide()
        {
            Assert.False(KeyedStoreRule.Holds(Project(Read("t", false), [0, 2, 4], Text(Field(2))), [2]));
            Assert.False(KeyedStoreRule.Holds(Project(Fetched(), [0, 1, 2, 4], Text(Field(1))), [3]));
        }

        [Fact]
        public void AStoredColumnThatIsOnlyPassedOnMustComeThroughTheReferenceToo()
        {
            Assert.True(KeyedStoreRule.Holds(Project(Fetched(), [0, 2, 3, 4], Text(Field(3))), [2, 3]));
            Assert.False(KeyedStoreRule.Holds(Project(Fetched(), [0, 2, 1, 4], Text(Field(3))), [2, 3]));
        }

        [Fact]
        public void TheTimeOfDayAndUnknownFunctionsAreNotDecided()
        {
            var time = new ScalarFunction() { ExtensionUrn = FunctionsDatetime.Urn, ExtensionName = FunctionsDatetime.GetTimestamp, Arguments = [] };
            Assert.False(KeyedStoreRule.Holds(Project(Fetched(), [0, 2, 4], time), [2]));
            Assert.False(KeyedStoreRule.Holds(Project(Fetched(), [0, 2, 4], Text(Field(3), "mine", "urn:mine")), [2]));
        }

        [Fact]
        public void AnyOtherRelationIsNotDecided()
        {
            Assert.False(KeyedStoreRule.Holds(Fetched(), [3]));
        }

        [Fact]
        public void TheValidatorRefusesAKeyedStoreWhoseKeptColumnsDoNotDecide()
        {
            var store = new StoreDataColumnsRelation()
            {
                Input = Project(Read("t", false), [0, 1, 4], Text(Field(2))),
                RowStore = new RowStoreDefinition() { Name = "s", StoredColumns = [2] },
                Keyed = true
            };
            var plan = Write(new FetchRequiredColumnsRelation()
            {
                Input = store,
                Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "s", Columns = [0] }],
                Emit = [0, 1, 3]
            }, 3);
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);

            var error = Assert.Throws<InvalidOperationException>(() => RowReferencePlanValidator.Validate(plan.Relations, functions, 1));
            Assert.Contains("keyed", error.Message);
        }
    }
}
