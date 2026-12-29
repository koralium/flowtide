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

using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Every fetch under a relation, top down
    private static IEnumerable<FetchRequiredColumnsRelation> FetchesUnder(Relation relation)
    {
        switch (relation)
        {
            case FetchRequiredColumnsRelation fetch:
                yield return fetch;
                foreach (var below in FetchesUnder(fetch.Input))
                {
                    yield return below;
                }
                break;
            case FilterRelation filter:
                foreach (var below in FetchesUnder(filter.Input))
                {
                    yield return below;
                }
                break;
            case ProjectRelation project:
                foreach (var below in FetchesUnder(project.Input))
                {
                    yield return below;
                }
                break;
            case StoreDataColumnsRelation store:
                foreach (var below in FetchesUnder(store.Input))
                {
                    yield return below;
                }
                break;
        }
    }

    [Fact]
    public void AProjectBetweenAPlaceAndItsReaderHandsOnTheReadersNeed()
    {
        var join = new MergeJoinRelation()
        {
            Left = Wide("a", 2, new StringType()),
            Right = Wide("b", 2, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)]
        };
        var place = new StoreDataColumnsRelation() { Input = join };
        // A plain project, then a filter on b's c0
        var between = new ProjectRelation() { Input = place, Expressions = [Field(0)] };
        var filter = new FilterRelation()
        {
            Input = between,
            Condition = Compare(FlowtideDotNet.Substrait.FunctionExtensions.FunctionsComparison.NotEqual, Field(4), new FlowtideDotNet.Substrait.Expressions.Literals.StringLiteral() { Value = "x" })
        };
        var plan = Write(new ProjectRelation() { Input = filter, Expressions = [Field(0)] }, 8);
        var (report, connectors, functions) = Analyze(plan);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        // What the filter reads comes through one store, not two
        var fetches = FetchesUnder(filter.Input).ToList();
        Assert.NotEmpty(fetches);
        foreach (var fetch in fetches)
        {
            for (int f = 0; f < fetch.Fetches.Count; f++)
            {
                Assert.False(fetch.ReferenceIsFetched(f, out _, out _), SubstraitSerializer.SerializeToJson(plan));
            }
        }
    }

    [Fact]
    public void APlaceThatGetsNoStoreIsNotCountedAsAdmitted()
    {
        var plan = Write(new StoreDataColumnsRelation() { Input = Wide("lookup", 2, new StringType()) }, 3);
        var (report, connectors, functions) = Analyze(plan);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        var json = SubstraitSerializer.SerializeToJson(plan);
        Assert.DoesNotContain("flowtide.StoreDataColumnsRelation", json);
        Assert.DoesNotContain("rowStore", json);
        // Above zero, the build would skip with a reason
        Assert.Equal(0, report.Admitted);
    }
}
