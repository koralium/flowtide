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
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

[CollectionDefinition(nameof(OwnStoresSwitchCollection), DisableParallelization = true)]
public class OwnStoresSwitchCollection
{
}

public partial class LateMaterializationCostTests
{
    // Flips the process-wide switch, so it runs alone
    [Collection(nameof(OwnStoresSwitchCollection))]
    public class OwnStoresSwitchChecks
    {
        [Fact]
        public void UnderTheOwnStoresSwitchAnAdmittedHostStillGivesASelection()
        {
            var plan = Write(FourJoins(Wide("fact", 8)), 13);
            var (_, connectors, functions) = Analyze(plan);
            bool previous = LateMaterializationPass.OwnStoresOnlyForTests;
            LateMaterializationPass.OwnStoresOnlyForTests = true;
            try
            {
                var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);
                var selection = report.Selection();
                Assert.NotEmpty(selection);
            }
            finally
            {
                LateMaterializationPass.OwnStoresOnlyForTests = previous;
            }
        }

        [Fact]
        public async Task UnderTheOwnStoresSwitchForceOnPlacesAStoreForAWideSource()
        {
            bool previous = LateMaterializationPass.OwnStoresOnlyForTests;
            LateMaterializationPass.OwnStoresOnlyForTests = true;
            try
            {
                Plan MakePlan() => Write(FourJoins(Wide("fact", 8)), 13);
                await using var pair = DifferentialPair.Planned(MakePlan, WideTables);
                await pair.StartAsync();
                await pair.SettleBoth();

                Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
                Assert.True(Count(pair.Hosted, "Store data columns") > 0, "no store of its own was placed under the switch");
            }
            finally
            {
                LateMaterializationPass.OwnStoresOnlyForTests = previous;
            }
        }
    }
}

public partial class LateMaterializationCostTests
{
    // The acceptance shape: a list from an aggregate carried through two joins
    private static Plan ListThroughTwoJoins()
    {
        var orders = Wide("orders", 2);
        var aggregate = new AggregateRelation()
        {
            Input = orders,
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1)] }],
            Measures =
            [
                new AggregateMeasure()
                {
                    Measure = new AggregateFunction()
                    {
                        ExtensionUrn = FlowtideDotNet.Substrait.FunctionExtensions.FunctionsList.Urn,
                        ExtensionName = FlowtideDotNet.Substrait.FunctionExtensions.FunctionsList.ListAgg,
                        Arguments = [Field(0)]
                    }
                }
            ]
        };
        var users = Wide("users", 3);
        var first = new MergeJoinRelation() { Left = aggregate, Right = users, Type = JoinType.Inner, LeftKeys = [Field(0)], RightKeys = [Field(2)] };
        var users2 = Wide("users2", 3);
        var second = new MergeJoinRelation() { Left = first, Right = users2, Type = JoinType.Inner, LeftKeys = [Field(2)], RightKeys = [Field(6)] };
        return Write(second, 10);
    }

    [Fact]
    public void ForceOnStoresTheListAfterTheAggregate()
    {
        var plan = ListThroughTwoJoins();
        var (_, connectors, functions) = Analyze(plan);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);
        var place = report.MidPlan.SingleOrDefault(x => x.Relation is AggregateRelation);
        Assert.True(place != null, "no place after the aggregate: " + string.Join("; ", report.MidPlan.Select(x => x.Producer + " [" + string.Join(",", x.Positions) + "]")));
        LateMaterializationPass.Run(plan, connectors, functions, 1, null, report.OwnStores());

        var stores = new List<StoreDataColumnsRelation>();
        void Find(Relation relation)
        {
            switch (relation)
            {
                case StoreDataColumnsRelation store: stores.Add(store); Find(store.Input); break;
                case WriteRelation write: Find(write.Input); break;
                case MergeJoinRelation join: Find(join.Left); Find(join.Right); break;
                case FetchRequiredColumnsRelation fetch: Find(fetch.Input); break;
                case AggregateRelation aggregate: Find(aggregate.Input); break;
                case FilterRelation filter: Find(filter.Input); break;
                case ProjectRelation project: Find(project.Input); break;
            }
        }
        Find(plan.Relations[0]);
        var afterAggregate = stores.SingleOrDefault(x => x.Input is AggregateRelation);
        Assert.True(afterAggregate != null, $"positions [{string.Join(",", place!.Positions)}], stores after: {string.Join("; ", stores.Select(x => x.Input.GetType().Name + " [" + string.Join(",", x.RowStore.StoredColumns) + "]"))}");
        Assert.Contains(1, afterAggregate!.RowStore.StoredColumns);
    }
}

public partial class LateMaterializationCostTests
{
    // A join on a host column that is not its key, then wide columns carried on
    [Fact]
    public void ForceOnSelectionHoldsAHostAndAPlaceOnTheSameRead()
    {
        var fact = Wide("fact", 8);
        var first = new MergeJoinRelation() { Left = fact, Right = Wide("d1", 0), Type = JoinType.Inner, LeftKeys = [Field(1)], RightKeys = [Field(9)] };
        var plan = Write(JoinedTo(JoinedTo(JoinedTo(first, "d2"), "d3"), "d4"), 14);
        var (_, connectors, functions) = Analyze(plan);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);

        var selection = report.Selection();
        Assert.NotEmpty(selection);
    }
}

public partial class LateMaterializationCostTests
{
    // Eight computed columns go into the heap, each costs its width there
    [Fact]
    public void AStoreOfItsOwnAfterAProjectCountsEveryStoredColumnInItsHeap()
    {
        var (report, _, _) = Analyze(Write(FourJoins(ComputedFact()), 13));

        var place = Assert.Single(report.MidPlan, x => x.Producer == nameof(ProjectRelation));
        Assert.Equal(8 * 16 * 4, place.Saving);
        Assert.True(place.Cost >= 8 * 16 + 4 * 8, $"cost {place.Cost} is less than the heap copy of eight columns plus four references");
    }
}
