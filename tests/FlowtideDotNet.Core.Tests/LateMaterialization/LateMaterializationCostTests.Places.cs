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
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // A lookup of two texts, joined to a dimension
    private static (Plan Plan, Relation Lookup) JoinedLookup(bool place, List<int>? emit = null, string table = "lookup")
    {
        Relation lookup = Wide(table, 2, new StringType());
        if (place)
        {
            lookup = new StoreDataColumnsRelation() { Input = lookup, Emit = emit! };
        }
        return (Write(JoinedTo(lookup, "d1"), lookup.OutputLength + 1), lookup);
    }

    [Fact]
    public void APlaceOverASourceWithoutAKeyGetsAStoreWhateverItSaves()
    {
        var (plan, place) = JoinedLookup(true, table: "plain_lookup");
        var (report, connectors, functions) = Analyze(plan);

        // Two texts through one join are far under the bar
        var candidate = Assert.Single(report.MidPlan);
        Assert.Same(place, candidate.Relation);
        Assert.True(candidate.Net < LateMaterializationPass.Cost.Threshold);
        Assert.True(candidate.Admitted);
        // The join's key stays a value
        Assert.Equal([1, 2], candidate.Positions);

        Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions));
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var join = Assert.IsType<MergeJoinRelation>(Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input).Input);
        var store = Assert.IsType<StoreDataColumnsRelation>(join.Left);
        Assert.Equal([1, 2], store.RowStore!.StoredColumns);
        Assert.IsType<ReadRelation>(store.Input);
    }

    [Fact]
    public void APlaceOverASourceWithAKeyPutsTheStoreInTheSource()
    {
        var (plan, _) = JoinedLookup(true);
        var (report, connectors, functions) = Analyze(plan);

        // The source holds its rows already, it is the better place
        var lookup = Of(report, "lookup");
        Assert.True(lookup.Net < LateMaterializationPass.Cost.Threshold);
        Assert.True(lookup.Admitted, lookup.Reason);
        Assert.Equal([1, 2], lookup.Columns);
        // The place has no column of its own to store
        Assert.Empty(Assert.Single(report.MidPlan).Positions);

        // One reference alone is not stored again
        Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions));
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var join = Assert.IsType<MergeJoinRelation>(Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input).Input);
        Assert.NotNull(Assert.IsType<ReadRelation>(join.Left).RowStore);
    }

    [Fact]
    public void TheSamePlanWithoutAPlaceGetsNoStore()
    {
        var (plan, _) = JoinedLookup(false);
        var (report, _, _) = Analyze(plan);
        Assert.Equal(0, report.Admitted);
    }

    [Fact]
    public void APlaceWithAnEmitStoresWhatItGivesOut()
    {
        var (plan, _) = JoinedLookup(true, [0, 2], "plain_lookup");
        var (report, connectors, functions) = Analyze(plan);

        var candidate = Assert.Single(report.MidPlan);
        Assert.Equal([1], candidate.Positions);
        Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions));
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var join = Assert.IsType<MergeJoinRelation>(Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input).Input);
        var store = Assert.IsType<StoreDataColumnsRelation>(join.Left);
        Assert.Equal(2, store.Input.OutputLength);
    }

    [Fact]
    public void APlaceThatGotNoStoreIsTakenOut()
    {
        var (plan, place) = JoinedLookup(true);
        RowStorePlaces.Remove(plan.Relations);
        var join = Assert.IsType<MergeJoinRelation>(((WriteRelation)plan.Relations[0]).Input);
        Assert.Same(((StoreDataColumnsRelation)place).Input, join.Left);

        var (emitted, _) = JoinedLookup(true, [0, 2]);
        RowStorePlaces.Remove(emitted.Relations);
        join = Assert.IsType<MergeJoinRelation>(((WriteRelation)emitted.Relations[0]).Input);
        var project = Assert.IsType<ProjectRelation>(join.Left);
        Assert.Equal([0, 2], project.Emit);
        Assert.Empty(project.Expressions);
        RowReferencePlanValidator.Validate(emitted.Relations, null, 1);
    }

    [Fact]
    public void APlaceLeftInAPlanIsRefused()
    {
        var (plan, _) = JoinedLookup(true);
        var ex = Assert.Throws<InvalidOperationException>(() => RowReferencePlanValidator.Validate(plan.Relations, null, 1));
        Assert.Contains("has no row store", ex.Message);
    }

    [Fact]
    public void ForceOnPlacesTheStoreAtThePlaceToo()
    {
        var (plan, place) = JoinedLookup(true, table: "plain_lookup");
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks(null));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);
        var candidate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, place));
        Assert.True(candidate.Admitted);

        LateMaterializationPass.Run(plan, connectors, functions, 1, null, report.OwnStores());
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.False(RowStorePlaces.Any(plan.Relations));
        Assert.True(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Fact]
    public void LookingForAPlaceChangesNothing()
    {
        var (plan, place) = JoinedLookup(true);
        Assert.True(RowStorePlaces.Any(plan.Relations));
        var join = Assert.IsType<MergeJoinRelation>(((WriteRelation)plan.Relations[0]).Input);
        Assert.Same(place, join.Left);
        var (plain, _) = JoinedLookup(false);
        Assert.False(RowStorePlaces.Any(plain.Relations));
    }

    // Two wide tables joined, a place behind the join
    private static (Plan Plan, StoreDataColumnsRelation Place) JoinedBehindAPlace()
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
        return (Write(place, 6), place);
    }

    [Fact]
    public void APlaceKeepsTheReferencesThatPassIt()
    {
        var (plan, place) = JoinedBehindAPlace();
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        Assert.Contains(report.MidPlan, x => ReferenceEquals(x.Relation, place) && x.Admitted);

        // Every host stores, as when both tables are wide enough
        LateMaterializationPass.Run(plan, connectors, functions, 1, null, report.OwnStores(), report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input);
        var store = Assert.IsType<StoreDataColumnsRelation>(top.Input);
        var join = Assert.IsType<MergeJoinRelation>(store.Input);
        // The join gives keys and references, the store keeps the references
        Assert.Equal(4, join.OutputLength);
        Assert.Contains(1, store.RowStore!.StoredColumns);
        Assert.Contains(3, store.RowStore.StoredColumns);
        // One read of the store, then one per table
        Assert.Equal(3, top.Fetches.Count);
        Assert.Equal(store.RowStore.Name, top.Fetches[0].StoreName);
        Assert.True(top.ReferenceIsFetched(1, out int first, out _));
        Assert.True(top.ReferenceIsFetched(2, out int second, out _));
        Assert.Equal(0, first);
        Assert.Equal(0, second);
        Assert.Equal(6, top.OutputLength);
    }
}
