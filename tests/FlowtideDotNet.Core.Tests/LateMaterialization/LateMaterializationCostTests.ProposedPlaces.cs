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
    private static (LateMaterializationReport report, ConnectorManager connectors, FunctionsRegister functions) Decide(Plan plan, IReadOnlyList<int>? sinkKeys = null)
    {
        var (_, connectors, functions) = Analyze(plan, sinkKeys: sinkKeys);
        return (LateMaterializationPass.Decide(plan, connectors, functions, 1), connectors, functions);
    }

    // A fact with a view of joined lookups, keyed sink
    private static (Plan Plan, Relation View) FactWithALookupView(bool marked, int lookups)
    {
        Relation view = Wide("lookup0", 2, new StringType());
        for (int i = 1; i < lookups; i++)
        {
            var right = Wide("lookup" + i, 2, new StringType());
            view = new MergeJoinRelation() { Left = view, Right = right, Type = JoinType.Left, LeftKeys = [Field(0)], RightKeys = [Field(view.OutputLength)] };
        }
        var fact = Wide("fact", 1, new Int64Type());
        var join = new MergeJoinRelation()
        {
            Left = marked ? Marked(fact) : fact,
            Right = view,
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(2)]
        };
        return (Write(join, join.OutputLength), view);
    }

    [Fact]
    public void AViewOfLookupsJoinedToAFastGrowingTableGetsOneStoreBehindIt()
    {
        var (plan, view) = FactWithALookupView(true, 3);
        string before = SubstraitSerializer.SerializeToJson(plan);
        var (plain, _, _) = Analyze(plan, sinkKeys: [0]);
        var (report, connectors, functions) = Decide(plan, sinkKeys: [0]);
        // Deciding changes nothing in the plan
        Assert.Equal(before, SubstraitSerializer.SerializeToJson(plan));
        var (target, place) = Assert.Single(report.Proposed);
        Assert.Same(view, target);
        Assert.Contains(report.MidPlan, x => ReferenceEquals(x.Relation, place) && x.Admitted);
        long without = plain.Hosts.Where(x => x.Admitted).Sum(x => x.Net) + plain.MidPlan.Where(x => x.Admitted).Sum(x => x.Net);
        long with = report.Hosts.Where(x => x.Admitted).Sum(x => x.Net) + report.MidPlan.Where(x => x.Admitted).Sum(x => x.Net);
        Assert.True(with > without, $"{with} against {without}");

        LateMaterializationPass.Place(plan, report);
        Assert.True(LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions) > 0);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
    }

    [Fact]
    public void WithoutAMarkNoPlaceIsAddedToTheView()
    {
        var (plan, _) = FactWithALookupView(false, 3);
        var (report, _, _) = Decide(plan, sinkKeys: [0]);
        Assert.Empty(report.Proposed);
        var (plain, _, _) = Analyze(plan, sinkKeys: [0]);
        Assert.Equal(plain.ToString(), report.ToString());
    }

    // A chain of joins, each with a small table
    private static Plan LongChain(int joins)
    {
        Relation joined = Read("t0", false);
        for (int i = 1; i <= joins; i++)
        {
            joined = new MergeJoinRelation() { Left = joined, Right = Read("t" + i, false), Type = JoinType.Left, LeftKeys = [Field(0)], RightKeys = [Field(joined.OutputLength + 1)] };
        }
        return Write(joined, joined.OutputLength);
    }

    [Fact]
    public void DecidingSeveralPlacesLeavesThePlanAsItWas()
    {
        var plan = LongChain(12);
        string before = SubstraitSerializer.SerializeToJson(plan);
        var walk = RowStorePlaces.Walk(plan.Relations);
        var (report, connectors, functions) = Decide(plan, sinkKeys: [0]);
        Assert.True(report.Proposed.Count >= 2, report.ToString());
        Assert.Equal(before, SubstraitSerializer.SerializeToJson(plan));
        Assert.True(walk.SequenceEqual(RowStorePlaces.Walk(plan.Relations), ReferenceEqualityComparer.Instance));

        // A copy is decided alike from the positions alone
        var copy = new SubstraitDeserializer().Deserialize(SubstraitSerializer.Serialize(plan));
        var again = LateMaterializationPass.Decide(copy, connectors, functions, 1, report);
        Assert.Equal(report.ProposedAt, again.ProposedAt);
        Assert.Equal(report.WithoutAt, again.WithoutAt);
        Assert.Equal(report.ToString(), again.ToString());

        LateMaterializationPass.Place(plan, report);
        Assert.True(LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions) > 0);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
    }

    [Fact]
    public void ALargePlanIsDecidedWithFewTries()
    {
        var plan = LongChain(120);
        var (_, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        // Timed warm, the first analysis also compiles
        var watch = System.Diagnostics.Stopwatch.StartNew();
        LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        var once = watch.Elapsed;
        watch.Restart();
        LateMaterializationPass.Decide(plan, connectors, functions, 1);
        // The budget shrinks with the plan: a few analyses, not hundreds
        Assert.True(watch.Elapsed < once * 40 + TimeSpan.FromSeconds(2), $"{watch.Elapsed} against {once}");
    }

    [Fact]
    public void EveryProposedPlaceGetsAStoreInTheRewrite()
    {
        var plan = LongChain(12);
        var (report, connectors, functions) = Decide(plan, sinkKeys: [0]);
        Assert.True(report.Proposed.Count >= 2, report.ToString());
        LateMaterializationPass.Place(plan, report);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        // Remove drops a place the rewrite gave no store
        var built = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Where(x => x.RowStore != null && x.RowStore.Name.EndsWith("_own")).ToList();
        Assert.Equal(report.Proposed.Count, built.Count);
        // Each keeps the values and references the estimate counted
        var estimated = report.MidPlan.Where(x => x.Admitted && report.Proposed.Any(y => ReferenceEquals(y.Place, x.Relation))).Select(x => x.Positions.Count + x.References).Order();
        Assert.Equal(estimated, built.Select(x => x.RowStore!.StoredColumns.Count).Order());
    }

    [Fact]
    public void AViewThatIsAnInputOfAMultiJoinGetsAStoreBehindIt()
    {
        // Two lookups joined first, then one multi join with the fact
        Relation view = new MergeJoinRelation() { Left = Wide("lookup0", 2, new StringType()), Right = Wide("lookup1", 2, new StringType()), Type = JoinType.Left, LeftKeys = [Field(0)], RightKeys = [Field(3)] };
        var fact = Marked(Wide("fact", 1, new Int64Type()));
        var first = new MergeJoinRelation() { Left = fact, Right = view, Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(2)], MultiJoinGroup = 1 };
        var second = new MergeJoinRelation() { Left = first, Right = Wide("other", 1, new Int64Type()), Type = JoinType.Left, LeftKeys = [Field(0)], RightKeys = [Field(first.OutputLength + 1)], MultiJoinGroup = 1 };
        var plan = Write(second, second.OutputLength);
        var (report, connectors, functions) = Decide(plan, sinkKeys: [0]);
        var (target, place) = Assert.Single(report.Proposed);
        Assert.Same(view, target);
        Assert.Contains(report.MidPlan, x => ReferenceEquals(x.Relation, place) && x.Admitted);

        LateMaterializationPass.Place(plan, report);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.Contains(RowStorePlaces.Walk(plan.Relations), x => x is StoreDataColumnsRelation { RowStore: not null } store && store.RowStore.Name.EndsWith("_own"));
    }
}
