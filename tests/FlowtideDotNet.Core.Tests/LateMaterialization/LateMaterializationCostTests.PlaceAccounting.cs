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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void WholePlanNetCreditsRemovedInnerReferencesOnce()
    {
        Plan Make(bool placed, out StoreDataColumnsRelation? place)
        {
            Relation joined = new MergeJoinRelation()
            {
                Left = Wide("a", 4, new StringType()),
                Right = Wide("b", 4, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(5)],
                Emit = [1, 2, 3, 4, 6, 7, 8, 9]
            };
            place = null;
            if (placed)
            {
                joined = place = new StoreDataColumnsRelation() { Input = joined };
            }
            var keyed = new ProjectRelation()
            {
                Input = joined,
                Expressions = [new NumericLiteral() { Value = 1 }],
                Emit = [8, 0, 1, 2, 3, 4, 5, 6, 7]
            };
            return Write(keyed, 9);
        }
        var (plain, _, _) = Analyze(Make(false, out _), sinkKeys: [0]);
        var (nested, _, _) = Analyze(Make(true, out var place), sinkKeys: [0]);
        Assert.All(plain.Hosts, x => Assert.True(x.Admitted));
        var added = Assert.Single(nested.MidPlan, x => ReferenceEquals(x.Relation, place));
        Assert.Empty(added.Positions);
        Assert.Equal(2, added.References);
        Assert.Equal(2 * LateMaterializationPass.Cost.Reference, added.Saving);
        long before = plain.Hosts.Where(x => x.Admitted).Sum(x => x.Net);
        long after = nested.Hosts.Where(x => x.Admitted).Sum(x => x.Net) + added.Net;
        Assert.Equal(400, before);
        Assert.Equal(72, added.Cost);
        // Added.Net already credits the removed inner references.
        Assert.Equal(before + added.Net, after);
    }

    [Fact]
    public void NestedReferencesPayTheirFetchBeforeAUnion()
    {
        var joined = new MergeJoinRelation()
        {
            Left = Wide("a", 4, new StringType()),
            Right = Wide("b", 4, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(5)]
        };
        var place = new StoreDataColumnsRelation() { Input = joined };
        var branch = JoinedTo(place, "c");
        var union = new SetRelation()
        {
            Operation = SetOperation.UnionAll,
            Inputs = [branch, Wide("plain_other", branch.OutputLength - 1, new StringType())]
        };
        var (report, connectors, functions) = Analyze(Write(union, union.OutputLength));
        Assert.True(Of(report, "a").Admitted);
        var host = (ReadRelation)Of(report, "a").Host!;
        var plan = Write(union, union.OutputLength);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.NotNull(host.RowStore);
        // The union materializes the nested host's columns.
        Assert.Equal(1, Of(report, "a").Fetches);
    }
    [Fact]
    public void AutoCountsTheFetchesAfterRepeatedNestedReferences()
    {
        var view = new MergeJoinRelation()
        {
            Left = Wide("a", 4, new StringType()),
            Right = Wide("b", 4, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(5)]
        };
        var fact = new MergeJoinRelation()
        {
            Left = view,
            // Joined on a fact column that is not its key
            Right = Marked(Wide("fact", 1, new Int64Type())),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(11)]
        };
        var branch = JoinedTo(fact, "c");
        var union = new SetRelation()
        {
            Operation = SetOperation.UnionAll,
            Inputs = [branch, Wide("plain_other", branch.OutputLength - 1, new StringType())]
        };
        var plan = Write(union, union.OutputLength);
        var (report, connectors, functions) = Decide(plan);
        Assert.Same(view, Assert.Single(report.Proposed).Target);
        LateMaterializationPass.Place(plan, report);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // Every admitted source still reaches the union's fetch.
        var details = report + "; hosts: " + string.Join("; ", report.Hosts.Select(x => $"{x.Table} saving={x.Saving} cost={x.Cost} fetches={x.Fetches}"))
            + "; places: " + string.Join("; ", report.MidPlan.Select(x => $"{x.Producer} columns={x.Columns} references={x.References} saving={x.Saving} cost={x.Cost} admitted={x.Admitted}"));
        Assert.True(report.Hosts.All(x => !x.Admitted || x.Fetches > 0), details);
    }

}
