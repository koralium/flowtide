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

using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // The key and eight columns computed from the fact's columns
    private static Relation ComputedFact()
    {
        var expressions = new List<Expression>();
        for (int i = 1; i <= 8; i++)
        {
            expressions.Add(new ScalarFunction()
            {
                ExtensionUrn = FunctionsString.Urn,
                ExtensionName = FunctionsString.Concat,
                Arguments = [Field(i), new StringLiteral() { Value = "!" }]
            });
        }
        return new ProjectRelation() { Input = Wide("fact", 8), Expressions = expressions, Emit = [0, 9, 10, 11, 12, 13, 14, 15, 16] };
    }

    private static object?[] WideRow(long key, string text)
    {
        var row = new object?[9];
        row[0] = key;
        for (int i = 1; i < 9; i++)
        {
            row[i] = text + i;
        }
        return row;
    }

    private static DifferentialTable[] WideTables()
    {
        var fact = new DifferentialTable("fact", 9);
        fact.Load(WideRow(1, "x"), WideRow(2, "y"), WideRow(3, "z"), WideRow(4, "x"));
        var tables = new List<DifferentialTable>() { fact };
        foreach (var name in new[] { "d1", "d2", "d3", "d4" })
        {
            var dimension = new DifferentialTable(name, 1);
            dimension.Load([1L], [2L], [3L], [4L], [5L]);
            tables.Add(dimension);
        }
        return tables.ToArray();
    }

    [Fact]
    public void ComputedColumnsCarriedThroughFourJoinsGetAStoreOfTheirOwn()
    {
        var (report, _, _) = Analyze(Write(FourJoins(ComputedFact()), 13));

        var place = Assert.Single(report.MidPlan, x => x.Producer == nameof(ProjectRelation));
        Assert.True(place.Admitted);
        Assert.Equal([1, 2, 3, 4, 5, 6, 7, 8], place.Positions);
    }

    [Fact]
    public async Task AutoPlacesAStoreAfterAProjectAndGivesThePlainRows()
    {
        FlowtideBuilder? planned = null;
        Plan MakePlan() => Write(FourJoins(ComputedFact()), 13);
        await using var pair = DifferentialPair.Planned(MakePlan, WideTables, builder => planned ??= builder, null, LateMaterializationMode.Auto);
        await pair.StartAsync();
        await pair.SettleBoth();

        Assert.Equal(4, pair.Plain.Result().Count);
        Assert.Contains(pair.Plain.Result(), x => x.Contains("x1!"));
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        Assert.Equal("", planned!.LateMaterializationReport!.Skipped);
        Assert.Contains(planned!.LateMaterializationReport!.MidPlan, x => x.Admitted);
        Assert.Equal(1, Count(pair.Hosted, "Store data columns"));
        Assert.Equal(1, Count(pair.Hosted, "Fetch required columns"));

        pair.Change(tables =>
        {
            tables["fact"].Upsert(WideRow(1, "changed"), WideRow(5, "v"));
            tables["fact"].Delete(4);
        });
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

        await pair.RestartAsync();
        pair.Change(tables =>
        {
            tables["fact"].Upsert(WideRow(2, "again"), WideRow(4, "x"));
            tables["fact"].Delete(3);
        });
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        Assert.Contains(pair.Hosted.Result(), x => x.Contains("again1!"));
    }

    // Eight texts computed after three joins from one column
    private static Plan ComputedAfterJoins(int field)
    {
        var expressions = new List<Expression>();
        for (int i = 1; i <= 8; i++)
        {
            expressions.Add(new ScalarFunction()
            {
                ExtensionUrn = FunctionsString.Urn,
                ExtensionName = FunctionsString.Concat,
                Arguments = [Field(field), new StringLiteral() { Value = "!" + i }]
            });
        }
        var project = new ProjectRelation()
        {
            Input = JoinedTo(JoinedTo(JoinedTo(Wide("fact", 8), "d1"), "d2"), "d3"),
            Expressions = expressions,
            Emit = [0, 2, 3, 4, 5, 6, 7, 8, 12, 13, 14, 15, 16, 17, 18, 19]
        };
        return Write(FourJoins(project), 20);
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(0, false)]
    public void AStoreIsKeyedOnlyWhenItsValuesComeThroughAReferenceItKeeps(int field, bool keyed)
    {
        var plan = ComputedAfterJoins(field);
        var (report, connectors, functions) = Analyze(plan);

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores());
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var stores = RowStoreHostCollector.Collect(plan.Relations).Values.OfType<StoreDataColumnsRelation>().ToList();
        var store = Assert.Single(stores, x => x.Input is ProjectRelation);
        Assert.Equal(8, store.RowStore.StoredColumns.Count);
        Assert.Equal(keyed, store.Keyed);
    }

    [Fact]
    public void AColumnReadAfterOneCopyIsLeftOutOfAStoreOfItsOwn()
    {
        var computed = ComputedFact();
        var filter = new FilterRelation()
        {
            Input = JoinedTo(computed, "d1"),
            Condition = Compare(FunctionsComparison.GreaterThan, Field(1), new StringLiteral() { Value = "a" })
        };
        var (report, _, _) = Analyze(Write(JoinedTo(JoinedTo(JoinedTo(filter, "d2"), "d3"), "d4"), 13));

        var place = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, computed));
        Assert.Equal([2, 3, 4, 5, 6, 7, 8], place.Positions);
    }

    [Fact]
    public void ATableOfOnlyNumbersThroughFourJoinsGetsAStore()
    {
        var (report, _, _) = Analyze(Write(FourJoins(Wide("fact", 8, new FlowtideDotNet.Substrait.Type.Int64Type())), 13));

        var fact = Of(report, "fact");
        Assert.True(fact.Admitted, fact.Reason);
        Assert.Equal([1, 2, 3, 4, 5, 6, 7, 8], fact.Columns);
    }

    [Fact]
    public void AJoinOfTwoSourcesWithoutKeysAndFewTextsGetsNoStore()
    {
        var filtered = new FilterRelation()
        {
            Input = Wide("plain", 3),
            Condition = Compare(FunctionsComparison.GreaterThan, Field(1), new StringLiteral() { Value = "a" })
        };
        var plan = Write(JoinedTo(filtered, "plain_d1"), 5);
        var (report, connectors, functions) = Analyze(plan);

        Assert.All(report.MidPlan, x => Assert.False(x.Admitted));
        Assert.Equal(0, report.Admitted);
        Assert.Empty(report.OwnStores());
        Assert.NotEmpty(LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true).OwnStores());
    }
}
