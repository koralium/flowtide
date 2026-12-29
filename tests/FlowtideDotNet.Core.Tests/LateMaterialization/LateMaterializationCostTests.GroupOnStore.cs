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
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // fact: k, c0. lookup: k, then three texts
    private static MergeJoinRelation GrowingFactWithLookup()
    {
        return new MergeJoinRelation()
        {
            Left = Marked(Wide("fact", 1, new Int64Type())),
            Right = Wide("lookup", 3, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(1)],
            RightKeys = [Field(2)]
        };
    }

    private static AggregateRelation SumBy(params int[] fields)
    {
        return new AggregateRelation()
        {
            Input = GrowingFactWithLookup(),
            Groupings = [new AggregateGrouping() { GroupingExpressions = fields.Select(x => (Expression)Field(x)).ToList() }],
            Measures = [new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(0)] } }]
        };
    }

    // The fact's rows with the lookup's texts, beside sums of them
    private static Plan RowsBeside(params AggregateRelation[] sums)
    {
        return RowsBeside([0, 3, 4, 5, 1], sums);
    }

    private static Plan RowsBeside(List<int> emit, params AggregateRelation[] sums)
    {
        var rows = new ProjectRelation() { Expressions = [], Input = GrowingFactWithLookup(), Emit = emit };
        var inputs = new List<Relation>() { rows };
        inputs.AddRange(sums);
        return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = inputs }, 5);
    }

    private static LateMaterializationReport Decided(Plan plan, int parallelism = 1, int sinkKey = 0)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([sinkKey]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        // One read per table, as the optimizer leaves a plan
        plan = FlowtideDotNet.Core.Optimizer.ReadMerge.ReadMergeOptimizer.Optimize(plan, connectors);
        return LateMaterializationPass.Decide(plan, connectors, functions, parallelism);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AStoreOnTheLookupsRowsHoldsWhatTheAggregateGroupsBy(bool keyGrouped)
    {
        // With or without the fact's key column: equal texts, one reference
        var sums = keyGrouped ? SumBy(1, 3, 4, 5) : SumBy(3, 4, 5);
        if (!keyGrouped)
        {
            // Five columns as the rows have
            sums = new AggregateRelation() { Input = sums.Input, Groupings = sums.Groupings, Measures = [sums.Measures![0], sums.Measures[0]] };
        }
        // The texts stand where the sums have them
        var report = keyGrouped ? Decided(RowsBeside(sums)) : Decided(RowsBeside([3, 4, 5, 0, 1], sums), sinkKey: 3);

        var place = Assert.Single(report.Proposed);
        Assert.Equal("lookup", Assert.IsType<ReadRelation>(place.Target).NamedTable.DotSeperated);
        Assert.Equal([1, 2, 3], Assert.Single(report.NarrowAt));
        // The source hosts it and keeps its row store
        Assert.Empty(report.Without);
        Assert.Equal([true], report.HostedAt);
        Assert.Equal([1, 2, 3], Assert.Single(report.ContentStores()).Value);
        Assert.Single(report.GroupKeys);
        var own = Assert.Single(report.MidPlan, x => x.Admitted);
        Assert.Equal(3, own.Columns);
    }

    [Fact]
    public void WithoutATrialBudgetNoStoreOfItsOwnIsTried()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var plan = FlowtideDotNet.Core.Optimizer.ReadMerge.ReadMergeOptimizer.Optimize(RowsBeside(SumBy(1, 3, 4, 5)), connectors);

        var none = LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: 0);
        Assert.Empty(none.Proposed);
        Assert.Empty(none.GroupKeys);

        // The same plan with the default budget gets its store
        Assert.Single(LateMaterializationPass.Decide(plan, connectors, functions, 1).Proposed);
        Assert.Throws<ArgumentOutOfRangeException>(() => LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: -1));
        Assert.Throws<ArgumentOutOfRangeException>(() => new FlowtideDotNet.Core.Optimizer.PlanOptimizerSettings() { LateMaterializationTrialBudget = -1 });
        Assert.Equal(LateMaterializationPass.DefaultTrialBudget, new FlowtideDotNet.Core.Optimizer.PlanOptimizerSettings().LateMaterializationTrialBudget);
    }

    [Fact]
    public void TheStoreHoldsOnlyTheGroupedColumnsOfTheTable()
    {
        // c2 goes to the sink, not grouped
        var sums = SumBy(1, 3, 4);
        sums.Measures!.Add(sums.Measures[0]);
        var report = Decided(RowsBeside(sums));

        Assert.Equal([1, 2], Assert.Single(report.NarrowAt));
        Assert.Single(report.GroupKeys);
    }

    [Fact]
    public void TwoAggregatesShareAStoreOfWhatBothGroupBy()
    {
        var narrow = SumBy(1, 3, 4);
        narrow.Measures!.Add(narrow.Measures[0]);
        var report = Decided(RowsBeside(SumBy(1, 3, 4, 5), narrow));

        // c0 and c1: c2 is a value to the other
        Assert.Equal([1, 2], Assert.Single(report.NarrowAt));
        Assert.Equal(2, report.GroupKeys.Count);
    }

    [Fact]
    public void WithoutAnAggregateTheTableKeepsItsOwnStore()
    {
        var report = Decided(RowsBeside());

        Assert.Empty(report.Proposed);
        Assert.Empty(report.GroupKeys);
        Assert.True(Of(report, "lookup").Admitted);
    }

    [Fact]
    public void WithBuilderParallelismNoAggregateGroupsOnAReference()
    {
        var report = Decided(RowsBeside(SumBy(1, 3, 4, 5)), parallelism: 2);

        Assert.Empty(report.GroupKeys);
    }

    [Fact]
    public void SeveralGroupingSetsAreGroupedOnValues()
    {
        var sums = SumBy(1, 3, 4, 5);
        sums.Groupings!.Add(new AggregateGrouping() { GroupingExpressions = [Field(1)] });
        var report = Decided(Write(sums, sums.OutputLength));

        Assert.Empty(report.GroupKeys);
    }

    [Fact]
    public void ASelfJoinOverOnePlaceReadsItsGroupedColumns()
    {
        ScalarFunction Tag(int field) => new ScalarFunction()
        {
            ExtensionUrn = FunctionsString.Urn,
            ExtensionName = FunctionsString.Concat,
            Arguments = [Field(field), new FlowtideDotNet.Substrait.Expressions.Literals.StringLiteral() { Value = "!" }]
        };
        var project = new ProjectRelation()
        {
            Input = Wide("d", 2, new StringType()),
            Expressions = [Tag(1), Tag(2)],
            Emit = [0, 3, 4]
        };
        var place = new StoreDataColumnsRelation() { Input = project };
        var self = new MergeJoinRelation()
        {
            Left = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 },
            Right = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 },
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)]
        };
        // One stored column of each side
        var sums = new AggregateRelation()
        {
            Input = self,
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1), Field(5)] }],
            Measures = [new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(0)] } }],
            Emit = [2, 0, 1]
        };
        var write = Write(sums, 3).Relations[0];
        var plan = new Plan() { Relations = [place, write] };

        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);

        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);
        LateMaterializationPass.Run(plan, connectors, functions, 1, null, report.OwnStores(), null, report.GroupKeys);

        // Neither reference has every stored column grouped
        Assert.IsType<FetchRequiredColumnsRelation>(sums.Input);
    }

    [Fact]
    public void NestedOwnStoreInPlannedGroupKeysFetchesInsteadOfCrashing()
    {
        ScalarFunction Tag(int field) => new ScalarFunction()
        {
            ExtensionUrn = FunctionsString.Urn,
            ExtensionName = FunctionsString.Concat,
            Arguments = [Field(field), new FlowtideDotNet.Substrait.Expressions.Literals.StringLiteral() { Value = "!" }]
        };
        var project = new ProjectRelation()
        {
            Input = Wide("d", 3, new StringType()),
            Expressions = [Tag(1), Tag(2), Tag(3)],
            Emit = [0, 4, 5, 6]
        };
        var inner = new StoreDataColumnsRelation() { Input = project };
        var outer = new StoreDataColumnsRelation() { Input = inner };
        var sums = new AggregateRelation()
        {
            Input = outer,
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1), Field(2)] }],
            Measures = [new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(0)] } }],
            Emit = [2, 0, 1]
        };
        var plan = Write(sums, 3);

        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);

        var own = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance)
        {
            [inner] = [1, 2],
            [outer] = [3]
        };
        var groupKeys = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance)
        {
            [sums] = [0, 1]
        };
        LateMaterializationPass.Run(plan, connectors, functions, 1, null, own, null, groupKeys);

        Assert.IsType<FetchRequiredColumnsRelation>(sums.Input);
        RowReferencePlanValidator.Validate(plan.Relations, functions);
    }

    [Fact]
    public void MeasureReadingGroupedColumnDirectlyOverOwnStoreIsNotInGroupKeys()
    {
        ScalarFunction Tag(int field) => new ScalarFunction()
        {
            ExtensionUrn = FunctionsString.Urn,
            ExtensionName = FunctionsString.Concat,
            Arguments = [Field(field), new FlowtideDotNet.Substrait.Expressions.Literals.StringLiteral() { Value = "!" }]
        };
        var project = new ProjectRelation()
        {
            Input = Wide("d", 2, new StringType()),
            Expressions = [Tag(1), Tag(2)],
            Emit = [0, 3, 4]
        };
        var place = new StoreDataColumnsRelation() { Input = project };
        var sums = new AggregateRelation()
        {
            Input = place,
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1), Field(2)] }],
            Measures = [new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsAggregateGeneric.Urn, ExtensionName = FunctionsAggregateGeneric.Count, Arguments = [Field(2)] } }],
            Emit = [2, 0, 1]
        };
        var plan = Write(sums, 3);

        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);

        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);
        Assert.Empty(report.GroupKeys);
    }
}
