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
    // The lookup's rows beside sums by its first three texts
    private static Plan GroupedLookup(string lookup, int texts)
    {
        MergeJoinRelation Joined() => new MergeJoinRelation()
        {
            Left = Marked(Wide("fact", 1, new Int64Type())),
            Right = Wide(lookup, texts, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(1)],
            RightKeys = [Field(2)]
        };
        var emit = new List<int>() { 0 };
        emit.AddRange(Enumerable.Range(3, texts));
        var rows = new ProjectRelation() { Expressions = [], Input = Joined(), Emit = emit };
        var sums = new AggregateRelation()
        {
            Input = Joined(),
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1), Field(3), Field(4), Field(5)] }],
            Measures = [new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(0)] } }]
        };
        // The texts that are not grouped are null beside the sums
        var padded = new ProjectRelation()
        {
            Expressions = Enumerable.Range(0, texts - 3).Select(x => (Expression)new FlowtideDotNet.Substrait.Expressions.Literals.NullLiteral()).ToList(),
            Input = sums,
            Emit = new List<int>() { 0, 1, 2, 3 }.Concat(Enumerable.Range(5, texts - 3)).ToList()
        };
        return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, padded] }, texts + 1);
    }

    private static (Plan Plan, LateMaterializationReport Report, ConnectorManager Connectors, FunctionsRegister Functions) DecidedAndRewritten(Plan plan)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        plan = FlowtideDotNet.Core.Optimizer.ReadMerge.ReadMergeOptimizer.Optimize(plan, connectors);
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1);
        LateMaterializationPass.Place(plan, report);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions, report.GroupKeys, report.Narrowed(), report.ContentStores());
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        return (plan, report, connectors, functions);
    }

    private static ReadRelation ReadOf(Plan plan, string table)
    {
        return RowStorePlaces.Walk(plan.Relations).OfType<ReadRelation>().Single(x => x.NamedTable.DotSeperated == table);
    }

    [Fact]
    public void ASourceWithAKeyHostsTheStoreOfItsGroupedColumns()
    {
        var (plan, report, _, _) = DecidedAndRewritten(GroupedLookup("lookup", 3));

        Assert.Equal([true], report.HostedAt);
        Assert.Empty(report.Without);
        var read = ReadOf(plan, "lookup");
        Assert.NotNull(read.ContentStore);
        Assert.Equal([1, 2, 3], read.ContentStore.StoredColumns);
        // Nothing else is wide: no row store beside it
        Assert.Null(read.RowStore);
        // No store of the stream's own is built for it
        Assert.DoesNotContain(RowStorePlaces.Walk(plan.Relations), x => x is StoreDataColumnsRelation);
        var sums = RowStorePlaces.Walk(plan.Relations).OfType<AggregateRelation>().Single();
        Assert.IsNotType<FetchRequiredColumnsRelation>(sums.Input);
        Assert.Equal("true", sums.Hint.Optimizations.Properties[LateMaterializationHints.GroupsOnReference]);
    }

    [Fact]
    public void TheTablesOtherTextsStayInItsRowStore()
    {
        // Six texts: three are grouped, three only go to the sink
        var (plan, report, _, _) = DecidedAndRewritten(GroupedLookup("lookup", 6));

        Assert.Equal([true], report.HostedAt);
        var read = ReadOf(plan, "lookup");
        Assert.Equal([1, 2, 3], read.ContentStore!.StoredColumns);
        Assert.Equal([4, 5, 6], read.RowStore!.StoredColumns);
        // k, the content reference, the row reference
        Assert.Equal(3, read.OutputLength);
        Assert.True(Of(report, "lookup").Admitted);
    }

    [Fact]
    public void ASourceThatCannotHoldAStoreGetsOneOfTheStreamsOwn()
    {
        var (plan, report, _, _) = DecidedAndRewritten(GroupedLookup("plain_lookup", 3));

        Assert.Equal([false], report.HostedAt);
        var read = ReadOf(plan, "plain_lookup");
        Assert.Null(read.ContentStore);
        Assert.Null(read.RowStore);
        var own = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>());
        Assert.Same(read, own.Input);
        Assert.Single(report.GroupKeys);
    }

    [Theory]
    [InlineData(3)]
    [InlineData(6)]
    public void ASourceOfRowsThatAreOnlyAddedHostsItToo(int texts)
    {
        bool hosted = true;
        var (plan, report, _, _) = DecidedAndRewritten(GroupedLookup("log_lookup", texts));

        Assert.Equal([hosted], report.HostedAt);
        var read = ReadOf(plan, "log_lookup");
        Assert.Equal(hosted, read.ContentStore != null);
        // The row store only when other texts are wide
        Assert.Equal(texts == 6, read.RowStore != null);
        Assert.DoesNotContain(RowStorePlaces.Walk(plan.Relations), x => x is StoreDataColumnsRelation);
        Assert.Single(report.GroupKeys);
    }

    [Fact]
    public void ACopyOfThePlanIsDecidedAlike()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var plan = FlowtideDotNet.Core.Optimizer.ReadMerge.ReadMergeOptimizer.Optimize(GroupedLookup("lookup", 6), connectors);
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1);

        var copy = new SubstraitDeserializer().Deserialize(SubstraitSerializer.Serialize(plan));
        var replay = LateMaterializationPass.Decide(copy, connectors, functions, 1, report);
        Assert.Equal(report.ToString(), replay.ToString());
        Assert.Equal(report.HostedAt, replay.HostedAt);
        Assert.Equal(report.ContentStores().Values.Single(), replay.ContentStores().Values.Single());
        LateMaterializationPass.Place(copy, replay);
        LateMaterializationPass.Run(copy, connectors, functions, 1, replay.Selection(), replay.OwnStores(), replay.Unions, replay.GroupKeys, replay.Narrowed(), replay.ContentStores());
        RowStorePlaces.Remove(copy.Relations);
        RowReferencePlanValidator.Validate(copy.Relations, functions, 1);
        Assert.NotNull(ReadOf(copy, "lookup").ContentStore);
    }

    [Fact]
    public void AStoreItsSourceCannotHostIsBuiltBehindIt()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var plan = FlowtideDotNet.Core.Optimizer.ReadMerge.ReadMergeOptimizer.Optimize(GroupedLookup("lookup", 3), connectors);
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1);
        Assert.Equal([true], report.HostedAt);
        LateMaterializationPass.Place(plan, report);
        // The key column asked for: the source refuses that
        var asked = report.ContentStores().ToDictionary(x => x.Key, x => new List<int>() { 0 }, (IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions, report.GroupKeys, report.Narrowed(), asked);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        Assert.Null(ReadOf(plan, "lookup").ContentStore);
        var own = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>());
        Assert.Equal([1, 2, 3], own.RowStore!.StoredColumns);
    }
}
