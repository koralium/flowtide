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
    [Fact]
    public void TheRewriteChecksEachReferenceOfASelfJoinOnItsOwn()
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
        var sums = new AggregateRelation()
        {
            Input = self,
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1), Field(5)] }],
            Measures = [new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(0)] } }],
            Emit = [2, 0, 1]
        };
        var plan = new Plan() { Relations = [place, Write(sums, 3).Relations[0]] };
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);

        // Planned anyway: the rewrite alone must refuse it
        var planned = new Dictionary<Relation, List<int>>(ReferenceEqualityComparer.Instance) { [sums] = [0, 1] };
        LateMaterializationPass.Run(plan, connectors, functions, 1, null, report.OwnStores(), null, planned);

        // One column of each side's store: both are read back
        Assert.IsType<FetchRequiredColumnsRelation>(sums.Input);
        Assert.False(sums.Hint.Optimizations.Properties.ContainsKey(LateMaterializationHints.GroupsOnReference));
    }

    [Fact]
    public void AnAggregateThatGroupsOnAReferenceIsMarkedForTheOperator()
    {
        var onReference = SumBy(1, 3, 4, 5);
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var plan = FlowtideDotNet.Core.Optimizer.ReadMerge.ReadMergeOptimizer.Optimize(RowsBeside(onReference), connectors);
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1);
        Assert.Single(report.GroupKeys);

        LateMaterializationPass.Place(plan, report);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions, report.GroupKeys, report.Narrowed(), report.ContentStores());

        // The check at build marks it, hints or not
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var aggregates = RowStorePlaces.Walk(plan.Relations).OfType<AggregateRelation>().ToList();
        var marked = Assert.Single(aggregates);
        Assert.Equal("true", marked.Hint.Optimizations.Properties[LateMaterializationHints.GroupsOnReference]);
        Assert.IsNotType<FetchRequiredColumnsRelation>(marked.Input);
    }
}
