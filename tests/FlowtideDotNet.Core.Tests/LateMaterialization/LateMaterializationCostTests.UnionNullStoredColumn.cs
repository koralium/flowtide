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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // A place with six texts and a null column
    private static Relation APlaceWithANullColumn(bool joined)
    {
        var place = new StoreDataColumnsRelation()
        {
            Input = new ProjectRelation()
            {
                Input = Wide("plain_a", 6, new StringType()),
                Expressions = [new CastExpression() { Expression = new NullLiteral(), Type = new StringType() }],
                Emit = [0, 1, 2, 3, 4, 5, 6, 7]
            }
        };
        return joined ? JoinedTo(place, "d0") : place;
    }

    // A column null in every input is not fetched
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void AColumnNullInEveryInputIsNotReadBeforeTheUnion(bool joined, bool forceOn)
    {
        var input = APlaceWithANullColumn(joined);
        var union = Union(input, Padding("helper", input.OutputLength - 1));
        var plan = Write(JoinedTo(union, "d"), union.OutputLength + 1);
        var (report, connectors, functions) = forceOn ? AnalyzeEveryPlace(plan) : Analyze(plan);
        if (forceOn)
        {
            LateMaterializationPass.Run(plan, connectors, functions, 1, null, report.OwnStores());
        }
        else
        {
            LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        }
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var stores = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Where(x => x.RowStore != null).ToList();
        Assert.NotEmpty(stores);
        var set = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<SetRelation>());
        Assert.False(FetchedBefore(set), string.Join(" ", stores.Select(x => x.RowStore!.Name + ":" + string.Join(",", x.RowStore!.StoredColumns))));
    }

    private static (LateMaterializationReport report, ConnectorManager connectors, FunctionsRegister functions) AnalyzeEveryPlace(Plan plan)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks(null));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);
        return (report, connectors, functions);
    }
}
