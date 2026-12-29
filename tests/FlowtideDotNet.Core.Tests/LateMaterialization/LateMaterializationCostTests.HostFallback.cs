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
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AStoreItsSourceCannotHostIsBuiltBesideTheSourcesRowStore()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        // Six texts: three grouped, three only go to the sink
        var plan = FlowtideDotNet.Core.Optimizer.ReadMerge.ReadMergeOptimizer.Optimize(GroupedLookup("lookup", 6), connectors);
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1);
        Assert.Equal([true], report.HostedAt);
        LateMaterializationPass.Place(plan, report);
        // The key column asked for: the source refuses that
        var asked = report.ContentStores().ToDictionary(x => x.Key, x => new List<int>() { 0 }, (IEqualityComparer<Relation>)ReferenceEqualityComparer.Instance);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions, report.GroupKeys, report.Narrowed(), asked);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);

        var read = ReadOf(plan, "lookup");
        Assert.Null(read.ContentStore);
        Assert.Equal([4, 5, 6], read.RowStore!.StoredColumns);
        // The grouped texts still get a store behind the read
        var own = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>());
        Assert.Equal([1, 2, 3], own.RowStore!.StoredColumns);
    }
}
