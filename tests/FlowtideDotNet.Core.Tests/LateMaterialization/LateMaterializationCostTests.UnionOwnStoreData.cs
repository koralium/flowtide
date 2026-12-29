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
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static Plan ComputedBesideNullRows()
    {
        return Write(JoinedTo(Union(FourJoins(ComputedFact()), Padding("helper", 12)), "d5"), 14);
    }

    private static DifferentialTable[] ComputedBesideNullRowsTables()
    {
        var tables = WideTables().ToList();
        var helper = new DifferentialTable("helper", 2);
        helper.Load([2L, "h2"], [5L, "h5"]);
        tables.Add(helper);
        var d5 = new DifferentialTable("d5", 1);
        d5.Load([1L], [2L], [3L], [4L], [5L]);
        tables.Add(d5);
        return tables.ToArray();
    }

    private static void SameRows(DifferentialPair pair)
    {
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        Assert.Empty(pair.Plain.Negative());
        Assert.Empty(pair.Hosted.Negative());
    }

    // A computed store's reference passes the union, same rows
    [Theory]
    [InlineData(LateMaterializationMode.Auto)]
    [InlineData(LateMaterializationMode.ForceOn)]
    public async Task AStoreAfterComputedColumnsBesideNullRowsGivesThePlainRows(LateMaterializationMode mode)
    {
        FlowtideBuilder? planned = null;
        await using var pair = DifferentialPair.Planned(ComputedBesideNullRows, ComputedBesideNullRowsTables, builder => planned ??= builder, null, mode);
        await pair.StartAsync();
        await pair.SettleBoth();
        SameRows(pair);
        Assert.Equal(6, pair.Plain.Result().Count);
        var graph = pair.Hosted.Stream.GetDiagnosticsGraph();
        Assert.Contains(graph.Nodes.Values, x => x.DisplayName == "Store data columns");
        if (mode == LateMaterializationMode.Auto)
        {
            // The project's own store passes, no place is proposed for it
            var report = planned!.LateMaterializationReport!;
            Assert.Contains(report.MidPlan, x => x.Admitted && x.Producer == nameof(ProjectRelation));
            Assert.Empty(report.Proposed);
        }
        // Nothing is read back in front of the union
        Assert.DoesNotContain(graph.Edges, x => graph.Nodes[x.Source].DisplayName == "Fetch required columns" && graph.Nodes[x.Target].DisplayName == "Set(UnionAll)");

        pair.Change(tables =>
        {
            tables["fact"].Upsert(WideRow(1, "changed"), WideRow(5, "v"));
            tables["fact"].Delete(4);
            tables["helper"].Upsert([4L, "h4"]);
            tables["helper"].Delete(2);
        });
        await pair.SettleBoth();
        SameRows(pair);

        await pair.RestartAsync();
        pair.Change(tables =>
        {
            tables["fact"].Upsert(WideRow(2, "again"), WideRow(4, "x"));
            tables["fact"].Delete(3);
            tables["helper"].Upsert([3L, "h3"]);
        });
        await pair.SettleBoth();
        SameRows(pair);
        Assert.Contains(pair.Hosted.Result(), x => x.Contains("again1!"));
    }
}
