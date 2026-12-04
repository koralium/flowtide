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
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(6, 1, false)]
    [InlineData(7, 1, true)]
    [InlineData(7, 8, true)]
    [InlineData(7, 9, false)]
    [InlineData(7, 128, false)]
    [InlineData(7, int.MaxValue, false)]
    public async Task NarrowStoresRespectTheMinimumAcrossChangesAndRestart(int payload, int minimum, bool admitted)
    {
        Plan MakePlan() => Write(Wide("fact", payload, new Int64Type()), payload + 1);
        object?[] MakeRow(long key, long offset) => Enumerable.Range(0, payload + 1)
            .Select(i => (object?)(i == 0 ? key : offset + i)).ToArray();
        DifferentialTable[] MakeTables()
        {
            var table = new DifferentialTable("fact", payload + 1);
            table.Load(MakeRow(1, 10), MakeRow(2, 20));
            return [table];
        }

        var builders = new List<FlowtideBuilder>();
        var plans = new List<Plan>();
        await using var pair = DifferentialPair.Planned(
            () => { var plan = MakePlan(); plans.Add(plan); return plan; },
            MakeTables,
            builder => { builder.SetLateMaterializationMinimumSaving(minimum); builders.Add(builder); },
            () => new DifferentialDestination(), LateMaterializationMode.Auto);

        async Task Compare()
        {
            await pair.SettleBoth();
            Assert.NotEmpty(pair.Plain.Result());
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            pair.AssertNoFailures();
        }

        await pair.StartAsync();
        await Compare();
        var report = builders[0].LateMaterializationReport!;
        Assert.Empty(report.Skipped);
        var candidate = Assert.Single(report.Hosts);
        Assert.Equal(payload * 8 - 48, candidate.Net);
        Assert.Equal(admitted, candidate.Admitted);
        Assert.Equal(admitted, RowStoreHostCollector.UsesRowStores(plans[0].Relations));

        pair.Change(tables => tables["fact"].Upsert(MakeRow(1, 100), MakeRow(3, 30)));
        await Compare();
        pair.Change(tables => tables["fact"].Delete(2));
        await Compare();
        await pair.RestartAsync();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        Assert.Equal(admitted, RowStoreHostCollector.UsesRowStores(plans[2].Relations));
        pair.Change(tables => tables["fact"].Upsert(MakeRow(3, 300)));
        await Compare();
    }
}
