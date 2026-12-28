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
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Tests.LineageTests;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Substrait.Relations;
using Microsoft.Extensions.Logging;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public async Task AnUnserializablePlanLogsWhyAutoPlacedNoStores()
    {
        var plan = Write(FourJoins(Wide("fact", 8)), 13);
        plan.Relations[0] = new RootRelation()
        {
            Input = plan.Relations[0],
            Names = Enumerable.Range(0, 13).Select(i => "c" + i).ToList(),
            Emit = Enumerable.Range(0, 13).ToList()
        };
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        using var logs = new ListLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(logging => logging.SetMinimumLevel(LogLevel.Trace).AddProvider(logs));
        var builder = WithSettings(plan, new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Auto }, storage)
            .WithLoggerFactory(loggerFactory);

        await using var stream = builder.Build();

        Assert.False(RowStoreHostCollector.UsesRowStores(plan.Relations));
        var reason = builder.LateMaterializationReport!.Skipped;
        Assert.Contains("cannot be serialized", reason);
        Assert.Contains(logs.Entries, entry =>
            entry.Category == "FlowtideDotNet.Core.LateMaterialization" &&
            entry.Level == LogLevel.Trace &&
            entry.Message.Contains(reason));
    }
}
