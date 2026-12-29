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
using FlowtideDotNet.Core.Engine.Distributed;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public async Task ACacheRefusalDisposesAlreadyBuiltSubstreams()
    {
        Plan MakePlan() => new Plan()
        {
            Relations =
            [
                new SubStreamRootRelation() { Name = "a", Input = Write(Wide("small", 0), 1).Relations[0] },
                new SubStreamRootRelation() { Name = "b", Input = Write(FourJoins(Wide("fact", 8)), 13).Relations[0] }
            ]
        };
        using var firstStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        using var secondStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        FlowtideBuilder? first = null;
        var builder = new DistributedStreamBuilder("distributed-failure-" + Guid.NewGuid().ToString("N"))
            .AddPlan(MakePlan, false)
            .AddConnectorManager((_, _) =>
            {
                var connectors = new ConnectorManager();
                connectors.AddSource(new RunnableSources());
                connectors.AddSink(new RunnableSinks());
                return connectors;
            })
            .WithStateOptionsFactory((_, name) => new StateManagerOptions()
            {
                PersistentStorage = name == "a" ? firstStorage : secondStorage,
                CachePageCount = name == "a" ? 10000 : 40,
                MinCachePageCount = name == "a" ? 10000 : 40
            })
            .ConfigureSubstream((name, child) =>
            {
                if (name == "a")
                {
                    first = child.WithOpenLineageHttp(new OpenLineageHttpOptions() { Url = "http://localhost:1" });
                }
            });

        try
        {
            var error = Assert.Throws<InvalidOperationException>(() => builder.Build());
            Assert.Contains("Set CachePageCount to", error.Message);
            var reporter = first!.OpenLineageReporterForTests;
            Assert.NotNull(reporter);
            Assert.True(reporter.ReportingTask.IsCompletedSuccessfully,
                "A failed distributed build must finish disposal of the already built substream's reporter.");
        }
        finally
        {
            if (first?.OpenLineageReporterForTests is { } reporter)
            {
                await reporter.DisposeAsync();
            }
        }
    }
}
