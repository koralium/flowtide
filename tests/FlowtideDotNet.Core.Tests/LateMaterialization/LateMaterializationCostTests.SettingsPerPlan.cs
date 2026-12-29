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
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public async Task APlanAddedWithoutSettingsIsNotDecidedWithAnEarlierPlansSettings()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var plan = Write(FourJoins(Wide("fact", 8)), 13);
        // The first plan's Off must not reach the second
        var builder = WithSettings(Write(FourJoins(Wide("fact", 8)), 13), new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off }, storage)
            .AddPlan(plan, false);

        await using var stream = builder.Build();

        Assert.NotNull(builder.LateMaterializationReport);
        Assert.True(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Fact]
    public async Task ADistributedStreamDecidesItsSubstreamsWithTheSettingsGivenWithItsPlan()
    {
        var directory = Path.Combine(Path.GetTempPath(), "lm-distributed-off-" + Guid.NewGuid().ToString("N"));
        var builders = new List<FlowtideBuilder>();
        var storages = new List<FileCachePersistentStorage>();
        try
        {
            // Off given with the plan, on a storage without row stores
            var settings = new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off };
            var distributed = new DistributedStreamBuilder("lm-distributed-off")
                .AddPlan(() => Write(FourJoins(Wide("fact", 8)), 13), false, settings)
                .AddConnectorManager((_, _) =>
                {
                    var connectors = new ConnectorManager();
                    connectors.AddSource(new RunnableSources());
                    connectors.AddSink(new RunnableSinks());
                    return connectors;
                })
                .WithStateOptionsFactory((_, substream) =>
                {
                    var storage = new FileCachePersistentStorage(new FlowtideDotNet.Storage.FileCacheOptions() { DirectoryPath = Path.Combine(directory, substream) });
                    storages.Add(storage);
                    return new StateManagerOptions() { PersistentStorage = storage };
                })
                .ConfigureSubstream((_, builder) => builders.Add(builder));
            // The stream keeps the settings it was given
            settings.LateMaterialization = LateMaterializationMode.Auto;

            Exception? error = null;
            try
            {
                await using var stream = distributed.Build();
            }
            catch (InvalidOperationException e)
            {
                error = e;
            }

            // The refusal would tell the user to set what they set
            Assert.Null(error);
            Assert.NotEmpty(builders);
            Assert.All(builders, x => Assert.Null(x.LateMaterializationReport));
        }
        finally
        {
            foreach (var storage in storages)
            {
                storage.Dispose();
            }
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    [Fact]
    public async Task ADistributedStreamLeavesTheSettingsItWasGivenAsTheyWere()
    {
        var settings = new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off };
        var storages = new List<ReservoirPersistentStorage>();
        try
        {
            var distributed = new DistributedStreamBuilder("lm-distributed-copy")
                .AddPlan(SqlJoin, true, settings)
                .DistributeAutomatically(2)
                .AddConnectorManager((_, _) =>
                {
                    var connectors = new ConnectorManager();
                    connectors.AddSource(new RunnableSources());
                    connectors.AddSink(new RunnableSinks());
                    return connectors;
                })
                .WithStateOptionsFactory((_, _) =>
                {
                    var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
                    storages.Add(storage);
                    return new StateManagerOptions() { PersistentStorage = storage };
                });

            await using var stream = distributed.Build();

            // The distribution is written into a copy
            Assert.Null(settings.DistributedPlanOptions);
            Assert.Equal(2, storages.Count);
        }
        finally
        {
            foreach (var storage in storages)
            {
                storage.Dispose();
            }
        }
    }
}
