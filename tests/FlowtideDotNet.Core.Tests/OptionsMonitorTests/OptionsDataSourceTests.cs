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

using FlowtideDotNet.AcceptanceTests.Internal;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace FlowtideDotNet.Core.Tests.OptionsMonitorTests
{
    internal class TestOptions
    {
        public string? Name { get; set; }
        public string? Value { get; set; }
    }

    internal class OptionsDataTestStream : FlowtideTestStream
    {
        private readonly IOptionsMonitor<TestOptions> options;

        public OptionsDataTestStream(IOptionsMonitor<TestOptions> options, string testName) : base(testName)
        {
            this.options = options;
        }

        protected override void AddReadResolvers(IConnectorManager manager)
        {
            manager.AddOptionsSource<TestOptions>("testtable", options);
        }
    }

    public class OptionsDataSourceTests
    {
        [Fact]
        public async Task TestOptionSource()
        {
            Dictionary<string, string?> optionsDict = new Dictionary<string, string?>();
            optionsDict["config:name"] = "hello";
            var configBuilder = new ConfigurationBuilder()
                .AddInMemoryCollection(optionsDict);
            var config = configBuilder.Build();
            ServiceCollection services = new ServiceCollection();

            services.AddOptions<TestOptions>()
                .Bind(config.GetSection("config"));

            var provider = services.BuildServiceProvider();

            var options = provider.GetRequiredService<IOptionsMonitor<TestOptions>>();

            var stream = new OptionsDataTestStream(options, nameof(TestOptionSource));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT name FROM testtable
            ");

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { name = "hello" } });

            config["config:name"] = "hello2";
            config.Reload();

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { name = "hello2" } });
        }

        [Fact]
        public async Task StopCompletesWithoutOptionsChange()
        {
            Dictionary<string, string?> optionsDict = new Dictionary<string, string?>();
            optionsDict["config:name"] = "hello";
            var config = new ConfigurationBuilder()
                .AddInMemoryCollection(optionsDict)
                .Build();
            ServiceCollection services = new ServiceCollection();
            services.AddOptions<TestOptions>()
                .Bind(config.GetSection("config"));
            var provider = services.BuildServiceProvider();
            var options = provider.GetRequiredService<IOptionsMonitor<TestOptions>>();

            var stream = new OptionsDataTestStream(options, nameof(StopCompletesWithoutOptionsChange));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT name FROM testtable
            ");

            await stream.WaitForUpdate();
            stream.AssertCurrentDataEqual(new[] { new { name = "hello" } });

            // Delta task parked on the change wait
            await stream.StopStream().WaitAsync(TimeSpan.FromSeconds(30));

            await stream.StartStream();

            // Restarted run still picks up changes
            config["config:name"] = "hello2";
            config.Reload();

            await stream.WaitForUpdate();
            stream.AssertCurrentDataEqual(new[] { new { name = "hello2" } });

            await stream.DisposeAsync();
        }

        [Fact]
        public async Task FilteredSelectOfSecondColumnSurvivesLateMaterializationAnalysisAndLineage()
        {
            Dictionary<string, string?> optionsDict = new Dictionary<string, string?>()
            {
                ["config:name"] = "hello",
                ["config:value"] = "world"
            };
            var config = new ConfigurationBuilder()
                .AddInMemoryCollection(optionsDict)
                .Build();
            var services = new ServiceCollection();
            services.AddOptions<TestOptions>().Bind(config.GetSection("config"));
            var provider = services.BuildServiceProvider();
            var options = provider.GetRequiredService<IOptionsMonitor<TestOptions>>();

            var connectorManager = new ConnectorManager();
            connectorManager.AddOptionsSource<TestOptions>("testtable", options);
            connectorManager.AddSink(new NoopSinkFactory());

            var sqlPlanBuilder = new FlowtideDotNet.Substrait.Sql.SqlPlanBuilder();
            foreach (var tp in connectorManager.GetTableProviders())
            {
                sqlPlanBuilder.AddTableProvider(tp);
            }
            sqlPlanBuilder.Sql(@"
                CREATE TABLE output (value STRING);
                INSERT INTO output SELECT value FROM testtable WHERE name = 'hello';
            ");
            var plan = FlowtideDotNet.Core.Optimizer.PlanOptimizer.Optimize(sqlPlanBuilder.GetPlan());

            var storage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                {
                    FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                });
            var listener = new CaptureLineageListener();
            var builder = new FlowtideDotNet.Core.Engine.FlowtideBuilder("opt_q5")
                .AddPlan(plan, optimize: false)
                .AddConnectorManager(connectorManager)
                .AddLineageListener(listener)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions
                {
                    PersistentStorage = storage
                });

            var stream = builder.Build();
            Assert.Empty(builder.LateMaterializationReport!.Skipped);
            Assert.NotNull(listener.Lineage);
            await Task.CompletedTask;
        }

        [Fact]
        public async Task OptimizedPlanReorderingReadEmitOutputsColumnsInEmitOrder()
        {
            Dictionary<string, string?> optionsDict = new Dictionary<string, string?>()
            {
                ["config:name"] = "hello",
                ["config:value"] = "world"
            };
            var config = new ConfigurationBuilder()
                .AddInMemoryCollection(optionsDict)
                .Build();
            var services = new ServiceCollection();
            services.AddOptions<TestOptions>().Bind(config.GetSection("config"));
            var provider = services.BuildServiceProvider();
            var options = provider.GetRequiredService<IOptionsMonitor<TestOptions>>();

            var firstBatch = new TaskCompletionSource<string[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            var connectorManager = new ConnectorManager();
            connectorManager.AddOptionsSource<TestOptions>("testtable", options);
            connectorManager.AddSink(new NoopSinkFactory(firstBatch));

            var plan = new FlowtideDotNet.Substrait.Plan()
            {
                Relations =
                [
                    new FlowtideDotNet.Substrait.Relations.WriteRelation()
                    {
                        NamedObject = new FlowtideDotNet.Substrait.Type.NamedTable() { Names = ["output"] },
                        TableSchema = new FlowtideDotNet.Substrait.Type.NamedStruct()
                        {
                            Names = ["val", "nam"],
                            Struct = new FlowtideDotNet.Substrait.Type.Struct()
                            {
                                Types = [new FlowtideDotNet.Substrait.Type.StringType(), new FlowtideDotNet.Substrait.Type.StringType()]
                            }
                        },
                        Input = new FlowtideDotNet.Substrait.Relations.ReadRelation()
                        {
                            NamedTable = new FlowtideDotNet.Substrait.Type.NamedTable() { Names = ["testtable"] },
                            BaseSchema = new FlowtideDotNet.Substrait.Type.NamedStruct()
                            {
                                Names = ["Name", "Value"],
                                Struct = new FlowtideDotNet.Substrait.Type.Struct()
                                {
                                    Types = [new FlowtideDotNet.Substrait.Type.StringType(), new FlowtideDotNet.Substrait.Type.StringType()]
                                }
                            },
                            Emit = [1, 0]
                        }
                    }
                ]
            };

            var built = new FlowtideDotNet.Core.Engine.FlowtideBuilder("opt_reord")
                .AddPlan(plan, optimize: true)
                .AddConnectorManager(connectorManager)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions()
                {
                    PersistentStorage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                        new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                        {
                            FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                        }),
                    TemporaryStorageOptions = new FlowtideDotNet.Storage.FileCacheOptions() { DirectoryPath = "./data/tempFiles/opt_reord/tmp" }
                })
                .Build();

            await built.StartAsync();

            Assert.Equal(new[] { "world", "hello" }, await firstBatch.Task.WaitAsync(TimeSpan.FromSeconds(30)));
        }

        private sealed class CaptureLineageListener : FlowtideDotNet.Core.Lineage.Internal.IStreamLineageListener
        {
            public bool IncludeConnectorSchema => true;
            public FlowtideDotNet.Core.Lineage.Internal.Models.StreamLineage? Lineage { get; private set; }
            public void OnStreamBuilt(FlowtideDotNet.Core.Lineage.Internal.Models.StreamLineage lineage, string streamName) => Lineage = lineage;
        }

        private sealed class NoopSinkFactory : FlowtideDotNet.Core.Connectors.RegexConnectorSinkFactory
        {
            private readonly TaskCompletionSource<string[]>? _batches;
            public NoopSinkFactory(TaskCompletionSource<string[]>? batches = null) : base("*") => _batches = batches;
            public override FlowtideDotNet.Base.Vertices.IStreamEgressVertex CreateSink(
                FlowtideDotNet.Substrait.Relations.WriteRelation writeRelation,
                FlowtideDotNet.Core.Compute.IFunctionsRegister functionsRegister,
                System.Threading.Tasks.Dataflow.ExecutionDataflowBlockOptions dataflowBlockOptions)
                => new NoopSink(dataflowBlockOptions, _batches);
            public override FlowtideDotNet.Core.Lineage.TableLineageMetadata GetLineageMetadata(
                FlowtideDotNet.Substrait.Relations.WriteRelation writeRelation,
                bool includeSchema)
                => new("test", writeRelation.NamedObject.DotSeperated, writeRelation.TableSchema);
        }

        private sealed class NoopSink : FlowtideDotNet.Core.Operators.Write.WriteBaseOperator
        {
            private readonly TaskCompletionSource<string[]>? _batches;
            public NoopSink(System.Threading.Tasks.Dataflow.ExecutionDataflowBlockOptions opt, TaskCompletionSource<string[]>? batches) : base(opt) => _batches = batches;
            public override string DisplayName => "NoopSink";
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(long restoreTime, FlowtideDotNet.Storage.StateManager.IStateManagerClient stateManagerClient) => Task.CompletedTask;
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task OnRecieve(FlowtideDotNet.Core.StreamEventBatch msg, long time)
            {
                if (_batches != null && msg.Data.Count > 0)
                {
                    var cols = new string[msg.Data.EventBatchData.Columns.Count];
                    for (int i = 0; i < cols.Length; i++)
                    {
                        cols[i] = msg.Data.EventBatchData.Columns[i].GetValueAt(0, default).AsString.ToString();
                    }
                    _batches.TrySetResult(cols);
                }
                return Task.CompletedTask;
            }
        }
    }
}
