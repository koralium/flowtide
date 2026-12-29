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

using FlowtideDotNet.Base;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.DependencyInjection;
using Stowage;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace FlowtideDotNet.Connector.Files.Tests
{
    public class XmlSourceTests
    {
        [Fact]
        public async Task TestXmlSource()
        {
            var schema = File.ReadAllText("testschema.xsd");

            XmlTestStream stream = new XmlTestStream("testxmlsource", new XmlFileOptions()
            {
                ElementName = "shiporder",
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, state) =>
                {
                    return Task.FromResult<IEnumerable<string>>(new List<string>() { "test.xml" });
                },
                XmlSchema = schema,
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("my_col", new StringType(), (fileName, batchNumber, state) =>
                    {
                        return new StringValue("hello");
                    })
                }
            });

            await stream.StartStream(@"
                INSERT INTO output
                SELECT * FROM test
            ");

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[]
            {
                new {
                    orderperson = "John Smith",
                    shipto = new
                    {
                        name = "Ola Nordmann",
                        address = "Langgt 23",
                        city = "4000 Stavanger",
                        country = "Norway"
                    },
                    item = new[] {
                        new
                        {
                            title = "Empire Burlesque",
                            note = (string?)"Special Edition",
                            quantity = 1,
                            price = 10.90m,
                        },
                        new
                        {
                            title = "Hide your heart",
                            note = default(string),
                            quantity = 1,
                            price = 9.90m
                        }
                    },
                    orderid = "889923",
                    my_col = "hello"
                },
                new {
                    orderperson = "John Smit",
                    shipto = new
                    {
                        name = "Ola Nordman",
                        address = "Langgt 23",
                        city = "4000 Stavanger",
                        country = "Sweden"
                    },
                    item = new[] {
                        new
                        {
                            title = "Empire Burlesque",
                            note = (string?)"Special Edition",
                            quantity = 1,
                            price = 10.90m,
                        },
                        new
                        {
                            title = "Hide your heart",
                            note = default(string),
                            quantity = 1,
                            price = 9.90m,
                        }
                    },
                    orderid = "889924",
                    my_col = "hello"
                }

            });
        }

        private static XmlTestStream Orders(string name)
        {
            return new XmlTestStream(name, new XmlFileOptions()
            {
                ElementName = "shiporder",
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, state) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.xml" }),
                XmlSchema = File.ReadAllText("testschema.xsd"),
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("my_col", new StringType(), (fileName, batchNumber, state) => new StringValue("hello"))
                }
            });
        }

        [Fact]
        public async Task AnExtraColumnCanBeSelectedBeforeAnElementColumn()
        {
            var stream = Orders(nameof(AnExtraColumnCanBeSelectedBeforeAnElementColumn));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT my_col, orderperson FROM test
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[]
            {
                new { my_col = "hello", orderperson = "John Smith" },
                new { my_col = "hello", orderperson = "John Smit" }
            });
        }

        [Fact]
        public async Task AnElementColumnCanBeSelectedAlone()
        {
            var stream = Orders(nameof(AnElementColumnCanBeSelectedAlone));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT orderperson FROM test
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { orderperson = "John Smith" }, new { orderperson = "John Smit" } });
        }

        [Fact]
        public async Task AFilterOnAColumnThatIsNotSelectedKeepsTheSelection()
        {
            var stream = Orders("Xml" + nameof(AFilterOnAColumnThatIsNotSelectedKeepsTheSelection));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT my_col FROM test WHERE orderperson = 'John Smith'
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { my_col = "hello" } });
        }

        [Fact]
        public async Task AnExtraColumnEmittedTwiceOnAReadPopulatesBothColumns()
        {
            var connectorManager = new FlowtideDotNet.Core.ConnectorManager();
            connectorManager.AddXmlFileSource("test", new XmlFileOptions()
            {
                ElementName = "shiporder",
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, state) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.xml" }),
                XmlSchema = File.ReadAllText("testschema.xsd"),
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("my_col", new StringType(), (fileName, batchNumber, state) => new StringValue("hello"))
                }
            });
            var firstBatch = new TaskCompletionSource<(int, int, int)>(TaskCreationOptions.RunContinuationsAsynchronously);
            connectorManager.AddSink(new BatchShapeSinkFactory(firstBatch));

            var plan = new FlowtideDotNet.Substrait.Plan()
            {
                Relations =
                [
                    new FlowtideDotNet.Substrait.Relations.WriteRelation()
                    {
                        NamedObject = new FlowtideDotNet.Substrait.Type.NamedTable() { Names = ["output"] },
                        TableSchema = new NamedStruct()
                        {
                            Names = ["c1", "c2"],
                            Struct = new Struct() { Types = [new StringType(), new StringType()] }
                        },
                        Input = new FlowtideDotNet.Substrait.Relations.ReadRelation()
                        {
                            NamedTable = new FlowtideDotNet.Substrait.Type.NamedTable() { Names = ["test"] },
                            BaseSchema = new NamedStruct()
                            {
                                Names = ["my_col"],
                                Struct = new Struct() { Types = [new StringType()] }
                            },
                            Emit = [0, 0]
                        }
                    }
                ]
            };

            await using var stream = new FlowtideDotNet.Core.Engine.FlowtideBuilder("xml_dup_extra")
                .AddPlan(plan, optimize: true)
                .AddConnectorManager(connectorManager)
                .WithStateOptions(new FlowtideDotNet.Storage.StateManager.StateManagerOptions()
                {
                    PersistentStorage = new FlowtideDotNet.Storage.Persistence.Reservoir.Internal.ReservoirPersistentStorage(
                        new FlowtideDotNet.Storage.Persistence.Reservoir.ReservoirStorageOptions
                        {
                            FileProvider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider()
                        }),
                    TemporaryStorageOptions = new FlowtideDotNet.Storage.FileCacheOptions() { DirectoryPath = "./data/tempFiles/xml_dup_extra/tmp" }
                })
                .Build();

            await stream.StartAsync();

            Assert.Equal((2, 2, 2), await firstBatch.Task.WaitAsync(TimeSpan.FromSeconds(30)));
        }

        private sealed class BatchShapeSinkFactory : FlowtideDotNet.Core.Connectors.RegexConnectorSinkFactory
        {
            private readonly TaskCompletionSource<(int, int, int)> _batches;
            public BatchShapeSinkFactory(TaskCompletionSource<(int, int, int)> batches) : base("*") => _batches = batches;
            public override FlowtideDotNet.Base.Vertices.IStreamEgressVertex CreateSink(
                FlowtideDotNet.Substrait.Relations.WriteRelation writeRelation,
                FlowtideDotNet.Core.Compute.IFunctionsRegister functionsRegister,
                System.Threading.Tasks.Dataflow.ExecutionDataflowBlockOptions dataflowBlockOptions)
                => new BatchShapeSink(dataflowBlockOptions, _batches);
            public override FlowtideDotNet.Core.Lineage.TableLineageMetadata GetLineageMetadata(
                FlowtideDotNet.Substrait.Relations.WriteRelation writeRelation,
                bool includeSchema)
                => new("test", writeRelation.NamedObject.DotSeperated, default);
        }

        private sealed class BatchShapeSink : FlowtideDotNet.Core.Operators.Write.WriteBaseOperator
        {
            private readonly TaskCompletionSource<(int, int, int)> _batches;
            public BatchShapeSink(System.Threading.Tasks.Dataflow.ExecutionDataflowBlockOptions opt, TaskCompletionSource<(int, int, int)> batches) : base(opt) => _batches = batches;
            public override string DisplayName => "BatchShapeSink";
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(long restoreTime, FlowtideDotNet.Storage.StateManager.IStateManagerClient stateManagerClient) => Task.CompletedTask;
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task OnRecieve(FlowtideDotNet.Core.StreamEventBatch msg, long time)
            {
                _batches.TrySetResult((msg.Data.Count, msg.Data.EventBatchData.Columns[0].Count, msg.Data.EventBatchData.Columns[1].Count));
                return Task.CompletedTask;
            }
        }
    }
}
