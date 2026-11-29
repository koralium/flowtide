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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Substrait.Type;
using Stowage;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using Microsoft.Extensions.DependencyInjection;

namespace FlowtideDotNet.Connector.Files.Tests
{
    public class FileExtraColumnTests
    {
        private static TextLineTestStream Lines(string name)
        {
            return new TextLineTestStream(name, new TextLinesFileOptions()
            {
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, options) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.csv" }),
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("batchId", new Int64Type(), (fileName, batchNumber, state) => new Int64Value(batchNumber))
                }
            });
        }

        private static XmlTestStream Orders(string name, Func<IFileStorage, long, Dictionary<string, string>, Task<IEnumerable<string>>>? delta = null)
        {
            return new XmlTestStream(name, new XmlFileOptions()
            {
                ElementName = "shiporder",
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, state) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.xml" }),
                XmlSchema = File.ReadAllText("testschema.xsd"),
                DeltaGetNextFiles = delta,
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("my_col", new StringType(), (fileName, batchNumber, state) => new StringValue("hello")),
                    new FileExtraColumn("batch", new Int64Type(), (fileName, batchNumber, state) => new Int64Value(batchNumber))
                }
            });
        }

        [Fact]
        public async Task TextLinesAnExtraColumnThatIsNotSelectedIsLeftOut()
        {
            var stream = Lines("ExtraColumn_" + nameof(TextLinesAnExtraColumnThatIsNotSelectedIsLeftOut));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT value FROM test
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { value = "hello,world,123" }, new { value = "world,hello,321" } });
        }

        [Fact]
        public async Task TextLinesFilterOnTheSelectedColumnWithAnUnselectedExtraColumn()
        {
            var stream = Lines("ExtraColumn_" + nameof(TextLinesFilterOnTheSelectedColumnWithAnUnselectedExtraColumn));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT fileName, value FROM test WHERE value = 'world,hello,321'
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { fileName = "test.csv", value = "world,hello,321" } });
        }

        [Fact]
        public async Task TextLinesCountWithAnExtraColumnConfigured()
        {
            var stream = Lines("ExtraColumn_" + nameof(TextLinesCountWithAnExtraColumnConfigured));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT count(*) AS c FROM test
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { c = 2 } });
        }

        [Fact]
        public async Task XmlAnExtraColumnNamedLikeAnAttribute()
        {
            var stream = new XmlTestStream("ExtraColumn_" + nameof(XmlAnExtraColumnNamedLikeAnAttribute), new XmlFileOptions()
            {
                ElementName = "shiporder",
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, state) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.xml" }),
                XmlSchema = File.ReadAllText("testschema.xsd"),
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("OrderId", new StringType(), (fileName, batchNumber, state) => new StringValue("extra"))
                }
            });

            await stream.StartStream(@"
                INSERT INTO output
                SELECT orderid FROM test
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { orderid = "889923" }, new { orderid = "889924" } });
        }

        [Fact]
        public async Task XmlTwoExtraColumnsAroundAnElementColumn()
        {
            var stream = Orders("ExtraColumn_" + nameof(XmlTwoExtraColumnsAroundAnElementColumn));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT batch, orderperson, my_col FROM test
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[]
            {
                new { batch = 1, orderperson = "John Smith", my_col = "hello" },
                new { batch = 1, orderperson = "John Smit", my_col = "hello" }
            });
        }

        [Fact]
        public async Task XmlAttributeAndExtraColumnsUnderAFilter()
        {
            var stream = Orders("ExtraColumn_" + nameof(XmlAttributeAndExtraColumnsUnderAFilter));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT batch, orderid, my_col FROM test WHERE orderperson = 'John Smit'
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { batch = 1, orderid = "889924", my_col = "hello" } });
        }

        [Fact]
        public async Task XmlDeltaLoadKeepsTheSelection()
        {
            var stream = Orders("ExtraColumn_" + nameof(XmlDeltaLoadKeepsTheSelection), (storage, batch, state) =>
                Task.FromResult<IEnumerable<string>>(batch == 1 ? new List<string>() { "test.xml" } : new List<string>()));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT batch, orderperson FROM test
            ");
            await stream.WaitForUpdate();
            await stream.Trigger("delta_load");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[]
            {
                new { batch = 1, orderperson = "John Smith" },
                new { batch = 1, orderperson = "John Smit" },
                new { batch = 2, orderperson = "John Smith" },
                new { batch = 2, orderperson = "John Smit" }
            });
        }

        [Fact]
        public async Task XmlDeltaLoadUnderAFilter()
        {
            var stream = Orders("ExtraColumn_" + nameof(XmlDeltaLoadUnderAFilter), (storage, batch, state) =>
                Task.FromResult<IEnumerable<string>>(batch == 1 ? new List<string>() { "test.xml" } : new List<string>()));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT my_col, batch FROM test WHERE orderperson = 'John Smith'
            ");
            await stream.WaitForUpdate();
            await stream.Trigger("delta_load");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[]
            {
                new { my_col = "hello", batch = 1 },
                new { my_col = "hello", batch = 2 }
            });
        }

        [Fact]
        public async Task CsvFilterUnderLateMaterializationForceOn()
        {
            var testStream = new CsvTestStream("ExtraColumn_" + nameof(CsvFilterUnderLateMaterializationForceOn), new CsvFileOptions
            {
                CsvColumns = new List<string> { "c1", "c2", "c3" },
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = () => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.csv" })
            });
            testStream.LateMaterialization = LateMaterializationMode.ForceOn;

            await testStream.StartStream(@"
                INSERT INTO output
                SELECT c3, c1 FROM test WHERE c2 = 'hello'");
            await testStream.WaitForUpdate();

            testStream.AssertCurrentDataEqual(new[] { new { c3 = "321", c1 = "world" } });
        }

        [Fact]
        public async Task TextLinesEmitOnlyUnderLateMaterializationForceOn()
        {
            var stream = Lines("ExtraColumn_" + nameof(TextLinesEmitOnlyUnderLateMaterializationForceOn));
            stream.LateMaterialization = LateMaterializationMode.ForceOn;

            await stream.StartStream(@"
                INSERT INTO output
                SELECT batchId, value FROM test
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[]
            {
                new { batchId = 1, value = "hello,world,123" },
                new { batchId = 1, value = "world,hello,321" },
            });
        }

        [Fact]
        public void TextLinesWithoutAFilterAddsNoOperatorAboveTheRead()
        {
            var connectorManager = new ConnectorManager();
            connectorManager.AddTextLinesFileSource("test", new TextLinesFileOptions()
            {
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, options) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.csv" }),
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("batchId", new Int64Type(), (fileName, batchNumber, state) => new Int64Value(batchNumber))
                }
            });
            var builder = new SqlPlanBuilder();
            foreach (var provider in connectorManager.GetTableProviders())
            {
                builder.AddTableProvider(provider);
            }
            builder.Sql("INSERT INTO output SELECT batchId, value FROM test");
            var plan = PlanOptimizer.Optimize(builder.GetPlan());

            Relation parent = plan.Relations[0];
            while (parent is not ReadRelation && GetInput(parent) is not ReadRelation)
            {
                parent = GetInput(parent)!;
            }
            var read = (ReadRelation)GetInput(parent)!;

            Assert.Equal(new List<int>() { 0, 1 }, read.Emit);
            Assert.Equal(2, read.BaseSchema.Names.Count);
            Assert.Same(read, connectorManager.GetSourceFactory(read).ModifyPlan(read));
        }

        private static Relation? GetInput(Relation relation)
        {
            return relation switch
            {
                WriteRelation w => w.Input,
                ProjectRelation p => p.Input,
                FilterRelation f => f.Input,
                _ => null
            };
        }
    }
}
