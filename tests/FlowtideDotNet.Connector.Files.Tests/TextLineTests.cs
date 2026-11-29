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
    public class TextLineTests
    {
        [Fact]
        public async Task TestReadTextLines()
        {
            var stream = new TextLineTestStream(nameof(TestReadTextLines), new TextLinesFileOptions()
            {
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, options) =>
                {
                    return Task.FromResult<IEnumerable<string>>(new List<string>() { "test.csv" });
                },
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("batchId", new Int64Type(), (fileName, batchNumber, state) =>
                    {
                        return new Int64Value(batchNumber);
                    })
                }
            });

            await stream.StartStream(@"
                INSERT INTO output
                SELECT fileName, value, batchId FROM test
            ");

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[]
            {
                new { fileName = "test.csv", value = "hello,world,123", batchId = 1 },
                new { fileName = "test.csv", value = "world,hello,321", batchId = 1 },
            });
        }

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

        [Fact]
        public async Task ColumnsComeInTheOrderTheQuerySelectsThem()
        {
            var stream = Lines(nameof(ColumnsComeInTheOrderTheQuerySelectsThem));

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
        public async Task AFilterOnAColumnThatIsNotSelectedKeepsTheSelection()
        {
            var stream = Lines("TextLines" + nameof(AFilterOnAColumnThatIsNotSelectedKeepsTheSelection));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT batchId, fileName FROM test WHERE value = 'world,hello,321'
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { batchId = 1, fileName = "test.csv" } });
        }

        [Fact]
        public async Task AnUnselectedExtraColumnDoesNotCorruptSelectedColumns()
        {
            var stream = Lines(nameof(AnUnselectedExtraColumnDoesNotCorruptSelectedColumns));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT fileName FROM test WHERE value = 'world,hello,321'
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { fileName = "test.csv" } });
        }

        [Fact]
        public async Task CountStarWithConfiguredExtraColumnDoesNotThrow()
        {
            var stream = Lines(nameof(CountStarWithConfiguredExtraColumnDoesNotThrow));

            await stream.StartStream(@"
                INSERT INTO output
                SELECT count(*) FROM test
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { count = 2L } });
        }

        [Fact]
        public void AnIdentityEmitWithoutFilterDoesNotAddAProjectAbove()
        {
            var options = new TextLinesFileOptions()
            {
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (s, o) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.csv" }),
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("batchId", new Int64Type(), (fileName, batchNumber, state) => new Int64Value(batchNumber))
                }
            };

            var sqlPlanBuilder = new FlowtideDotNet.Substrait.Sql.SqlPlanBuilder();
            var connectorManager = new FlowtideDotNet.Core.ConnectorManager();
            connectorManager.AddTextLinesFileSource("test", options);
            foreach (var tp in connectorManager.GetTableProviders())
            {
                sqlPlanBuilder.AddTableProvider(tp);
            }
            sqlPlanBuilder.Sql("SELECT fileName, value, batchId FROM test");
            var plan = FlowtideDotNet.Core.Optimizer.PlanOptimizer.Optimize(sqlPlanBuilder.GetPlan());

            var project = Assert.IsType<FlowtideDotNet.Substrait.Relations.ProjectRelation>(plan.Relations[0]);
            var read = Assert.IsType<FlowtideDotNet.Substrait.Relations.ReadRelation>(project.Input);
            Assert.Equal(new[] { 0, 1, 2 }, read.Emit);
            var modified = connectorManager.GetSourceFactory(read).ModifyPlan(read);
            Assert.Same(read, modified);
        }

        [Fact]
        public async Task TextLinesEmptyDeltaPollReleasesCheckpointLock()
        {
            var polledEmpty = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int deltaPolls = 0;
            await using var stream = new TextLineTestStream(nameof(TextLinesEmptyDeltaPollReleasesCheckpointLock), new TextLinesFileOptions()
            {
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (s, st) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.csv" }),
                DeltaGetNextFiles = (s, batch, st) =>
                {
                    var poll = Interlocked.Increment(ref deltaPolls);
                    if (poll == 1)
                    {
                        polledEmpty.TrySetResult();
                        return Task.FromResult<IEnumerable<string>>(new List<string>());
                    }
                    return Task.FromResult<IEnumerable<string>>(new List<string>() { "test.csv" });
                },
                ExtraColumns = new List<FileExtraColumn>()
                {
                    new FileExtraColumn("batchId", new Int64Type(), (f, b, st) => new Int64Value(b))
                }
            });

            await stream.StartStream("INSERT INTO output SELECT batchId, value FROM test");
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(15));
            await stream.Trigger("delta_load");
            await polledEmpty.Task.WaitAsync(TimeSpan.FromSeconds(15));
            stream.WaitForUpdateDoesNotRequireDataChange();
            stream.TryScheduleCheckpoint(TimeSpan.Zero);
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(5));
            await stream.Trigger("delta_load");
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(5));

            stream.AssertCurrentDataEqual(new[]
            {
                new { batchId = 1, value = "hello,world,123" },
                new { batchId = 1, value = "world,hello,321" },
                new { batchId = 2, value = "hello,world,123" },
                new { batchId = 2, value = "world,hello,321" }
            });
        }
    }
}
