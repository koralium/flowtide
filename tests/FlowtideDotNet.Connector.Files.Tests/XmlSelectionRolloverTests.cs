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

using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.DependencyInjection;
using Stowage;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.Files.Tests;

public class XmlSelectionRolloverTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RepeatedExtraEmitRepeatsTheSameValue(bool filterAboveRead)
    {
        var batches = new TaskCompletionSource<Snapshot[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var connectors = new ConnectorManager();
        connectors.AddXmlFileSource("test", new XmlFileOptions
        {
            ElementName = "shiporder",
            FileStorage = Stowage.Files.Of.LocalDisk("./"),
            XmlSchema = File.ReadAllText("testschema.xsd"),
            GetInitialFiles = (_, _) => Task.FromResult<IEnumerable<string>>(["test.xml"]),
            ExtraColumns = [new("serial", new StringType(), (_, _, _) => new StringValue((++calls).ToString()))]
        });
        connectors.AddSink(new CaptureFactory(batches, 2));
        var plan = new Plan
        {
            Relations =
            [
                new WriteRelation
                {
                    NamedObject = new NamedTable { Names = ["output"] },
                    TableSchema = Schema("a", "b"),
                    Input = new ReadRelation
                    {
                        NamedTable = new NamedTable { Names = ["test"] },
                        BaseSchema = Schema("serial"),
                        Emit = [0, 0],
                        Filter = filterAboveRead ? new FlowtideDotNet.Substrait.Expressions.Literals.BoolLiteral { Value = true } : null
                    }
                }
            ]
        };
        await using var stream = new FlowtideBuilder(nameof(RepeatedExtraEmitRepeatsTheSameValue) + filterAboveRead)
            .AddPlan(plan, optimize: false)
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions())
            .Build();

        await stream.StartAsync();
        var actual = await batches.Task.WaitAsync(TimeSpan.FromSeconds(15));

        var batch = Assert.Single(actual);
        Assert.Equal(new[] { 2, 2 }, batch.ColumnCounts);
        Assert.All(batch.Values, row => Assert.Equal(row[0], row[1]));
        Assert.Equal(2, calls);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task XmlUnoptimizedSelectionKeepsItsWidthAfterRollover(bool delta)
    {
        var batches = new TaskCompletionSource<Snapshot[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var checkpoint = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connectors = new ConnectorManager();
        connectors.AddXmlFileSource("test", new XmlFileOptions
        {
            ElementName = "shiporder",
            FileStorage = Stowage.Files.Of.LocalDisk("./"),
            XmlSchema = File.ReadAllText("testschema.xsd"),
            GetInitialFiles = (_, _) => Task.FromResult<IEnumerable<string>>(delta ? [] : Enumerable.Repeat("test.xml", 53)),
            DeltaGetNextFiles = (_, _, _) => Task.FromResult(Enumerable.Repeat("test.xml", 53)),
            ExtraColumns =
            [
                new("my_col", new StringType(), (_, _, _) => new StringValue("hello")),
                new("batch", new StringType(), (_, batch, _) => new StringValue(batch.ToString())),
                new("unused", new StringType(), (_, _, _) => new StringValue("unused"))
            ]
        });
        connectors.AddSink(new CaptureFactory(batches));
        var read = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["test"] },
            BaseSchema = Schema("orderperson", "orderid", "my_col", "batch", "unused"),
            Emit = [3, 1, 2]
        };
        var plan = new Plan
        {
            Relations =
            [
                new WriteRelation
                {
                    NamedObject = new NamedTable { Names = ["output"] },
                    TableSchema = Schema("batch", "orderid", "my_col"),
                    Input = read
                }
            ]
        };
        await using var stream = new FlowtideBuilder(nameof(XmlUnoptimizedSelectionKeepsItsWidthAfterRollover) + delta)
            .AddPlan(plan, optimize: false)
            .AddConnectorManager(connectors)
            .WithCheckpointListener(new CheckpointListener(checkpoint))
            .WithStateOptions(new StateManagerOptions())
            .Build();

        await stream.StartAsync();
        if (delta)
        {
            await checkpoint.Task.WaitAsync(TimeSpan.FromSeconds(15));
            await stream.CallTrigger("delta_load", null);
        }
        var actual = await batches.Task.WaitAsync(TimeSpan.FromSeconds(15));

        Assert.Equal(new[] { 100, 6 }, actual.Select(x => x.RowCount));
        foreach (var batch in actual)
        {
            Assert.Equal(3, batch.ColumnCounts.Length);
            Assert.All(batch.ColumnCounts, count => Assert.Equal(batch.RowCount, count));
        }
        var rows = actual.SelectMany(x => x.Values).ToArray();
        for (int i = 0; i < rows.Length; i++)
        {
            Assert.Equal(new[] { delta ? "2" : "1", i % 2 == 0 ? "889923" : "889924", "hello" }, rows[i]);
        }
    }

    private static NamedStruct Schema(params string[] names) => new()
    {
        Names = names.ToList(),
        Struct = new Struct { Types = names.Select(_ => (SubstraitBaseType)new StringType()).ToList() }
    };

    private sealed record Snapshot(int RowCount, int[] ColumnCounts, string[][] Values);

    private sealed class CheckpointListener(TaskCompletionSource completed) : ICheckpointListener
    {
        public void OnCheckpointComplete(StreamCheckpointNotification notification) => completed.TrySetResult();
    }

    private sealed class CaptureFactory(TaskCompletionSource<Snapshot[]> completed, int expectedRows = 106) : RegexConnectorSinkFactory("*")
    {
        public override IStreamEgressVertex CreateSink(WriteRelation relation, IFunctionsRegister functions, ExecutionDataflowBlockOptions options)
            => new CaptureSink(completed, expectedRows, options);
        public override TableLineageMetadata GetLineageMetadata(WriteRelation relation, bool includeSchema)
            => new("test", relation.NamedObject.DotSeperated, relation.TableSchema);
    }

    private sealed class CaptureSink(TaskCompletionSource<Snapshot[]> completed, int expectedRows, ExecutionDataflowBlockOptions options) : WriteBaseOperator(options)
    {
        private readonly List<Snapshot> _batches = [];
        public override string DisplayName => "Rollover capture";
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient state) => Task.CompletedTask;
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task OnRecieve(StreamEventBatch message, long time)
        {
            var columns = message.Data.EventBatchData.Columns;
            var values = Enumerable.Range(0, message.Data.Count)
                .Select(row => Enumerable.Range(0, Math.Min(3, columns.Count))
                    .Select(col => columns[col].GetValueAt(row, default).AsString.ToString()).ToArray()).ToArray();
            _batches.Add(new Snapshot(message.Data.Count, columns.Select(x => x.Count).ToArray(), values));
            if (_batches.Sum(x => x.RowCount) >= expectedRows)
            {
                completed.TrySetResult(_batches.ToArray());
            }
            return Task.CompletedTask;
        }
    }
}
