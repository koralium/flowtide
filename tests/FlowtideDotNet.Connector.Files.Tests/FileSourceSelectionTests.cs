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
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.DependencyInjection;
using Stowage;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.Files.Tests;

public class FileSourceSelectionTests
{
    private sealed class RetainedMemoryFiles : MemoryFileProvider, IDisposable
    {
        void IDisposable.Dispose() { }
        public void Clear() => base.Dispose();
    }

    private sealed class HistoricalFactory(IConnectorSourceFactory inner)
        : IConnectorSourceFactory, IConnectorTableProviderFactory
    {
        public bool CanHandle(ReadRelation read) => inner.CanHandle(read);
        public Relation ModifyPlan(ReadRelation read)
        {
            Assert.Null(read.Filter);
            return read;
        }
        public IStreamIngressVertex CreateSource(ReadRelation read, IFunctionsRegister functions, DataflowBlockOptions options)
            => inner.CreateSource(read, functions, options);
        public TableLineageMetadata GetLineageMetadata(ReadRelation read, bool schema)
            => inner.GetLineageMetadata(read, schema);
        public ITableProvider Create() => ((IConnectorTableProviderFactory)inner).Create();
    }

    private sealed class SelectionStream(string name, bool historical, RetainedMemoryFiles files, Action onInitial)
        : FlowtideTestStream(name)
    {
        protected override IPersistentStorage CreatePersistentStorage(string testName, bool ignoreSameDataCheck)
            => new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = files });

        protected override void AddReadResolvers(IConnectorManager manager)
        {
            var sources = new ConnectorManager();
            sources.AddTextLinesFileSource("test", new TextLinesFileOptions
            {
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (_, _) =>
                {
                    onInitial();
                    return Task.FromResult<IEnumerable<string>>(["test.csv"]);
                }
            });
            var factory = sources.GetSourceFactory(new ReadRelation
            {
                NamedTable = new NamedTable { Names = ["test"] },
                BaseSchema = new() { Names = ["fileName", "value"] }
            });
            manager.AddSource(historical ? new HistoricalFactory(factory) : factory);
        }
    }

    [Fact]
    public async Task NoFilterIdentitySelectionKeepsTheExistingOperatorLayout()
    {
        var files = new RetainedMemoryFiles();
        try
        {
            await using var before = new SelectionStream(nameof(NoFilterIdentitySelectionKeepsTheExistingOperatorLayout) + "Before", true, files, () => { });
            await using var after = new SelectionStream(nameof(NoFilterIdentitySelectionKeepsTheExistingOperatorLayout) + "After", false, files, () => { });
            await before.CreateStream("INSERT INTO output SELECT value FROM test");
            await after.CreateStream("INSERT INTO output SELECT value FROM test");

            var oldNodes = before.GetDiagnosticsGraph().Nodes.OrderBy(x => x.Key).Select(x => $"{x.Key}:{x.Value.DisplayName}").ToArray();
            var newNodes = after.GetDiagnosticsGraph().Nodes.OrderBy(x => x.Key).Select(x => $"{x.Key}:{x.Value.DisplayName}").ToArray();
            Assert.Equal(oldNodes, newNodes);
        }
        finally
        {
            files.Clear();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RestartDoesNotReplayCheckpointedTextFiles(bool useCurrentFactoryOnRestart)
    {
        var name = nameof(RestartDoesNotReplayCheckpointedTextFiles) + useCurrentFactoryOnRestart;
        var files = new RetainedMemoryFiles();
        var initialLoads = 0;
        try
        {
            await using (var before = new SelectionStream(name, true, files, () => Interlocked.Increment(ref initialLoads)))
            {
                await before.StartStream("INSERT INTO output SELECT value FROM test");
                await before.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(15));
                before.AssertCurrentDataEqual(new[] { new { value = "hello,world,123" }, new { value = "world,hello,321" } });
                await before.StopStream().WaitAsync(TimeSpan.FromSeconds(15));
            }

            await using var after = new SelectionStream(name, !useCurrentFactoryOnRestart, files, () => Interlocked.Increment(ref initialLoads));
            after.WaitForUpdateDoesNotRequireDataChange();
            await after.StartStream("INSERT INTO output SELECT value FROM test");
            after.TryScheduleCheckpoint(TimeSpan.Zero);
            await after.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(15));

            Assert.Equal(1, initialLoads);
            Assert.Equal(0, after.ChangeRowsReceived);
        }
        finally
        {
            files.Clear();
        }
    }
}
