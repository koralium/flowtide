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

using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Read;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class HostedContentSourceTests : OperatorTestBase
{
    protected override StateManagerOptions CreateStateManagerOptions() => new()
    {
        CachePageCount = 400,
        MinCachePageCount = 400,
        PersistentStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() })
    };

    private static ReadRelation Relation() => new()
    {
        NamedTable = new NamedTable { Names = ["t"] },
        BaseSchema = new NamedStruct { Names = ["key", "kept", "text"] },
        ContentStore = new RowStoreDefinition { Name = "content", StoredColumns = [2] }
    };

    private sealed class Source(ReadRelation relation) : ColumnBatchReadBaseOperator(relation, new FunctionsRegister(), new DataflowBlockOptions())
    {
        public override string DisplayName => "content source";
        public override Task Compact() => Task.CompletedTask;
        protected override Task Checkpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string> { "t" });
        protected override ValueTask<List<int>> GetPrimaryKeyColumns() => ValueTask.FromResult(new List<int> { 0 });

        protected override async IAsyncEnumerable<ColumnReadEvent> FullLoad(CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }

        protected override async IAsyncEnumerable<DeltaReadEvent> DeltaLoad(Func<Task> enter, Action exit, CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
    }

    [Fact]
    public async Task AContentOnlySourceHonorsItsHandleWriteQueueSize()
    {
        var source = new Source(Relation());
        ((IRowStoreHostVertex)source).AttachRowStoreHandle(new RowStoreHandle("content") { WriteQueuePages = 1 });
        try
        {
            await InitializeOperator(source);
            var host = (RowStoreHost)typeof(ColumnBatchReadBaseOperator)
                .GetField("_host", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(source)!;
            Assert.Equal(1, host.Content!.Store.Heap.Options.WriteQueueCapacity);
        }
        finally
        {
            await source.DisposeAsync();
        }
    }

    [Fact]
    public async Task AContentSourceAcceptsRepeatedKeptEmitColumns()
    {
        var relation = Relation();
        relation.Emit = [0, 1, 1, 2];
        relation.ContentStore!.StoredColumns = [3];
        // The layout accepts repeated kept output positions.
        RowStoreHost.ReadLayouts(null, relation.ContentStore, "t", 3, [0], relation.Emit);
        var source = new Source(relation);
        try
        {
            await InitializeOperator(source);
        }
        finally
        {
            await source.DisposeAsync();
        }
    }
}
