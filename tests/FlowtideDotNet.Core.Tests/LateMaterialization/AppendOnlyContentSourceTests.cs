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
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class AppendOnlyContentSourceTests : OperatorTestBase
{
    protected override StateManagerOptions CreateStateManagerOptions() => new()
    {
        CachePageCount = 400,
        MinCachePageCount = 400,
        PersistentStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() })
    };

    private sealed class AppendSource(ReadRelation relation) : ColumnBatchReadBaseOperator(relation, new FunctionsRegister(), new DataflowBlockOptions())
    {
        protected override bool AppendOnly => true;
        public override string DisplayName => "append source";
        public override Task Compact() => Task.CompletedTask;
        protected override Task Checkpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string> { "t" });
        protected override ValueTask<List<int>> GetPrimaryKeyColumns() => ValueTask.FromResult(new List<int>());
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

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task AnAppendSourceWithoutKeysStartsWithItsStores(bool content, bool rows)
    {
        var relation = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["t"] },
            BaseSchema = new NamedStruct { Names = ["group", "other"] },
            ContentStore = content ? new RowStoreDefinition { Name = "content", StoredColumns = [0] } : null,
            RowStore = rows ? new RowStoreDefinition { Name = "rows", StoredColumns = [1] } : null
        };
        var source = new AppendSource(relation);
        if (content)
        {
            ((IRowStoreHostVertex)source).AttachRowStoreHandle(new RowStoreHandle("content") { WriteQueuePages = 1 });
        }
        if (rows)
        {
            ((IRowStoreHostVertex)source).AttachRowStoreHandle(new RowStoreHandle("rows") { WriteQueuePages = 1 });
        }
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
