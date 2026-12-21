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

using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Window;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Reflection;
using System.Threading.Tasks.Dataflow;
using WindowTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, FlowtideDotNet.Core.Operators.Window.WindowValue, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Core.Operators.Window.WindowValueContainer>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnInOrderWindowOperatorOptionsTests
{
    private sealed class Harness(ReservoirPersistentStorage storage, string directory) : OperatorTestBase
    {
        protected override StateManagerOptions CreateStateManagerOptions() => new()
        {
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
            InOrderLeafSplits = true
        };
    }

    [Fact]
    public async Task WindowInitializationKeepsRoomForWatermarkValues()
    {
        string directory = $"./data/temp/window_options_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var harness = new Harness(storage, directory);
            var relation = new ConsistentPartitionWindowRelation
            {
                Input = new ReadRelation
                {
                    NamedTable = new NamedTable { Names = ["input"] },
                    BaseSchema = new NamedStruct { Names = ["partition", "sequence"] }
                },
                PartitionBy = [new DirectFieldReference { ReferenceSegment = new StructReferenceSegment { Field = 0 } }],
                OrderBy = [],
                WindowFunctions = [new WindowFunction
                {
                    ExtensionUrn = FunctionsArithmetic.Urn,
                    ExtensionName = FunctionsArithmetic.RowNumber,
                    Arguments = []
                }]
            };
            var op = new WindowOperator(relation, harness.FunctionsRegister, new ExecutionDataflowBlockOptions());
            try
            {
                await harness.InitializeOperator(op);
                var field = typeof(WindowOperator).GetField("_persistentTree", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var tree = Assert.IsType<WindowTree>(field.GetValue(op));
                Assert.False(tree.m_inOrderSplits);
            }
            finally
            {
                await op.DisposeAsync();
            }
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
