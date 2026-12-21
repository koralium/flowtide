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
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.Aggregate.Bulk;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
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
using AggregateTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.Operators.Aggregate.Column.AggregateKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using AggregateLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.Operators.Aggregate.Column.AggregateKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnInOrderAggregateBatchEstimateTests
{
    private sealed class Harness(ReservoirPersistentStorage storage, string directory, bool inOrder) : OperatorTestBase
    {
        protected override StateManagerOptions CreateStateManagerOptions() => new()
        {
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
            DefaultBPlusTreePageSizeBytes = 32768,
            InOrderLeafSplits = inOrder
        };
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task SmallAppendsIncludeTemporaryValuesBeforeSkippingSizeChecks(bool inOrder)
    {
        string directory = $"./data/temp/aggregate_batch_estimate_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var harness = new Harness(storage, directory, inOrder);
            var relation = new AggregateRelation
            {
                Input = new ReadRelation
                {
                    NamedTable = new NamedTable { Names = ["input"] },
                    BaseSchema = new NamedStruct
                    {
                        Names = ["group"],
                        Struct = new Struct { Types = [new Int64Type()] }
                    }
                },
                Groupings = [new AggregateGrouping
                {
                    GroupingExpressions = [new DirectFieldReference { ReferenceSegment = new StructReferenceSegment { Field = 0 } }]
                }],
                Measures = [new AggregateMeasure
                {
                    Measure = new AggregateFunction
                    {
                        ExtensionUrn = FunctionsAggregateGeneric.Urn,
                        ExtensionName = FunctionsAggregateGeneric.Count,
                        Arguments = []
                    }
                }]
            };
            var op = new BulkAggregateOperator(relation, harness.FunctionsRegister, new ExecutionDataflowBlockOptions())
            {
                StagedTreeBufferingOverride = false
            };
            try
            {
                await harness.InitializeOperator(op);
                // Continue after the initial watermark has sent its data
                var sentField = typeof(BulkAggregateOperator).GetField("m_hasSentInitialData", BindingFlags.Instance | BindingFlags.NonPublic)!;
                ((IObjectState<bool>)sentField.GetValue(op)!).Value = true;
                var treeField = typeof(BulkAggregateOperator).GetField("_temporaryTree", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var tree = Assert.IsType<AggregateTree>(treeField.GetValue(op));

                async Task Send(int start, int count)
                {
                    var column = new Column(GlobalMemoryManager.Instance);
                    var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
                    var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance);
                    for (int i = 0; i < count; i++)
                    {
                        column.Add(new Int64Value(start + i));
                        weights.Add(1);
                        iterations.Add(0);
                    }
                    var message = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData([column])));
                    message.Rent(1);
                    try
                    {
                        await foreach (var output in op.OnRecieve(message, 1))
                        {
                            output.Rent(1);
                            output.Return();
                        }
                    }
                    finally
                    {
                        message.Return();
                    }
                }

                await Send(128, 5000);
                var seed = (AggregateLeaf)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Left))!;
                try
                {
                    Assert.Equal(0, seed.next);
                    Assert.True(seed.GetByteSize() + 600 * 2 + 128 <= 32768);
                    Assert.True(seed.GetByteSize() + 600 * 6 > 32768);
                }
                finally
                {
                    seed.Return();
                }

                // Keys alone fit; including values requires a split
                await Send(5128, 600);
                int rows = 0;
                int leaves = 0;
                long id = tree.m_stateClient.Metadata!.Left;
                while (id != 0)
                {
                    var leaf = (AggregateLeaf)(await tree.m_stateClient.GetValue(id))!;
                    try
                    {
                        rows += leaf.keys.Count;
                        leaves++;
                        Assert.True(leaf.GetByteSize() <= 32768, $"leaf {leaf.Id}: {leaf.GetByteSize()} bytes");
                        id = leaf.next;
                    }
                    finally
                    {
                        leaf.Return();
                    }
                }
                Assert.Equal(5600, rows);
                Assert.True(leaves > 1);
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
