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
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.Operators.Write.ColumnGroupedWriteStagedTreeTests;

namespace FlowtideDotNet.Core.Tests.Operators.Write
{
    public sealed class ColumnGroupedWritePrimitiveValueTests
    {
        /// <summary>Keeps in-memory checkpoint files alive across simulated storage restarts.</summary>
        private sealed class KeepAliveMemoryFileProvider : MemoryFileProvider, IReservoirStorageProvider
        {
            public new void Dispose() { }
            public void DisposeUnderlying() => base.Dispose();
        }

        private static WriteRelation CreateWriteRelation()
        {
            return new WriteRelation
            {
                Input = new ReadRelation
                {
                    NamedTable = new NamedTable { Names = new List<string> { "a" } },
                    BaseSchema = new NamedStruct
                    {
                        Names = new List<string> { "k", "v" },
                        Struct = new Struct { Types = new List<SubstraitBaseType> { new AnyType(), new AnyType() } }
                    }
                },
                NamedObject = new NamedTable { Names = new List<string> { "out" } },
                TableSchema = new NamedStruct { Names = new List<string> { "k", "v" } }
            };
        }

        private static StreamMessage<StreamEventBatch> CreateBatchMessage(IMemoryAllocator alloc, IEnumerable<(int Weight, long Key, string Val)> rows)
        {
            var keys = Column.Create(alloc);
            var vals = Column.Create(alloc);
            var weights = new PrimitiveList<int>(alloc);
            var iterations = new PrimitiveList<uint>(alloc);
            foreach (var (w, k, v) in rows)
            {
                keys.Add(new Int64Value(k));
                vals.Add(new StringValue(v));
                weights.Add(w);
                iterations.Add(0);
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { keys, vals })));
            batch.Data.Rent(1);
            return new StreamMessage<StreamEventBatch>(batch, 1);
        }

        private static async Task<TestGroupedSink> InitializeSinkAsync(
            StateManagerSync<object> stateManager,
            StreamMemoryManager streamMemory,
            string operatorName,
            long restoreTime,
            Action? onCheckpointDone = null)
        {
            var sink = new TestGroupedSink(
                ExecutionMode.OnCheckpoint,
                CreateWriteRelation(),
                new[] { 0 });
            sink.Setup("stream", operatorName);
            sink.CreateBlock();
            sink.Link();
            var metrics = new StreamMetrics("stream");
            var opMem = streamMemory.CreateOperatorMemoryManager(operatorName);
            var vertexHandler = new VertexHandler(
                "stream",
                operatorName,
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                metrics.GetOrCreateVertexMeter(operatorName, () => ""),
                stateManager.GetOrCreateClient(operatorName),
                NullLoggerFactory.Instance,
                opMem,
                (_, _) => Task.CompletedTask);
            await sink.Initialize(operatorName, restoreTime, restoreTime, vertexHandler, null);
            if (onCheckpointDone != null)
            {
                ((IStreamEgressVertex)sink).SetCheckpointDoneFunction((_, _) => onCheckpointDone(), (_, _) => { });
            }
            return sink;
        }

        private static async Task AwaitCheckpointOrFault(Task checkpointDone, TestGroupedSink sink)
        {
            var finished = await Task.WhenAny(checkpointDone, sink.Completion, Task.Delay(TimeSpan.FromSeconds(15)));
            if (finished == sink.Completion)
            {
                await sink.Completion;
                throw new InvalidOperationException("Sink completed before checkpoint finished.");
            }
            if (finished != checkpointDone)
            {
                throw new TimeoutException("Timed out waiting for sink checkpoint.");
            }
        }

        private static IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> GetOutputTree(ColumnGroupedWriteOperator sink)
        {
            return (IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)
                typeof(ColumnGroupedWriteOperator).GetField("m_tree", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(sink)!;
        }

        private static async Task<Dictionary<long, (string Val, int Weight)>> ReadAllOutputTreeRowsAsync(ColumnGroupedWriteOperator sink)
        {
            var tree = GetOutputTree(sink);
            var result = new Dictionary<long, (string, int)>();
            var dv = new DataValueContainer();
            using var iter = tree.CreateIterator();
            await iter.SeekFirst();
            await foreach (var page in iter)
            {
                foreach (var kv in page)
                {
                    kv.Key.referenceBatch.Columns[0].GetValueAt(kv.Key.RowIndex, dv, default);
                    long k = dv.AsLong;
                    kv.Key.referenceBatch.Columns[1].GetValueAt(kv.Key.RowIndex, dv, default);
                    string v = dv.AsString.ToString();
                    result[k] = (v, kv.Value);
                }
            }
            return result;
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ColumnGroupedWriteOperator_CheckpointsAndRestoresPrimitiveWeights_WithZeroLeak(bool backgroundCommit)
        {
            var fileProvider = new KeepAliveMemoryFileProvider();
            try
            {
                const string operatorName = "sink_prim";

                // Phase 1: insert, checkpoint, and spill under small cache
                {
                    using var streamMem = new StreamMemoryManager("opt1_p1");
                    using var meter = new Meter($"opt1_p1_{Guid.NewGuid():N}");
                    using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = fileProvider });
                    using var stateManager = new StateManagerSync<object>(new StateManagerOptions
                    {
                        CachePageCount = 4,
                        MinCachePageCount = 0,
                        BackgroundCommit = backgroundCommit,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        PersistentStorage = storage
                    }, NullLoggerFactory.Instance, meter, "opt1_prim", streamMem);
                    await stateManager.InitializeAsync();

                    var cp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var sink = await InitializeSinkAsync(stateManager, streamMem, operatorName, restoreTime: 0, onCheckpointDone: () => cp.TrySetResult());

                    var msgAlloc = streamMem.CreateOperatorMemoryManager("sender");
                    var rows = Enumerable.Range(0, 180)
                        .Select(i => ((i % 3) + 1, (long)i, $"row_{i:D4}_{new string('x', 24)}"))
                        .ToList();
                    await sink.SendAsync(CreateBatchMessage(msgAlloc, rows));
                    await sink.SendAsync(new Checkpoint(0, 1, 1));
                    await AwaitCheckpointOrFault(cp.Task, sink);
                    await stateManager.CheckpointAsync(false);

                    await sink.DisposeAsync();
                    stateManager.Dispose();
                    storage.Dispose();
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }

                // Phase 2: restore, mutate low/high keys, and checkpoint again
                {
                    using var streamMem = new StreamMemoryManager("opt1_p2");
                    using var meter = new Meter($"opt1_p2_{Guid.NewGuid():N}");
                    using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = fileProvider });
                    using var stateManager = new StateManagerSync<object>(new StateManagerOptions
                    {
                        CachePageCount = 4,
                        MinCachePageCount = 0,
                        BackgroundCommit = backgroundCommit,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        PersistentStorage = storage
                    }, NullLoggerFactory.Instance, meter, "opt1_prim", streamMem);
                    await stateManager.InitializeAsync();

                    var cp = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var sink = await InitializeSinkAsync(stateManager, streamMem, operatorName, restoreTime: 1, onCheckpointDone: () => cp.TrySetResult());

                    var restored = await ReadAllOutputTreeRowsAsync(sink);
                    Assert.Equal(180, restored.Count);
                    for (int i = 0; i < 180; i++)
                    {
                        Assert.Equal(($"row_{i:D4}_{new string('x', 24)}", (i % 3) + 1), restored[i]);
                    }

                    var msgAlloc = streamMem.CreateOperatorMemoryManager("sender");
                    var delta = new List<(int, long, string)>
                    {
                        (-1, 0, $"row_{0:D4}_{new string('x', 24)}"),
                        (-2, 1, $"row_{1:D4}_{new string('x', 24)}"),
                        (1, 1, "updated_key_1"),
                        (1, 500, "brand_new_key_500")
                    };
                    await sink.SendAsync(CreateBatchMessage(msgAlloc, delta));
                    await sink.SendAsync(new Checkpoint(1, 2, 1));
                    await AwaitCheckpointOrFault(cp.Task, sink);

                    Assert.Equal(new[] { "DEL:I:0", "UPS:I:1=I:1|S:13:updated_key_1", "UPS:I:500=I:500|S:17:brand_new_key_500" }, sink.UploadLog);

                    await stateManager.CheckpointAsync(false);
                    await sink.DisposeAsync();
                    stateManager.Dispose();
                    storage.Dispose();
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }

                // Phase 3: restore checkpoint 2 and verify all rows and weights
                {
                    using var streamMem = new StreamMemoryManager("opt1_p3");
                    using var meter = new Meter($"opt1_p3_{Guid.NewGuid():N}");
                    using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = fileProvider });
                    using var stateManager = new StateManagerSync<object>(new StateManagerOptions
                    {
                        CachePageCount = 4,
                        MinCachePageCount = 0,
                        BackgroundCommit = backgroundCommit,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        PersistentStorage = storage
                    }, NullLoggerFactory.Instance, meter, "opt1_prim", streamMem);
                    await stateManager.InitializeAsync();

                    var sink = await InitializeSinkAsync(stateManager, streamMem, operatorName, restoreTime: 2);
                    var finalRows = await ReadAllOutputTreeRowsAsync(sink);
                    Assert.Equal(180, finalRows.Count);
                    Assert.False(finalRows.ContainsKey(0));
                    Assert.Equal(("updated_key_1", 1), finalRows[1]);
                    Assert.Equal(("brand_new_key_500", 1), finalRows[500]);
                    for (int i = 2; i < 180; i++)
                    {
                        Assert.Equal(($"row_{i:D4}_{new string('x', 24)}", (i % 3) + 1), finalRows[i]);
                    }

                    await sink.DisposeAsync();
                    stateManager.Dispose();
                    storage.Dispose();
                    Assert.Equal(0L, streamMem.GetAllocatedMemory());
                }
            }
            finally
            {
                fileProvider.DisposeUnderlying();
            }
        }

        [Fact]
        public async Task ColumnGroupedWriteOperator_BulkZeroWeightCancelAllRowsOver256_FreesLeafValueBufferWithZeroLeak()
        {
            using var streamMem = new StreamMemoryManager("opt1_cancel");
            using var meter = new Meter($"opt1_cancel_{Guid.NewGuid():N}");
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 64,
                MinCachePageCount = 0,
                BackgroundCommit = false,
                PersistentStorage = storage
            }, NullLoggerFactory.Instance, meter, "opt1_cancel", streamMem);
            await stateManager.InitializeAsync();

            var cp1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var cp2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int cpCount = 0;
            var sink = await InitializeSinkAsync(stateManager, streamMem, "sink_cancel", restoreTime: 0, onCheckpointDone: () =>
            {
                if (Interlocked.Increment(ref cpCount) == 1) cp1.TrySetResult();
                else cp2.TrySetResult();
            });

            var msgAlloc = streamMem.CreateOperatorMemoryManager("sender");
            const int rowCount = 400;
            var inserts = Enumerable.Range(0, rowCount).Select(i => (1, (long)i, $"v_{i}")).ToList();
            await sink.SendAsync(CreateBatchMessage(msgAlloc, inserts));
            await sink.SendAsync(new Checkpoint(0, 1, 1));
            await AwaitCheckpointOrFault(cp1.Task, sink);
            await stateManager.CheckpointAsync(false);
            Assert.Equal(rowCount, sink.Destination.Count);

            // Pin single-leaf > 256 rows precondition before cancel
            var outputTree = GetOutputTree(sink);
            int maxLeafRowsBeforeCancel = 0;
            using (var iter = outputTree.CreateIterator())
            {
                await iter.SeekFirst();
                await foreach (var page in iter)
                {
                    if (page.Values.Count > maxLeafRowsBeforeCancel)
                    {
                        maxLeafRowsBeforeCancel = page.Values.Count;
                    }
                }
            }
            Assert.True(maxLeafRowsBeforeCancel > 256, $"Expected a leaf with > 256 rows before cancel, got {maxLeafRowsBeforeCancel}.");

            // Cancel all 400 rows in one batch and verify leaf value buffer freed before teardown
            var cancels = Enumerable.Range(0, rowCount).Select(i => (-1, (long)i, $"v_{i}")).ToList();
            await sink.SendAsync(CreateBatchMessage(msgAlloc, cancels));
            await sink.SendAsync(new Checkpoint(1, 2, 1));
            await AwaitCheckpointOrFault(cp2.Task, sink);

            Assert.Empty(sink.Destination);
            Assert.Empty(await ReadAllOutputTreeRowsAsync(sink));
            int visitedPages = 0;
            using (var iter = outputTree.CreateIterator())
            {
                await iter.SeekFirst();
                await foreach (var page in iter)
                {
                    visitedPages++;
                    Assert.Equal(0, page.Values.Count);
                    Assert.Equal(0, page.Values.Data.Memory.Length);
                }
            }
            Assert.True(visitedPages > 0);

            await sink.DisposeAsync();
            stateManager.Dispose();
            storage.Dispose();
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }
    }
}
