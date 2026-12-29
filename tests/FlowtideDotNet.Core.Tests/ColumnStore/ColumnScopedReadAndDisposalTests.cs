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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public sealed class ColumnScopedReadAndDisposalTests
    {
        [Fact]
        public async Task ReadValueAndReadKey_WithColumnarStringRows_ReadsBorrowedStringsAsyncAndReleasesNativeMemory()
        {
            using var memory = new StreamMemoryManager("column_scoped_read_strings");
            using var provider = new GatedMemoryFileProvider();
            using var meter = new Meter("column_scoped_read_strings");

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            using (var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64, MinCachePageCount = 8 },
                NullLoggerFactory.Instance,
                meter,
                "column_scoped_read_strings",
                memory))
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                var allocator = memory.CreateOperatorMemoryManager("tree");

                var keyCols = new List<int> { 0 };
                var valCols = new List<int> { 1 };
                var tree = await client.GetOrCreateTree("strings",
                    new BPlusTreeOptions<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>
                    {
                        BucketSize = 8,
                        PageSizeBytes = 1024,
                        UseByteBasedPageSizes = true,
                        Comparer = new NormalizeTreeComparer(keyCols),
                        KeySerializer = new NormalizeKeyStorageSerializer(keyCols, allocator),
                        ValueSerializer = new NormalizeValueSerializer(valCols, allocator),
                        MemoryAllocator = allocator
                    });

                using (var insertBatch = new EventBatchData([Column.Create(allocator), Column.Create(allocator)]))
                {
                    for (int i = 0; i < 64; i++)
                    {
                        insertBatch.Columns[0].Add(new StringValue($"key-{i:D4}"));
                        insertBatch.Columns[1].Add(new StringValue($"payload-string-{i:D4}"));
                        var rowRef = new ColumnRowReference { referenceBatch = insertBatch, RowIndex = i };
                        await tree.Upsert(rowRef, rowRef);
                    }
                }
                await tree.Commit();
                await manager.CheckpointAsync();

                var internalTree = Assert.IsType<BPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>>(tree);

                async Task<int> LeftmostRentCount()
                {
                    var leaf = (await internalTree.m_stateClient.GetValue(internalTree.m_stateClient.Metadata!.Left))!;
                    int count = ((BaseNode<ColumnRowReference, NormalizeKeyStorage>)leaf).RentCount;
                    leaf.Return();
                    return count;
                }

                ValueTask<TResult> StartHeld<TResult>(Func<ValueTask<TResult>> read)
                {
                    provider.Close();
                    try
                    {
                        var pending = read();
                        Assert.False(pending.IsCompleted);
                        return pending;
                    }
                    finally
                    {
                        provider.Open();
                    }
                }

                using var probeBatch = new EventBatchData([Column.Create(allocator), new AlwaysNullColumn()]);
                probeBatch.Columns[0].Add(new StringValue("key-0000"));
                var probeRef = new ColumnRowReference { referenceBatch = probeBatch, RowIndex = 0 };

                await manager.InitializeAsync();
                int coldBaseline = await LeftmostRentCount();

                // Gated async ReadValue slow path decodes borrowed native UTF-8 string and returns leaf rent.
                await manager.InitializeAsync();
                var pendingValue = StartHeld(() => tree.ReadValue(probeRef, static (found, value) =>
                    found ? value.referenceBatch.Columns[0].GetValueAt(value.RowIndex, default).AsString.ToString() : null));
                Assert.Equal("payload-string-0000", await pendingValue);
                Assert.Equal(coldBaseline, await LeftmostRentCount());

                // Gated async ReadKey slow path decodes borrowed native UTF-8 key and returns leaf rent.
                await manager.InitializeAsync();
                var pendingKey = StartHeld(() => tree.ReadKey(probeRef, static (found, key) =>
                    found ? key.referenceBatch.Columns[0].GetValueAt(key.RowIndex, default).AsString.ToString() : null));
                Assert.Equal("key-0000", await pendingKey);
                Assert.Equal(coldBaseline, await LeftmostRentCount());
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void ColumnKeyStorageContainer_DisposeWithNullData_DoesNotThrow()
        {
            var partiallyConstructed = (ColumnKeyStorageContainer)RuntimeHelpers.GetUninitializedObject(typeof(ColumnKeyStorageContainer));
            partiallyConstructed.Dispose();
        }

        [Fact]
        public void ColumnKeyStorageContainer_FinalizerWithNullData_DoesNotThrow()
        {
            int finalized = 0;
            AllocateUninitializedWithProbe(() => Interlocked.Increment(ref finalized));
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            Assert.Equal(1, Volatile.Read(ref finalized));
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void AllocateUninitializedWithProbe(Action onFinalized)
        {
            _ = (ColumnKeyStorageContainer)RuntimeHelpers.GetUninitializedObject(typeof(ColumnKeyStorageContainer));
            _ = new FinalizerProbe(onFinalized);
        }

        private sealed class FinalizerProbe(Action onFinalized)
        {
            ~FinalizerProbe() => onFinalized();
        }

        private sealed class GatedMemoryFileProvider : MemoryFileProvider
        {
            private TaskCompletionSource? _gate;

            public void Close()
            {
                Volatile.Write(ref _gate, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
            }

            public void Open()
            {
                Interlocked.Exchange(ref _gate, null)?.TrySetResult();
            }

            public override async ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken cancellationToken = default)
            {
                var gate = Volatile.Read(ref _gate);
                if (gate != null)
                {
                    await gate.Task;
                }
                return await base.ReadAsync(fileId, offset, length, crc32, stateSerializer, cancellationToken);
            }
        }
    }
}
