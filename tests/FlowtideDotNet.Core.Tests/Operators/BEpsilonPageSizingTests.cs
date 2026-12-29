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
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonPageSizingTests
    {
        private const int DefaultPageTargetBytes = 64 * 1024;

        [Fact]
        public async Task CompactIntegerColumnsKeepSpillPagesNearByteTarget()
        {
            long payloadBytes = 0;
            var result = await SpillBatchesAsync(
                stageColumnCount: 10,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    payloadBytes = AddUniformBatch(stage, allocator, 10, 8192,
                        row => row,
                        (_, _) => new Int64Value(1));
                });

            Assert.Equal(8192, result.RowCount);
            Assert.InRange(payloadBytes, 100_000, 150_000);
            Assert.True(result.PageCount <= 3,
                $"The {payloadBytes}-byte compact integer payload needs at most three 64 KiB spill pages, but got {result.PageCount}.");
        }

        [Fact]
        public async Task MixedAdaptiveIntegerWidthsKeepActualSpillPagesByteBounded()
        {
            var result = await SpillBatchesAsync(
                stageColumnCount: 10,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 10, 8192,
                        row => row,
                        (_, _) => new Int64Value(1));
                    AddUniformBatch(stage, allocator, 10, 1,
                        _ => 1,
                        (_, _) => new Int64Value(long.MaxValue));
                });

            Assert.Equal(8193, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"A mixed-width integer spill page contains {result.LargestPageBytes} actual bytes at a {DefaultPageTargetBytes}-byte target.");
        }

        [Fact]
        public async Task MixedNullAndDecimal128ColumnsKeepActualSpillPagesByteBounded()
        {
            var result = await SpillBatchesAsync(
                stageColumnCount: 10,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 10, 8192,
                        row => row,
                        (_, _) => NullValue.Instance);
                    AddUniformBatch(stage, allocator, 10, 1,
                        _ => 1,
                        (_, _) => new DecimalValue(1.25m));
                });

            Assert.Equal(8193, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"A mixed Null/Decimal128 spill page contains {result.LargestPageBytes} actual bytes at a {DefaultPageTargetBytes}-byte target.");
        }

        [Fact]
        public async Task MixedNullAndDoubleColumnsKeepActualSpillPagesByteBounded()
        {
            var result = await SpillBatchesAsync(
                stageColumnCount: 10,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 10, 8192,
                        row => row,
                        (_, _) => NullValue.Instance);
                    AddUniformBatch(stage, allocator, 10, 1,
                        _ => 1,
                        (_, _) => new DoubleValue(1.0));
                });

            Assert.Equal(8193, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"A mixed Null/Double spill page contains {result.LargestPageBytes} actual bytes at a {DefaultPageTargetBytes}-byte target.");
        }

        [Fact]
        public async Task ExtraSourceColumnsDoNotOverrunBoundedPageSizing()
        {
            var result = await SpillBatchesAsync(
                stageColumnCount: 1,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 2, 2,
                        row => row,
                        (_, _) => new Int64Value(long.MaxValue),
                        explicitBytes: 64);
                },
                assertPage: page => Assert.Single(page.Keys._data.Columns));

            Assert.Equal(2, result.RowCount);
        }

        [Fact]
        public async Task MixedBooleanAndIntegerColumnsKeepActualSpillPagesByteBounded()
        {
            var result = await SpillBatchesAsync(
                stageColumnCount: 10,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 10, 4096,
                        row => (long)row * 2,
                        (_, _) => new BoolValue(true));
                    AddUniformBatch(stage, allocator, 10, 4096,
                        row => (long)row * 2 + 1,
                        (_, _) => new Int64Value(1));
                });

            Assert.Equal(8192, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"A mixed Boolean/Int64 spill page contains {result.LargestPageBytes} actual bytes at a {DefaultPageTargetBytes}-byte target.");
        }

        [Fact]
        public async Task UnionIntegerChildWideningKeepsActualSpillPagesByteBounded()
        {
            var result = await SpillBatchesAsync(
                stageColumnCount: 10,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 10, 8192,
                        row => (long)row * 2,
                        (row, _) => row == 8191 ? new BoolValue(true) : new Int64Value(1));
                    AddUniformBatch(stage, allocator, 10, 2,
                        row => (long)row * 2 + 1,
                        (row, _) => row == 1 ? new BoolValue(true) : new Int64Value(long.MaxValue));
                });

            Assert.Equal(8194, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"An existing Union child-widening spill page contains {result.LargestPageBytes} actual bytes at a {DefaultPageTargetBytes}-byte target.");
        }

        [Fact]
        public async Task MixedNullAndDoubleStructChildrenKeepActualSpillPagesByteBounded()
        {
            var header = StructHeader.Create("a", "b", "c", "d", "e", "f", "g", "h", "i");
            var nullFields = new IDataValue[header.Count];
            var doubleFields = new IDataValue[header.Count];
            for (int i = 0; i < header.Count; i++)
            {
                nullFields[i] = NullValue.Instance;
                doubleFields[i] = new DoubleValue(1.0);
            }
            var nullStruct = new StructValue(header, nullFields);
            var doubleStruct = new StructValue(header, doubleFields);

            var result = await SpillBatchesAsync(
                stageColumnCount: 2,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 2, 8192, row => row, (_, _) => nullStruct);
                    AddUniformBatch(stage, allocator, 2, 1, _ => 1, (_, _) => doubleStruct);
                });

            Assert.Equal(8193, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"A mixed Null/Double Struct spill page contains {result.LargestPageBytes} actual bytes at a {DefaultPageTargetBytes}-byte target.");
        }

        [Fact]
        public async Task MixedNullAndDoubleListElementsKeepActualSpillPagesByteBounded()
        {
            var nullElements = new IDataValue[9];
            var doubleElements = new IDataValue[9];
            for (int i = 0; i < 9; i++)
            {
                nullElements[i] = NullValue.Instance;
                doubleElements[i] = new DoubleValue(1.0);
            }
            var nullList = new ListValue(nullElements);
            var doubleList = new ListValue(doubleElements);

            var result = await SpillBatchesAsync(
                stageColumnCount: 2,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 2, 8192, row => row, (_, _) => nullList);
                    AddUniformBatch(stage, allocator, 2, 1, _ => 1, (_, _) => doubleList);
                });

            Assert.Equal(8193, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"A mixed Null/Double List spill page contains {result.LargestPageBytes} actual bytes at a {DefaultPageTargetBytes}-byte target.");
        }

        [Fact]
        public async Task MixedNullAndDoubleMapValuesKeepActualSpillPagesByteBounded()
        {
            var nullEntries = new KeyValuePair<IDataValue, IDataValue>[9];
            var doubleEntries = new KeyValuePair<IDataValue, IDataValue>[9];
            for (int i = 0; i < 9; i++)
            {
                var key = new StringValue($"k{i}");
                nullEntries[i] = new KeyValuePair<IDataValue, IDataValue>(key, NullValue.Instance);
                doubleEntries[i] = new KeyValuePair<IDataValue, IDataValue>(key, new DoubleValue(1.5 + i));
            }
            var nullMap = new MapValue(nullEntries);
            var doubleMap = new MapValue(doubleEntries);

            var result = await SpillBatchesAsync(
                stageColumnCount: 2,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 2, 8192, row => (long)row * 2, (_, _) => nullMap);
                    AddUniformBatch(stage, allocator, 2, 1, row => (long)row * 2 + 1, (_, _) => doubleMap);
                });

            Assert.Equal(8193, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"Mixed Null/Double Map spill page reached {result.LargestPageBytes} bytes at target {DefaultPageTargetBytes}.");
        }

        [Fact]
        public async Task RowRefFixedRowByteSizeAndBoundedSpillPages()
        {
            var allocator = GlobalMemoryManager.Instance;
            using (var col = Column.Create(allocator))
            {
                col.Add(new RowRefValue(42));
                Assert.True(col.TryGetFixedRowByteSize(out int fixedBytes, out int validityBytes));
                Assert.Equal(sizeof(ulong), fixedBytes);
                Assert.Equal(0, validityBytes);
            }

            var result = await SpillBatchesAsync(
                stageColumnCount: 2,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, alloc) =>
                {
                    AddUniformBatch(stage, alloc, 2, 8192, row => (long)row * 2, (_, _) => NullValue.Instance);
                    AddUniformBatch(stage, alloc, 2, 1, row => (long)row * 2 + 1, (row, _) => new RowRefValue((ulong)row + 1));
                });

            Assert.Equal(8193, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"Mixed Null/RowRef spill page reached {result.LargestPageBytes} bytes at target {DefaultPageTargetBytes}.");
        }

        [Fact]
        public async Task MismatchedStructHeadersPromoteToUnionAndStayByteBounded()
        {
            var headerA = StructHeader.Create("a1", "a2", "a3", "a4");
            var headerB = StructHeader.Create("b1", "b2", "b3", "b4");
            var valA = new StructValue(headerA, new IDataValue[] { new DoubleValue(1), new DoubleValue(2), new DoubleValue(3), new DoubleValue(4) });
            var valB = new StructValue(headerB, new IDataValue[] { new DoubleValue(5), new DoubleValue(6), new DoubleValue(7), new DoubleValue(8) });

            var result = await SpillBatchesAsync(
                stageColumnCount: 2,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 2, 4096, row => (long)row * 2, (_, _) => valA);
                    AddUniformBatch(stage, allocator, 2, 4096, row => (long)row * 2 + 1, (_, _) => valB);
                });

            Assert.Equal(8192, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"Mismatched StructHeader union-promoted spill page reached {result.LargestPageBytes} bytes at target {DefaultPageTargetBytes}.");
        }

        [Fact]
        public async Task NestedStructWithAlternatingNullAndStructChildrenStaysByteBounded()
        {
            var outerHeader = StructHeader.Create("left", "right");
            var leftHeader = StructHeader.Create("l1", "l2", "l3", "l4");
            var rightHeader = StructHeader.Create("r1", "r2", "r3", "r4");
            var leftStruct = new StructValue(leftHeader, new IDataValue[] { new DoubleValue(1), new DoubleValue(2), new DoubleValue(3), new DoubleValue(4) });
            var rightStruct = new StructValue(rightHeader, new IDataValue[] { new DoubleValue(5), new DoubleValue(6), new DoubleValue(7), new DoubleValue(8) });

            var batch1Val = new StructValue(outerHeader, new IDataValue[] { leftStruct, NullValue.Instance });
            var batch2Val = new StructValue(outerHeader, new IDataValue[] { NullValue.Instance, rightStruct });

            var result = await SpillBatchesAsync(
                stageColumnCount: 2,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 2, 4096, row => (long)row * 2, (_, _) => batch1Val);
                    AddUniformBatch(stage, allocator, 2, 4096, row => (long)row * 2 + 1, (_, _) => batch2Val);
                });

            Assert.Equal(8192, result.RowCount);
            Assert.True(result.LargestPageBytes <= 2 * DefaultPageTargetBytes,
                $"Nested Struct with alternating Null/Struct children reached {result.LargestPageBytes} bytes at target {DefaultPageTargetBytes}.");
        }

        [Fact]
        public async Task ReusingStructMergeStateFromNarrowNestedStructToWiderFlatStructDoesNotThrow()
        {
            var innerHeader = StructHeader.Create("x", "y");
            var narrowNestedHeader = StructHeader.Create("n1", "n2");
            var innerVal = new StructValue(innerHeader, new IDataValue[] { new DoubleValue(1), new DoubleValue(2) });
            var narrowNestedVal = new StructValue(narrowNestedHeader, new IDataValue[] { innerVal, new DoubleValue(3) });

            var wideFlatHeader = StructHeader.Create("f1", "f2", "f3", "f4");
            var wideFlatVal = new StructValue(wideFlatHeader, new IDataValue[]
            {
                new DoubleValue(1), new DoubleValue(2), new DoubleValue(3), new DoubleValue(4)
            });

            var result = await SpillBatchesAsync(
                stageColumnCount: 2,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 2, 4096, row => row, (_, _) => narrowNestedVal);
                    AddUniformBatch(stage, allocator, 2, 4096, row => 100_000L + row, (_, _) => wideFlatVal);
                });

            Assert.Equal(8192, result.RowCount);
        }

        [Fact]
        public async Task WiderScalarStructAfterNarrowNestedStructCanSpillAcrossPages()
        {
            var nested = new StructValue(StructHeader.Create("value"), new IDataValue[] { new DoubleValue(1) });
            var narrow = new StructValue(StructHeader.Create("nested"), new IDataValue[] { nested });
            var wide = new StructValue(StructHeader.Create("left", "right"), new IDataValue[] { new DoubleValue(2), new DoubleValue(3) });

            var result = await SpillBatchesAsync(
                stageColumnCount: 2,
                targetBytes: DefaultPageTargetBytes,
                populateBatches: (stage, allocator) =>
                {
                    AddUniformBatch(stage, allocator, 2, 1, row => (long)row * 2, (_, _) => narrow);
                    AddUniformBatch(stage, allocator, 2, 8192, row => (long)row * 2 + 1, (_, _) => wide);
                });

            Assert.Equal(8193, result.RowCount);
        }

        [Fact]
        public void WiderScalarStructCanReuseStateAfterNarrowNestedStruct()
        {
            var layoutType = typeof(BEpsilonPageMerger).GetNestedType("StructFieldLayout", BindingFlags.NonPublic)!;
            var stateType = typeof(BEpsilonPageMerger).GetNestedType("StructMergeState", BindingFlags.NonPublic)!;
            var constructor = Assert.Single(layoutType.GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic));
            var copyFrom = stateType.GetMethod("CopyFrom")!;
            var reset = stateType.GetMethod("Reset")!;
            var leaf = CreateLayout(StructHeader.Create("value"), new[] { 8 }, new[] { ArrowTypeId.Double }, null);
            var nestedLayouts = Array.CreateInstance(layoutType, 1);
            nestedLayouts.SetValue(leaf, 0);
            var narrow = CreateLayout(StructHeader.Create("nested"), new[] { 8 }, new[] { ArrowTypeId.Struct }, nestedLayouts);
            var wide = CreateLayout(StructHeader.Create("left", "right"), new[] { 8, 8 }, new[] { ArrowTypeId.Double, ArrowTypeId.Double }, null);
            var state = Activator.CreateInstance(stateType)!;

            copyFrom.Invoke(state, new[] { narrow });
            reset.Invoke(state, null);
            copyFrom.Invoke(state, new[] { wide });

            var exception = Record.Exception(() => reset.Invoke(state, null));
            Assert.Null(exception);

            object CreateLayout(StructHeader header, int[] widths, ArrowTypeId[] types, Array? children)
            {
                return constructor.Invoke(new object?[] { header, widths, types, children, widths.Sum(), 0, false });
            }
        }

        private readonly record struct SpillResult(int LargestPageBytes, int RowCount, int PageCount, long TotalInputBytes);

        private static async Task<SpillResult> SpillBatchesAsync(
            int stageColumnCount,
            int targetBytes,
            Action<BEpsilonTreeStage, IMemoryAllocator> populateBatches,
            Action<FlowtideDotNet.Storage.Tree.Internal.BPlusTreeBufferPage<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, MultiJoinWeight, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, MultiJoinWeightContainer>>? assertPage = null)
        {
            var dir = Path.Combine(Path.GetTempPath(), $"bepsilon_page_sizing_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
                using var meter = new Meter($"bepsilon_page_sizing_{Guid.NewGuid():N}");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "t") }
                }, NullLoggerFactory.Instance, meter, "bepsilon_page_sizing", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var allocator = GlobalMemoryManager.Instance;
                var stage = new BEpsilonTreeStage(manager.GetOrCreateClient("stage"), allocator,
                    new List<int> { 0 }, stageColumnCount, "bepsilon_page_sizing", false, false,
                    16 * targetBytes, 16 * targetBytes, 64 * targetBytes, targetBytes, TaskScheduler.Default);
                BEpsilonSiblingBuckets? buckets = null;
                BEpsilonWorkItem? item = null;
                MultiJoinTreeWriter[]? stores = null;
                int freed = 0;
                int largest = 0;
                int rows = 0;
                int pageCount = 0;
                long totalInputBytes = 0;
                try
                {
                    var flags = BindingFlags.NonPublic | BindingFlags.Instance;
                    buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage).GetField("_buckets", flags)!.GetValue(stage)!;
                    populateBatches(stage, allocator);
                    totalInputBytes = stage.LiveRawBytes;
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, true, allocator, CancellationToken.None);
                    stores = (MultiJoinTreeWriter[])typeof(BEpsilonTreeStage).GetField("_bufferStores", flags)!.GetValue(stage)!;
                    item = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(item);
                    pageCount = item!.Pages.Count;
                    while (freed < item.Pages.Count)
                    {
                        var pageRef = item.Pages[freed];
                        var page = await stores[pageRef.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pageRef.PageId);
                        freed++;
                        try
                        {
                            assertPage?.Invoke(page);
                            rows += page.Keys.Count;
                            largest = Math.Max(largest, page.Keys.GetByteSize() + page.Keys.Count * sizeof(int));
                        }
                        finally { page.Dispose(); }
                    }
                }
                finally
                {
                    try
                    {
                        if (item != null)
                        {
                            try
                            {
                                if (stores != null)
                                {
                                    for (int i = freed; i < item.Pages.Count; i++)
                                    {
                                        stores[item.Pages[i].StoreIdx].Staging.FreeBufferPageDirect(item.Pages[i].PageId);
                                    }
                                }
                            }
                            finally { buckets!.ReleaseInFlightBytes(item.ByteSize); }
                        }
                    }
                    finally { await stage.DisposeAsync(); }
                }
                return new SpillResult(largest, rows, pageCount, totalInputBytes);
            }
            finally
            {
                if (Directory.Exists(dir)) Directory.Delete(dir, true);
            }
        }

        private static long AddUniformBatch(
            BEpsilonTreeStage stage,
            IMemoryAllocator allocator,
            int columnCount,
            int rowCount,
            Func<int, long> keyFactory,
            Func<int, int, IDataValue> payloadFactory,
            long? explicitBytes = null)
        {
            var cols = new IColumn[columnCount];
            PrimitiveList<int>? weights = null;
            PrimitiveList<uint>? iters = null;
            EventBatchWeighted? batch = null;
            try
            {
                weights = new PrimitiveList<int>(allocator, rowCount);
                iters = new PrimitiveList<uint>(allocator, rowCount);
                for (int c = 0; c < columnCount; c++) cols[c] = Column.Create(allocator);
                for (int row = 0; row < rowCount; row++)
                {
                    cols[0].Add(new Int64Value(keyFactory(row)));
                    for (int c = 1; c < columnCount; c++)
                    {
                        cols[c].Add(payloadFactory(row, c));
                    }
                    weights.Add(1);
                    iters.Add(0);
                }
                batch = new EventBatchWeighted(weights, iters, new EventBatchData(cols));
                batch.Rent(1);
                long bytes = explicitBytes ?? (StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, rowCount) + rowCount * (long)sizeof(int));
                stage.AddBatch(batch, bytes);
                return bytes;
            }
            finally
            {
                if (batch != null) batch.Return();
                else
                {
                    for (int c = 0; c < cols.Length; c++) cols[c]?.Dispose();
                    weights?.Dispose();
                    iters?.Dispose();
                }
            }
        }
    }
}
