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
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorNestedExtentTests
{
    [Fact]
    public async Task DisposedManagersBoundSerializerCannotCorruptAnAppendTreeCheckpoint()
    {
        string dir1 = $"./data/temp/r3_disposed_tree_{Guid.NewGuid():N}";
        string dir2 = $"./data/temp/r3_append_reuse_{Guid.NewGuid():N}";
        using var storage1 = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        using var storage2 = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        using var meter = new Meter("r3_append_reuse");
        try
        {
            var serializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);

            using (var manager1 = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage1,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = dir1 }
            }, NullLoggerFactory.Instance, meter, "r3_m1", GlobalMemoryManager.Instance))
            {
                await manager1.InitializeAsync();
                await manager1.GetOrCreateClient("node").GetOrCreateTree("tree", Options(serializer, SeparatorMode.Lengths));
            }

            // The first manager is gone; the serializer still says 4
            Assert.Equal(4, serializer.InternalPageType);

            using (var manager2 = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage2,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = dir2 }
            }, NullLoggerFactory.Instance, meter, "r3_m2", GlobalMemoryManager.Instance))
            {
                await manager2.InitializeAsync();
                IAppendTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> append;
                try
                {
                    append = await manager2.GetOrCreateClient("node").GetOrCreateAppendTree("append", Options(serializer, SeparatorMode.FullKeys));
                }
                catch (Exception ex) when (ex is InvalidOperationException or NotSupportedException)
                {
                    // Refusing a bound serializer for an append tree preserves durability.
                    return;
                }

                var first = new Column(GlobalMemoryManager.Instance);
                var second = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < 128; i++)
                {
                    first.Add(new Int64Value(i));
                    second.Add(new Int64Value(i));
                }
                using var rows = new EventBatchData(new IColumn[] { first, second });
                for (int i = 0; i < 128; i++)
                {
                    await append.Append(new ColumnRowReference { referenceBatch = rows, RowIndex = i }, i);
                }
                await append.Commit();
                await manager2.CheckpointAsync();
            }

            using var restored = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage2,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = dir2 }
            }, NullLoggerFactory.Instance, meter, "r3_m3", GlobalMemoryManager.Instance);
            await restored.InitializeAsync();
            var reopened = await restored.GetOrCreateClient("node").GetOrCreateAppendTree(
                "append",
                Options(new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance), SeparatorMode.FullKeys));
            Assert.NotNull(reopened);
        }
        finally
        {
            if (Directory.Exists(dir1)) Directory.Delete(dir1, true);
            if (Directory.Exists(dir2)) Directory.Delete(dir2, true);
        }
    }

    [Fact]
    public void TypeFourRejectsStructChildWithZeroByteValueBuffer()
    {
        const int rows = 200;
        var header = StructHeader.Create("a");
        using var column = new Column(GlobalMemoryManager.Instance);
        for (int i = 0; i < rows; i++)
        {
            column.Add(new StructValue(header, new Int64Value(long.MaxValue - i)));
        }

        var writer = new ArrayBufferWriter<byte>();
        var prefix = writer.GetSpan(13 + rows);
        prefix[0] = 4;
        BinaryPrimitives.WriteInt64LittleEndian(prefix.Slice(1), 7);
        BinaryPrimitives.WriteInt32LittleEndian(prefix.Slice(9), rows);
        prefix.Slice(13, rows).Clear();
        writer.Advance(13 + rows);
        new EventBatchBPlusTreeSerializer().Serialize(writer, new EventBatchData([column]), rows);
        var children = writer.GetSpan(4 + (rows + 1) * 8);
        BinaryPrimitives.WriteInt32LittleEndian(children, (rows + 1) * 8);
        for (int i = 0; i <= rows; i++)
        {
            BinaryPrimitives.WriteInt64LittleEndian(children.Slice(4 + i * 8), 100 + i);
        }
        writer.Advance(4 + (rows + 1) * 8);

        var bytes = writer.WrittenSpan.ToArray();
        int batchStart = 13 + rows;
        int schemaLength = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(batchStart + 4));
        int headerStart = batchStart + 8 + schemaLength + 8;
        int headerLength = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(headerStart - 4));
        ReadOnlySpan<byte> msgHeader = bytes.AsSpan(headerStart, headerLength);
        var message = MessageStruct.GetRootAsMessage(ref msgHeader, 0);
        var recordBatch = new RecordBatchStruct(msgHeader, message.HeaderPosition());

        // Buffer 2 holds the child values
        int childValueBufferLengthOffset = headerStart + recordBatch.BuffersStartIndex + 2 * 16 + 8;
        Assert.Equal(rows * sizeof(long), BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(childValueBufferLengthOffset)));
        // Zero bytes of child values, the row count kept
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(childValueBufferLengthOffset), 0);

        var keys = new ColumnSeparatorStoreSerializer(1, GlobalMemoryManager.Instance);
        keys.UseSeparators(SeparatorMode.Lengths, new MergeJoinInsertComparer([0], 1));
        using var pages = new BPlusTreeSerializer<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>(
            keys, new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance), GlobalMemoryManager.Instance);

        Assert.ThrowsAny<Exception>(() =>
        {
            using var page = (InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer>)pages.Deserialize(new ReadOnlySequence<byte>(bytes), bytes.Length);
        });
    }

    private static BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> Options(
        ColumnSeparatorStoreSerializer serializer, SeparatorMode mode) => new()
    {
        Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2),
        SeparatorMode = mode,
        KeySerializer = serializer,
        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
        MemoryAllocator = GlobalMemoryManager.Instance,
        UseByteBasedPageSizes = true,
        PageSizeBytes = 256,
        BucketSize = 8
    };
}
