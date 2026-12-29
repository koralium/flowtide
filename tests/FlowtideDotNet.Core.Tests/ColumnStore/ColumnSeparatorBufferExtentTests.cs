// Licensed under the Apache License, Version 2.0.

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;
using System.Buffers.Binary;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorBufferExtentTests
{
    [Fact]
    public void TypeFourRejectsValuesBufferShorterThanItsRows()
    {
        const int rows = 200;
        using var column = new Column(GlobalMemoryManager.Instance);
        for (int i = 0; i < rows; i++)
        {
            column.Add(new Int64Value(long.MaxValue - i));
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
        ReadOnlySpan<byte> header = bytes.AsSpan(headerStart, headerLength);
        var message = MessageStruct.GetRootAsMessage(ref header, 0);
        var recordBatch = new RecordBatchStruct(header, message.HeaderPosition());
        int valueBufferLength = headerStart + recordBatch.BuffersStartIndex + 16 + 8;
        Assert.Equal(rows * sizeof(long), BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(valueBufferLength)));
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(valueBufferLength), 1);

        var keys = new ColumnSeparatorStoreSerializer(1, GlobalMemoryManager.Instance);
        keys.UseSeparators(SeparatorMode.Lengths, new MergeJoinInsertComparer([0], 1));
        using var pages = new BPlusTreeSerializer<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>(
            keys, new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance), GlobalMemoryManager.Instance);
        Assert.ThrowsAny<Exception>(() =>
        {
            using var page = (InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer>)pages.Deserialize(new ReadOnlySequence<byte>(bytes), bytes.Length);
        });
    }
}
