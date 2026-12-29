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

public class ColumnSeparatorBufferShapeTests
{
    [Fact]
    public void TypeFourRejectsMissingValidityForNullableValues()
    {
        using var rows = new EventBatchData([new Column(GlobalMemoryManager.Instance)]);
        rows.Columns[0].Add(NullValue.Instance);
        rows.Columns[0].Add(new Int64Value(42));
        var (bytes, bufferTable) = Page(rows, 2);
        ReadPage(bytes, page =>
        {
            Assert.Equal(2, page.keys.Count);
            Assert.Equal(42, page.keys.Get(1).referenceBatch.Columns[0].GetValueAt(1, default).AsLong);
        });
        Assert.True(BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(bufferTable + 8)) > 0);
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(bufferTable + 8), 0);
        Refuse(bytes);
    }

    [Fact]
    public void TypeFourRejectsStringDataShorterThanItsOffsets()
    {
        using var rows = new EventBatchData([new Column(GlobalMemoryManager.Instance)]);
        rows.Columns[0].Add(new StringValue(new string('a', 1000)));
        rows.Columns[0].Add(new StringValue(new string('b', 1000)));
        var (bytes, bufferTable) = Page(rows, 2);
        ReadPage(bytes, page =>
        {
            Assert.Equal(2, page.keys.Count);
            Assert.Equal(1000, page.keys.Get(1).referenceBatch.Columns[0].GetValueAt(1, default).AsString.Span.Length);
        });
        Assert.True(BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(bufferTable + 2 * 16 + 8)) >= 2000);
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(bufferTable + 2 * 16 + 8), 1);
        Refuse(bytes);
    }

    [Fact]
    public void TypeFourRejectsMissingNestedValues()
    {
        using var rows = new EventBatchData([new Column(GlobalMemoryManager.Instance)]);
        var header = StructHeader.Create("value");
        rows.Columns[0].Add(new StructValue(header, new DoubleValue(1.5)));
        rows.Columns[0].Add(new StructValue(header, new DoubleValue(2.5)));
        var (bytes, bufferTable) = Page(rows, 2);
        ReadPage(bytes, page =>
        {
            Assert.Equal(2, page.keys.Count);
            Assert.Equal(2.5, page.keys.Get(1).referenceBatch.Columns[0].GetValueAt(1, default).AsStruct.GetAt(0).AsDouble);
        });
        Assert.Equal(2 * sizeof(double), BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(bufferTable + 2 * 16 + 8)));
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(bufferTable + 2 * 16 + 8), 0);
        Refuse(bytes);
    }

    private static void Refuse(byte[] bytes)
    {
        Assert.ThrowsAny<Exception>(() => ReadPage(bytes, _ => { }));
    }

    private static void ReadPage(byte[] bytes, Action<InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer>> verify)
    {
        var keys = new ColumnSeparatorStoreSerializer(1, GlobalMemoryManager.Instance);
        keys.UseSeparators(SeparatorMode.Lengths, new MergeJoinInsertComparer([0], 1));
        using var pages = new BPlusTreeSerializer<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>(
            keys, new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance), GlobalMemoryManager.Instance);
        using var page = (InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer>)pages.Deserialize(new ReadOnlySequence<byte>(bytes), bytes.Length);
        verify(page);
    }

    private static (byte[] bytes, int bufferTable) Page(EventBatchData rows, int count)
    {
        var writer = new ArrayBufferWriter<byte>();
        var prefix = writer.GetSpan(13 + count);
        prefix[0] = 4;
        BinaryPrimitives.WriteInt64LittleEndian(prefix.Slice(1), 7);
        BinaryPrimitives.WriteInt32LittleEndian(prefix.Slice(9), count);
        prefix.Slice(13, count).Clear();
        writer.Advance(13 + count);
        new EventBatchBPlusTreeSerializer().Serialize(writer, rows, count);
        var children = writer.GetSpan(4 + (count + 1) * 8);
        BinaryPrimitives.WriteInt32LittleEndian(children, (count + 1) * 8);
        for (int i = 0; i <= count; i++)
        {
            BinaryPrimitives.WriteInt64LittleEndian(children.Slice(4 + i * 8), 100 + i);
        }
        writer.Advance(4 + (count + 1) * 8);
        var bytes = writer.WrittenSpan.ToArray();
        int batchStart = 13 + count;
        int schemaLength = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(batchStart + 4));
        int headerStart = batchStart + 8 + schemaLength + 8;
        int headerLength = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(headerStart - 4));
        ReadOnlySpan<byte> header = bytes.AsSpan(headerStart, headerLength);
        var message = MessageStruct.GetRootAsMessage(ref header, 0);
        var recordBatch = new RecordBatchStruct(header, message.HeaderPosition());
        return (bytes, headerStart + recordBatch.BuffersStartIndex);
    }
}
