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
using FlowtideDotNet.Core.ColumnStore.Serialization.Serializer;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;
using System.Buffers.Binary;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

// Offsets past their data are refused at read
public class ColumnSeparatorOffsetExtentTests
{
    private const int Rows = 200;

    // A type 4 page of one column, the batch's header located
    private static (byte[] bytes, int buffers, int bodyStart, int nodes) Page(Column column)
    {
        var writer = new ArrayBufferWriter<byte>();
        var prefix = writer.GetSpan(13 + Rows);
        prefix[0] = 4;
        BinaryPrimitives.WriteInt64LittleEndian(prefix.Slice(1), 7);
        BinaryPrimitives.WriteInt32LittleEndian(prefix.Slice(9), Rows);
        prefix.Slice(13, Rows).Clear();
        writer.Advance(13 + Rows);
        new EventBatchBPlusTreeSerializer().Serialize(writer, new EventBatchData([column]), Rows);
        var children = writer.GetSpan(4 + (Rows + 1) * 8);
        BinaryPrimitives.WriteInt32LittleEndian(children, (Rows + 1) * 8);
        for (int i = 0; i <= Rows; i++)
        {
            BinaryPrimitives.WriteInt64LittleEndian(children.Slice(4 + i * 8), 100 + i);
        }
        writer.Advance(4 + (Rows + 1) * 8);
        var bytes = writer.WrittenSpan.ToArray();
        int batchStart = 13 + Rows;
        int schemaLength = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(batchStart + 4));
        int headerStart = batchStart + 8 + schemaLength + 8;
        int headerLength = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(headerStart - 4));
        ReadOnlySpan<byte> header = bytes.AsSpan(headerStart, headerLength);
        var message = MessageStruct.GetRootAsMessage(ref header, 0);
        int position = message.HeaderPosition();
        var recordBatch = new RecordBatchStruct(header, position);
        int nodes = ReadUtils.__vector(in header, in position, ReadUtils.__offset(in header, in position, 6));
        // Each buffer: an int64 offset into the body, then its length
        return (bytes, headerStart + recordBatch.BuffersStartIndex, headerStart + headerLength, headerStart + nodes);
    }

    private static void AssertRefused(byte[] bytes)
    {
        var keys = new ColumnSeparatorStoreSerializer(1, GlobalMemoryManager.Instance);
        keys.UseSeparators(SeparatorMode.Lengths, new MergeJoinInsertComparer([0], 1));
        using var pages = new BPlusTreeSerializer<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>(
            keys, new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance), GlobalMemoryManager.Instance);
        Assert.ThrowsAny<InvalidOperationException>(() =>
        {
            using var page = (InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer>)pages.Deserialize(new ReadOnlySequence<byte>(bytes), bytes.Length);
        });
    }

    [Fact]
    public void TypeFourRejectsStringOffsetsPastTheirData()
    {
        using var column = new Column(GlobalMemoryManager.Instance);
        for (int i = 0; i < Rows; i++)
        {
            column.Add(new StringValue($"value {i}"));
        }
        var (bytes, buffers, _, _) = Page(column);
        // Buffers: validity, offsets, data; the data shrunk to one byte
        int dataLength = buffers + 2 * 16 + 8;
        Assert.True(BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(dataLength)) > 1000);
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(dataLength), 1);
        AssertRefused(bytes);
    }

    [Fact]
    public void TypeFourRejectsListOffsetsPastTheirChild()
    {
        using var column = new Column(GlobalMemoryManager.Instance);
        for (int i = 0; i < Rows; i++)
        {
            column.Add(new ListValue(new Int64Value(i), new Int64Value(i + 1)));
        }
        var (bytes, buffers, bodyStart, _) = Page(column);
        // Buffers: validity, offsets, child validity, child values
        int offsets = bodyStart + (int)BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(buffers + 16));
        Assert.Equal(0, BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(offsets)));
        Assert.Equal(2, BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(offsets + 4)));
        Assert.Equal(2 * Rows, BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(offsets + Rows * 4)));
        // The last row points a million values past the child's 400
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(offsets + Rows * 4), 1_000_000);
        AssertRefused(bytes);
    }

    [Fact]
    public void TypeFourRejectsBinaryOffsetsPastTheirData()
    {
        using var column = new Column(GlobalMemoryManager.Instance);
        for (int i = 0; i < Rows; i++)
        {
            column.Add(new BinaryValue(new byte[] { (byte)i, 1, 2, 3, 4, 5, 6, 7 }));
        }
        var (bytes, buffers, _, _) = Page(column);
        // Buffers: validity, offsets, data; the data shrunk to one byte
        int dataLength = buffers + 2 * 16 + 8;
        Assert.Equal(8 * Rows, BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(dataLength)));
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(dataLength), 1);
        AssertRefused(bytes);
    }

    [Fact]
    public void TypeFourRejectsMapOffsetsPastTheirKeys()
    {
        using var column = new Column(GlobalMemoryManager.Instance);
        for (int i = 0; i < Rows; i++)
        {
            column.Add(new MapValue(new KeyValuePair<IDataValue, IDataValue>(new StringValue("k"), new Int64Value(i))));
        }
        var (bytes, buffers, bodyStart, _) = Page(column);
        // Buffers: validity, offsets, entries validity, keys, values
        int offsets = bodyStart + (int)BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(buffers + 16));
        Assert.Equal(Rows, BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(offsets + Rows * 4)));
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(offsets + Rows * 4), 1_000_000);
        AssertRefused(bytes);
    }

    [Fact]
    public void TypeFourRejectsAMapWithFewerValuesThanKeys()
    {
        using var column = new Column(GlobalMemoryManager.Instance);
        for (int i = 0; i < Rows; i++)
        {
            column.Add(new MapValue(new KeyValuePair<IDataValue, IDataValue>(new StringValue("k"), new Int64Value(i))));
        }
        var (bytes, _, _, nodes) = Page(column);
        // Nodes: the map, its entries, the keys, the values
        Assert.Equal(Rows, BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(nodes + 2 * 16)));
        Assert.Equal(Rows, BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(nodes + 3 * 16)));
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(nodes + 3 * 16), 1);
        AssertRefused(bytes);
    }

    [Fact]
    public void TypeFourRejectsAStructFieldShorterThanTheStruct()
    {
        using var column = new Column(GlobalMemoryManager.Instance);
        var header = StructHeader.Create("a", "b");
        for (int i = 0; i < Rows; i++)
        {
            column.Add(new StructValue(header, new Int64Value(i), new StringValue($"v{i}")));
        }
        var (bytes, _, _, nodes) = Page(column);
        // Nodes: the struct, field a, field b
        Assert.Equal(Rows, BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(nodes)));
        Assert.Equal(Rows, BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(nodes + 16)));
        // Field a holds one row, backed by its buffer
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(nodes + 16), 1);
        AssertRefused(bytes);
    }
}
