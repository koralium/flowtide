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

public class ColumnSeparatorStrictDecodingTests
{
    private static BPlusTreeSerializer<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>> Pages()
    {
        var keys = new ColumnSeparatorStoreSerializer(1, GlobalMemoryManager.Instance);
        keys.UseSeparators(SeparatorMode.Lengths, new MergeJoinInsertComparer(new List<int> { 0 }, 1));
        return new(keys, new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance), GlobalMemoryManager.Instance);
    }

    private static byte[] PageBytes(int actualRows, int declaredRows)
    {
        using var column = new Column(GlobalMemoryManager.Instance);
        for (int i = 0; i < actualRows; i++)
        {
            column.Add(new Int64Value(i + 10));
        }
        var writer = new ArrayBufferWriter<byte>();
        var header = writer.GetSpan(13 + declaredRows);
        header[0] = 4;
        BinaryPrimitives.WriteInt64LittleEndian(header.Slice(1), 7);
        BinaryPrimitives.WriteInt32LittleEndian(header.Slice(9), declaredRows);
        header.Slice(13, declaredRows).Clear();
        writer.Advance(13 + declaredRows);
        new EventBatchBPlusTreeSerializer().Serialize(writer, new EventBatchData([column]), declaredRows);
        var children = writer.GetSpan(4 + (declaredRows + 1) * 8);
        BinaryPrimitives.WriteInt32LittleEndian(children, (declaredRows + 1) * 8);
        for (int i = 0; i <= declaredRows; i++)
        {
            BinaryPrimitives.WriteInt64LittleEndian(children.Slice(4 + i * 8), 100 + i);
        }
        writer.Advance(4 + (declaredRows + 1) * 8);
        return writer.WrittenSpan.ToArray();
    }

    [Fact]
    public void TypeFourRejectsColumnShorterThanSeparatorCount()
    {
        var bytes = PageBytes(actualRows: 1, declaredRows: 2);
        using var pages = Pages();
        Assert.Throws<InvalidOperationException>(() =>
        {
            using var page = (InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer>)pages.Deserialize(new ReadOnlySequence<byte>(bytes), bytes.Length);
            Assert.Equal(2, page.keys.Count);
            Assert.Equal(1, page.keys._data.Columns[0].Count);
        });
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(1)]
    public void TypeFourRejectsExtentDifferentFromLength(int delta)
    {
        var bytes = PageBytes(actualRows: 1, declaredRows: 1);
        using var pages = Pages();
        Assert.Throws<InvalidOperationException>(() =>
        {
            using var page = (InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer>)pages.Deserialize(new ReadOnlySequence<byte>(bytes), bytes.Length + delta);
        });
    }

    [Theory]
    [InlineData("batch")]
    [InlineData("column")]
    [InlineData("buffer")]
    public void TypeFourRejectsDimensionsOutsideIntRange(string dimension)
    {
        var bytes = PageBytes(actualRows: 1, declaredRows: 1);
        int batchStart = 14;
        int schemaLength = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(batchStart + 4));
        int headerStart = batchStart + 8 + schemaLength + 8;
        int headerLength = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(headerStart - 4));
        ReadOnlySpan<byte> header = bytes.AsSpan(headerStart, headerLength);
        var message = MessageStruct.GetRootAsMessage(ref header, 0);
        int position = message.HeaderPosition();
        int field;
        if (dimension == "batch")
        {
            field = position + ReadUtils.__offset(in header, in position, 4);
        }
        else if (dimension == "column")
        {
            int offset = ReadUtils.__offset(in header, in position, 6);
            field = ReadUtils.__vector(in header, in position, offset);
        }
        else
        {
            field = new RecordBatchStruct(header, position).BuffersStartIndex + 16 + 8;
        }
        long original = BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(headerStart + field));
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(headerStart + field), (1L << 32) + original);
        using var pages = Pages();
        Assert.Throws<InvalidOperationException>(() =>
        {
            using var page = (InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer>)pages.Deserialize(new ReadOnlySequence<byte>(bytes), bytes.Length);
        });
    }
}
