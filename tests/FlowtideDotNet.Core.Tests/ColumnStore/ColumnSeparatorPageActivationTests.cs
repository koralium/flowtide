// Licensed under the Apache License, Version 2.0.

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorPageActivationTests
{
    [Theory]
    [InlineData("list")]
    [InlineData("map")]
    [InlineData("struct")]
    [InlineData("union")]
    [InlineData("liststruct")]
    [InlineData("nullstruct")]
    public void NestedColumnsCanActivateAfterPageRead(string kind)
    {
        foreach (bool retainStoredValue in new[] { false, true })
        {
            var serializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, new MergeJoinInsertComparer([1], 3));
            using var original = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            using var first = Row(kind, 0);
            using var omitted = Row(kind, 1);
            original.InsertShortened(0, Key(first), retainStoredValue ? 2 : 3);
            original.InsertShortened(1, Key(omitted), 1);
            if (!retainStoredValue)
            {
                original.RemoveAt(0);
            }
            using var restored = RoundTrip(serializer, original);
            AssertSame(original, restored);

            using var even = Row(kind, 2);
            using var odd = Row(kind, 3);
            foreach (var page in new[] { original, restored })
            {
                page.Add(Key(even));
                page.InsertShortened(0, Key(odd), 2);
                page.Add(Key(odd));
            }
            AssertSame(original, restored);
            for (int c = 0; c < 3; c++)
            {
                Assert.Equal(original._data.Columns[c].Type, restored._data.Columns[c].Type);
                Assert.Equal(((Column)original._data.Columns[c]).NullCounter,
                    ((Column)restored._data.Columns[c]).NullCounter);
            }
            using var again = RoundTrip(serializer, restored);
            AssertSame(restored, again);
        }
    }

    private static IDataValue Value(string kind, int i)
    {
        var header = StructHeader.Create("a", "b");
        return kind switch
        {
            "list" => new ListValue(new Int64Value(i), new StringValue($"v{i}")),
            "map" => new MapValue(new KeyValuePair<IDataValue, IDataValue>(new StringValue("k"), new Int64Value(i))),
            "struct" => new StructValue(header, new Int64Value(i), new StringValue($"v{i}")),
            "union" => i % 2 == 0 ? new Int64Value(i) : new StringValue($"v{i}"),
            "liststruct" => new ListValue(new StructValue(header, i == 0 ? NullValue.Instance : new Int64Value(i), new StringValue($"v{i}"))),
            "nullstruct" => new StructValue(header, i == 0 ? NullValue.Instance : new Int64Value(i), i == 0 ? NullValue.Instance : new StringValue($"v{i}")),
            _ => throw new ArgumentException(kind)
        };
    }

    private static EventBatchData Row(string kind, int i)
    {
        IColumn[] columns = [new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)];
        columns[0].Add(Value(kind, i));
        columns[1].Add(new Int64Value(i));
        columns[2].Add(Value(kind, i));
        return new EventBatchData(columns);
    }

    private static ColumnRowReference Key(EventBatchData row) => new() { referenceBatch = row, RowIndex = 0 };

    private static ColumnSeparatorKeyContainer RoundTrip(ColumnSeparatorStoreSerializer serializer, ColumnSeparatorKeyContainer keys)
    {
        var writer = new ArrayBufferWriter<byte>();
        serializer.SerializeInternal(writer, keys, 4);
        var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
        var read = (ColumnSeparatorKeyContainer)serializer.DeserializeInternal(ref reader, 4);
        Assert.Equal(0, reader.Remaining);
        return read;
    }

    private static void AssertSame(ColumnSeparatorKeyContainer expected, ColumnSeparatorKeyContainer actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        for (int i = 0; i < expected.Count; i++)
        {
            Assert.Equal(expected.SeparatorLengths!.GetRaw(i), actual.SeparatorLengths!.GetRaw(i));
            for (int c = 0; c < 3; c++)
            {
                Assert.Equal(expected.IsOmitted(c, i), actual.IsOmitted(c, i));
                if (!expected.IsOmitted(c, i))
                {
                    Assert.Equal(0, DataValueComparer.CompareTo(expected._data.Columns[c].GetValueAt(i, default),
                        actual._data.Columns[c].GetValueAt(i, default)));
                }
            }
        }
    }
}
