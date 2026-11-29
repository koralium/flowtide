using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class UnionMemberCompareMatrixTests
{
    private static IDataValue[] Values(string kind)
    {
        var header = StructHeader.Create("child", "tail");
        return kind switch
        {
            "int" => [new Int64Value(1), new Int64Value(256), new Int64Value(-2)],
            "double" => [new DoubleValue(-0.0), new DoubleValue(double.NaN), new DoubleValue(double.PositiveInfinity)],
            "decimal" => [new DecimalValue(1.0m), new DecimalValue(1.00m), new DecimalValue(-2m)],
            "bool" => [new BoolValue(false), new BoolValue(true), new BoolValue(false)],
            "string" => [new StringValue("a"), new StringValue("z"), new StringValue("")],
            "binary" => [new BinaryValue(new byte[] { 1 }), new BinaryValue(new byte[] { 1, 2 }), new BinaryValue(new byte[] { 0 })],
            "timestamp" => [new TimestampTzValue(10, 0), new TimestampTzValue(10, 60), new TimestampTzValue(20, 0)],
            "rowref" => [new RowRefValue(1), new RowRefValue(1UL << 63), new RowRefValue(ulong.MaxValue)],
            "list" => [new ListValue(new Int64Value(1), NullValue.Instance), new ListValue(new StringValue("a"), new Int64Value(2)), new ListValue(new Int64Value(1), new Int64Value(3))],
            "map" => [Map(new Int64Value(1)), Map(new StringValue("a")), Map(NullValue.Instance)],
            "struct" => [new StructValue(header, new Int64Value(1), NullValue.Instance), new StructValue(header, new StringValue("a"), new Int64Value(2)), new StructValue(header, new ListValue(new Int64Value(3)), new Int64Value(2))],
            _ => throw new ArgumentOutOfRangeException(nameof(kind))
        };
    }

    private static MapValue Map(IDataValue value)
    {
        return new MapValue(new KeyValuePair<IDataValue, IDataValue>(new StringValue("a"), value),
            new KeyValuePair<IDataValue, IDataValue>(new StringValue("b"), new Int64Value(4)));
    }

    private static PrimitiveList<int> Offsets(int count)
    {
        var offsets = new PrimitiveList<int>(GlobalMemoryManager.Instance);
        offsets.Add(ColumnWithOffset.NullValueIndex);
        for (int i = count - 1; i >= 0; i--)
        {
            offsets.Add(i);
        }
        offsets.Add(count - 1);
        return offsets;
    }

    private static IDataValue[] Project(IDataValue[] values, PrimitiveList<int> offsets)
    {
        var result = new IDataValue[offsets.Count];
        for (int i = 0; i < result.Length; i++)
        {
            result[i] = offsets[i] == ColumnWithOffset.NullValueIndex ? NullValue.Instance : values[offsets[i]];
        }
        return result;
    }

    private static void CompareAll(IColumn left, IDataValue[] leftValues, IColumn right, IDataValue[] rightValues)
    {
        for (int i = 0; i < leftValues.Length; i++)
        {
            for (int j = 0; j < rightValues.Length; j++)
            {
                int expected = Math.Sign(DataValueComparer.CompareTo(leftValues[i], rightValues[j]));
                int forward = Math.Sign(left.CompareTo(right, i, j));
                int backward = Math.Sign(right.CompareTo(left, j, i));
                Assert.True(expected == forward, $"Left row {i} ({leftValues[i].Type}), right row {j} ({rightValues[j].Type}): expected {expected}, got {forward}.");
                Assert.True(-expected == backward, $"Reverse of left row {i} ({leftValues[i].Type}), right row {j} ({rightValues[j].Type}): expected {-expected}, got {backward}.");
            }
        }
    }

    [Theory]
    [InlineData("int")]
    [InlineData("double")]
    [InlineData("decimal")]
    [InlineData("bool")]
    [InlineData("string")]
    [InlineData("binary")]
    [InlineData("timestamp")]
    [InlineData("rowref")]
    [InlineData("list")]
    [InlineData("map")]
    [InlineData("struct")]
    public void UnionMembersAndOffsetViewsMatchTheValueComparer(string kind)
    {
        var values = Values(kind);
        IDataValue[] plainValues = [values[0], NullValue.Instance, values[1], values[2]];
        IDataValue different = kind == "string" ? new Int64Value(7) : new StringValue("other type");
        IDataValue[] mixedValues = [NullValue.Instance, values[2], different, values[0], values[1],
            new StructValue(StructHeader.Create("different"), new Int64Value(5)), NullValue.Instance];
        using var plain = Column.Create(GlobalMemoryManager.Instance);
        using var mixed = Column.Create(GlobalMemoryManager.Instance);
        foreach (var value in plainValues)
        {
            plain.Add(value);
        }
        foreach (var value in mixedValues)
        {
            mixed.Add(value);
        }
        Assert.NotEqual(ArrowTypeId.Union, plain.Type);
        Assert.Equal(ArrowTypeId.Union, mixed.Type);
        using var plainOffsets = Offsets(plainValues.Length);
        using var mixedOffsets = Offsets(mixedValues.Length);
        var plainView = new ColumnWithOffset(plain, plainOffsets);
        var mixedView = new ColumnWithOffset(mixed, mixedOffsets);
        var plainViewValues = Project(plainValues, plainOffsets);
        var mixedViewValues = Project(mixedValues, mixedOffsets);

        CompareAll(plain, plainValues, mixed, mixedValues);
        CompareAll(plainView, plainViewValues, mixed, mixedValues);
        CompareAll(plain, plainValues, mixedView, mixedViewValues);
        CompareAll(plainView, plainViewValues, mixedView, mixedViewValues);
    }
}
