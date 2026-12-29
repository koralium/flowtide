using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class UnionCompareOrderTests
{
    private static IDataValue Scalar(Random random)
    {
        switch (random.Next(9))
        {
            case 0: return NullValue.Instance;
            case 1: return new Int64Value(random.Next(3));
            case 2: return new StringValue(((char)('a' + random.Next(3))).ToString());
            case 3:
                switch (random.Next(4))
                {
                    case 0: return new DoubleValue(double.NaN);
                    case 1: return new DoubleValue(-0.0);
                    case 2: return new DoubleValue(0.0);
                    default: return new DoubleValue(1.0);
                }
            case 4: return new DecimalValue(random.Next(3) switch { 0 => 1.0m, 1 => 1.00m, _ => 2m });
            case 5: return new BoolValue(random.Next(2) == 0);
            case 6: return new TimestampTzValue(random.Next(2), 0);
            case 7: return new BinaryValue(new byte[] { (byte)random.Next(2), 1 });
            default: return new Int64Value(random.Next(3));
        }
    }

    private static readonly StructHeader s_ab = StructHeader.Create("a", "b");
    private static readonly StructHeader s_ac = StructHeader.Create("a", "c");
    private static readonly StructHeader s_a = StructHeader.Create("a");

    private static IDataValue Value(Random random, int kind, int depth)
    {
        switch (kind)
        {
            case 0:
                {
                    var header = random.Next(3) switch { 0 => s_ab, 1 => s_ac, _ => s_a };
                    var values = new IDataValue[header.Count];
                    for (int i = 0; i < values.Length; i++)
                    {
                        values[i] = depth > 0 && random.Next(3) == 0 ? Value(random, random.Next(4), depth - 1) : Scalar(random);
                    }
                    return new StructValue(header, values);
                }
            case 1:
                {
                    int count = random.Next(3);
                    var values = new IDataValue[count];
                    for (int i = 0; i < count; i++)
                    {
                        values[i] = depth > 0 && random.Next(3) == 0 ? Value(random, random.Next(4), depth - 1) : Scalar(random);
                    }
                    return new ListValue(values);
                }
            case 2:
                {
                    int count = random.Next(3);
                    var pairs = new List<KeyValuePair<IDataValue, IDataValue>>();
                    var used = new HashSet<string>();
                    for (int i = 0; i < count; i++)
                    {
                        var key = "k" + random.Next(3);
                        if (used.Add(key))
                        {
                            pairs.Add(new KeyValuePair<IDataValue, IDataValue>(new StringValue(key), depth > 0 && random.Next(3) == 0 ? Value(random, random.Next(4), depth - 1) : Scalar(random)));
                        }
                    }
                    return new MapValue(pairs);
                }
            default:
                return Scalar(random);
        }
    }

    private sealed class Side : IDisposable
    {
        public required IColumn Column;
        public required List<IDataValue> Values;
        public required string Name;
        public List<IDisposable> Owned = new();

        public void Dispose()
        {
            foreach (var owned in Owned)
            {
                owned.Dispose();
            }
        }
    }

    private static Side Plain(List<IDataValue> values, string name)
    {
        var column = Column.Create(GlobalMemoryManager.Instance);
        foreach (var value in values)
        {
            column.Add(value);
        }
        var side = new Side { Column = column, Values = values, Name = name };
        side.Owned.Add(column);
        return side;
    }

    private static Side Offset(Side inner, Random random)
    {
        var offsets = new PrimitiveList<int>(GlobalMemoryManager.Instance);
        var values = new List<IDataValue>();
        for (int i = 0; i < inner.Values.Count; i++)
        {
            if (random.Next(6) == 0)
            {
                offsets.Add(ColumnWithOffset.NullValueIndex);
                values.Add(NullValue.Instance);
            }
            else
            {
                int at = random.Next(inner.Values.Count);
                offsets.Add(at);
                values.Add(inner.Values[at]);
            }
        }
        var side = new Side { Column = new ColumnWithOffset(inner.Column, offsets), Values = values, Name = "offset(" + inner.Name + ")" };
        side.Owned.Add(offsets);
        return side;
    }

    private static void Check(Side left, Side right)
    {
        for (int i = 0; i < left.Values.Count; i++)
        {
            for (int j = 0; j < right.Values.Count; j++)
            {
                int expected = Math.Sign(DataValueComparer.Instance.Compare(left.Values[i], right.Values[j]));
                int actual = Math.Sign(left.Column.CompareTo(right.Column, i, j));
                Assert.True(expected == actual, $"{left.Name}[{i}] {left.Values[i]} vs {right.Name}[{j}] {right.Values[j]}: comparer {expected}, columns {actual}");
                int byValue = Math.Sign(left.Column.CompareTo(i, right.Values[j], default));
                Assert.True(expected == byValue, $"{left.Name}[{i}] {left.Values[i]} vs value {right.Values[j]}: comparer {expected}, by value {byValue}");
            }
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    public void UnionAndTypedColumnsOrderAsTheComparer(int seed)
    {
        var random = new Random(seed);
        var mixedValues = Enumerable.Range(0, 50).Select(x => Value(random, random.Next(4), 1)).ToList();
        var sides = new List<Side>();
        try
        {
            sides.Add(Plain(mixedValues, "mixed"));
            for (int kind = 0; kind < 4; kind++)
            {
                var kindValues = new List<IDataValue>();
                while (kindValues.Count < 40)
                {
                    var value = kind == 3 ? new Int64Value(random.Next(3)) : Value(random, kind, 1);
                    kindValues.Add(random.Next(8) == 0 ? NullValue.Instance : value);
                }
                sides.Add(Plain(kindValues, "kind" + kind));
            }
            int plainCount = sides.Count;
            for (int s = 0; s < plainCount; s++)
            {
                sides.Add(Offset(sides[s], random));
            }
            foreach (var left in sides)
            {
                foreach (var right in sides)
                {
                    if (left.Column.Type != ArrowTypeId.Union && right.Column.Type != ArrowTypeId.Union)
                    {
                        continue;
                    }
                    Check(left, right);
                }
            }
        }
        finally
        {
            foreach (var side in sides)
            {
                side.Dispose();
            }
        }
    }

    [Fact]
    public void AllNullColumnAgainstAUnionOrdersAsTheComparer()
    {
        var random = new Random(9);
        var mixedValues = Enumerable.Range(0, 30).Select(x => Value(random, random.Next(4), 1)).ToList();
        using var mixed = Plain(mixedValues, "mixed");
        using var nulls = Plain(Enumerable.Range(0, 5).Select(x => (IDataValue)NullValue.Instance).ToList(), "nulls");
        Check(mixed, nulls);
        Check(nulls, mixed);
    }
}
