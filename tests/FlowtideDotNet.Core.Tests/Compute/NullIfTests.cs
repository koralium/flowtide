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
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests.Compute;

public class NullIfTests
{
    public static TheoryData<string> NestedTypes => ["list", "map", "struct", "map in map", "struct in list"];

    [Theory]
    [MemberData(nameof(NestedTypes))]
    public void NestedNumbersAreComparedByValue(string type)
    {
        Assert.Equal(ArrowTypeId.Null, NullIf(Nested(type, new DecimalValue(2m)), Nested(type, new Int64Value(2))));
        Assert.Equal(ArrowTypeId.Null, NullIf(Nested(type, new Int64Value(2)), Nested(type, new DecimalValue(2m))));
        Assert.Equal(ArrowTypeId.Null, NullIf(Nested(type, new DecimalValue(1.5m)), Nested(type, new DoubleValue(1.5))));
        Assert.Equal(ArrowTypeId.Null, NullIf(Nested(type, new DecimalValue(1.5m)), Nested(type, new DecimalValue(1.50m))));
    }

    [Theory]
    [MemberData(nameof(NestedTypes))]
    public void DifferentNestedValuesKeepTheFirstValue(string type)
    {
        var expected = Nested(type, new DecimalValue(2m)).Type;
        Assert.Equal(expected, NullIf(Nested(type, new DecimalValue(2m)), Nested(type, new DecimalValue(3m))));
        Assert.Equal(expected, NullIf(Nested(type, new DecimalValue(2m)), Nested(type, new StringValue("2"))));
        Assert.Equal(expected, NullIf(Nested(type, new DecimalValue(2m)), Nested(type, NullValue.Instance)));
        // The value after the nested one is compared too
        Assert.Equal(expected, NullIf(Nested(type, new Int64Value(2), last: 1), Nested(type, new Int64Value(2), last: 9)));
    }

    [Fact]
    public void DifferentStructKeepsItsNamesAndValues()
    {
        var first = new StructValue(StructHeader.Create("a", "b"), new Int64Value(1), new StringValue("x"));

        using var batch = Batch(first, new StructValue(StructHeader.Create("a", "b"), new Int64Value(1), new StringValue("y")));
        var result = Compile(Field(0), Field(1))(batch, 0).AsStruct;
        Assert.Equal(["a", "b"], result.Header);
        Assert.Equal(1, result.GetAt(0).AsLong);
        Assert.Equal("x", result.GetAt(1).AsString.ToString());

        Assert.Equal(ArrowTypeId.Struct, NullIf(first, new StructValue(StructHeader.Create("a", "c"), new Int64Value(1), new StringValue("x"))));
    }

    [Fact]
    public void MapKeysAreEqualOnlyWithTheSameTypeAndPlace()
    {
        var integerKey = new MapValue(Entry(new Int64Value(1), "a"));
        Assert.Equal(ArrowTypeId.Null, NullIf(integerKey, integerKey));
        Assert.Equal(ArrowTypeId.Map, NullIf(integerKey, new MapValue(Entry(new DecimalValue(1m), "a"))));

        // Also inside a key
        static MapValue ListKey(IDataValue item) => new(Entry(new ListValue(item), "a"));
        Assert.Equal(ArrowTypeId.Null, NullIf(ListKey(new Int64Value(1)), ListKey(new Int64Value(1))));
        Assert.Equal(ArrowTypeId.Map, NullIf(ListKey(new Int64Value(1)), ListKey(new DecimalValue(1m))));

        // One map starts with all the entries of the other
        var longer = new MapValue(Entry(new Int64Value(1), "a"), Entry(new Int64Value(2), "b"));
        Assert.Equal(ArrowTypeId.Map, NullIf(integerKey, longer));
        Assert.Equal(ArrowTypeId.Map, NullIf(longer, integerKey));

        // The same key can be in a map more than once
        var first = new MapValue(Entry(new StringValue("a"), "1"), Entry(new StringValue("a"), "1"), Entry(new StringValue("b"), "2"));
        var second = new MapValue(Entry(new StringValue("a"), "1"), Entry(new StringValue("b"), "2"), Entry(new StringValue("b"), "2"));
        Assert.Equal(ArrowTypeId.Null, NullIf(first, first));
        Assert.Equal(ArrowTypeId.Map, NullIf(first, second));
        Assert.Equal(ArrowTypeId.Map, NullIf(second, first));
    }

    [Theory]
    [InlineData("map")]
    [InlineData("struct")]
    public void ValuesInsideAMapKeyMustHaveTheSameType(string type)
    {
        var integer = new MapValue(Entry(Nested(type, new Int64Value(2)), "a"));
        var decimalValue = new MapValue(Entry(Nested(type, new DecimalValue(2m)), "a"));
        Assert.Equal(ArrowTypeId.Null, NullIf(integer, integer));
        Assert.Equal(ArrowTypeId.Map, NullIf(integer, decimalValue));
        Assert.Equal(ArrowTypeId.Map, NullIf(decimalValue, integer));
    }

    [Fact]
    public void ListsAreComparedInTheirOwnRowAndWithEveryItem()
    {
        var columns = new IColumn[] { Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance) };
        columns[0].Add<IDataValue>(new ListValue(new Int64Value(1), new Int64Value(2)));
        columns[1].Add<IDataValue>(new ListValue(new Int64Value(9), new Int64Value(9)));
        columns[0].Add<IDataValue>(new ListValue(new Int64Value(3), new Int64Value(4)));
        columns[1].Add<IDataValue>(new ListValue(new Int64Value(3), new Int64Value(4)));
        using var batch = new EventBatchData(columns);
        var nullIf = Compile(Field(0), Field(1));
        Assert.Equal(ArrowTypeId.List, nullIf(batch, 0).Type);
        Assert.Equal(ArrowTypeId.Null, nullIf(batch, 1).Type);

        // One list starts with all the items of the other
        Assert.Equal(ArrowTypeId.List, NullIf(new ListValue(new Int64Value(2)), new ListValue(new Int64Value(2), new Int64Value(1))));
        Assert.Equal(ArrowTypeId.List, NullIf(new ListValue(new Int64Value(2), new Int64Value(1)), new ListValue(new Int64Value(2))));
    }

    [Theory]
    [InlineData("map")]
    [InlineData("struct")]
    [InlineData("empty map")]
    [InlineData("list")]
    public void NestedValuesAreComparedWithoutAllocating(string type)
    {
        using var batch = Batch(Nested(type, new Int64Value(2)), Nested(type, new Int64Value(2)));
        var readFirst = ColumnProjectCompiler.CompileToValue(Field(0), Register());
        var readSecond = ColumnProjectCompiler.CompileToValue(Field(1), Register());
        var nullIf = Compile(Field(0), Field(1));
        Assert.Equal(ArrowTypeId.Null, nullIf(batch, 0).Type);

        var readBytes = AllocatedBytes(() => { readFirst(batch, 0); readSecond(batch, 0); });
        var nullIfBytes = AllocatedBytes(() => nullIf(batch, 0));

        // One container for each call would be over 100,000 bytes
        Assert.True(nullIfBytes <= readBytes + 1000, $"NULLIF allocated {nullIfBytes} bytes, reading its arguments {readBytes} bytes");
    }

    [Fact]
    public void ItemsOfAMapKeyAreComparedWithoutAllocating()
    {
        // Reading a key that is a list makes one object, whatever the number of items
        static MapValue Map(int count) => new(Entry(new ListValue(Enumerable.Range(0, count).Select(i => (IDataValue)new Int64Value(i)).ToArray()), "a"));
        using var smallBatch = Batch(Map(1), Map(1));
        using var largeBatch = Batch(Map(100), Map(100));
        var nullIf = Compile(Field(0), Field(1));
        Assert.Equal(ArrowTypeId.Null, nullIf(largeBatch, 0).Type);
        var smallBytes = AllocatedBytes(() => nullIf(smallBatch, 0));
        var largeBytes = AllocatedBytes(() => nullIf(largeBatch, 0));
        Assert.True(largeBytes <= smallBytes + 1000, $"100 items allocated {largeBytes} bytes, 1 item {smallBytes} bytes");
    }

    [Fact]
    public void DoubleIsEqualToItsOwnCastToDecimal()
    {
        var random = new Random(1);
        var function = Compile(new CastExpression { Expression = Field(0), Type = new DecimalType() }, Field(0));
        for (int i = 0; i < 1000; i++)
        {
            var value = random.NextDouble() * Math.Pow(10, random.Next(-5, 20));
            using var batch = Batch(new DoubleValue(value));
            Assert.True(function(batch, 0).IsNull, $"{value:R} is not equal to its cast");
        }
    }

    private static IDataValue Nested(string type, IDataValue value, long last = 1)
    {
        IDataValue lastValue = new Int64Value(last);
        return type switch
        {
            "list" => new ListValue(value, lastValue),
            "map" => Map(value, lastValue),
            "struct" => new StructValue(StructHeader.Create("a", "b"), value, lastValue),
            "map in map" => Map(Map(value, new Int64Value(5)), lastValue),
            "struct in list" => new ListValue(new StructValue(StructHeader.Create("a"), value), lastValue),
            "empty map" => new MapValue(Array.Empty<KeyValuePair<IDataValue, IDataValue>>()),
            _ => throw new ArgumentException(type)
        };
    }

    private static MapValue Map(IDataValue a, IDataValue b) => new(
        new KeyValuePair<IDataValue, IDataValue>(new StringValue("a"), a),
        new KeyValuePair<IDataValue, IDataValue>(new StringValue("b"), b));

    private static ArrowTypeId NullIf(IDataValue x, IDataValue y)
    {
        using var batch = Batch(x, y);
        return Compile(Field(0), Field(1))(batch, 0).Type;
    }

    private static Func<EventBatchData, int, IDataValue> Compile(Expression x, Expression y) => ColumnProjectCompiler.CompileToValue(new ScalarFunction
    {
        ExtensionUrn = FunctionsComparison.Urn,
        ExtensionName = FunctionsComparison.NullIf,
        Arguments = [x, y]
    }, Register());

    private static FunctionsRegister Register()
    {
        var register = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(register);
        return register;
    }

    private static DirectFieldReference Field(int index) => new() { ReferenceSegment = new StructReferenceSegment { Field = index } };

    private static EventBatchData Batch(params IDataValue[] values)
    {
        var columns = new IColumn[values.Length];
        for (int i = 0; i < values.Length; i++)
        {
            columns[i] = Column.Create(GlobalMemoryManager.Instance);
            columns[i].Add(values[i]);
        }
        return new EventBatchData(columns);
    }

    private static long AllocatedBytes(Action action)
    {
        // The first calls run code that is not optimized, which can allocate more
        for (int i = 0; i < 10_000; i++)
        {
            action();
        }
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 1000; i++)
        {
            action();
        }
        return GC.GetAllocatedBytesForCurrentThread() - before;
    }

    private static KeyValuePair<IDataValue, IDataValue> Entry(IDataValue key, string value) => new(key, new StringValue(value));
}
