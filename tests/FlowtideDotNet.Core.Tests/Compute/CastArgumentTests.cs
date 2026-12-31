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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Type;
using System.Globalization;

namespace FlowtideDotNet.Core.Tests.Compute;

public class CastArgumentTests
{
    [Theory]
    [InlineData(FunctionsComparison.Urn, FunctionsComparison.Equal, "False")]
    [InlineData(FunctionsComparison.Urn, FunctionsComparison.NotEqual, "True")]
    [InlineData(FunctionsComparison.Urn, FunctionsComparison.GreaterThan, "True")]
    [InlineData(FunctionsComparison.Urn, FunctionsComparison.IsDistinctFrom, "True")]
    [InlineData(FunctionsComparison.Urn, FunctionsComparison.Greatest, "5")]
    [InlineData(FunctionsComparison.Urn, FunctionsComparison.NullIf, "5")]
    [InlineData(FunctionsArithmetic.Urn, FunctionsArithmetic.Add, "7")]
    [InlineData(FunctionsArithmetic.Urn, FunctionsArithmetic.Subtract, "3")]
    [InlineData(FunctionsArithmetic.Urn, FunctionsArithmetic.Multiply, "10")]
    public void FunctionGetsTheValueOfEachCast(string urn, string name, string expected)
    {
        Assert.Equal([expected], Run(Function(urn, name, Cast(Field(0), new Int64Type()), Cast(Field(1), new Int64Type())), ["5", "2"]));
        Assert.Equal([expected], Run(Function(urn, name, Cast(Field(0), new DecimalType()), Cast(Field(1), new DecimalType())), ["5", "2"]));
        Assert.Equal([expected], Run(Function(urn, name, Cast(Text("5"), new Int64Type()), Cast(Text("2"), new Int64Type())), ["", ""]));
    }

    public static TheoryData<SubstraitBaseType, string, string> OtherTypes => new()
    {
        { new StringType(), "a", "b" },
        { new BoolType(), "true", "false" },
        { new Fp64Type(), "1.5", "2.5" },
        { new TimestampType(), "2016-12-31T13:30:15", "2017-12-31T13:30:15" }
    };

    [Theory]
    [MemberData(nameof(OtherTypes))]
    public void EveryTypeKeepsTheValueOfEachCast(SubstraitBaseType type, string first, string second)
    {
        var equal = Function(FunctionsComparison.Urn, FunctionsComparison.Equal, Cast(Field(0), type), Cast(Field(1), type));
        Assert.Equal(["False", "True"], Run(equal, [first, second], [first, first]));
    }

    [Fact]
    public void CastsToDifferentTypesKeepTheirValues()
    {
        // 5 as an integer is not equal to '5' as a string, a shared result would be
        Assert.Equal(["False"], Run(Function(FunctionsComparison.Urn, FunctionsComparison.Equal, Cast(Field(0), new Int64Type()), Cast(Field(1), new StringType())), ["5", "5"]));
    }

    [Fact]
    public void NestedCastsKeepTheirValues()
    {
        // CAST(CAST(a AS INT) + CAST(b AS INT) AS decimal) + CAST(CAST(CAST(c AS INT) AS STRING) AS decimal)
        var sum = Cast(Function(FunctionsArithmetic.Urn, FunctionsArithmetic.Add, Cast(Field(0), new Int64Type()), Cast(Field(1), new Int64Type())), new DecimalType());
        var third = Cast(Cast(Cast(Field(2), new Int64Type()), new StringType()), new DecimalType());
        Assert.Equal(["107"], Run(Function(FunctionsArithmetic.Urn, FunctionsArithmetic.Add, sum, third), ["5", "2", "100"]));
    }

    [Fact]
    public void ValueOfThePreviousRowIsNotKept()
    {
        var sum = Function(FunctionsArithmetic.Urn, FunctionsArithmetic.Add, Cast(Field(0), new Int64Type()), Cast(Field(1), new Int64Type()));
        Assert.Equal(["7", null, null, "3"], Run(sum, ["5", "2"], ["x", "2"], ["5", null], ["1", "2"]));
    }

    private static DirectFieldReference Field(int index) => new() { ReferenceSegment = new StructReferenceSegment { Field = index } };

    private static StringLiteral Text(string value) => new() { Value = value };

    private static CastExpression Cast(Expression expression, SubstraitBaseType type) => new() { Expression = expression, Type = type };

    private static ScalarFunction Function(string urn, string name, params Expression[] arguments) => new() { ExtensionUrn = urn, ExtensionName = name, Arguments = [.. arguments] };

    private static string?[] Run(Expression expression, params string?[][] rows)
    {
        var register = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(register);
        var function = ColumnProjectCompiler.CompileToValue(expression, register);

        var columns = new IColumn[rows[0].Length];
        for (int i = 0; i < columns.Length; i++)
        {
            columns[i] = Column.Create(GlobalMemoryManager.Instance);
            foreach (var row in rows)
            {
                columns[i].Add<IDataValue>(row[i] is string text ? new StringValue(text) : NullValue.Instance);
            }
        }
        using var batch = new EventBatchData(columns);
        return rows.Select((_, row) => ToText(function(batch, row))).ToArray();
    }

    private static string? ToText(IDataValue value) => value.Type switch
    {
        ArrowTypeId.Null => null,
        ArrowTypeId.Boolean => value.AsBool.ToString(),
        ArrowTypeId.Int64 => value.AsLong.ToString(CultureInfo.InvariantCulture),
        ArrowTypeId.Decimal128 => value.AsDecimal.ToString(CultureInfo.InvariantCulture),
        _ => value.AsString.ToString()
    };
}
