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

using FlexBuffers;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Type;
using System.Globalization;
using LinqExpression = System.Linq.Expressions.Expression;

namespace FlowtideDotNet.Core.Tests.Compute;

public class CastCultureTests
{
    public static TheoryData<string, SubstraitBaseType, double, string> Numbers => new()
    {
        { "1.5", new Fp64Type(), 1.5, "1.5" },
        { "-1234.5", new Fp64Type(), -1234.5, "-1234.5" },
        { "1,234.5", new Fp64Type(), 1234.5, "1234.5" },
        { "1.5", new DecimalType(), 1.5, "1.5" },
        { "-1234.5", new DecimalType(), -1234.5, "-1234.5" },
        { "1,234.5", new DecimalType(), 1234.5, "1234.5" },
        { "-5", new Int64Type(), -5, "-5" }
    };

    [Theory]
    [MemberData(nameof(Numbers))]
    public void CastDoesNotDependOnTheLanguageOfTheComputer(string text, SubstraitBaseType type, double number, string written)
    {
        var toNumber = new CastExpression { Expression = new StringLiteral { Value = text }, Type = type };
        var toText = new CastExpression { Expression = toNumber, Type = new StringType() };
        var concat = new ScalarFunction { ExtensionUrn = FunctionsString.Urn, ExtensionName = FunctionsString.Concat, Arguments = [new StringLiteral { Value = "x" }, toNumber] };

        var before = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = OtherLanguage();
        try
        {
            Assert.Equal(number, ToDouble(RunColumn(toNumber)));
            Assert.Equal(written, RunColumn(toText).AsString.ToString());
            Assert.Equal("x" + written, RunColumn(concat).AsString.ToString());

            Assert.Equal(number, ToDouble(RunRow(toNumber)));
            Assert.Equal(written, RunRow(toText).AsString);
            Assert.Equal("x" + written, RunRow(concat).AsString);
        }
        finally
        {
            CultureInfo.CurrentCulture = before;
        }
    }

    [Theory]
    [InlineData("\u061C-5", null)]
    [InlineData("∞", null)]
    [InlineData("Infinity", double.PositiveInfinity)]
    public void TextInTheFormatOfTheComputerIsNotRead(string text, double? number)
    {
        var toDouble = new CastExpression { Expression = new StringLiteral { Value = text }, Type = new Fp64Type() };
        var toDecimal = new CastExpression { Expression = new StringLiteral { Value = text }, Type = new DecimalType() };
        var toInteger = new CastExpression { Expression = new StringLiteral { Value = text }, Type = new Int64Type() };

        var before = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = OtherLanguage();
        try
        {
            Assert.Equal(number == null, RunColumn(toDouble).IsNull);
            Assert.Equal(number == null, RunRow(toDouble).IsNull);
            foreach (var expression in new[] { toDecimal, toInteger })
            {
                Assert.True(RunColumn(expression).IsNull);
                Assert.True(RunRow(expression).IsNull);
            }
            if (number != null)
            {
                Assert.Equal(number.Value, ToDouble(RunColumn(toDouble)));
                Assert.Equal(number.Value, ToDouble(RunRow(toDouble)));
                Assert.Equal(text, RunColumn(new CastExpression { Expression = toDouble, Type = new StringType() }).AsString.ToString());
                Assert.Equal(text, RunRow(new CastExpression { Expression = toDouble, Type = new StringType() }).AsString);
            }
        }
        finally
        {
            CultureInfo.CurrentCulture = before;
        }
    }

    // As in German, with the minus sign of Arabic and the infinity sign that most languages have
    private static CultureInfo OtherLanguage()
    {
        var culture = (CultureInfo)CultureInfo.InvariantCulture.Clone();
        culture.NumberFormat.NumberDecimalSeparator = ",";
        culture.NumberFormat.NumberGroupSeparator = ".";
        culture.NumberFormat.NegativeSign = "\u061C-";
        culture.NumberFormat.PositiveInfinitySymbol = "∞";
        return culture;
    }

    private static double ToDouble(IDataValue value) => value.Type switch
    {
        ArrowTypeId.Double => value.AsDouble,
        ArrowTypeId.Decimal128 => (double)value.AsDecimal,
        ArrowTypeId.Int64 => value.AsLong,
        _ => double.NaN
    };

    private static double ToDouble(FlxValue value) => value.ValueType switch
    {
        FlexBuffers.Type.Float => value.AsDouble,
        FlexBuffers.Type.Decimal => (double)value.AsDecimal,
        FlexBuffers.Type.Int => value.AsLong,
        _ => double.NaN
    };

    private static IDataValue RunColumn(Expression expression) => ColumnProjectCompiler.CompileToValue(expression, Register())(new EventBatchData([]), 0);

    private static FlxValue RunRow(Expression expression)
    {
        var visitor = new FlowtideExpressionVisitor(Register(), typeof(object));
        return LinqExpression.Lambda<Func<FlxValue>>(visitor.Visit(expression, new ParametersInfo([], []))!).Compile()();
    }

    private static FunctionsRegister Register()
    {
        var register = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(register);
        return register;
    }
}
