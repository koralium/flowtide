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
using FlowtideDotNet.Core.Compute.Columnar;
using System.Globalization;
using System.Text;

namespace FlowtideDotNet.Core.Tests.Compute;

public class CastToDecimalTests
{
    [Theory]
    [InlineData("0")]
    [InlineData("7")]
    [InlineData("-7")]
    [InlineData("1.50")]
    [InlineData("-1.50")]
    [InlineData("0.000")]
    [InlineData("-0")]
    [InlineData("-0.00")]
    [InlineData("00012.5")]
    [InlineData("5.")]
    [InlineData(".5")]
    [InlineData("-.5")]
    // More than 32 bits, 64 bits and the 96 bits of a decimal
    [InlineData("4294967296.01")]
    [InlineData("9999999999999999999")]
    [InlineData("-9999999999999999999")]
    [InlineData("99999999999999999999")]
    [InlineData("0.123456789012345678")]
    [InlineData("0.1234567890123456789012345678901")]
    [InlineData("79228162514264337593543950335")]
    [InlineData("79228162514264337593543950336")]
    // Only for the full parser
    [InlineData("+7")]
    [InlineData("7-")]
    [InlineData(" 7 ")]
    [InlineData("1,234.5")]
    // Not a number
    [InlineData("")]
    [InlineData(" ")]
    [InlineData(".")]
    [InlineData("-")]
    [InlineData("-.")]
    [InlineData("--7")]
    [InlineData("1.2.3")]
    [InlineData("1e3")]
    [InlineData("12a")]
    [InlineData("\u0661")]
    public void TextGivesTheSameDecimalAsTheDotNetParser(string text)
    {
        AssertSameAsDotNet(text);
    }

    [Fact]
    public void RandomTextGivesTheSameDecimalAsTheDotNetParser()
    {
        const string Characters = "0000123456789.-";
        const string UnusualCharacters = "0123456789.-+, e";
        var random = new Random(1);
        var builder = new StringBuilder();
        for (int i = 0; i < 100_000; i++)
        {
            var characters = i % 4 == 0 ? UnusualCharacters : Characters;
            var pointAt = random.Next(25);
            var length = random.Next(1, 25);
            builder.Clear();
            for (int k = 0; k < length; k++)
            {
                // Mostly digits with one decimal point, so most of the texts are numbers
                builder.Append(k == pointAt ? '.' : characters[random.Next(random.Next(10) == 0 ? characters.Length : 10)]);
            }
            AssertSameAsDotNet(builder.ToString());
        }
    }

    [Fact]
    public void InvalidUtf8IsNotANumber()
    {
        Assert.True(ColumnCastImplementations.CastToDecimal(new StringValue(new byte[] { (byte)'5', 0xFF }), new DataValueContainer()).IsNull);
        Assert.True(ColumnCastImplementations.CastToDecimal(new StringValue(new byte[] { 0xC3 }), new DataValueContainer()).IsNull);
    }

    [Theory]
    [InlineData("-12345678.90")]
    // Only for the full parser
    [InlineData(" -12345678.90")]
    [InlineData("not a number")]
    public void CastDoesNotAllocate(string text)
    {
        var value = new StringValue(text);
        var result = new DataValueContainer();
        ColumnCastImplementations.CastToDecimal(value, result);

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 1000; i++)
        {
            ColumnCastImplementations.CastToDecimal(value, result);
        }
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        // A string for each call would be 48 bytes or more
        Assert.True(allocated < 1000, $"{allocated} bytes were allocated");
    }

    private static void AssertSameAsDotNet(string text)
    {
        var result = ColumnCastImplementations.CastToDecimal(new StringValue(text), new DataValueContainer());

        if (decimal.TryParse(text, CultureInfo.InvariantCulture, out var expected))
        {
            Assert.True(result.Type == ArrowTypeId.Decimal128, $"'{text}' was not cast");
            // The bits also hold the number of decimals and the sign of zero
            Assert.True(decimal.GetBits(expected).AsSpan().SequenceEqual(decimal.GetBits(result.AsDecimal)), $"'{text}' gave {result.AsDecimal}, not {expected}");
        }
        else
        {
            Assert.True(result.Type == ArrowTypeId.Null, $"'{text}' gave {result.AsDecimal}, not null");
        }
    }
}
