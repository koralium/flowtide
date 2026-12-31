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
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using System.Text;

namespace FlowtideDotNet.Core.Tests.Compute;

public class SubstringTests
{
    [Fact]
    public void InvalidUtf8ThrowsOnlyWhenItIsRead()
    {
        // The character after the end is read, since it can be a combining mark
        Assert.Throws<InvalidOperationException>(() => Substring([(byte)'a', 0xFF], 1, 1));
        Assert.Throws<InvalidOperationException>(() => Substring([0xFF, (byte)'a', (byte)'b'], 2, 1));
        Assert.Equal("a", Substring([(byte)'a', (byte)'b', 0xFF], 1, 1));
    }

    [Fact]
    public void RowInTheMiddleOfAColumnIsCutFromItsOwnText()
    {
        Assert.Equal("cd", Substring("abcdef"u8.ToArray(), 3, 2, before: "xyz", after: "\u0301z"));
        Assert.Equal("ef", Substring("abcdef"u8.ToArray(), 5, 2, before: "xyz", after: "\u0301z"));
    }

    private static string Substring(byte[] text, long start, long length, string before = "", string after = "")
    {
        var register = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(register);
        var function = ColumnProjectCompiler.CompileToValue(new ScalarFunction
        {
            ExtensionUrn = FunctionsString.Urn,
            ExtensionName = FunctionsString.Substring,
            Arguments = [Field(0), Field(1), Field(2)]
        }, register);

        var columns = new IColumn[] { Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance) };
        using var batch = new EventBatchData(columns);
        foreach (var value in new[] { Encoding.UTF8.GetBytes(before), text, Encoding.UTF8.GetBytes(after) })
        {
            columns[0].Add(new StringValue(value));
            columns[1].Add(new Int64Value(start));
            columns[2].Add(new Int64Value(length));
        }
        return function(batch, 1).AsString.ToString();
    }

    private static DirectFieldReference Field(int index) => new() { ReferenceSegment = new StructReferenceSegment { Field = index } };
}
