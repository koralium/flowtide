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

using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void FastGrowingRowsStayGrowingAfterARowNumberWindow()
    {
        Relation Numbered(Relation input) => new ConsistentPartitionWindowRelation()
        {
            Input = input,
            PartitionBy = [Field(1)],
            OrderBy = [new SortField() { Expression = Field(0), SortDirection = SortDirection.SortDirectionAscNullsFirst }],
            WindowFunctions = [new WindowFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.RowNumber, Arguments = [] }]
        };
        var (plain, _, _) = Analyze(FactWithALookup(false, Numbered), sinkKeys: [0]);
        var (marked, _, _) = Analyze(FactWithALookup(true, Numbered), sinkKeys: [0]);

        Assert.False(Of(plain, "lookup").Admitted);
        Assert.Equal(["fact"], marked.Growing);
        Assert.True(Of(marked, "lookup").Admitted, marked.ToString());
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(marked, "lookup").Copies);
    }

    [Fact]
    public void FastGrowingRowsStayGrowingAfterALeftLateralTableFunction()
    {
        Relation Expanded(Relation input) => new TableFunctionRelation()
        {
            Input = input,
            Type = JoinType.Left,
            TableFunction = new TableFunction()
            {
                ExtensionUrn = FunctionsTableGeneric.Urn,
                ExtensionName = FunctionsTableGeneric.Unnest,
                Arguments = [new NullLiteral()],
                TableSchema = new NamedStruct()
                {
                    Names = ["item"],
                    Struct = new Struct() { Types = [new AnyType()] }
                }
            }
        };
        var (plain, _, _) = Analyze(FactWithALookup(false, Expanded), sinkKeys: [0]);
        var (marked, _, _) = Analyze(FactWithALookup(true, Expanded), sinkKeys: [0]);

        Assert.False(Of(plain, "lookup").Admitted);
        Assert.Equal(["fact"], marked.Growing);
        Assert.True(Of(marked, "lookup").Admitted, marked.ToString());
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(marked, "lookup").Copies);
    }

    [Fact]
    public void FastGrowingRightRowsDoNotMultiplyALeftMarkJoinsOutput()
    {
        Plan Existence(bool marked)
        {
            var right = Wide("fact", 1, new Int64Type());
            if (marked)
            {
                Marked(right);
            }
            var join = new MergeJoinRelation()
            {
                Left = Wide("lookup", 2, new StringType()),
                Right = right,
                Type = JoinType.LeftMark,
                LeftKeys = [Field(0)],
                RightKeys = [Field(4)]
            };
            return Write(join, join.OutputLength);
        }

        var (plain, _, _) = Analyze(Existence(false), sinkKeys: [0]);
        var (marked, _, _) = Analyze(Existence(true), sinkKeys: [0]);
        var before = Of(plain, "lookup");
        var after = Of(marked, "lookup");

        Assert.False(before.Admitted);
        Assert.Equal(["fact"], marked.Growing);
        Assert.Equal(before.Copies, after.Copies);
        Assert.Equal(before.Saving, after.Saving);
        Assert.Equal(before.Admitted, after.Admitted);
    }
}
