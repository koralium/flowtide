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

using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Values made from another substream's rows, joined to a table
    private static Plan ValuesFromAnotherSubstreamJoinedTo(bool marked, bool filtered)
    {
        var refunds = Wide("refunds", 1, new Int64Type());
        Relation other = new SubstreamExchangeReferenceRelation() { SubStreamName = "a", ReferenceOutputLength = 3, ExchangeTargetId = 0 };
        if (filtered)
        {
            // The filter reads both texts, they are values after it
            other = new FilterRelation() { Input = other, Condition = Compare(FunctionsComparison.NotEqual, Field(1), Field(2)) };
        }
        else
        {
            other = new ProjectRelation()
            {
                Input = other,
                Expressions =
                [
                    new CastExpression() { Expression = Field(1), Type = new StringType() },
                    new CastExpression() { Expression = Field(2), Type = new StringType() }
                ],
                Emit = [0, 3, 4]
            };
        }
        var join = new MergeJoinRelation()
        {
            Left = other,
            Right = marked ? Marked(refunds) : refunds,
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(4)]
        };
        return Write(join, join.OutputLength);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ValuesMadeFromAnotherSubstreamsRowsAreNotCountedAsATableThatStays(bool filtered)
    {
        var (plain, _, _) = Analyze(ValuesFromAnotherSubstreamJoinedTo(false, filtered), sinkKeys: [0]);
        var (report, _, _) = Analyze(ValuesFromAnotherSubstreamJoinedTo(true, filtered), sinkKeys: [0]);

        Assert.Equal(["refunds"], report.Growing);
        var detail = string.Join("; ", report.MidPlan.Select(x => $"{x.Producer} saving {x.Saving} cost {x.Cost} admitted {x.Admitted}"));
        Assert.True(plain.MidPlan.Count(x => x.Admitted) == report.MidPlan.Count(x => x.Admitted), detail);
        Assert.Equal(plain.Admitted, report.Admitted);
    }
}
