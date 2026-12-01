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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Rows of another substream joined to a marked table
    private static Plan RowsFromAnotherSubstreamJoinedTo(bool marked)
    {
        var refunds = Wide("refunds", 1, new Int64Type());
        var join = new MergeJoinRelation()
        {
            Left = new SubstreamExchangeReferenceRelation() { SubStreamName = "a", ReferenceOutputLength = 3, ExchangeTargetId = 0 },
            Right = marked ? Marked(refunds) : refunds,
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(4)]
        };
        return Write(join, join.OutputLength);
    }

    [Fact]
    public void RowsFromAnotherSubstreamAreNotCountedAsATableThatStays()
    {
        var (plain, _, _) = Analyze(RowsFromAnotherSubstreamJoinedTo(false), sinkKeys: [0]);
        var (report, _, _) = Analyze(RowsFromAnotherSubstreamJoinedTo(true), sinkKeys: [0]);

        Assert.Equal(["refunds"], report.Growing);
        // The other substream may be the marked table itself
        Assert.Equal(plain.MidPlan.Count(x => x.Admitted), report.MidPlan.Count(x => x.Admitted));
        Assert.Equal(plain.Admitted, report.Admitted);
    }
}
