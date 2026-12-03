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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Another substream's rows, a union or join, a marked table
    private static Plan UnseenRowsThenAMarkedTable(bool marked, bool union)
    {
        Relation unseen = new SubstreamExchangeReferenceRelation() { SubStreamName = "a", ReferenceOutputLength = 3, ExchangeTargetId = 0 };
        var other = Wide("other", 2, new StringType());
        Relation mixed = union
            ? new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [unseen, other] }
            : new MergeJoinRelation() { Left = unseen, Right = other, Type = JoinType.Inner, LeftKeys = [Field(0)], RightKeys = [Field(3)], Emit = [0, 1, 2] };
        var facts = Wide("facts", 1, new Int64Type());
        var join = new MergeJoinRelation()
        {
            Left = mixed,
            Right = marked ? Marked(facts) : facts,
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(4)]
        };
        return Write(join, join.OutputLength);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RowsOfAnotherSubstreamStayUnknownThroughAUnionOrAJoin(bool union)
    {
        var (plain, _, _) = Analyze(UnseenRowsThenAMarkedTable(false, union), sinkKeys: [0]);
        var (report, _, _) = Analyze(UnseenRowsThenAMarkedTable(true, union), sinkKeys: [0]);
        Assert.Equal(["facts"], report.Growing);
        // What the other substream sent is not counted as repeated
        Assert.Equal(plain.MidPlan.Where(x => x.Producer != nameof(ReadRelation)).Sum(x => x.Saving), report.MidPlan.Where(x => x.Producer != nameof(ReadRelation)).Sum(x => x.Saving));
    }

    [Fact]
    public void ASourceAPlaceByHandAskedForKeepsItsStoreUnderAProposedPlace()
    {
        // The chain's first join sits behind a place by hand
        Relation joined = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation() { Left = Read("t0", false), Right = Read("t1", false), Type = JoinType.Left, LeftKeys = [Field(0)], RightKeys = [Field(5)] }
        };
        for (int i = 2; i <= 12; i++)
        {
            joined = new MergeJoinRelation() { Left = joined, Right = Read("t" + i, false), Type = JoinType.Left, LeftKeys = [Field(0)], RightKeys = [Field(joined.OutputLength + 1)] };
        }
        var plan = Write(joined, joined.OutputLength);
        var (report, _, _) = Decide(plan, sinkKeys: [0]);
        Assert.NotEmpty(report.Proposed);
        Assert.DoesNotContain("t0", report.Without);
        Assert.DoesNotContain("t1", report.Without);
        Assert.True(Of(report, "t0").Admitted);
        Assert.True(Of(report, "t1").Admitted);
    }
}
