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
    // A group whose leaf is a growing join with the lookup
    [Fact]
    public void ALookupInAFastGrowingLeafOfAMultiJoinGroupIsRepeatedInTheLeaf()
    {
        var inner = (MergeJoinRelation)((WriteRelation)FactWithALookup(true).Relations[0]).Input;
        var first = new MergeJoinRelation()
        {
            Left = inner,
            Right = Wide("other", 1, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(inner.OutputLength)],
            MultiJoinGroup = 1
        };
        var second = new MergeJoinRelation()
        {
            Left = first,
            Right = Wide("third", 1, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(first.OutputLength)],
            MultiJoinGroup = 1
        };
        var (report, _, _) = Analyze(Write(second, second.OutputLength), sinkKeys: [0]);
        // Once in the join's input, per fact row after
        Assert.Equal(1 + 2 * LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }

    [Fact]
    public void FastGrowingRowsStayGrowingAfterABuffer()
    {
        var (report, _, _) = Analyze(FactWithALookup(true, x => new BufferRelation() { Input = x }), sinkKeys: [0]);
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }

    [Fact]
    public void FastGrowingRowsStayGrowingThroughANumberedRelation()
    {
        var plan = FactWithALookup(false, x => new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = x.OutputLength });
        plan.Relations.Add(Marked(Wide("fact", 1, new Int64Type())));
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);
        Assert.Equal(["fact"], report.Growing);
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }

    [Fact]
    public void FastGrowingRowsStayGrowingThroughAnExchange()
    {
        var exchange = new ExchangeRelation()
        {
            Input = Marked(Wide("fact", 1, new Int64Type())),
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            Targets = [new StandardOutputExchangeTarget() { PartitionIds = [] }]
        };
        var plan = FactWithALookup(false, x => new StandardOutputExchangeReferenceRelation() { RelationId = 0, TargetId = 0, ReferenceOutputLength = x.OutputLength });
        plan.Relations.Insert(0, exchange);
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);
        Assert.Equal(["fact"], report.Growing);
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }

    [Fact]
    public void FastGrowingRowsStayGrowingThroughAUnionAll()
    {
        Relation Both(Relation fact) => new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [fact, Wide("refunds", 1, new Int64Type())] };
        var (report, _, _) = Analyze(FactWithALookup(true, Both), sinkKeys: [0]);
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }
}
