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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static (Plan Plan, SetRelation Union) LoopValuationPlan(bool loopFirst)
    {
        var source = Wide("plain_fact", 1, new StringType());
        var exchange = new ExchangeRelation()
        {
            Input = source,
            PartitionCount = 10,
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            Targets = [new StandardOutputExchangeTarget() { PartitionIds = [0] }]
        };
        var scattered = new StandardOutputExchangeReferenceRelation()
        {
            RelationId = loopFirst ? 2 : 0,
            TargetId = 0,
            ReferenceOutputLength = 2
        };
        var padding = new ProjectRelation()
        {
            Input = Wide("helper", 0),
            Expressions = [new NullLiteral()],
            Emit = [0, 1]
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [scattered, padding] };
        Relation current = union;
        for (int i = 0; i < 60; i++)
        {
            current = new MergeJoinRelation()
            {
                Left = current,
                Right = Wide("d" + i, 0),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(2)],
                Emit = [0, 1]
            };
        }
        var reference = new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = 2 };
        var loop = new IterationRelation()
        {
            IterationName = "valuation-loop",
            LoopPlan = reference,
            MaxIterations = 1
        };
        var sink = (WriteRelation)Write(loop, 2).Relations[0];
        return (new Plan() { Relations = loopFirst ? [sink, current, exchange] : [exchange, current, sink] }, union);
    }

    [Fact]
    public void ALoopReadBeforeItsTargetMustNotChangeTheTargetsPaddingEstimate()
    {
        var before = LoopValuationPlan(false);
        var after = LoopValuationPlan(true);
        var firstReport = Analyze(before.Plan, sinkKeys: [0]).report;
        var lastReport = Analyze(after.Plan, sinkKeys: [0]).report;
        var first = Assert.Single(firstReport.MidPlan, x => ReferenceEquals(x.Relation, before.Union));
        var last = Assert.Single(lastReport.MidPlan, x => ReferenceEquals(x.Relation, after.Union));
        Assert.False(first.Admitted);
        Assert.True(first.Saving == last.Saving,
            $"Root order changed saving: first {first.Saving}, cost {first.Cost}, admitted {first.Admitted}; last {last.Saving}, cost {last.Cost}, admitted {last.Admitted}");
        Assert.Equal(first.Cost, last.Cost);
        Assert.Equal(first.Admitted, last.Admitted);
    }
}
