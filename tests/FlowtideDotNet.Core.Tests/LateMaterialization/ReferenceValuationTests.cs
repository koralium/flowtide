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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static (Plan Plan, ProjectRelation Made) ReferenceValuationPlan(bool ignoredEmit)
    {
        var exchange = new ExchangeRelation()
        {
            Input = Wide("plain_fact", 1, new StringType()),
            PartitionCount = 10,
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            Targets = [new StandardOutputExchangeTarget() { PartitionIds = [0] }]
        };
        var scattered = new StandardOutputExchangeReferenceRelation()
        {
            RelationId = 0,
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
        Relation current = new ReferenceRelation()
        {
            RelationId = 1,
            ReferenceOutputLength = 2,
            Emit = ignoredEmit ? [1, 0] : null
        };
        var made = new ProjectRelation()
        {
            Input = current,
            Expressions = [new CastExpression() { Expression = Field(1), Type = new StringType() }],
            Emit = [0, 2]
        };
        current = made;
        for (int i = 0; i < 100; i++)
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
        return (new Plan() { Relations = [exchange, union, Write(current, 2).Relations[0]] }, made);
    }

    [Fact]
    public void AnIgnoredReferenceEmitDoesNotPermuteValueFractions()
    {
        var plain = ReferenceValuationPlan(false);
        var emitted = ReferenceValuationPlan(true);
        var firstReport = Analyze(plain.Plan).report;
        var secondReport = Analyze(emitted.Plan).report;
        var first = Assert.Single(firstReport.MidPlan, x => ReferenceEquals(x.Relation, plain.Made));
        var second = Assert.Single(secondReport.MidPlan, x => ReferenceEquals(x.Relation, emitted.Made));
        Assert.False(first.Admitted);
        Assert.Equal(first.Saving, second.Saving);
        Assert.Equal(first.Cost, second.Cost);
        Assert.Equal(first.Admitted, second.Admitted);
    }
}
