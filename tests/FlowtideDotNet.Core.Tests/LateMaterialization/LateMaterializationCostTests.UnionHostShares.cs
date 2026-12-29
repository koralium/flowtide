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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void ASecondHostsSmallerShareDoesNotDiscountTheFirstHostsFetch()
    {
        var fact = Wide("fact", 6, new StringType());
        fact.BaseSchema.Struct!.Types[6] = new Int64Type();
        var exchange = new ExchangeRelation()
        {
            Input = Wide("other", 1, new StringType()),
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            PartitionCount = 2,
            Targets =
            [
                new StandardOutputExchangeTarget() { PartitionIds = [0] },
                new StandardOutputExchangeTarget() { PartitionIds = [1] }
            ]
        };
        StandardOutputExchangeReferenceRelation Reference(int target) => new()
        {
            RelationId = 0,
            TargetId = target,
            ReferenceOutputLength = 2
        };
        var first = new ProjectRelation()
        {
            Input = JoinedTo(fact, "plain_dimension"),
            Expressions = [new NullLiteral()],
            Emit = [0, 1, 2, 3, 4, 5, 6, 8]
        };
        var second = new ProjectRelation()
        {
            Input = Reference(0),
            Expressions = [new NullLiteral()],
            Emit = [0, 2, 2, 2, 2, 2, 2, 1]
        };
        var union = Union(first, second);
        var plan = Write(union, 8);
        plan.Relations.Insert(0, exchange);
        plan.Relations.Add(Write(new ProjectRelation()
        {
            Input = Reference(1), Expressions = [], Emit = [0]
        }, 1).Relations[0]);
        var (report, connectors, functions) = Analyze(plan);
        var candidate = Of(report, "fact");

        LateMaterializationPass.Run(plan, connectors, functions, 1,
            new Dictionary<Relation, List<int>>() { [fact] = candidate.Columns }, unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.Equal(1, candidate.Copies);
        Assert.Equal(168, candidate.Saving);
        Assert.Equal(1, candidate.Fetches);
        // Every fact row is fetched regardless of the other host
        Assert.Equal(48, candidate.Cost);
        Assert.Equal(120, candidate.Net);
        Assert.False(candidate.Admitted, candidate.Reason);
    }

    [Fact]
    public void AnInputThatKeepsOneColumnDoesNotCountTheTextsAtItsShare()
    {
        // Six texts and n, scattered in two halves
        var fact = Wide("fact", 7, new StringType());
        fact.BaseSchema.Struct!.Types[7] = new Int64Type();
        var exchange = new ExchangeRelation()
        {
            Input = fact,
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            PartitionCount = 2,
            Targets =
            [
                new StandardOutputExchangeTarget() { PartitionIds = [0] },
                new StandardOutputExchangeTarget() { PartitionIds = [1] }
            ]
        };
        StandardOutputExchangeReferenceRelation Reference(int target) => new()
        {
            RelationId = 0,
            TargetId = target,
            ReferenceOutputLength = 8
        };
        // The second half keeps n, its texts are null
        var second = new ProjectRelation() { Input = Reference(1), Expressions = [], Emit = [0] };
        for (int i = 0; i < 6; i++)
        {
            second.Expressions.Add(new CastExpression() { Expression = new NullLiteral(), Type = new StringType() });
            second.Emit.Add(8 + i);
        }
        second.Emit.Add(7);
        var union = Union(Reference(0), second);
        var plan = Write(union, 8);
        plan.Relations.Insert(0, exchange);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // Half the rows have texts: 6 * 32 * 0.5
        Assert.True(candidate.Saving <= 96 + 8,
            $"saving {candidate.Saving} cost {candidate.Cost} net {candidate.Net} copies {candidate.Copies} columns {string.Join(",", candidate.Columns)} admitted {candidate.Admitted}");
        Assert.False(candidate.Admitted, candidate.Reason);
    }
}
