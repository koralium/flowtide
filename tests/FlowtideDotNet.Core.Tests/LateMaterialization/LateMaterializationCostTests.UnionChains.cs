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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // fact's texts in one group, nulls in the other
    private static ProjectRelation Placed(bool first)
    {
        var project = new ProjectRelation()
        {
            Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 13 },
            Expressions = [new CastExpression() { Expression = new NullLiteral(), Type = new StringType() }],
            Emit = [0]
        };
        for (int i = 0; i < 24; i++)
        {
            bool text = first ? i < 12 : i >= 12;
            project.Emit.Add(text ? 1 + i % 12 : 13);
        }
        return project;
    }

    // A chain of unions, as SQL gives for several UNION ALL
    private static Plan AlternatingChain(int unions)
    {
        var union = Union(Placed(true), Placed(false));
        for (int i = 2; i <= unions; i++)
        {
            union = Union(union, Placed(i % 2 == 0));
        }
        var plan = Write(union, 25);
        plan.Relations.Insert(0, Wide("fact", 12, new StringType()));
        return plan;
    }

    [Theory]
    [InlineData(4)]
    [InlineData(24)]
    public void AChainOfUnionsPlacingTheTextsByTurnsCostsWhatItBuilds(int unions)
    {
        var plan = AlternatingChain(unions);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");

        LateMaterializationPass.Run(plan, connectors, functions, 1,
            new Dictionary<Relation, List<int>>() { [plan.Relations[0]] = Enumerable.Range(1, 12).ToList() });
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[1]).Input);
        // The key, one reference and the second group as values
        Assert.Equal(14, top.Input.OutputLength);
        Assert.Single(top.Fetches);
        // A branch with texts in the second group reads them
        int readers = 0;
        for (Relation at = top.Input; at is SetRelation set; at = set.Inputs[0])
        {
            readers += set.Inputs.Count(x => x is FetchRequiredColumnsRelation || (x is ProjectRelation padded && padded.Input is FetchRequiredColumnsRelation));
        }
        Assert.Equal(unions / 2, readers);
        // Key index, sink reference and fetch, a fetch per branch
        Assert.Equal(24 + 8 + 16 + 16 * readers, candidate.Cost);
        Assert.Equal(12 * 32, candidate.Saving);
    }
}
