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
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void SelectingFewerColumnsKeepsUnionCostAndRewriteInAgreement()
    {
        var source = Wide("fact", 5, new StringType());
        source.BaseSchema.Struct!.Types[2] = new Int64Type();
        source.BaseSchema.Struct.Types[3] = new Int64Type();
        source.BaseSchema.Struct.Types[4] = new Int64Type();
        source.BaseSchema.Struct.Types[5] = new Int64Type();
        ReferenceRelation Source() => new() { RelationId = 0, ReferenceOutputLength = 6 };
        var joined = FourJoins(Source());
        joined.Emit = [0, 1, 2, 3, 4, 5];
        ReferenceRelation Reference() => new() { RelationId = 1, ReferenceOutputLength = 6 };
        var helper = new ProjectRelation()
        {
            Input = Reference(),
            Expressions = [new NullLiteral()],
            Emit = [0, 1, 2, 3, 6, 6]
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [Reference(), helper] };
        var plan = Write(union, 6);
        plan.Relations.Insert(0, source);
        plan.Relations.Insert(1, joined);
        for (int i = 0; i < 8; i++)
        {
            var filter = new FilterRelation()
            {
                Input = Source(),
                Condition = new ScalarFunction()
                {
                    ExtensionUrn = FunctionsBoolean.Urn,
                    ExtensionName = FunctionsBoolean.And,
                    Arguments = [Compare(FunctionsComparison.Equal, Field(2), Field(2)), Compare(FunctionsComparison.Equal, Field(3), Field(3))]
                },
                Emit = [0]
            };
            plan.Relations.Add(Write(filter, 1).Relations[0]);
        }
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");
        Assert.Equal([1, 4, 5], candidate.Columns);

        LateMaterializationPass.Run(plan, connectors, functions, 1,
            new Dictionary<Relation, List<int>>() { [source] = candidate.Columns }, unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[2]).Input);
        Assert.Same(union, top.Input);
        // Four joins keep all three, the sink keeps its references
        long[] widths = [32, 8, 8];
        long saving = 4 * widths.Sum() + Assert.Single(top.Fetches).Columns.Sum(x => widths[x]);
        Assert.True(saving == candidate.Saving,
            $"Rewrite saves {saving}; report saves {candidate.Saving}, cost {candidate.Cost}, net {candidate.Net}, admitted {candidate.Admitted}.");
    }
}
