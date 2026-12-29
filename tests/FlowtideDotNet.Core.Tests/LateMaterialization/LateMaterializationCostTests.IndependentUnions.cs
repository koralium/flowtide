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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(24)]
    public void IndependentUnionsOfSecondNamesCostWhatTheyBuild(int count)
    {
        var source = Wide("fact", 6, new StringType());
        ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 7 };
        var plan = new FlowtideDotNet.Substrait.Plan() { Relations = [source] };
        var unions = new List<SetRelation>();
        for (int i = 0; i < count; i++)
        {
            var first = new ProjectRelation()
            {
                Input = Reference(),
                Expressions = [],
                Emit = [0, 1, 2, 3, 4, 5, 6, 1, 2, 3, 4, 5, 6]
            };
            var second = new ProjectRelation()
            {
                Input = Reference(),
                Expressions = [new NullLiteral()],
                Emit = [0, 1, 2, 3, 4, 5, 6, 7, 7, 7, 7, 7, 7]
            };
            var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [first, second] };
            unions.Add(union);
            var sink = (WriteRelation)Write(union, 13).Relations[0];
            sink.NamedObject.Names = ["sink" + i];
            plan.Relations.Add(sink);
        }
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");

        LateMaterializationPass.Run(plan, connectors, functions, 1,
            new Dictionary<Relation, List<int>>() { [source] = candidate.Columns }, unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        for (int i = 0; i < count; i++)
        {
            var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[i + 1]).Input);
            Assert.Same(unions[i], top.Input);
            Assert.Single(top.Fetches);
            // The key, one reference and the six second names as values
            Assert.Equal(8, unions[i].OutputLength);
            Assert.IsType<FetchRequiredColumnsRelation>(unions[i].Inputs[0]);
        }
        Assert.Equal(count * 6 * 32, candidate.Saving);
        // Per sink: reference, fetch, and the union's read
        Assert.Equal(24 + count * (8 + 16 + 16), candidate.Cost);
        Assert.True(candidate.Admitted, candidate.Reason);
    }
}
