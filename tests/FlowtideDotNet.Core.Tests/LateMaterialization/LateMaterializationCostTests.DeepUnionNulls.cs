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

using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(24)]
    [InlineData(280)]
    public void ADeepNullBranchCarriesEveryHostThatTheAnalysisCounts(int depth)
    {
        const int texts = 6;
        var first = Wide("first", texts, new StringType());
        var last = Wide("last", texts, new StringType());
        ProjectRelation Branch(Relation input, int group)
        {
            var project = new ProjectRelation()
            {
                Input = input,
                Expressions = [new NullLiteral()],
                Emit = [0]
            };
            for (int i = 0; i < 2 * texts; i++)
            {
                project.Emit.Add(i / texts == group ? 1 + i % texts : input.OutputLength);
            }
            return project;
        }
        Relation chain = Branch(new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = texts + 1 }, 0);
        for (int i = 0; i < depth; i++)
        {
            chain = Union(chain, Branch(Wide("plain_helper", 0), -1));
        }
        var union = Union(chain, Branch(new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = texts + 1 }, 1));
        var plan = Write(union, 1 + 2 * texts);
        plan.Relations.Insert(0, first);
        plan.Relations.Insert(1, last);
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1);
        var candidate = Of(report, "last");
        Assert.Equal(texts * 32, candidate.Saving);
        Assert.True(candidate.Admitted, candidate.Reason);

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[^1]).Input);
        Assert.Same(union, top.Input);
        // Both hosts reach the sink through a reference
        Assert.Equal(2, top.Fetches.Count);
        Assert.Equal(3, union.OutputLength);
    }
}
