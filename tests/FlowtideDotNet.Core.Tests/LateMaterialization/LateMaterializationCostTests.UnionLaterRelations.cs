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
    public void AChainOfHelpersInALaterRelationCarriesWhatTheCostCounts()
    {
        CastExpression Null() => new() { Expression = new NullLiteral(), Type = new StringType() };
        // A helper of g: nulls, and g's text
        ProjectRelation Helper(int j)
        {
            var project = new ProjectRelation()
            {
                Input = new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = 2 },
                Expressions = [Null()],
                Emit = [0]
            };
            for (int i = 0; i < 12; i++)
            {
                project.Emit.Add(2);
            }
            project.Emit.Add(j % 2 == 0 ? 1 : 2);
            return project;
        }
        var fact = new ProjectRelation()
        {
            Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 13 },
            Expressions = [Null()],
            Emit = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]
        };
        Relation chain = Helper(0);
        for (int j = 1; j < 300; j++)
        {
            chain = Union(chain, Helper(j));
        }
        // Shared sub-plans are moved after the relations that read them
        var outer = Union(new ReferenceRelation() { RelationId = 3, ReferenceOutputLength = 14 }, fact);
        var plan = Write(outer, 14);
        plan.Relations.Insert(0, Wide("g", 1, new StringType()));
        plan.Relations.Insert(0, Wide("fact", 12, new StringType()));
        plan.Relations.Add(chain);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");
        Assert.True(candidate.Admitted, candidate.Reason);
        Assert.Equal(12, candidate.Columns.Count);

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // The key, fact's reference and g's text as a value
        Assert.Equal(3, outer.OutputLength);
    }
}
