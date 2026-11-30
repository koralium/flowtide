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
using System.Collections;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class NullColumnTraversalTests
{
    private sealed class CountedRelations(IReadOnlyList<Relation> relations) : IReadOnlyList<Relation>
    {
        public int Reads { get; private set; }

        public int Count => relations.Count;

        public Relation this[int index]
        {
            get
            {
                Reads++;
                return relations[index];
            }
        }

        public IEnumerator<Relation> GetEnumerator() => relations.GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    [Fact]
    public void RepeatedNumberedReferencesDoNotExpandNullProofsExponentially()
    {
        var relations = new List<Relation>()
        {
            new ProjectRelation()
            {
                Input = Read("helper", false),
                Expressions = [new NullLiteral()],
                Emit = [4]
            }
        };
        for (int i = 0; i < 16; i++)
        {
            relations.Add(new SetRelation()
            {
                Operation = SetOperation.UnionAll,
                Inputs =
                [
                    new ReferenceRelation() { RelationId = i, ReferenceOutputLength = 1 },
                    new ReferenceRelation() { RelationId = i, ReferenceOutputLength = 1 }
                ]
            });
        }
        var counted = new CountedRelations(relations);

        Assert.True(NullColumns.IsNull(relations[^1], 0, counted));
        Assert.True(counted.Reads <= 8 * relations.Count,
            $"One null proof read numbered relations {counted.Reads} times for {relations.Count} roots.");
    }

    [Fact]
    public void ANullProofDoesNotDependOnTheOrderOfQuestions()
    {
        // Branch j keeps column j, the others are null
        const int count = 300;
        var relations = new List<Relation>() { Read("fact", false) };
        ProjectRelation Branch(int j)
        {
            var project = new ProjectRelation()
            {
                Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = relations[0].OutputLength },
                Expressions = [new NullLiteral()],
                Emit = [0]
            };
            for (int i = 1; i <= count; i++)
            {
                project.Emit.Add(i == j ? 1 : relations[0].OutputLength);
            }
            return project;
        }
        // SQL gives a chain of unions, one per UNION ALL
        var unions = new List<SetRelation>();
        Relation chain = Branch(1);
        for (int j = 2; j <= count; j++)
        {
            var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [chain, Branch(j)] };
            unions.Add(union);
            chain = union;
        }
        // The analysis asks from the innermost union out
        var inward = new NullColumns(relations);
        foreach (var union in unions)
        {
            inward.Of(union.Inputs[0]);
        }
        // The rewrite's scan asks from the outermost union in
        var outward = new NullColumns(relations);
        for (int i = unions.Count - 1; i >= 0; i--)
        {
            outward.Of(unions[i].Inputs[0]);
        }
        // Column 281 is null in the first 280 branches
        var asked = unions[279].Inputs[0];
        Assert.True(inward.IsNull(asked, 281));
        Assert.Equal(inward.IsNull(asked, 281), outward.IsNull(asked, 281));
    }
}
