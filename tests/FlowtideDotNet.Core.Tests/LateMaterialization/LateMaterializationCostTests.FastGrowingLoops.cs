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
    // A marked view read by a loop and a sink
    private static Plan AMarkedViewReadInALoop(bool viewFirst)
    {
        var fact = Marked(Wide("fact", 1, new Int64Type()));
        var lookup = new MergeJoinRelation()
        {
            Left = fact,
            Right = Wide("lookup", 2, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(2)]
        };
        var view = new MergeJoinRelation()
        {
            Left = lookup,
            Right = Wide("other", 0),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(lookup.OutputLength)]
        };
        int id = viewFirst ? 0 : 2;
        ReferenceRelation Reference() => new() { RelationId = id, ReferenceOutputLength = view.OutputLength };
        var loop = new IterationRelation()
        {
            IterationName = "it",
            LoopPlan = Union(Reference(), new IterationReferenceReadRelation() { IterationName = "it", ReferenceOutputLength = view.OutputLength })
        };
        var looped = (WriteRelation)Write(loop, view.OutputLength).Relations[0];
        looped.NamedObject = new NamedTable() { Names = ["looped"] };
        var sink = (WriteRelation)Write(Reference(), view.OutputLength).Relations[0];
        return new Plan() { Relations = viewFirst ? [view, looped, sink] : [looped, sink, view] };
    }

    [Fact]
    public void AMarkedViewNumberedAfterTheLoopThatReadsItIsEstimatedTheSame()
    {
        var (first, _, _) = Analyze(AMarkedViewReadInALoop(true), sinkKeys: [0]);
        var (last, _, _) = Analyze(AMarkedViewReadInALoop(false), sinkKeys: [0]);

        Assert.Equal(["fact"], first.Growing);
        Assert.Equal(["fact"], last.Growing);
        var before = Of(first, "lookup");
        var after = Of(last, "lookup");
        // The lookup's columns are kept in the growing join's rows
        Assert.True(before.Copies > LateMaterializationPass.Cost.Repeat, $"Copies {before.Copies}");
        Assert.Equal(before.Copies, after.Copies);
        Assert.Equal(before.Cost, after.Cost);
        Assert.Equal(before.Admitted, after.Admitted);
    }
}
