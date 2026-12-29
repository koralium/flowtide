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

using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AJoinInsideALoopMustNotValueItsUnreadTarget()
    {
        var before = LoopValuationPlan(false);
        var after = LoopValuationPlan(true);
        foreach (var plan in new[] { before.Plan, after.Plan })
        {
            var sink = Assert.Single(plan.Relations.OfType<WriteRelation>());
            var loop = Assert.IsType<IterationRelation>(sink.Input);
            loop.LoopPlan = new MergeJoinRelation()
            {
                Left = loop.LoopPlan,
                Right = Wide("loop_helper", 0),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(2)],
                Emit = [0, 1]
            };
        }

        var firstReport = Analyze(before.Plan, sinkKeys: [0]).report;
        var lastReport = Analyze(after.Plan, sinkKeys: [0]).report;
        Assert.Empty(firstReport.Skipped);
        Assert.Empty(lastReport.Skipped);
        var first = Assert.Single(firstReport.MidPlan, x => ReferenceEquals(x.Relation, before.Union));
        var last = Assert.Single(lastReport.MidPlan, x => ReferenceEquals(x.Relation, after.Union));
        Assert.False(first.Admitted);
        Assert.True(first.Saving == last.Saving,
            $"Root order changed saving: first {first.Saving}, cost {first.Cost}, admitted {first.Admitted}; last {last.Saving}, cost {last.Cost}, admitted {last.Admitted}");
        Assert.Equal(first.Cost, last.Cost);
        Assert.Equal(first.Admitted, last.Admitted);
    }

    [Fact]
    public void AnIterationInputBeforeItsTargetMustNotChangeTheTargetsPaddingEstimate()
    {
        var before = LoopValuationPlan(false);
        var after = LoopValuationPlan(true);
        foreach (var plan in new[] { before.Plan, after.Plan })
        {
            var sink = Assert.Single(plan.Relations.OfType<WriteRelation>());
            var loop = Assert.IsType<IterationRelation>(sink.Input);
            // The forward view now enters through the iteration's input.
            loop.Input = loop.LoopPlan;
            loop.LoopPlan = new IterationReferenceReadRelation()
            {
                IterationName = loop.IterationName,
                ReferenceOutputLength = 2
            };
        }

        var firstReport = Analyze(before.Plan, sinkKeys: [0]).report;
        var lastReport = Analyze(after.Plan, sinkKeys: [0]).report;
        Assert.Empty(firstReport.Skipped);
        Assert.Empty(lastReport.Skipped);
        var first = Assert.Single(firstReport.MidPlan, x => ReferenceEquals(x.Relation, before.Union));
        var last = Assert.Single(lastReport.MidPlan, x => ReferenceEquals(x.Relation, after.Union));
        Assert.False(first.Admitted);
        Assert.True(first.Saving == last.Saving,
            $"Root order changed saving: first {first.Saving}, cost {first.Cost}, admitted {first.Admitted}; last {last.Saving}, cost {last.Cost}, admitted {last.Admitted}");
        Assert.Equal(first.Cost, last.Cost);
        Assert.Equal(first.Admitted, last.Admitted);
    }
}
