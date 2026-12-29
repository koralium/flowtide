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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // A scattered string padded with null by a union
    private static (ExchangeRelation Exchange, SetRelation Union) ScatteredPaddedUnion(int exchangeId)
    {
        var exchange = new ExchangeRelation()
        {
            Input = Wide("plain_fact", 1, new StringType()),
            PartitionCount = 10,
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            Targets = [new StandardOutputExchangeTarget() { PartitionIds = [0] }]
        };
        var scattered = new StandardOutputExchangeReferenceRelation() { RelationId = exchangeId, TargetId = 0, ReferenceOutputLength = 2 };
        var padding = new ProjectRelation() { Input = Wide("helper", 0), Expressions = [new NullLiteral()], Emit = [0, 1] };
        return (exchange, new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [scattered, padding] });
    }

    private static Relation JoinedAfter(Relation current, int joins)
    {
        for (int i = 0; i < joins; i++)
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
        return current;
    }

    private static string Described(LateMaterializationReport report)
    {
        return string.Join("; ", report.MidPlan.Select(x => $"{x.Relation?.GetType().Name} saving {x.Saving} cost {x.Cost} {(x.Admitted ? "admitted" : "declined")}"));
    }

    // A loop fed by a padded union, joined many times after
    private static (Plan Plan, IterationRelation Loop) LoopOverAPaddedInputPlan(int joinsAfter)
    {
        var (exchange, union) = ScatteredPaddedUnion(0);
        var loop = new IterationRelation()
        {
            IterationName = "it",
            Input = union,
            LoopPlan = new IterationReferenceReadRelation() { IterationName = "it", ReferenceOutputLength = 2 },
            MaxIterations = 1
        };
        return (new Plan() { Relations = [exchange, Write(JoinedAfter(loop, joinsAfter), 2).Relations[0]] }, loop);
    }

    [Theory]
    [InlineData(60)]
    [InlineData(120)]
    public void ALoopOverAPaddedInputCountsItsOutputAtThatInputsPart(int joinsAfter)
    {
        var (plan, loop) = LoopOverAPaddedInputPlan(joinsAfter);
        var report = Analyze(plan).report;
        var own = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, loop));
        // The string is null on nine rows of ten
        Assert.False(own?.Admitted == true, $"The loop's padded string is stored: {Described(report)}");
    }

    // A loop whose input reads a padded view, numbered either side
    private static (Plan Plan, SetRelation Union) LoopInputReadsAViewPlan(bool loopFirst)
    {
        var (exchange, union) = ScatteredPaddedUnion(loopFirst ? 2 : 0);
        var view = JoinedAfter(union, 60);
        var loop = new IterationRelation()
        {
            IterationName = "it",
            Input = new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = 2 },
            LoopPlan = new IterationReferenceReadRelation() { IterationName = "it", ReferenceOutputLength = 2 },
            MaxIterations = 1
        };
        var sink = (WriteRelation)Write(loop, 2).Relations[0];
        return (new Plan() { Relations = loopFirst ? [sink, view, exchange] : [exchange, view, sink] }, union);
    }

    [Fact]
    public void ALoopsInputReadBeforeItsTargetMustNotChangeTheTargetsPaddingEstimate()
    {
        var before = LoopInputReadsAViewPlan(false);
        var after = LoopInputReadsAViewPlan(true);
        var firstReport = Analyze(before.Plan, sinkKeys: [0]).report;
        var lastReport = Analyze(after.Plan, sinkKeys: [0]).report;
        var first = Assert.Single(firstReport.MidPlan, x => ReferenceEquals(x.Relation, before.Union));
        var last = Assert.Single(lastReport.MidPlan, x => ReferenceEquals(x.Relation, after.Union));
        Assert.False(first.Admitted);
        Assert.True(first.Saving == last.Saving,
            $"Root order changed saving: first {first.Saving}, cost {first.Cost}, admitted {first.Admitted}; last {last.Saving}, cost {last.Cost}, admitted {last.Admitted}");
        Assert.Equal(first.Admitted, last.Admitted);
    }
}
