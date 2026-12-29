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
    public void AUnionOfASelfJoinKeepsBothItsReferences()
    {
        var read = Wide("fact", 2, new StringType());
        ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 3 };
        var joined = new MergeJoinRelation()
        {
            Left = Reference(),
            Right = Reference(),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)],
            Emit = [0, 1, 5]
        };
        var union = Union(joined, Reference(), Padding("helper", 2));
        var plan = Write(union, 3);
        plan.Relations.Insert(0, read);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // The analysis counts the sink, both references reach it
        Assert.True(candidate.Admitted, candidate.Reason);
        var top = Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[1]).Input);
        Assert.Same(union, top.Input);
        Assert.Equal(2, top.Fetches.Count);
        Assert.Equal(3, union.OutputLength);
        Assert.Same(joined, union.Inputs[0]);
        // One reference of the plain branch serves both columns
        var repeated = Assert.IsType<ProjectRelation>(union.Inputs[1]);
        Assert.Equal(repeated.Emit[1], repeated.Emit[2]);
        Assert.All(union.Inputs, x => Assert.IsNotType<FetchRequiredColumnsRelation>(x));
    }

    [Fact]
    public void NullHelperRowsDoNotIncreaseAScatteredHostsShare()
    {
        var read = Wide("fact", 6, new StringType());
        var exchange = new ExchangeRelation()
        {
            Input = read,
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
            ReferenceOutputLength = 7
        };
        var union = Union(Reference(0), Padding("helper", 6));
        var plan = Write(union, 7);
        plan.Relations.Insert(0, exchange);
        plan.Relations.Add(Write(new ProjectRelation()
        {
            Input = Reference(1),
            Expressions = [],
            Emit = [0]
        }, 1).Relations[0]);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var candidate = Of(report, "fact");

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), unions: report.Unions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.Equal(0.5, candidate.Copies);
        Assert.Equal(96, candidate.Saving);
        // The sink holds a reference for every row, null ones too
        Assert.Equal(24 + 8 + 16, candidate.Cost);
        Assert.False(candidate.Admitted, candidate.Reason);
    }

    [Fact]
    public void AStaleReferenceWidthUnderAUnionIsReportedNotThrown()
    {
        // The reference says four columns, fact gives five
        var union = new SetRelation()
        {
            Operation = SetOperation.UnionAll,
            Inputs = [Wide("other", 4, new StringType()), new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 }]
        };
        var plan = Write(union, 5);
        plan.Relations.Insert(0, Wide("fact", 4, new StringType()));
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);

        Assert.Contains("says it has 4 columns", report.Skipped);
    }

    [Fact]
    public void AHostWithAllItsRowsIsNotCountedAtAnotherHostsShare()
    {
        // h1 gives every row, h2 half of its rows
        Expression NullText() => new CastExpression() { Expression = new NullLiteral(), Type = new StringType() };
        var first = new ProjectRelation() { Input = JoinedTo(Wide("h1", 6, new StringType()), "y"), Expressions = [NullText()], Emit = [0, 1, 2, 3, 4, 5, 6, 8] };
        var exchange = new ExchangeRelation()
        {
            Input = Wide("h2", 1, new StringType()),
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            PartitionCount = 2,
            Targets =
            [
                new StandardOutputExchangeTarget() { PartitionIds = [0] },
                new StandardOutputExchangeTarget() { PartitionIds = [1] }
            ]
        };
        StandardOutputExchangeReferenceRelation Reference(int target) => new() { RelationId = 0, TargetId = target, ReferenceOutputLength = 2 };
        var second = new ProjectRelation() { Input = Reference(0), Expressions = [], Emit = [0] };
        for (int i = 0; i < 6; i++)
        {
            second.Expressions.Add(NullText());
            second.Emit.Add(2 + i);
        }
        second.Emit.Add(1);
        // Two readers above the union, then a sink of values
        Relation filtered = Union(first, second);
        for (int i = 1; i <= 2; i++)
        {
            filtered = new FilterRelation() { Input = filtered, Condition = Compare(FunctionsComparison.Equal, Field(i), Field(i)) };
        }
        var plan = Write(filtered, 8);
        plan.Relations.Insert(0, exchange);
        plan.Relations.Add(Write(new ProjectRelation() { Input = Reference(1), Expressions = [], Emit = [0] }, 1).Relations[0]);
        var (report, _, _) = Analyze(plan);
        var h1 = Of(report, "h1");

        // At h1's own share it saves 112, under 128
        Assert.False(h1.Admitted, $"{h1.Reason} copies {h1.Copies} fetches {h1.Fetches} saving {h1.Saving} cost {h1.Cost}");
    }
}
