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
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Xunit.Abstractions;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class UnionNullReferenceShapeTests
{
    private readonly ITestOutputHelper _output;

    public UnionNullReferenceShapeTests(ITestOutputHelper output)
    {
        _output = output;
    }

    private static Expression Null()
    {
        return new CastExpression() { Expression = new NullLiteral(), Type = new StringType() };
    }

    private static SetRelation Union(params Relation[] inputs)
    {
        return new SetRelation() { Operation = SetOperation.UnionAll, Inputs = inputs.ToList() };
    }

    private static Expression Plus(Expression value, long by)
    {
        return new ScalarFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Add, Arguments = [value, new NumericLiteral() { Value = by }] };
    }

    private static Expression Times(Expression value, long by)
    {
        return new ScalarFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Multiply, Arguments = [value, new NumericLiteral() { Value = by }] };
    }

    // Keys of a table moved by an offset, the rest null
    private static ProjectRelation Nulls(string table, long offset = 0)
    {
        return new ProjectRelation() { Input = Read(table, false), Expressions = [Plus(Field(0), offset), Null(), Null(), Null()], Emit = [4, 5, 6, 7] };
    }

    private static DifferentialTable[] Tables()
    {
        return
        [
            Table("t", Row(1, 5, "a", "x"), Row(2, 5, "b", null), Row(3, 30, null, "z"), Row(4, 30, "d", "w")),
            Table("h", Row(101, 5, "hu", "hv"), Row(102, null, "hw", null)),
            Table("u", Row(5, 1, "u5", "m5"), Row(30, 3, "u30", null)),
            Table("g", Row(201, 1, "gx", "gy"), Row(202, null, null, null))
        ];
    }

    // Into a sink of values, and a keyed one
    private async Task Run(Func<Plan> plan)
    {
        await Run(plan, null);
        await Run(plan, () => new DifferentialDestination());
    }

    private async Task Run(Func<Plan> plan, Func<DifferentialDestination>? destination)
    {
        var used = new HashSet<string>();
        void Find(Relation relation)
        {
            if (relation is ReadRelation read)
            {
                used.Add(read.NamedTable.DotSeperated);
            }
            foreach (var input in Inputs(relation))
            {
                Find(input);
            }
        }
        foreach (var relation in plan().Relations)
        {
            Find(relation);
        }
        DifferentialTable[] Used() => Tables().Where(x => used.Contains(x.Name)).ToArray();
        await using var pair = DifferentialPair.Planned(plan, Used, null, destination);
        async Task Compare()
        {
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            if (destination == null)
            {
                Assert.Empty(pair.Plain.Negative());
                Assert.Empty(pair.Hosted.Negative());
            }
            pair.AssertNoFailures();
        }
        void Change(string table, Action<DifferentialTable> change)
        {
            if (used.Contains(table))
            {
                pair.Change(tables => change(tables[table]));
            }
        }
        await pair.StartAsync();
        await Compare();
        _output.WriteLine((destination == null ? "values: " : "keyed: ") + "fetches in hosted: " + Count(pair.Hosted, "Fetch required columns") + ", rows: " + string.Join(", ", pair.Hosted.Result()));

        Change("t", x => x.Upsert(Row(1, 5, "a2", "x2"), Row(5, 30, "e", null)));
        Change("t", x => x.Delete(2));
        Change("h", x => x.Upsert(Row(103, 30, "hx", "hy")));
        Change("h", x => x.Delete(101));
        await Compare();

        await pair.RestartAsync();
        Change("t", x => x.Upsert(Row(3, 5, "c", null)));
        Change("h", x => x.Delete(102));
        Change("u", x => x.Upsert(Row(5, 2, "u5b", "m5b")));
        await Compare();
    }

    private static IEnumerable<Relation> Inputs(Relation relation)
    {
        switch (relation)
        {
            case WriteRelation write: return [write.Input];
            case ProjectRelation project: return [project.Input];
            case FilterRelation filter: return [filter.Input];
            case MergeJoinRelation join: return [join.Left, join.Right];
            case SetRelation set: return set.Inputs;
            case ExchangeRelation exchange: return [exchange.Input];
            default: return [];
        }
    }

    [Fact]
    public async Task ANullBranchBeforeABranchOfTheSameRows()
    {
        Plan SameTable()
        {
            var first = new ProjectRelation()
            {
                Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Expressions = [new ScalarFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Add, Arguments = [Field(0), new NumericLiteral() { Value = 1000 }] }, Null()],
                Emit = [4, 1, 5, 3]
            };
            var plan = Write(Union(first, new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 }), 4);
            plan.Relations.Insert(0, Read("t", false));
            return plan;
        }
        await Run(SameTable);
    }

    [Fact]
    public async Task ABranchOfTheSameRowsThatKeepsOneColumnGivesANullReference()
    {
        // The second branch keeps n, the texts are null
        Plan Narrow()
        {
            var second = new ProjectRelation()
            {
                Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Expressions = [Plus(Field(0), 1000), Null(), Null()],
                Emit = [4, 1, 5, 6]
            };
            var plan = Write(Union(new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 }, second), 4);
            plan.Relations.Insert(0, Read("t", false));
            return plan;
        }
        await Run(Narrow);
    }

    [Fact]
    public async Task OneInputReadsTheSameTableTwice()
    {
        // l.k, l.text, r.text, r.note of t joined with itself on n
        Plan SelfJoin()
        {
            var join = new MergeJoinRelation()
            {
                Left = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Right = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Type = JoinType.Inner,
                LeftKeys = [Field(1)],
                RightKeys = [Field(5)]
            };
            var keyed = new ProjectRelation() { Input = join, Expressions = [Plus(Times(Field(0), 100), 0)], Emit = [8, 2, 6, 7] };
            ((ScalarFunction)keyed.Expressions[0]).Arguments[1] = Field(4);
            var plan = Write(Union(keyed, Nulls("h", 10000)), 4);
            plan.Relations.Insert(0, Read("t", false));
            return plan;
        }
        await Run(SelfJoin);
    }

    [Fact]
    public async Task ABranchWithAnotherRowOfTheSameTableAndANull()
    {
        // t, and t joined with itself
        Plan Mixed()
        {
            var join = new MergeJoinRelation()
            {
                Left = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Right = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Type = JoinType.Inner,
                LeftKeys = [Field(1)],
                RightKeys = [Field(5)]
            };
            var second = new ProjectRelation()
            {
                Input = join,
                Expressions = [Plus(Times(Field(0), 100), 0), Null()],
                Emit = [8, 1, 6, 9]
            };
            ((ScalarFunction)second.Expressions[0]).Arguments[1] = Plus(Field(4), 100000);
            var plan = Write(Union(new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 }, second), 4);
            plan.Relations.Insert(0, Read("t", false));
            return plan;
        }
        await Run(Mixed);
    }

    [Fact]
    public async Task AUnionInsideAUnion()
    {
        await Run(() => Write(Union(Union(Read("t", false), Nulls("h")), Nulls("u", 1000)), 4));
        await Run(() => Write(Union(Nulls("h"), Union(Nulls("u", 1000), Read("t", false))), 4));
    }

    [Fact]
    public async Task AUnionWithAnEmit()
    {
        Plan Emitted(List<int> emit)
        {
            var union = Union(Read("t", false), Nulls("h"));
            union.Emit = emit;
            return Write(union, 4);
        }
        await Run(() => Emitted([3, 0, 2, 3]), null);
        await Run(() => Emitted([0, 3, 2, 3]));
    }

    [Fact]
    public async Task TwoStoresInOneInputGetTwoNullReferences()
    {
        Plan TwoStores()
        {
            var join = new MergeJoinRelation()
            {
                Left = Read("t", false),
                Right = Read("u", false),
                Type = JoinType.Left,
                LeftKeys = [Field(1)],
                RightKeys = [Field(4)],
                Emit = [0, 2, 6, 7]
            };
            return Write(Union(join, Nulls("h")), 4);
        }
        await Run(TwoStores);
    }

    [Fact]
    public async Task ANullBranchWithAnotherStoreInAColumn()
    {
        // h's n meets t's n, the rest of h is null
        Plan OtherStore()
        {
            var helper = new ProjectRelation() { Input = Read("h", false), Expressions = [Null(), Null()], Emit = [0, 1, 4, 5] };
            return Write(Union(Read("t", false), helper), 4);
        }
        await Run(OtherStore);
    }

    [Fact]
    public async Task AJoinAboveTheUnionOverExchanges()
    {
        Plan Partitioned()
        {
            var join = new MergeJoinRelation()
            {
                Left = Union(Read("t", false), Nulls("h")),
                Right = Read("u", false),
                Type = JoinType.Left,
                LeftKeys = [Field(0)],
                RightKeys = [Field(4)],
                Emit = [0, 2, 3, 6]
            };
            return Core.Optimizer.MergeJoinParallelize.ParallelizeOptimizer.Optimize(Write(join, 4), 3);
        }
        await Run(Partitioned);
    }

    [Fact]
    public async Task AComputedColumnAboveTheUnion()
    {
        // A flag on text above the union
        Plan Flagged()
        {
            var project = new ProjectRelation()
            {
                Input = Union(Read("t", false), Nulls("h")),
                Expressions = [Compare(FunctionsComparison.GreaterThan, Field(2), new StringLiteral() { Value = "b" })],
                Emit = [0, 4, 3, 1]
            };
            return Write(project, 4);
        }
        await Run(Flagged);
    }

    [Fact]
    public async Task AUnionReadByTwoReferences()
    {
        Plan Numbered()
        {
            var first = new FilterRelation()
            {
                Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Condition = Compare(FunctionsComparison.GreaterThan, Field(1), new NumericLiteral() { Value = 1 })
            };
            var second = new ProjectRelation()
            {
                Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Expressions = [Null(), new ScalarFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Add, Arguments = [Field(0), new NumericLiteral() { Value = 1000 }] }],
                Emit = [5, 1, 4, 3]
            };
            var plan = Write(Union(first, second), 4);
            plan.Relations.Insert(0, Union(Read("t", false), Nulls("h")));
            return plan;
        }
        await Run(Numbered);
    }

    [Fact]
    public async Task AReferenceEmitTheStreamIgnoresIsNotReadAsNull()
    {
        // The stream links relation 0 as it is, without the emit
        Plan Emitted()
        {
            var helper = new ProjectRelation() { Input = Read("h", false), Expressions = [Null()], Emit = [0, 1, 4, 3] };
            var plan = Write(Union(Read("t", false), new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4, Emit = [0, 1, 3, 2] }), 4);
            plan.Relations.Insert(0, helper);
            return plan;
        }
        await Run(Emitted);
    }

    [Fact]
    public void AShortEmitOnAReferenceUnderAUnionDoesNotFailThePass()
    {
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var plan = Write(Union(Read("t", false), new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4, Emit = [0, 1, 2] }), 4);
        plan.Relations.Insert(0, Read("h", false));
        LateMaterializationPass.Run(plan, null, functions, 1);
    }

    // k and eleven texts
    private static ReadRelation WideRead(string table)
    {
        var names = new List<string>() { "k" };
        var types = new List<SubstraitBaseType>() { new Int64Type() };
        for (int i = 0; i < 11; i++)
        {
            names.Add("c" + i);
            types.Add(new StringType());
        }
        return new ReadRelation() { NamedTable = new NamedTable() { Names = [table] }, BaseSchema = new NamedStruct() { Names = names, Struct = new Struct() { Types = types } } };
    }

    private static object?[] WideRow(long key, string text)
    {
        var row = new object?[12];
        row[0] = key;
        for (int i = 1; i < 12; i++)
        {
            row[i] = i % 4 == 0 ? null : text + i;
        }
        return row;
    }

    [Fact]
    public async Task AutoPlacesTheStoreBehindANullPaddedUnion()
    {
        Plan Wide()
        {
            var helper = new ProjectRelation() { Input = WideRead("wh"), Expressions = [], Emit = [0] };
            for (int i = 0; i < 11; i++)
            {
                helper.Expressions.Add(Null());
                helper.Emit.Add(12 + i);
            }
            return Write(Union(WideRead("w"), helper), 12);
        }
        DifferentialTable[] WideTables()
        {
            var wide = new DifferentialTable("w", 12);
            wide.Load(WideRow(1, "a"), WideRow(2, "b"), WideRow(3, "c"));
            var helper = new DifferentialTable("wh", 12);
            helper.Load(WideRow(101, "h"), WideRow(102, "i"));
            return [wide, helper];
        }
        var builders = new List<Core.Engine.FlowtideBuilder>();
        await using var pair = DifferentialPair.Planned(Wide, WideTables, builder => builders.Add(builder), () => new DifferentialDestination(), Core.Engine.LateMaterializationMode.Auto);
        await pair.StartAsync();
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        var report = builders[0].LateMaterializationReport!;
        _output.WriteLine(report.ToString() + " skipped: " + report.Skipped);
        Assert.Equal("", report.Skipped);
        Assert.True(report.Admitted > 0, report.ToString());
        Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));

        pair.Change(tables => tables["w"].Upsert(WideRow(1, "a2"), WideRow(4, "d")));
        pair.Change(tables => tables["wh"].Delete(101));
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        await pair.RestartAsync();
        pair.Change(tables => tables["w"].Delete(2));
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
    }

    [Fact]
    public async Task AMultiJoinBeforeTheUnion()
    {
        // t joined to u and h, then null rows
        Plan Grouped()
        {
            var first = new MergeJoinRelation() { Left = Read("t", false), Right = Read("u", false), Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(4)] };
            var second = new MergeJoinRelation() { Left = first, Right = Read("h", false), Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(9)], Emit = [0, 2, 3, 7] };
            var plan = Write(Union(second, Nulls("g")), 4);
            _output.WriteLine("groups: " + Core.Operators.Join.MultiJoin.MultiJoinMarker.Mark(plan, 8));
            return plan;
        }
        await Run(Grouped);
    }
}
