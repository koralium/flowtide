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
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class UnionNullReferenceTests
{
    private static Expression Null()
    {
        return new CastExpression() { Expression = new NullLiteral(), Type = new StringType() };
    }

    // k and n of the helper, then two expressions
    private static ProjectRelation Helper(Relation input, Expression text, Expression note)
    {
        return new ProjectRelation() { Input = input, Expressions = [text, note], Emit = [0, 1, 4, 5] };
    }

    private static SetRelation Union(params Relation[] inputs)
    {
        return new SetRelation() { Operation = SetOperation.UnionAll, Inputs = inputs.ToList() };
    }

    // Rows of t, and keys of h with nulls
    private static Plan WideAndNullRows()
    {
        var keys = new ProjectRelation() { Input = Read("h", false), Expressions = [Null(), Null(), Null()], Emit = [0, 4, 5, 6] };
        return Write(Union(Read("t", false), keys), 4);
    }

    private static DifferentialTable[] Tables()
    {
        return
        [
            Table("t", Row(1, 5, "a", "x"), Row(2, 20, "b", null), Row(3, 30, null, null)),
            Table("h", Row(101, 7, "unused", "unused"), Row(102, null, "unused", null))
        ];
    }

    // Two sources send in no fixed order
    private static void SameOperations(DifferentialPair pair)
    {
        Assert.Equal(pair.Plain.Destination!.Operations.Order(), pair.Hosted.Destination!.Operations.Order());
    }

    [Theory]
    [InlineData(FlowtideDotNet.Core.Operators.Write.ExecutionMode.OnCheckpoint)]
    [InlineData(FlowtideDotNet.Core.Operators.Write.ExecutionMode.OnWatermark)]
    public async Task ASinkReadsNullForRowsOfANullBranch(FlowtideDotNet.Core.Operators.Write.ExecutionMode mode)
    {
        await using var pair = DifferentialPair.Planned(WideAndNullRows, Tables, destination: () => new DifferentialDestination() { Mode = mode });
        await pair.StartAsync();
        await pair.Expect("1|5|a|x", "2|20|b|null", "3|30|null|null", "101|null|null|null", "102|null|null|null");
        // The references reach the sink, nothing is read back before it
        Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));

        pair.Change(tables => tables["t"].Upsert(Row(1, 6, "a2", "x"), Row(4, 40, "d", "w")));
        pair.Change(tables => tables["h"].Upsert(Row(101, 8, "still unused", null), Row(103, 9, "u", "u")));
        pair.Change(tables => tables["t"].Delete(2));
        await pair.Expect("1|6|a2|x", "3|30|null|null", "4|40|d|w", "101|null|null|null", "102|null|null|null", "103|null|null|null");
        SameOperations(pair);

        await pair.RestartAsync();
        pair.Change(tables => tables["h"].Delete(101, 102));
        pair.Change(tables => tables["t"].Upsert(Row(3, 30, "c", "z")));
        await pair.Expect("1|6|a2|x", "3|30|c|z", "4|40|d|w", "103|null|null|null");
        SameOperations(pair);
    }

    [Fact]
    public async Task AFetchAboveTheUnionReadsNullForRowsOfANullBranch()
    {
        // The filter reads k only, the stored columns pass the union
        Plan Filtered()
        {
            var union = Union(Read("t", false), Helper(Read("h", false), Null(), Null()));
            var filter = new FilterRelation() { Input = union, Condition = Compare(FunctionsComparison.GreaterThan, Field(0), new NumericLiteral() { Value = 1 }) };
            return Write(filter, 4);
        }
        await using var pair = DifferentialPair.Planned(Filtered, Tables);
        await pair.StartAsync();
        await pair.Expect("2|20|b|null", "3|30|null|null", "101|7|null|null", "102|null|null|null");
        if (!LateMaterializationPass.OwnStoresOnlyForTests)
        {
            // text and note are read behind the filter
            var graph = pair.Hosted.Stream.GetDiagnosticsGraph();
            Assert.Contains(graph.Edges, x => graph.Nodes[x.Source].DisplayName == "Filter" && graph.Nodes[x.Target].DisplayName == "Fetch required columns");
        }

        pair.Change(tables => tables["t"].Upsert(Row(2, 21, "b2", "y"), Row(1, 5, "a", "x")));
        pair.Change(tables => tables["h"].Delete(102));
        await pair.Expect("2|21|b2|y", "3|30|null|null", "101|7|null|null");
    }

    [Fact]
    public async Task AColumnWithValuesInTheOtherBranchKeepsItsValues()
    {
        Plan Mixed() => Write(Union(Read("t", false), Helper(Read("h", false), new StringLiteral() { Value = "helper" }, Null())), 4);
        await using var pair = DifferentialPair.Planned(Mixed, Tables, destination: () => new DifferentialDestination());
        await pair.StartAsync();
        await pair.Expect("1|5|a|x", "2|20|b|null", "3|30|null|null", "101|7|helper|null", "102|null|helper|null");

        pair.Change(tables => tables["t"].Upsert(Row(1, 5, "a2", "x2")));
        pair.Change(tables => tables["h"].Delete(101));
        await pair.Expect("1|5|a2|x2", "2|20|b|null", "3|30|null|null", "102|null|helper|null");
        SameOperations(pair);
    }

    [Fact]
    public async Task ABranchWithTheSameRowsAndANullColumnGivesNullThere()
    {
        // Both branches read t, the second says null for its text.
        // Its reference must not read the stored text back.
        Plan SameTable()
        {
            var second = new ProjectRelation()
            {
                Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Expressions = [new ScalarFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Add, Arguments = [Field(0), new NumericLiteral() { Value = 1000 }] }, Null()],
                Emit = [4, 1, 5, 3]
            };
            var plan = Write(Union(new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 }, second), 4);
            plan.Relations.Insert(0, Read("t", false));
            return plan;
        }
        await using var pair = DifferentialPair.Planned(SameTable, Tables, destination: () => new DifferentialDestination());
        await pair.StartAsync();
        await pair.Expect("1|5|a|x", "2|20|b|null", "3|30|null|null", "1001|5|null|x", "1002|20|null|null", "1003|30|null|null");

        pair.Change(tables => tables["t"].Upsert(Row(1, 6, "a2", "x2")));
        pair.Change(tables => tables["t"].Delete(3));
        await pair.Expect("1|6|a2|x2", "2|20|b|null", "1001|6|null|x2", "1002|20|null|null");
        Assert.Equal(pair.Plain.Destination!.Operations, pair.Hosted.Destination!.Operations);
    }

    [Fact]
    public async Task ASelfJoinAPlainBranchAndANullBranchAgreeOnTwoReferences()
    {
        // The join's text and note come from two rows of t
        Plan SelfJoined()
        {
            ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 4 };
            var joined = new MergeJoinRelation()
            {
                Left = Reference(),
                Right = Reference(),
                Type = JoinType.Inner,
                LeftKeys = [Field(1)],
                RightKeys = [Field(4)],
                Emit = [0, 1, 2, 7]
            };
            var plain = new ProjectRelation()
            {
                Input = Reference(),
                Expressions = [new ScalarFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Add, Arguments = [Field(0), new NumericLiteral() { Value = 1000 }] }],
                Emit = [4, 1, 2, 3]
            };
            var keys = new ProjectRelation() { Input = Read("h", false), Expressions = [Null(), Null(), Null()], Emit = [0, 4, 5, 6] };
            var plan = Write(Union(joined, plain, keys), 4);
            plan.Relations.Insert(0, Read("t", false));
            return plan;
        }
        DifferentialTable[] Rows() =>
        [
            Table("t", Row(1, 2, "a", "x"), Row(2, 1, "b", "y"), Row(3, 3, "c", null)),
            Table("h", Row(101, 7, "unused", "unused"))
        ];
        await using var pair = DifferentialPair.Planned(SelfJoined, Rows, destination: () => new DifferentialDestination());
        await pair.StartAsync();
        await pair.Expect("1|2|a|y", "2|1|b|x", "3|3|c|null", "1001|2|a|x", "1002|1|b|y", "1003|3|c|null", "101|null|null|null");

        pair.Change(tables => tables["t"].Upsert(Row(2, 1, "b2", "y2"), Row(3, 1, "c", "z")));
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Destination!.Rows().Order(), pair.Hosted.Destination!.Rows().Order());
        Assert.Contains("1|2|a|y2", pair.Hosted.Destination!.Rows());
        Assert.Contains("1003|1|c|z", pair.Hosted.Destination!.Rows());

        await pair.RestartAsync();
        pair.Change(tables => tables["t"].Delete(1));
        pair.Change(tables => tables["h"].Upsert(Row(102, 1, "u", "u")));
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Destination!.Rows().Order(), pair.Hosted.Destination!.Rows().Order());
        Assert.Contains("102|null|null|null", pair.Hosted.Destination!.Rows());
    }

    private static void Validate(Plan plan)
    {
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
    }

    // A hosted read gives k, n and its reference
    private static ProjectRelation ByHand(Expression reference)
    {
        return new ProjectRelation() { Input = Read("h", false), Expressions = [reference], Emit = [0, 1, 4] };
    }

    [Fact]
    public void APlanByHandMayGiveNullForAReference()
    {
        Validate(Write(new FetchRequiredColumnsRelation()
        {
            Input = Union(Read("t", true), ByHand(new NullLiteral())),
            Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0, 1] }],
            Emit = [0, 1, 3, 4]
        }, 4));
        Validate(Write(new FetchRequiredColumnsRelation()
        {
            Input = Union(ByHand(Null()), Read("t", true)),
            Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0, 1] }],
            Emit = [0, 1, 3, 4]
        }, 4));
    }

    [Fact]
    public void APlanByHandMayNotGiveAValueForAReference()
    {
        var plan = Write(new FetchRequiredColumnsRelation()
        {
            Input = Union(Read("t", true), ByHand(new StringLiteral() { Value = "x" })),
            Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0, 1] }],
            Emit = [0, 1, 3, 4]
        }, 4);
        var ex = Assert.Throws<InvalidOperationException>(() => Validate(plan));
        Assert.Contains("one fetch must be able to read the column", ex.Message);

        var second = Write(new FetchRequiredColumnsRelation()
        {
            Input = Union(ByHand(Field(1)), Read("t", true)),
            Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0, 1] }],
            Emit = [0, 1, 3, 4]
        }, 4);
        Assert.Throws<InvalidOperationException>(() => Validate(second));
    }

    [Fact]
    public void AValueInAnyEarlierInputRefusesAReference()
    {
        Plan Three(Expression first, Expression second) => Write(new FetchRequiredColumnsRelation()
        {
            Input = Union(ByHand(first), ByHand(second), Read("t", true)),
            Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0, 1] }],
            Emit = [0, 1, 3, 4]
        }, 4);
        Validate(Three(new NullLiteral(), Null()));
        var ex = Assert.Throws<InvalidOperationException>(() => Validate(Three(new NullLiteral(), new StringLiteral() { Value = "x" })));
        // The input named is the one with the values
        Assert.Contains("column 2 of input 1 ", ex.Message);
        ex = Assert.Throws<InvalidOperationException>(() => Validate(Three(new StringLiteral() { Value = "x" }, new NullLiteral())));
        Assert.Contains("column 2 of input 0 ", ex.Message);
    }

    [Fact]
    public void NullIsSeenThroughProjectsFiltersUnionsAndReferences()
    {
        var read = Read("t", false);
        var project = new ProjectRelation() { Input = read, Expressions = [new NullLiteral(), Null(), Field(1), new StringLiteral() { Value = "x" }], Emit = [0, 4, 5, 6, 7] };
        Assert.Equal(new bool[] { false, true, true, false, false }, NullColumns.Of(project, null));

        var above = new ProjectRelation() { Input = project, Expressions = [Field(1), Field(4)] };
        var filter = new FilterRelation() { Input = above, Condition = new BoolLiteral() { Value = true }, Emit = [5, 6, 2] };
        Assert.Equal(new bool[] { true, false, true }, NullColumns.Of(filter, null));

        var relations = new List<Relation>() { filter };
        var reference = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 };
        Assert.Equal(new bool[] { true, false, true }, NullColumns.Of(reference, relations));
        Assert.Equal(new bool[] { false, false, false }, NullColumns.Of(reference, null));
        // A reference with another width than its target proves nothing
        var narrow = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 2 };
        Assert.False(NullColumns.IsNull(narrow, 0, relations));
        Assert.False(NullColumns.IsNull(new ProjectRelation() { Input = narrow, Expressions = [new NullLiteral()] }, 2, relations));

        var other = new ProjectRelation() { Input = Read("h", false), Expressions = [new NullLiteral()], Emit = [4, 4, 1] };
        var union = Union(reference, other);
        Assert.Equal(new bool[] { true, false, false }, NullColumns.Of(union, relations));
    }

    [Fact]
    public void AStaleReferenceBelowAFilterOrProjectProvesNothing()
    {
        var read = Read("t", false);
        var project = new ProjectRelation() { Input = read, Expressions = [new NullLiteral(), Null(), Field(1), new StringLiteral() { Value = "x" }], Emit = [0, 4, 5, 6, 7] };
        var above = new ProjectRelation() { Input = project, Expressions = [Field(1), Field(4)] };
        var target = new FilterRelation() { Input = above, Condition = new BoolLiteral() { Value = true }, Emit = [5, 6, 2] };
        var relations = new List<Relation>() { target };
        // The stream gives all three columns, column 1 has values
        Assert.False(NullColumns.IsNull(target, 1, relations));
        var narrow = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 1 };
        var filtered = new FilterRelation() { Input = narrow, Condition = new BoolLiteral() { Value = true } };
        var inner = new ProjectRelation() { Input = narrow, Expressions = [] };
        // Through a filter, and through a projection without expressions
        Assert.Equal(new bool[] { false, false }, new bool[]
        {
            NullColumns.IsNull(new ProjectRelation() { Input = filtered, Expressions = [new NullLiteral()] }, 1, relations),
            NullColumns.IsNull(new ProjectRelation() { Input = inner, Expressions = [new NullLiteral()] }, 1, relations)
        });
    }

    [Fact]
    public void AStaleReferenceBelowAUnionProvesNothing()
    {
        var target = new ProjectRelation()
        {
            Input = Read("t", false),
            Expressions = [new StringLiteral() { Value = "x" }],
            Emit = [0, 4]
        };
        var relations = new List<Relation>() { target };
        ReferenceRelation Reference() => new() { RelationId = 0, ReferenceOutputLength = 1 };
        var union = Union(Reference(), Reference());
        var project = new ProjectRelation() { Input = union, Expressions = [new NullLiteral()] };

        Assert.False(NullColumns.IsNull(target, 1, relations));
        Assert.False(NullColumns.IsNull(project, 1, relations));
    }

    [Fact]
    public void AStaleReferenceThroughAnotherReferenceProvesNothing()
    {
        var target = new ProjectRelation()
        {
            Input = Read("t", false),
            Expressions = [new StringLiteral() { Value = "x" }],
            Emit = [0, 4]
        };
        var inner = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 1 };
        var relations = new List<Relation>() { target, inner };
        var outer = new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = 1 };
        var project = new ProjectRelation() { Input = outer, Expressions = [new NullLiteral()] };

        Assert.False(NullColumns.IsNull(target, 1, relations));
        Assert.False(NullColumns.IsNull(project, 1, relations));
    }
}
