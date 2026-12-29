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
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Lookup rows with a fact row: one per lookup row
    private static Plan LookupWithAMark(bool marked)
    {
        var fact = Wide("fact", 1, new Int64Type());
        var join = new MergeJoinRelation()
        {
            Left = Wide("lookup", 2, new StringType()),
            Right = marked ? Marked(fact) : fact,
            Type = JoinType.LeftMark,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3 + 1)]
        };
        var filter = new FilterRelation()
        {
            Input = join,
            Condition = Field(3),
            Emit = [0, 1, 2]
        };
        return Write(filter, 3);
    }

    [Fact]
    public void AMarkJoinOverTheFastGrowingTableKeepsOneRowPerLookupRow()
    {
        var (plain, _, _) = Analyze(LookupWithAMark(false), sinkKeys: [0]);
        var (report, _, _) = Analyze(LookupWithAMark(true), sinkKeys: [0]);
        Assert.Equal(["fact"], report.Growing);
        // The mark join gives each lookup row once
        Assert.Equal(Of(plain, "lookup").Copies, Of(report, "lookup").Copies);
        Assert.Equal(Of(plain, "lookup").Admitted, Of(report, "lookup").Admitted);
    }

    // The same, the mark join inside a multi join group
    private static Plan GroupWithAMark(bool marked)
    {
        var fact = Wide("fact", 1, new Int64Type());
        var mark = new MergeJoinRelation()
        {
            Left = Wide("lookup", 2, new StringType()),
            Right = marked ? Marked(fact) : fact,
            Type = JoinType.LeftMark,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3 + 1)]
        };
        var other = new MergeJoinRelation()
        {
            Left = mark,
            Right = Wide("other", 1, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(0)],
            RightKeys = [Field(4)]
        };
        var filter = new FilterRelation()
        {
            Input = other,
            Condition = Field(3),
            Emit = [0, 1, 2, 5]
        };
        return Write(filter, 4);
    }

    [Fact]
    public void AMarkJoinInAGroupOverTheFastGrowingTableKeepsOneRowPerLookupRow()
    {
        var plainPlan = GroupWithAMark(false);
        var markedPlan = GroupWithAMark(true);
        Assert.Equal(1, MultiJoinMarker.Mark(plainPlan, 8));
        Assert.Equal(1, MultiJoinMarker.Mark(markedPlan, 8));
        var (plain, _, _) = Analyze(plainPlan, sinkKeys: [0]);
        var (report, _, _) = Analyze(markedPlan, sinkKeys: [0]);
        Assert.Equal(Of(plain, "lookup").Copies, Of(report, "lookup").Copies);
        Assert.Equal(Of(plain, "other").Copies, Of(report, "other").Copies);
    }

    // Accounts that have a transaction, through the optimizer
    private static Plan AccountsWithATransaction(string option)
    {
        var builder = new SqlPlanBuilder();
        builder.Sql($@"
            CREATE TABLE accounts (k int, name string, city string);
            CREATE TABLE transactions (k int, acc int);
            INSERT INTO output
            SELECT a.k, a.name, a.city FROM accounts a
            WHERE EXISTS (SELECT 1 FROM transactions t {option} WHERE t.acc = a.k);");
        return PlanOptimizer.Optimize(builder.GetPlan());
    }

    [Fact]
    public void AnExistsOverTheFastGrowingTableDoesNotRepeatTheOuterTable()
    {
        var (plain, _, _) = Analyze(AccountsWithATransaction(""), sinkKeys: [0]);
        var (report, _, _) = Analyze(AccountsWithATransaction("WITH (FAST_GROWING = true)"), sinkKeys: [0]);
        Assert.Equal(["transactions"], report.Growing);
        Assert.False(Of(plain, "accounts").Admitted);
        // One output row per account, as without the mark
        Assert.Equal(Of(plain, "accounts").Copies, Of(report, "accounts").Copies);
        Assert.Equal(Of(plain, "accounts").Admitted, Of(report, "accounts").Admitted);
    }

    // Lookup rows, then fact rows padded with nulls
    private static Plan LookupOverPaddedFacts(bool marked)
    {
        var fact = Wide("fact", 1, new Int64Type());
        var padded = new ProjectRelation()
        {
            Input = marked ? Marked(fact) : fact,
            Expressions =
            [
                new CastExpression() { Expression = new NullLiteral(), Type = new StringType() },
                new CastExpression() { Expression = new NullLiteral(), Type = new StringType() }
            ],
            Emit = [0, 2, 3]
        };
        var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [Wide("lookup", 2, new StringType()), padded] };
        return Write(union, 3);
    }

    [Fact]
    public void APaddedUnionWithTheFastGrowingTableDoesNotRepeatTheOtherInput()
    {
        var (plain, _, _) = Analyze(LookupOverPaddedFacts(false), sinkKeys: [0]);
        var (report, _, _) = Analyze(LookupOverPaddedFacts(true), sinkKeys: [0]);
        Assert.Equal(["fact"], report.Growing);
        Assert.False(Of(plain, "lookup").Admitted);
        // Each lookup row is in the union once
        Assert.Equal(Of(plain, "lookup").Copies, Of(report, "lookup").Copies);
        Assert.Equal(Of(plain, "lookup").Admitted, Of(report, "lookup").Admitted);
    }

    // Accounts and transactions in one output, through the optimizer
    private static Plan AccountsAndTransactions(string option)
    {
        var builder = new SqlPlanBuilder();
        builder.Sql($@"
            CREATE TABLE accounts (k int, name string, city string);
            CREATE TABLE transactions (k int, acc int);
            INSERT INTO output
            SELECT a.k, a.name, a.city FROM accounts a
            UNION ALL
            SELECT t.k, NULL, NULL FROM transactions t {option};");
        return PlanOptimizer.Optimize(builder.GetPlan());
    }

    [Fact]
    public void AUnionWithTheFastGrowingTableInSqlDoesNotRepeatTheOtherInput()
    {
        var (plain, _, _) = Analyze(AccountsAndTransactions(""), sinkKeys: [0]);
        var (report, _, _) = Analyze(AccountsAndTransactions("WITH (FAST_GROWING = true)"), sinkKeys: [0]);
        Assert.Equal(["transactions"], report.Growing);
        Assert.Equal([1, 2], Of(plain, "accounts").Columns);
        Assert.False(Of(plain, "accounts").Admitted);
        Assert.Equal(Of(plain, "accounts").Copies, Of(report, "accounts").Copies);
        Assert.Equal(Of(plain, "accounts").Admitted, Of(report, "accounts").Admitted);
    }

    // Refunds by the fact's key: one per fact row
    private static Plan FactWithItsRefunds(bool marked, bool both)
    {
        var fact = Wide("fact", 1, new Int64Type());
        var refunds = Wide("refunds", 3, new StringType());
        var join = new MergeJoinRelation()
        {
            Left = marked ? Marked(fact) : fact,
            Right = both ? Marked(refunds) : refunds,
            Type = JoinType.Left,
            LeftKeys = [Field(0)],
            RightKeys = [Field(2 + 1)]
        };
        return Write(join, join.OutputLength);
    }

    [Fact]
    public void ATableThatGrowsWithTheMarkedTableIsMarkedToo()
    {
        var (plain, _, _) = Analyze(FactWithItsRefunds(false, false), sinkKeys: [0]);
        var (report, _, _) = Analyze(FactWithItsRefunds(true, true), sinkKeys: [0]);
        Assert.False(Of(plain, "refunds").Admitted);
        // Both grow: a refund is in one fact row, nothing repeats
        Assert.Equal(Of(plain, "refunds").Copies, Of(report, "refunds").Copies);
        Assert.Equal(Of(plain, "refunds").Admitted, Of(report, "refunds").Admitted);
        Assert.Equal(["fact", "refunds"], report.Growing);
    }

    [Fact]
    public void AFastGrowingTablesOwnTextIsCountedOnce()
    {
        Relation Joined(bool marked)
        {
            var fact = Wide("fact", 2, new StringType());
            return new MergeJoinRelation()
            {
                Left = marked ? Marked(fact) : fact,
                Right = Wide("lookup", 2, new StringType()),
                Type = JoinType.Left,
                LeftKeys = [Field(0)],
                RightKeys = [Field(3)]
            };
        }
        var plainJoin = Joined(false);
        var markedJoin = Joined(true);
        var (plain, _, _) = Analyze(Write(plainJoin, plainJoin.OutputLength), sinkKeys: [0]);
        var (report, _, _) = Analyze(Write(markedJoin, markedJoin.OutputLength), sinkKeys: [0]);
        Assert.Equal([1, 2], Of(report, "fact").Columns);
        Assert.Equal(Of(plain, "fact").Copies, Of(report, "fact").Copies);
        Assert.Equal(Of(plain, "fact").Cost, Of(report, "fact").Cost);
    }

    // Coverage: the shapes the rule is meant to repeat
    [Fact]
    public void ALookupOnTheLeftOfAJoinToTheFastGrowingTableIsRepeated()
    {
        var fact = Marked(Wide("fact", 1, new Int64Type()));
        var join = new MergeJoinRelation()
        {
            Left = Wide("lookup", 2, new StringType()),
            Right = fact,
            Type = JoinType.Left,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3 + 1)]
        };
        var (report, _, _) = Analyze(Write(join, join.OutputLength), sinkKeys: [3]);
        var lookup = Of(report, "lookup");
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, lookup.Copies);
        Assert.True(lookup.Admitted, lookup.Reason);
    }

    [Fact]
    public void TwoFastGrowingTablesJoinedCountTheirOwnColumnsOnce()
    {
        var first = Marked(Wide("fact", 2, new StringType()));
        var second = Marked(Wide("lines", 2, new StringType()));
        var join = new MergeJoinRelation()
        {
            Left = first,
            Right = second,
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)]
        };
        var (report, _, _) = Analyze(Write(join, join.OutputLength), sinkKeys: [0, 3]);
        Assert.Equal(2, Of(report, "fact").Copies);
        Assert.Equal(2, Of(report, "lines").Copies);
        Assert.Equal(["fact", "lines"], report.Growing);
    }

    [Fact]
    public void ALookupInAMultiJoinGroupWithTheFastGrowingTableIsRepeatedAtTheSink()
    {
        var plan = FactWithALookup(true);
        var sink = (WriteRelation)plan.Relations[0];
        var join = (MergeJoinRelation)sink.Input;
        var second = new MergeJoinRelation()
        {
            Left = join,
            Right = Wide("other", 1, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(1)],
            RightKeys = [Field(join.OutputLength)]
        };
        plan = Write(second, second.OutputLength);
        Assert.Equal(1, MultiJoinMarker.Mark(plan, 8));
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "other").Copies);
    }

    // A lookup column read after the join: fetched per row
    [Fact]
    public void ALookupColumnReadAfterTheFastGrowingJoinCountsAFetchPerRepeatedRow()
    {
        Relation ReadLookup(Relation join) => new FilterRelation()
        {
            Input = join,
            Condition = Compare(FunctionsComparison.NotEqual, Field(3), new StringLiteral() { Value = "x" })
        };
        var plan = FactWithALookup(true);
        var sink = (WriteRelation)plan.Relations[0];
        plan = Write(ReadLookup(sink.Input), sink.Input.OutputLength);
        var (report, _, _) = Analyze(plan, sinkKeys: [0]);
        var lookup = Of(report, "lookup");
        // The filter's column is left out, the other stored
        Assert.True(lookup.Admitted, lookup.Reason);
        Assert.Equal([2], lookup.Columns);
    }
}
