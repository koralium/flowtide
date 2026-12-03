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
    // A lookup, then the fact, joined on the fact's key
    private static Plan LookupJoinedToTheFactsKey(bool marked)
    {
        var fact = Wide("fact", 1, new Int64Type());
        var lookup = Wide("lookup", 2, new StringType());
        var join = new MergeJoinRelation()
        {
            Left = lookup,
            Right = marked ? Marked(fact) : fact,
            Type = JoinType.Inner,
            LeftKeys = [Field(1)],
            RightKeys = [Field(lookup.OutputLength)]
        };
        return Write(join, join.OutputLength);
    }

    [Fact]
    public void ATableOnTheLeftJoinedOnTheFastGrowingTablesKeyIsNotRepeated()
    {
        var (plain, _, _) = Analyze(LookupJoinedToTheFactsKey(false), sinkKeys: [0]);
        var (report, _, _) = Analyze(LookupJoinedToTheFactsKey(true), sinkKeys: [0]);
        Assert.Equal(["fact"], report.Growing);
        Assert.Equal(Of(plain, "lookup").Copies, Of(report, "lookup").Copies);
    }

    // Facts with their lines, a table on one key
    private static Plan FactLinesThenOther(bool marked, bool onLinesKey)
    {
        var fact = Wide("fact", 1, new Int64Type());
        var lines = Wide("lines", 1, new Int64Type());
        // Many lines a fact row: the fact's key repeats here
        var withLines = new MergeJoinRelation()
        {
            Left = marked ? Marked(fact) : fact,
            Right = lines,
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)]
        };
        var other = Wide("other", 2, new StringType());
        var join = new MergeJoinRelation()
        {
            Left = withLines,
            Right = other,
            Type = JoinType.Inner,
            LeftKeys = [Field(onLinesKey ? 2 : 0)],
            RightKeys = [Field(4)]
        };
        return Write(join, join.OutputLength);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AKeyOfAJoinIsTheKeyOfTheSideWhoseRowsItKeepsOnce(bool onLinesKey)
    {
        var (plain, _, _) = Analyze(FactLinesThenOther(false, onLinesKey), sinkKeys: [0]);
        var (report, _, _) = Analyze(FactLinesThenOther(true, onLinesKey), sinkKeys: [0]);
        if (onLinesKey)
        {
            // A line is in the join once: other meets one row
            Assert.Equal(Of(plain, "other").Copies, Of(report, "other").Copies);
        }
        else
        {
            Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "other").Copies);
        }
    }

    // Facts with a dimension, another on the dimension's key
    private static Plan FactDimensionThenOther(JoinType type)
    {
        var fact = Marked(Wide("fact", 1, new Int64Type()));
        var dimension = Wide("dimension", 1, new Int64Type());
        var withDimension = new MergeJoinRelation()
        {
            Left = fact,
            Right = dimension,
            Type = type,
            LeftKeys = [Field(1)],
            RightKeys = [Field(2)]
        };
        var other = Wide("other", 2, new StringType());
        var join = new MergeJoinRelation()
        {
            Left = withDimension,
            Right = other,
            Type = JoinType.Inner,
            LeftKeys = [Field(2)],
            RightKeys = [Field(4)]
        };
        return Write(join, join.OutputLength);
    }

    [Theory]
    [InlineData(JoinType.Inner)]
    [InlineData(JoinType.Left)]
    public void ADimensionsKeyIsNoKeyOfTheFactRowsItIsJoinedTo(JoinType type)
    {
        var (report, _, _) = Analyze(FactDimensionThenOther(type), sinkKeys: [0]);
        // Many fact rows a dimension row: other repeats
        Assert.Equal(1 + LateMaterializationPass.Cost.Repeat, Of(report, "other").Copies);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AKeyMovedByAnEmitIsFoundWhereTheEmitPutsIt(bool onKey)
    {
        var fact = Marked(Wide("fact", 1, new Int64Type()));
        // The key is the second column out
        fact.Emit = [1, 0];
        var join = new MergeJoinRelation()
        {
            Left = fact,
            Right = Wide("lookup", 2, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(onKey ? 1 : 0)],
            RightKeys = [Field(2)]
        };
        var (report, _, _) = Analyze(Write(join, join.OutputLength), sinkKeys: [0]);
        Assert.Equal(onKey ? 2 : 1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public void AKeyGivenOutTwiceIsAKeyUnderBothNames(int name)
    {
        var fact = Marked(Wide("fact", 1, new Int64Type()));
        // The key twice, then the wide column
        fact.Emit = [0, 0, 1];
        var join = new MergeJoinRelation()
        {
            Left = fact,
            Right = Wide("lookup", 2, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(name)],
            RightKeys = [Field(3)]
        };
        var (report, _, _) = Analyze(Write(join, join.OutputLength), sinkKeys: [0]);
        Assert.Equal(2, Of(report, "lookup").Copies);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AKeyAProjectGivesOutAgainIsStillAKey(bool onKey)
    {
        var fact = Marked(Wide("fact", 1, new Int64Type()));
        // Only the projected copy of the key is given out
        var project = new ProjectRelation()
        {
            Input = fact,
            Expressions = [Field(onKey ? 0 : 1)],
            Emit = [2, 1]
        };
        var join = new MergeJoinRelation()
        {
            Left = project,
            Right = Wide("lookup", 2, new StringType()),
            Type = JoinType.Left,
            LeftKeys = [Field(0)],
            RightKeys = [Field(2)]
        };
        var (report, _, _) = Analyze(Write(join, join.OutputLength), sinkKeys: [0]);
        Assert.Equal(onKey ? 2 : 1 + LateMaterializationPass.Cost.Repeat, Of(report, "lookup").Copies);
    }
}
