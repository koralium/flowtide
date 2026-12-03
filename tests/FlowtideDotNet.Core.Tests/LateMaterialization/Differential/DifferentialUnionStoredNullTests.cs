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

using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential;

public class DifferentialUnionStoredNullTests
{
    private static Plan ComplementaryPlaces(bool sinkFetches)
    {
        StoreDataColumnsRelation Place(string table, List<int> emit) => new()
        {
            Input = new ProjectRelation()
            {
                Input = new MergeJoinRelation()
                {
                    Left = Read(table, false), Right = Read("d", false), Type = JoinType.Left,
                    LeftKeys = [Field(1)], RightKeys = [Field(4)]
                },
                Expressions = [new NullLiteral()],
                Emit = emit
            }
        };
        Relation output = new SetRelation()
        {
            Operation = SetOperation.UnionAll,
            Inputs =
            [
                Place("a", [0, 1, 2, 3, 4, 5, 6, 7, 8, 8, 8, 8, 8, 8]),
                Place("b", [0, 1, 8, 8, 8, 8, 8, 8, 2, 3, 4, 5, 6, 7])
            ]
        };
        if (!sinkFetches)
        {
            output = new MergeJoinRelation()
            {
                Left = output, Right = Read("d", false), Type = JoinType.Left,
                LeftKeys = [Field(1)], RightKeys = [Field(14)]
            };
        }
        return Write(output, sinkFetches ? 14 : 18);
    }

    private static async Task Same(DifferentialPair pair)
    {
        await pair.SettleBoth();
        pair.AssertNoFailures();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        Assert.NotEmpty(pair.Hosted.Result());
        if (pair.Plain.Destination == null)
        {
            Assert.Empty(pair.Plain.Negative());
            Assert.Empty(pair.Hosted.Negative());
        }
    }

    [Theory]
    [InlineData(LateMaterializationMode.Auto, false)]
    [InlineData(LateMaterializationMode.Auto, true)]
    [InlineData(LateMaterializationMode.ForceOn, false)]
    [InlineData(LateMaterializationMode.ForceOn, true)]
    public async Task StoredNullsKeepComplementaryReferences(LateMaterializationMode mode, bool sinkFetches)
    {
        await using var pair = DifferentialPair.Planned(
            () => ComplementaryPlaces(sinkFetches),
            () =>
            [
                Table("a", Row(1, 10, "a1", "an1"), Row(2, 20, "a2", null)),
                Table("b", Row(101, 10, "b101", "bn101"), Row(102, 99, null, "bn102")),
                Table("d", Row(10, 1, "d10", "dn10"), Row(20, 2, "d20", null))
            ],
            destination: sinkFetches ? () => new DifferentialDestination() : null,
            mode: mode);
        await pair.StartAsync();
        await Same(pair);
        Assert.True(Count(pair.Hosted, "Store data columns") >= 2, string.Join(", ", pair.Hosted.Stream.GetDiagnosticsGraph().Nodes.Values.Select(x => x.DisplayName)));
        var graph = pair.Hosted.Stream.GetDiagnosticsGraph();
        Assert.DoesNotContain(graph.Edges, edge =>
            graph.Nodes[edge.Source].DisplayName == "Fetch required columns" &&
            graph.Nodes[edge.Target].DisplayName == "Set(UnionAll)");

        pair.Change(tables =>
        {
            tables["a"].Upsert(Row(1, 20, "a1b", "an1b"));
            tables["a"].Delete(2);
            tables["b"].Upsert(Row(102, 20, "b102b", null));
        });
        await Same(pair);
        await pair.RestartAsync();
        pair.Change(tables =>
        {
            tables["a"].Delete(1);
            tables["b"].Delete(101);
            tables["b"].Upsert(Row(103, 10, "b103", "bn103"));
        });
        await Same(pair);
    }
}
