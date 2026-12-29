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

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    public class DifferentialUnionOwnStoreTests
    {
        // a joined to c behind a place, b's rows with nulls
        private static Plan APlaceBesideNullRows()
        {
            return APlaceBesideNullRows(false);
        }

        // A join behind the union keeps its rows once more
        private static Plan APlaceBesideNullRowsThenAJoin()
        {
            return APlaceBesideNullRows(true);
        }

        private static Plan APlaceBesideNullRows(bool joined)
        {
            var place = new StoreDataColumnsRelation()
            {
                Input = new MergeJoinRelation() { Left = Read("a", false), Right = Read("c", false), Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(4)] }
            };
            var padded = new ProjectRelation() { Input = Read("b", false), Expressions = [new NullLiteral()], Emit = [0, 1, 4, 4, 4, 4, 4, 4] };
            var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [place, padded] };
            if (!joined)
            {
                return Write(union, 8);
            }
            var join = new MergeJoinRelation() { Left = union, Right = Read("d", false), Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(8)] };
            return Write(join, 12);
        }

        private static DifferentialTable[] Tables()
        {
            return
            [
                Table("a", Enumerable.Range(1, 6).Select(x => Row(x, x % 3, "a" + x, x % 2 == 0 ? null : "an" + x)).ToArray()),
                Table("b", Enumerable.Range(101, 6).Select(x => Row(x, x % 3, "b" + x, "bn" + x)).ToArray()),
                Table("c", Enumerable.Range(0, 3).Select(x => Row(x, x, "c" + x, x == 1 ? null : "cn" + x)).ToArray()),
                Table("d", Enumerable.Range(0, 2).Select(x => Row(x, x, "d" + x, "dn" + x)).ToArray())
            ];
        }

        // The same rows, none taken away that was never there
        private static void Same(DifferentialPair pair)
        {
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            if (pair.Plain.Destination == null)
            {
                Assert.Empty(pair.Plain.Negative());
                Assert.Empty(pair.Hosted.Negative());
            }
        }

        private static async Task Run(DifferentialPair pair)
        {
            await pair.StartAsync();
            await pair.SettleBoth();
            Same(pair);
            Assert.NotEmpty(pair.Hosted.Result());
            Assert.Equal(1, Count(pair.Hosted, "Store data columns"));

            pair.Change(tables =>
            {
                tables["a"].Upsert(Row(2, 1, "a2b", "x"), Row(7, 0, null, "an7"));
                tables["a"].Delete(5);
                tables["b"].Delete(102);
                tables["b"].Upsert(Row(107, 2, "b107", null));
                tables["c"].Upsert(Row(0, 0, "c0b", null));
            });
            await pair.SettleBoth();
            Same(pair);

            await pair.RestartAsync();
            pair.Change(tables =>
            {
                tables["a"].Delete(1);
                tables["c"].Delete(2);
                tables["b"].Upsert(Row(108, 1, "b108", "bn108"));
            });
            await pair.SettleBoth();
            Same(pair);
        }

        [Fact]
        public async Task APlacesReferencePassesAUnionToASinkThatReadsItBack()
        {
            await using var pair = DifferentialPair.Planned(APlaceBesideNullRows, Tables, null, () => new DifferentialDestination(), LateMaterializationMode.Auto);
            await Run(pair);
            // Nothing is read back before the union
            Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));
        }

        [Fact]
        public async Task APlacesReferencePassesAUnionToAFetchInFrontOfAPlainSink()
        {
            await using var pair = DifferentialPair.Planned(APlaceBesideNullRowsThenAJoin, Tables, null, null, LateMaterializationMode.Auto);
            await Run(pair);
            // A fetch behind the union reads both kinds of rows
            Assert.True(Count(pair.Hosted, "Fetch required columns") >= 1);
            Assert.False(Feeds(pair.Hosted, "Fetch required columns", "Set(UnionAll)"));
            if (!Core.Engine.LateMaterialization.LateMaterializationPass.OwnStoresOnlyForTests)
            {
                // Under the switch a projection sits between them
                Assert.True(Feeds(pair.Hosted, "Store data columns", "Set(UnionAll)"));
            }
        }

        // A node of one name feeds one of another
        private static bool Feeds(DifferentialStream stream, string from, string to)
        {
            var graph = stream.Stream.GetDiagnosticsGraph();
            return graph.Edges.Any(x => graph.Nodes[x.Source].DisplayName == from && graph.Nodes[x.Target].DisplayName == to);
        }
    }
}
