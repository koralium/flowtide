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
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    // An append-only source, grouped by its texts
    public class DifferentialAppendOnlyGroupKeyTests
    {
        private static MergeJoinRelation Joined()
        {
            var fact = new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = ["f"] },
                BaseSchema = new NamedStruct() { Names = ["k", "n", "q"], Struct = new Struct() { Types = [new Int64Type(), new Int64Type(), new Int64Type()] } }
            };
            fact.Hint.Optimizations.Properties.Add("FAST_GROWING", "true");
            var events = new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = ["d"] },
                BaseSchema = new NamedStruct() { Names = ["k", "c0", "c1", "c2", "c3"], Struct = new Struct() { Types = [new Int64Type(), new StringType(), new StringType(), new StringType(), new StringType()] } }
            };
            return new MergeJoinRelation() { Left = fact, Right = events, Type = JoinType.Inner, LeftKeys = [Field(1)], RightKeys = [Field(3)] };
        }

        // Fact rows beside sums by d's key and its four texts
        private static Plan RowsAndSums()
        {
            var rows = new ProjectRelation() { Expressions = [], Input = Joined(), Emit = [0, 4, 5, 6, 7, 2] };
            var sums = new AggregateRelation()
            {
                Input = Joined(),
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(1), Field(4), Field(5), Field(6), Field(7)] }],
                Measures = [new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(2)] } }]
            };
            return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, sums] }, 6);
        }

        private static DifferentialTable[] Tables()
        {
            var f = new DifferentialTable("f", 3);
            f.Load(Enumerable.Range(1, 200).Select(x => new object?[] { 1000L + x, (long)(x % 5), (long)x }).ToArray());
            var d = new DifferentialTable("d", 5) { AppendOnly = true };
            d.Load(Enumerable.Range(0, 5).Select(x => new object?[] { (long)x, "c0" + x, "c1" + x, "c2" + x, "c3" + x }).ToArray());
            return [f, d];
        }

        [Fact]
        public async Task AnAppendOnlySourceHostsTheStoreOfItsGroupedTexts()
        {
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(RowsAndSums, Tables, configure: builders.Add, destination: () => new DifferentialDestination(), mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            var report = builders.Select(x => x.LateMaterializationReport).FirstOrDefault(x => x != null);
            Assert.Equal(205, pair.Hosted.Result().Count);
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.True(report != null && report.GroupKeys.Count == 1, report?.ToString());
            // The source hosts it alone: no other column is wide
            Assert.Equal([true], report.HostedAt);
            var graph = pair.Hosted.Stream.GetDiagnosticsGraph();
            Assert.DoesNotContain(graph.Nodes.Values, x => x.DisplayName == "Store data columns");

            // A new row, and one with texts already stored
            pair.Change(tables =>
            {
                tables["d"].Upsert(new object?[] { 5L, "c05", "c15", "c25", "c35" });
                tables["f"].Upsert(new object?[] { 5000L, 5L, 7L });
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            await pair.RestartAsync();
            pair.Change(tables =>
            {
                tables["d"].Upsert(new object?[] { 6L, "c05", "c15", "c25", "c35" });
                tables["f"].Upsert(new object?[] { 5001L, 6L, 9L }, new object?[] { 5002L, 5L, 1L });
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        }
    }
}
