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
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    // Sums grouped by the texts of two lookup tables
    public class DifferentialTwoStoreGroupKeyTests
    {
        private static ReadRelation Read(string name, string[] names, SubstraitBaseType[] types, bool growing = false)
        {
            var read = new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = [name] },
                BaseSchema = new NamedStruct() { Names = names.ToList(), Struct = new Struct() { Types = types.ToList() } }
            };
            if (growing)
            {
                read.Hint.Optimizations.Properties.Add("FAST_GROWING", "true");
            }
            return read;
        }

        // f: k, n, m, q; d: four texts; e: two
        private static MergeJoinRelation Joined()
        {
            var f = Read("f", ["k", "n", "m", "q"], [new Int64Type(), new Int64Type(), new Int64Type(), new Int64Type()], true);
            var d = Read("d", ["k", "c0", "c1", "c2", "c3"], [new Int64Type(), new StringType(), new StringType(), new StringType(), new StringType()]);
            var e = Read("e", ["k", "e0", "e1"], [new Int64Type(), new StringType(), new StringType()]);
            var withD = new MergeJoinRelation() { Left = f, Right = d, Type = JoinType.Inner, LeftKeys = [Field(1)], RightKeys = [Field(4)] };
            return new MergeJoinRelation() { Left = withD, Right = e, Type = JoinType.Inner, LeftKeys = [Field(2)], RightKeys = [Field(9)] };
        }

        // Fact rows beside sums by d's and e's texts
        private static Plan RowsAndSums()
        {
            var rows = new ProjectRelation() { Expressions = [], Input = Joined(), Emit = [0, 5, 6, 7, 8, 10, 11] };
            var sums = new AggregateRelation()
            {
                Input = Joined(),
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(5), Field(6), Field(7), Field(8), Field(10), Field(11)] }],
                Measures = [new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(3)] } }],
                Emit = [6, 0, 1, 2, 3, 4, 5]
            };
            return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, sums] }, 7);
        }

        private static object?[] DRow(long key, string version)
        {
            return [key, "c0" + version + key, "c1" + version + key, "c2" + version + key, "c3" + version + key];
        }

        // e rows 0 and 1 hold equal texts
        private static DifferentialTable[] Tables()
        {
            var f = new DifferentialTable("f", 4);
            f.Load(Enumerable.Range(1, 300).Select(x => new object?[] { 1000L + x, (long)(x % 5), (long)(x % 3), (long)x }).ToArray());
            var d = new DifferentialTable("d", 5);
            d.Load(Enumerable.Range(0, 5).Select(x => DRow(x, "a")).ToArray());
            var e = new DifferentialTable("e", 3);
            e.Load(new object?[] { 0L, "e0x", "e1x" }, new object?[] { 1L, "e0x", "e1x" }, new object?[] { 2L, "e0y", "e1y" });
            return [f, d, e];
        }

        [Fact]
        public async Task SumsByTheTextsOfTwoLookupTablesMatchThePlainStream()
        {
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(RowsAndSums, Tables, configure: builders.Add, destination: () => new DifferentialDestination(), mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            var report = builders.Select(x => x.LateMaterializationReport).First(x => x != null)!;
            // Both tables' texts are grouped on their references
            var planned = Assert.Single(report.GroupKeys).Value;
            Assert.True(planned.Count == 6, report.ToString());
            // No operator fetches: both references pass the aggregate
            Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));

            // A text of each table changes, e's twins part
            pair.Change(tables =>
            {
                tables["d"].Upsert(DRow(1, "b"));
                tables["e"].Upsert(new object?[] { 1L, "e0z", "e1x" });
                tables["f"].Delete(1008);
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

            // The twins are equal again, then a lookup row goes
            pair.Change(tables => tables["e"].Upsert(new object?[] { 1L, "e0x", "e1x" }));
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            pair.Change(tables => tables["d"].Delete(2));
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

            await pair.RestartAsync();
            pair.Change(tables =>
            {
                tables["e"].Upsert(new object?[] { 2L, "e0x", "e1x" });
                tables["d"].Upsert(DRow(2, "c"));
                tables["f"].Upsert(new object?[] { 3000L, 2L, 2L, 7L });
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        }
    }
}
