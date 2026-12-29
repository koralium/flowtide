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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    // Two union branches take wide columns from one table
    public class DifferentialUnionSharedReadTests
    {
        private static ReadRelation Fact(string table)
        {
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = [table] },
                BaseSchema = new NamedStruct()
                {
                    Names = ["k", "n"],
                    Struct = new Struct() { Types = [new Int64Type(), new Int64Type()] }
                }
            };
        }

        private static ReadRelation Wide()
        {
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = ["d"] },
                BaseSchema = new NamedStruct()
                {
                    Names = ["k", "c0", "c1", "c2", "c3"],
                    Struct = new Struct() { Types = [new Int64Type(), new StringType(), new StringType(), new StringType(), new StringType()] }
                }
            };
        }

        // The fact's key and its row's wide columns in d
        private static Relation Branch(string fact)
        {
            return new ProjectRelation()
            {
                Expressions = [],
                Input = new MergeJoinRelation()
                {
                    Left = Fact(fact), Right = Wide(), Type = JoinType.Inner,
                    LeftKeys = [Field(1)], RightKeys = [Field(2)]
                },
                Emit = [0, 3, 4, 5, 6]
            };
        }

        private static Plan Union()
        {
            return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [Branch("f"), Branch("h")] }, 5);
        }

        private static object?[] WideRow(long key, string version)
        {
            return [key, "c0" + version + key, "c1" + version + key, "c2" + version + key, "c3" + version + key];
        }

        private static DifferentialTable[] Tables()
        {
            var f = new DifferentialTable("f", 2);
            f.Load(Enumerable.Range(1, 200).Select(x => new object?[] { (long)x, (long)(x % 5) }).ToArray());
            var h = new DifferentialTable("h", 2);
            h.Load(Enumerable.Range(1001, 50).Select(x => new object?[] { (long)x, (long)(x % 5) }).ToArray());
            var d = new DifferentialTable("d", 5);
            d.Load(Enumerable.Range(0, 5).Select(x => WideRow(x, "a")).ToArray());
            return [f, h, d];
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task OneReadOfTheTableLetsTheSinkHoldItsReference(bool oneReadPerTable)
        {
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(
                Union,
                Tables,
                configure: builder =>
                {
                    builders.Add(builder);
                    builder.SetOptimizerSettings(new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });
                },
                destination: () => new DifferentialDestination(),
                mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(250, pair.Hosted.Result().Count);
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

            var report = builders.Select(x => x.LateMaterializationReport).First(x => x != null)!;
            var hosts = report.Hosts.Where(x => x.Table == "d").ToList();
            if (oneReadPerTable)
            {
                // One store: joins and sink hold it, the sink reads it
                var d = Assert.Single(hosts);
                Assert.True(d.Admitted, d.Reason);
                Assert.Equal(3, d.Copies);
                Assert.Equal(1, d.Fetches);
                Assert.Equal(1, Count(pair.Hosted, "differential source d"));
                // Nothing reads the columns back before the sink
                Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));
                Assert.Equal(0, Count(pair.Hosted, "Store data columns"));
            }
            else
            {
                // A store per read: the union passes neither reference on
                Assert.Equal(2, hosts.Count);
                Assert.All(hosts, x => Assert.False(x.Admitted));
                Assert.Equal(2, Count(pair.Hosted, "differential source d"));
                // The harness gives a table's changes to one source only
                return;
            }

            // The sink's rows follow changes behind the reference
            pair.Change(tables =>
            {
                tables["d"].Upsert(WideRow(1, "b"), WideRow(4, "b"));
                tables["f"].Upsert(new object?[] { 7L, 1L });
                tables["f"].Delete(8);
                tables["h"].Upsert(new object?[] { 1002L, 4L }, new object?[] { 2000L, 3L });
            });
            await pair.SettleBoth();
            Assert.Equal(250, pair.Hosted.Result().Count);
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.Contains(pair.Hosted.Result(), x => x.Contains("c0b1"));

            await pair.RestartAsync();
            pair.Change(tables => tables["d"].Upsert(WideRow(2, "c")));
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.Contains(pair.Hosted.Result(), x => x.Contains("c3c2"));
        }
    }
}
