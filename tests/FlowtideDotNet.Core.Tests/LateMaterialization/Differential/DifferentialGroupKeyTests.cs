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
    // Rows and their sums by a wide table's key
    public class DifferentialGroupKeyTests
    {
        private static ReadRelation Fact()
        {
            var read = FactRows();
            // A growing table: every lookup row is repeated in its rows
            read.Hint.Optimizations.Properties.Add("FAST_GROWING", "true");
            return read;
        }

        private static ReadRelation FactRows()
        {
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = ["f"] },
                BaseSchema = new NamedStruct()
                {
                    Names = ["k", "n", "q"],
                    Struct = new Struct() { Types = [new Int64Type(), new Int64Type(), new Int64Type()] }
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

        // f: k, n, q, then d: k, c0 to c3
        private static MergeJoinRelation Joined()
        {
            return new MergeJoinRelation()
            {
                Left = Fact(), Right = Wide(), Type = JoinType.Inner,
                LeftKeys = [Field(1)], RightKeys = [Field(3)]
            };
        }

        // Sum of q per d row, by key or not
        private static AggregateRelation Sums(bool byKey)
        {
            var groups = new List<Expression>() { Field(4), Field(5), Field(6), Field(7) };
            if (byKey)
            {
                // The fact's n is d's key through the join
                groups.Insert(0, Field(1));
            }
            return new AggregateRelation()
            {
                Input = Joined(),
                Groupings = [new AggregateGrouping() { GroupingExpressions = groups }],
                Measures =
                [
                    new AggregateMeasure()
                    {
                        Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(2)] }
                    }
                ]
            };
        }

        // Fact rows beside the sums: key, c0 to c3, number
        private static Plan RowsAndSums()
        {
            var rows = new ProjectRelation() { Expressions = [], Input = Joined(), Emit = [0, 4, 5, 6, 7, 2] };
            return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, Sums(true)] }, 6);
        }

        private static object?[] WideRow(long key, string version)
        {
            return [key, "c0" + version + key, "c1" + version + key, "c2" + version + key, "c3" + version + key];
        }

        private static DifferentialTable[] Tables()
        {
            var f = new DifferentialTable("f", 3);
            f.Load(Enumerable.Range(1, 200).Select(x => new object?[] { 1000L + x, (long)(x % 5), (long)x }).ToArray());
            var d = new DifferentialTable("d", 5);
            d.Load(Enumerable.Range(0, 5).Select(x => WideRow(x, "a")).ToArray());
            return [f, d];
        }

        private static DifferentialPair Pair(Func<Plan> plan, LateMaterializationMode mode, List<FlowtideBuilder> builders)
        {
            return DifferentialPair.Planned(plan, Tables, configure: builders.Add, destination: () => new DifferentialDestination(), mode: mode);
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto)]
        [InlineData(LateMaterializationMode.ForceOn)]
        public async Task SumsByAStoredRowsKeyCarryItsReferenceToTheSink(LateMaterializationMode mode)
        {
            var builders = new List<FlowtideBuilder>();
            await using var pair = Pair(RowsAndSums, mode, builders);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(205, pair.Hosted.Result().Count);
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

            if (mode == LateMaterializationMode.Auto)
            {
                var report = builders.Select(x => x.LateMaterializationReport).First(x => x != null)!;
                // A store on d's rows holds the four grouped texts
                var own = Assert.Single(report.MidPlan, x => x.Admitted);
                Assert.Equal(4, own.Columns);
                // d's source hosts the store, no operator of its own is added
                Assert.Empty(report.Without);
                Assert.Equal([true], report.HostedAt);
                Assert.Equal(0, Count(pair.Hosted, "Store data columns"));
                Assert.Single(report.GroupKeys);
                // No operator fetches: the aggregate and the union pass it on
                Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));
            }
            Assert.Equal(1, Count(pair.Hosted, "differential source d"));

            // A stored column changes: the row gets a new reference
            pair.Change(tables =>
            {
                tables["d"].Upsert(WideRow(1, "b"), WideRow(4, "b"));
                tables["f"].Upsert(new object?[] { 1007L, 1L, 70L }, new object?[] { 2000L, 3L, 9L });
                tables["f"].Delete(1008);
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.Contains(pair.Hosted.Result(), x => x.Contains("c0b1"));
            Assert.DoesNotContain(pair.Hosted.Result(), x => x.Contains("c0a1"));

            // A lookup row goes, its sum and rows go with it
            pair.Change(tables => tables["d"].Delete(2));
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.DoesNotContain(pair.Hosted.Result(), x => x.Contains("c0a2"));

            await pair.RestartAsync();
            pair.Change(tables =>
            {
                tables["d"].Upsert(WideRow(3, "c"), WideRow(2, "c"));
                tables["f"].Upsert(new object?[] { 3000L, 0L, 5L });
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.Contains(pair.Hosted.Result(), x => x.Contains("c3c3"));
            Assert.Contains(pair.Hosted.Result(), x => x.Contains("c1c2"));
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto)]
        [InlineData(LateMaterializationMode.ForceOn)]
        public async Task LookupRowsWithEqualTextsAreOneGroupOnTheirReference(LateMaterializationMode mode)
        {
            // d rows 0 and 1 hold the same texts
            DifferentialTable[] Twins()
            {
                var tables = Tables();
                tables[1].Upsert(new object?[] { 1L, "c0a0", "c1a0", "c2a0", "c3a0" });
                return tables;
            }
            // Fact rows beside sums by the texts alone
            Plan plan()
            {
                // The sink's key: a row's key, a group's sum
                var rows = new ProjectRelation() { Expressions = [], Input = Joined(), Emit = [0, 4, 5, 6, 7] };
                var sums = new ProjectRelation() { Expressions = [], Input = Sums(false), Emit = [4, 0, 1, 2, 3] };
                return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, sums] }, 5);
            }
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(plan, Twins, configure: builders.Add, destination: () => new DifferentialDestination(), mode: mode);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            if (mode == LateMaterializationMode.Auto)
            {
                var report = builders.Select(x => x.LateMaterializationReport).First(x => x != null)!;
                Assert.Single(report.GroupKeys);
                Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));
            }

            // One twin changes: its rows leave the shared group
            pair.Change(tables => tables["d"].Upsert(WideRow(1, "b")));
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

            // It comes back, and the other twin goes
            pair.Change(tables =>
            {
                tables["d"].Upsert(new object?[] { 1L, "c0a0", "c1a0", "c2a0", "c3a0" });
                tables["d"].Delete(0);
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.Contains(pair.Hosted.Result(), x => x.Contains("c0a0"));

            await pair.RestartAsync();
            // Two more rows take the texts of row 2
            pair.Change(tables =>
            {
                tables["d"].Upsert(new object?[] { 3L, "c0a2", "c1a2", "c2a2", "c3a2" }, new object?[] { 4L, "c0a2", "c1a2", "c2a2", "c3a2" });
                tables["f"].Upsert(new object?[] { 3000L, 4L, 5L });
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.DoesNotContain(pair.Hosted.Result(), x => x.Contains("c0a3"));
        }

        [Theory]
        [InlineData(false, false, true)]
        [InlineData(true, false, false)]
        [InlineData(false, true, false)]
        public async Task AColumnGroupedTwiceOrCountedGivesTheSameRows(bool counted, bool filtered, bool onReference)
        {
            // Sum first, the four texts, c0 again, then a count
            Plan plan()
            {
                var rows = new ProjectRelation() { Expressions = [], Input = Joined(), Emit = [0, 4, 5, 6, 7, 4, 1] };
                var sums = Sums(false);
                sums.Groupings![0].GroupingExpressions.Add(Field(4));
                // A count of a grouped text reads it as a value
                sums.Measures!.Add(new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsAggregateGeneric.Urn, ExtensionName = FunctionsAggregateGeneric.Count, Arguments = [Field(counted ? 5 : 2)] } });
                if (filtered)
                {
                    // A filter on a measure reads a grouped text too
                    sums.Measures[1].Filter = new ScalarFunction()
                    {
                        ExtensionUrn = FunctionsComparison.Urn,
                        ExtensionName = FunctionsComparison.NotEqual,
                        Arguments = [Field(6), new FlowtideDotNet.Substrait.Expressions.Literals.StringLiteral() { Value = "c2a0" }]
                    };
                }
                sums.Emit = [5, 0, 1, 2, 3, 4, 6];
                return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, sums] }, 7);
            }
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(plan, Tables, configure: builders.Add, destination: () => new DifferentialDestination(), mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            var report = builders.Select(x => x.LateMaterializationReport).First(x => x != null)!;
            Assert.Equal(onReference ? 1 : 0, report.GroupKeys.Count);

            pair.Change(tables =>
            {
                tables["d"].Upsert(WideRow(1, "b"));
                tables["f"].Delete(1008);
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            await pair.RestartAsync();
            pair.Change(tables => tables["d"].Delete(3));
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        }

        [Fact]
        public async Task AnAggregateThatReordersItsOutputGroupsOnTheReference()
        {
            // The aggregate's own emit: sum first, two texts twice, a count
            Plan plan()
            {
                var rows = new ProjectRelation() { Expressions = [], Input = Joined(), Emit = [0, 4, 5, 6, 7, 5, 2] };
                var sums = Sums(false);
                sums.Measures!.Add(new AggregateMeasure() { Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(1)] } });
                sums.Emit = [4, 0, 1, 2, 3, 1, 5];
                return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, sums] }, 7);
            }
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(plan, Tables, configure: builders.Add, destination: () => new DifferentialDestination(), mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            var report = builders.Select(x => x.LateMaterializationReport).First(x => x != null)!;
            Assert.Single(report.GroupKeys);
            Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));

            pair.Change(tables =>
            {
                tables["d"].Upsert(WideRow(1, "b"));
                tables["f"].Delete(1008);
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            await pair.RestartAsync();
            pair.Change(tables => tables["d"].Delete(3));
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto)]
        [InlineData(LateMaterializationMode.ForceOn)]
        public async Task SumsAloneAreGroupedOnValues(LateMaterializationMode mode)
        {
            // Two d rows with equal texts are one group
            DifferentialTable[] Twins()
            {
                var tables = Tables();
                tables[1].Upsert(new object?[] { 1L, "c0a0", "c1a0", "c2a0", "c3a0" });
                return tables;
            }
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(() => Write(new ProjectRelation() { Expressions = [], Input = Sums(false), Emit = [4, 0, 1, 2, 3] }, 5), Twins, configure: builders.Add, destination: () => new DifferentialDestination(), mode: mode);
            await pair.StartAsync();
            await pair.SettleBoth();

            // d rows 0 and 1 share texts: four groups
            Assert.Equal(4, pair.Hosted.Result().Count);
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            if (mode == LateMaterializationMode.Auto)
            {
                Assert.Empty(builders.Select(x => x.LateMaterializationReport).First(x => x != null)!.GroupKeys);
            }
        }
    }
}
