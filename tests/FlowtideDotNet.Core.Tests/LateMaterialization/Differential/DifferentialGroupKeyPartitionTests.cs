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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    // Groups on a reference split no group the values keep
    public class DifferentialGroupKeyPartitionTests
    {
        private static ReadRelation Fact()
        {
            var read = new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = ["f"] },
                BaseSchema = new NamedStruct()
                {
                    Names = ["k", "n", "q"],
                    Struct = new Struct() { Types = [new Int64Type(), new Int64Type(), new Int64Type()] }
                }
            };
            read.Hint.Optimizations.Properties.Add("FAST_GROWING", "true");
            return read;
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
                Left = Fact(), Right = Wide(), Type = JoinType.Left,
                LeftKeys = [Field(1)], RightKeys = [Field(3)]
            };
        }

        // Sum of q by d's texts alone
        private static AggregateRelation Sums()
        {
            return new AggregateRelation()
            {
                Input = Joined(),
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(4), Field(5), Field(6), Field(7)] }],
                Measures =
                [
                    new AggregateMeasure()
                    {
                        Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(2)] }
                    }
                ]
            };
        }

        // Fact rows beside sums, keyed by key or sum
        private static Plan RowsAndSums()
        {
            var rows = new ProjectRelation() { Expressions = [], Input = Joined(), Emit = [0, 4, 5, 6, 7] };
            var sums = new ProjectRelation() { Expressions = [], Input = Sums(), Emit = [4, 0, 1, 2, 3] };
            return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, sums] }, 5);
        }

        // d row 4 is nulls, n 9 matches nothing
        private static DifferentialTable[] Tables()
        {
            var f = new DifferentialTable("f", 3);
            f.Load(Enumerable.Range(1, 200).Select(x => new object?[] { 1000L + x, x % 10 == 0 ? 9L : (long)(x % 5), (long)x }).ToArray());
            var d = new DifferentialTable("d", 5);
            d.Load(Enumerable.Range(0, 4).Select(x => new object?[] { (long)x, "c0" + x, "c1" + x, "c2" + x, "c3" + x }).ToArray());
            d.Load(new object?[] { 4L, null, null, null, null });
            return [f, d];
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto)]
        [InlineData(LateMaterializationMode.ForceOn)]
        public async Task UnmatchedRowsAndALookupRowOfNullsAreOneGroup(LateMaterializationMode mode)
        {
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(RowsAndSums, Tables, configure: builders.Add, destination: () => new DifferentialDestination(), mode: mode);
            await pair.StartAsync();
            await pair.SettleBoth();
            var report = builders.Select(x => x.LateMaterializationReport).FirstOrDefault(x => x != null);
            var plain = pair.Plain.Result();
            // 60 fact rows of nulls and one sum of them
            Assert.Equal(61, plain.Count(x => x.EndsWith("|null|null|null|null")));
            Assert.Contains("6160|null|null|null|null", plain);
            Assert.Equal(plain, pair.Hosted.Result());
            if (mode == LateMaterializationMode.Auto)
            {
                Assert.NotNull(report);
                Assert.True(report!.GroupKeys.Count == 1, report.ToString() + " proposed " + report.Proposed.Count);
            }
        }

        // f2: k, n, m, q; n and m name d rows
        private static ReadRelation TwoKeyFact()
        {
            var read = new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = ["f2"] },
                BaseSchema = new NamedStruct()
                {
                    Names = ["k", "n", "m", "q"],
                    Struct = new Struct() { Types = [new Int64Type(), new Int64Type(), new Int64Type(), new Int64Type()] }
                }
            };
            read.Hint.Optimizations.Properties.Add("FAST_GROWING", "true");
            return read;
        }

        // f2 0-3, d by n 4-8, d by m 9-13
        private static MergeJoinRelation JoinedTwice()
        {
            var first = new MergeJoinRelation()
            {
                Left = TwoKeyFact(), Right = Wide(), Type = JoinType.Inner,
                LeftKeys = [Field(1)], RightKeys = [Field(4)]
            };
            return new MergeJoinRelation()
            {
                Left = first, Right = Wide(), Type = JoinType.Inner,
                LeftKeys = [Field(2)], RightKeys = [Field(9)]
            };
        }

        // Two texts of each d row, sums beside the rows
        private static Plan SelfJoinRowsAndSums()
        {
            var rows = new ProjectRelation() { Expressions = [], Input = JoinedTwice(), Emit = [0, 5, 6, 12, 13] };
            var sums = new AggregateRelation()
            {
                Input = JoinedTwice(),
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(5), Field(6), Field(12), Field(13)] }],
                Measures =
                [
                    new AggregateMeasure()
                    {
                        Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(3)] }
                    }
                ]
            };
            var keyed = new ProjectRelation() { Expressions = [], Input = sums, Emit = [4, 0, 1, 2, 3] };
            return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, keyed] }, 5);
        }

        // d rows 0 and 1 share c0, c1; m is 2
        private static DifferentialTable[] SelfJoinTables()
        {
            var f = new DifferentialTable("f2", 4);
            f.Load(Enumerable.Range(1, 200).Select(x => new object?[] { 1000L + x, (long)(x % 2), 2L, (long)x }).ToArray());
            var d = new DifferentialTable("d", 5);
            d.Load(
                new object?[] { 0L, "x0", "x1", "p0", "q0" },
                new object?[] { 1L, "x0", "x1", "p1", "q1" },
                new object?[] { 2L, "y0", "y1", "p2", "q2" });
            return [f, d];
        }

        [Fact]
        public async Task ASelfJoinGroupsByTheColumnsItNamesOfEachSide()
        {
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(SelfJoinRowsAndSums, SelfJoinTables, configure: builders.Add, destination: () => new DifferentialDestination(), mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            var report = builders.Select(x => x.LateMaterializationReport).FirstOrDefault(x => x != null);
            var plain = pair.Plain.Result();
            // One group: x0, x1 by n, p2, q2 by m
            Assert.Contains("20100|x0|x1|p2|q2", plain);
            // Two references of one store: grouped on values
            Assert.NotNull(report);
            Assert.Empty(report.GroupKeys);
            Assert.Equal(plain, pair.Hosted.Result());
        }

        // Joined rows, then helper rows with null texts
        private static SetRelation WithHelpers()
        {
            var joined = new MergeJoinRelation()
            {
                Left = Fact(), Right = Wide(), Type = JoinType.Inner,
                LeftKeys = [Field(1)], RightKeys = [Field(3)]
            };
            var helper = new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = ["h"] },
                BaseSchema = new NamedStruct()
                {
                    Names = ["k", "n", "q"],
                    Struct = new Struct() { Types = [new Int64Type(), new Int64Type(), new Int64Type()] }
                }
            };
            var nulls = new ProjectRelation() { Input = helper, Expressions = [new NullLiteral()], Emit = [0, 1, 2, 3, 3, 3, 3, 3] };
            return new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [joined, nulls] };
        }

        private static Plan HelperRowsAndSums()
        {
            var rows = new ProjectRelation() { Expressions = [], Input = WithHelpers(), Emit = [0, 4, 5, 6, 7] };
            var sums = new AggregateRelation()
            {
                Input = WithHelpers(),
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(4), Field(5), Field(6), Field(7)] }],
                Measures =
                [
                    new AggregateMeasure()
                    {
                        Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(2)] }
                    }
                ]
            };
            var keyed = new ProjectRelation() { Expressions = [], Input = sums, Emit = [4, 0, 1, 2, 3] };
            return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, keyed] }, 5);
        }

        // f matches d, d row 4 is nulls, h helps
        private static DifferentialTable[] HelperTables()
        {
            var f = new DifferentialTable("f", 3);
            f.Load(Enumerable.Range(1, 200).Select(x => new object?[] { 1000L + x, (long)(x % 5), (long)x }).ToArray());
            var d = new DifferentialTable("d", 5);
            d.Load(Enumerable.Range(0, 4).Select(x => new object?[] { (long)x, "c0" + x, "c1" + x, "c2" + x, "c3" + x }).ToArray());
            d.Load(new object?[] { 4L, null, null, null, null });
            var h = new DifferentialTable("h", 3);
            h.Load(new object?[] { 1L, 7L, 7L }, new object?[] { 2L, 7L, 9L });
            return [f, d, h];
        }

        [Fact]
        public async Task HelperRowsAndALookupRowOfNullsAreOneGroup()
        {
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(HelperRowsAndSums, HelperTables, configure: builders.Add, destination: () => new DifferentialDestination(), mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            var report = builders.Select(x => x.LateMaterializationReport).FirstOrDefault(x => x != null);
            var plain = pair.Plain.Result();
            // 40 rows of d row 4 and 16 of the helpers
            Assert.Contains("4076|null|null|null|null", plain);
            Assert.True(report != null && report.GroupKeys.Count == 1, report?.ToString() + " proposed " + report?.Proposed.Count);
            Assert.Equal(plain, pair.Hosted.Result());
        }

        // f 0-2, then d2: k, c0 to c2, wide w
        private static MergeJoinRelation JoinedWithWide()
        {
            return new MergeJoinRelation()
            {
                Left = Fact(),
                Right = new ReadRelation()
                {
                    NamedTable = new NamedTable() { Names = ["d2"] },
                    BaseSchema = new NamedStruct()
                    {
                        Names = ["k", "c0", "c1", "c2", "w"],
                        Struct = new Struct() { Types = [new Int64Type(), new StringType(), new StringType(), new StringType(), new StringType()] }
                    }
                },
                Type = JoinType.Inner,
                LeftKeys = [Field(1)], RightKeys = [Field(3)]
            };
        }

        // Rows carry w, sums group by c0 to c2
        private static Plan RowsWithWideAndSums()
        {
            var rows = new ProjectRelation() { Expressions = [], Input = JoinedWithWide(), Emit = [0, 4, 5, 6, 7] };
            var sums = new AggregateRelation()
            {
                Input = JoinedWithWide(),
                Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(4), Field(5), Field(6)] }],
                Measures =
                [
                    new AggregateMeasure()
                    {
                        Measure = new AggregateFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Sum, Arguments = [Field(2)] }
                    }
                ]
            };
            var keyed = new ProjectRelation() { Expressions = [new NullLiteral()], Input = sums, Emit = [3, 0, 1, 2, 4] };
            return Write(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [rows, keyed] }, 5);
        }

        private static DifferentialTable[] WideTables() => WideTables(true);

        private static DifferentialTable[] WideTables(bool holdsStores)
        {
            var f = new DifferentialTable("f", 3);
            f.Load(Enumerable.Range(1, 200).Select(x => new object?[] { 1000L + x, (long)(x % 5), (long)x }).ToArray());
            var d = new DifferentialTable("d2", 5) { HoldsStores = holdsStores };
            d.Load(Enumerable.Range(0, 5).Select(x => new object?[] { (long)x, "c0" + x, "c1" + x, "c2" + x, new string('w', 200) + x }).ToArray());
            return [f, d];
        }

        [Fact]
        public async Task AnAggregateGroupsOnTheReferenceItWasPlannedToGroupOn()
        {
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(RowsWithWideAndSums, WideTables, configure: builders.Add, destination: () => new DifferentialDestination(), mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            var report = builders.Select(x => x.LateMaterializationReport).FirstOrDefault(x => x != null);
            Assert.True(report != null && report.GroupKeys.Count == 1, report?.ToString() + " proposed " + report?.Proposed.Count);
            var graph = pair.Hosted.Stream.GetDiagnosticsGraph();
            var names = string.Join(", ", graph.Nodes.Values.Select(x => x.DisplayName));
            // Planned on the reference: nothing is read back
            Assert.False(graph.Edges.Any(edge =>
                graph.Nodes[edge.Source].DisplayName == "Fetch required columns" &&
                graph.Nodes[edge.Target].DisplayName == "Aggregation"), report.ToString() + " | " + names);
            // The source hosts both: the texts by value, w by key
            Assert.Equal([true], report.HostedAt);
            Assert.Empty(report.Without);
            Assert.True(Assert.Single(report.Hosts, x => x.Table == "d2").Admitted, report.ToString());
            Assert.DoesNotContain(graph.Nodes.Values, x => x.DisplayName == "Store data columns");

            // w changes alone, a text changes alone, a row goes
            pair.Change(tables =>
            {
                tables["d2"].Upsert(new object?[] { 1L, "c01", "c11", "c21", new string('v', 200) });
                tables["d2"].Upsert(new object?[] { 2L, "c0x", "c12", "c22", new string('w', 200) + 2 });
                tables["d2"].Delete(4);
                // A row of null texts has the null reference
                tables["d2"].Upsert(new object?[] { 0L, null, null, null, "x" });
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            await pair.RestartAsync();
            pair.Change(tables =>
            {
                // Two rows now share their texts and differ in w
                tables["d2"].Upsert(new object?[] { 3L, "c01", "c11", "c21", new string('u', 200) });
                // Null texts get values, another row loses its
                tables["d2"].Upsert(new object?[] { 0L, "c00", null, "c20", "x" });
                tables["d2"].Upsert(new object?[] { 2L, null, null, null, "y" });
                tables["f"].Upsert(new object?[] { 5000L, 3L, 7L });
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        }

        [Fact]
        public async Task ASourceThatHoldsNoStoresGetsTheStreamsOwnStore()
        {
            var builders = new List<FlowtideBuilder>();
            await using var pair = DifferentialPair.Planned(RowsWithWideAndSums, () => WideTables(false), configure: builders.Add, destination: () => new DifferentialDestination(), mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            var report = builders.Select(x => x.LateMaterializationReport).FirstOrDefault(x => x != null);
            Assert.True(report != null && report.GroupKeys.Count == 1, report?.ToString());
            Assert.Equal([false], report.HostedAt);
            var graph = pair.Hosted.Stream.GetDiagnosticsGraph();
            Assert.Contains(graph.Nodes.Values, x => x.DisplayName == "Store data columns");

            pair.Change(tables =>
            {
                tables["d2"].Upsert(new object?[] { 2L, "c0x", "c12", "c22", new string('w', 200) + 2 });
                tables["d2"].Upsert(new object?[] { 0L, null, null, null, "x" });
                tables["d2"].Delete(4);
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            await pair.RestartAsync();
            pair.Change(tables =>
            {
                tables["d2"].Upsert(new object?[] { 3L, "c01", "c11", "c21", "z" });
                tables["d2"].Upsert(new object?[] { 0L, "c00", null, "c20", "x" });
                tables["f"].Upsert(new object?[] { 5000L, 3L, 7L });
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        }
    }
}
