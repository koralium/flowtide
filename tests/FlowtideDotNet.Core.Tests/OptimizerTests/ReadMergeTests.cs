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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.DistributedMode;
using FlowtideDotNet.Core.Optimizer.ReadMerge;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests.OptimizerTests
{
    public class ReadMergeTests
    {
        private const string Table = "CREATE TABLE users (userkey any, firstname any, lastname any, company any, active any);";

        private static Substrait.Plan Optimized(string sql, bool oneReadPerTable = true)
        {
            var sqlPlanBuilder = new SqlPlanBuilder();
            sqlPlanBuilder.Sql(Table + sql);
            return ReadMergePlans.Optimize(sqlPlanBuilder.GetPlan(), new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });
        }

        private static List<Relation> Collect(Substrait.Plan plan)
        {
            var result = new List<Relation>();
            void Walk(Relation relation)
            {
                result.Add(relation);
                switch (relation)
                {
                    case FilterRelation r: Walk(r.Input); break;
                    case ProjectRelation r: Walk(r.Input); break;
                    case AggregateRelation r: Walk(r.Input); break;
                    case JoinRelation r: Walk(r.Left); Walk(r.Right); break;
                    case MergeJoinRelation r: Walk(r.Left); Walk(r.Right); break;
                    case SetRelation r: r.Inputs.ForEach(Walk); break;
                    case WriteRelation r: Walk(r.Input); break;
                    case RootRelation r: Walk(r.Input); break;
                    case NormalizationRelation r: Walk(r.Input); break;
                }
            }
            plan.Relations.ForEach(Walk);
            return result;
        }

        private const string TwoFilters = @"
            INSERT INTO output
            SELECT a.firstname, b.lastname
            FROM users a
            JOIN users b ON a.userkey = b.userkey
            WHERE a.company = 1 AND b.active = true;";

        [Fact]
        public void TwoReadsWithDifferentFiltersBecomeOneReadOfEitherFilter()
        {
            var plan = Optimized(TwoFilters);
            var relations = Collect(plan);

            var read = Assert.Single(relations.OfType<ReadRelation>());
            Assert.Same(read, plan.Relations[^1]);
            var either = Assert.IsType<ScalarFunction>(read.Filter);
            Assert.Equal(FunctionsBoolean.Or, either.ExtensionName);
            Assert.Equal(2, either.Arguments.Count);

            // Each place filters again over a reference to the one read
            var references = relations.OfType<ReferenceRelation>().ToList();
            Assert.Equal(2, references.Count);
            Assert.All(references, r => Assert.Equal(plan.Relations.Count - 1, r.RelationId));
            Assert.All(references, r => Assert.Equal(read.OutputLength, r.ReferenceOutputLength));
            var filters = relations.OfType<FilterRelation>().ToList();
            Assert.Equal(2, filters.Count);
            Assert.All(filters, f => Assert.IsType<ReferenceRelation>(f.Input));
            Assert.Contains(filters[0].Condition, either.Arguments);
            Assert.Contains(filters[1].Condition, either.Arguments);
            Assert.NotEqual(filters[0].Condition, filters[1].Condition);
        }

        [Fact]
        public void TheOneReadTakesEveryColumnAPlaceNeeds()
        {
            var plan = Optimized(TwoFilters);
            var read = Assert.Single(Collect(plan).OfType<ReadRelation>());

            Assert.Equal(new[] { "active", "company", "firstname", "lastname", "userkey" }, read.BaseSchema.Names.OrderBy(x => x));
            Assert.Equal(read.BaseSchema.Names.Count, read.BaseSchema.Struct!.Types.Count);
            // Its output is fixed, a source may add key columns behind
            Assert.Equal(Enumerable.Range(0, 5), read.Emit);
        }

        private static ReadRelation Read(string table, Expression? filter = null, params string[] columns)
        {
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = [table] },
                BaseSchema = new NamedStruct()
                {
                    Names = columns.ToList(),
                    Struct = new Struct() { Types = columns.Select(_ => (SubstraitBaseType)new AnyType()).ToList() }
                },
                Filter = filter
            };
        }

        private static Expression IsNotNull(int field, string function = FunctionsComparison.IsNotNull, string urn = FunctionsComparison.Urn)
        {
            return new ScalarFunction()
            {
                ExtensionUrn = urn,
                ExtensionName = function,
                Arguments = [new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = field } }]
            };
        }

        private static Substrait.Plan Union(params Relation[] inputs)
        {
            return new Substrait.Plan()
            {
                Relations =
                [
                    new WriteRelation()
                    {
                        NamedObject = new NamedTable() { Names = ["output"] },
                        TableSchema = new NamedStruct() { Names = ["a"], Struct = new Struct() { Types = [new AnyType()] } },
                        Input = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = inputs.ToList() }
                    }
                ]
            };
        }

        [Fact]
        public void ColumnsAreMatchedByNameAndFiltersFollowTheirColumns()
        {
            // The second read has its columns in another order
            var plan = Union(Read("t", IsNotNull(1), "a", "b"), Read("t", IsNotNull(0), "c", "a"));
            plan.Relations[0] = new WriteRelation()
            {
                NamedObject = new NamedTable() { Names = ["output"] },
                TableSchema = new NamedStruct() { Names = ["a", "b"], Struct = new Struct() { Types = [new AnyType(), new AnyType()] } },
                Input = ((WriteRelation)plan.Relations[0]).Input
            };

            ReadMergeOptimizer.Optimize(plan);

            var read = Assert.IsType<ReadRelation>(plan.Relations[1]);
            Assert.Equal(new[] { "a", "b", "c" }, read.BaseSchema.Names);
            var either = Assert.IsType<ScalarFunction>(read.Filter);
            Assert.Equal(new Expression[] { IsNotNull(1), IsNotNull(2) }, either.Arguments);
            var places = Collect(plan).OfType<FilterRelation>().ToList();
            Assert.Equal(new[] { 0, 1 }, places[0].Emit);
            Assert.Equal(IsNotNull(1), places[0].Condition);
            // c then a, as the read it stands for gave them
            Assert.Equal(new[] { 2, 0 }, places[1].Emit);
            Assert.Equal(IsNotNull(2), places[1].Condition);
        }

        [Fact]
        public void AReadWhoseFilterAsksForTheTimeKeepsItsOwnRead()
        {
            var plan = Union(
                Read("t", IsNotNull(0), "a"),
                Read("t", IsNotNull(0, FunctionsDatetime.GetTimestamp, FunctionsDatetime.Urn), "a"));

            ReadMergeOptimizer.Optimize(plan);

            Assert.Single(plan.Relations);
            Assert.Equal(2, Collect(plan).OfType<ReadRelation>().Count());
        }

        [Fact]
        public void ReadsWithDifferentHintsKeepTheirOwnReads()
        {
            var marked = Read("t", null, "a");
            marked.Hint.Optimizations.Properties.Add("FAST_GROWING", "true");
            var plan = Union(marked, Read("t", null, "a"));

            ReadMergeOptimizer.Optimize(plan);

            Assert.Single(plan.Relations);
        }

        [Fact]
        public void TheWatermarkOutputModeIsKeptOnlyWhenEveryPlaceHasIt()
        {
            ReadRelation Each(bool mode)
            {
                var read = Read("t", null, "a");
                if (mode)
                {
                    read.Hint.Optimizations.Properties.Add("WATERMARK_OUTPUT_MODE", "ON_EACH_BATCH");
                }
                return read;
            }
            var all = Union(Each(true), Each(true));
            var one = Union(Each(true), Each(false));

            ReadMergeOptimizer.Optimize(all);
            ReadMergeOptimizer.Optimize(one);

            Assert.Equal("ON_EACH_BATCH", all.Relations[1].Hint.Optimizations.Properties["WATERMARK_OUTPUT_MODE"]);
            Assert.Empty(one.Relations[1].Hint.Optimizations.Properties);
        }

        [Fact]
        public void PlacesWithDifferentWatermarkOutputModesLeaveTheModeOut()
        {
            ReadRelation Each(string mode)
            {
                var read = Read("t", null, "a");
                read.Hint.Optimizations.Properties.Add("WATERMARK_OUTPUT_MODE", mode);
                return read;
            }
            var plan = Union(Each("ON_EACH_BATCH"), Each("ON_WATERMARK"));

            ReadMergeOptimizer.Optimize(plan);

            Assert.Equal(2, plan.Relations.Count);
            Assert.Empty(plan.Relations[1].Hint.Optimizations.Properties);
        }

        [Fact]
        public void TheOneReadKeepsTheHintsThePlacesShare()
        {
            ReadRelation Each(bool mode)
            {
                var read = Read("t", null, "a");
                read.Hint.Optimizations.Properties.Add("FAST_GROWING", "true");
                if (mode)
                {
                    read.Hint.Optimizations.Properties.Add("WATERMARK_OUTPUT_MODE", "ON_EACH_BATCH");
                }
                return read;
            }
            var plan = Union(Each(true), Each(false));

            ReadMergeOptimizer.Optimize(plan);

            var hints = plan.Relations[1].Hint.Optimizations.Properties;
            Assert.Equal("true", Assert.Single(hints, x => x.Key == "FAST_GROWING").Value);
            Assert.Single(hints);
        }

        [Fact]
        public void AReadInsideALoopKeepsItsOwnRead()
        {
            var loop = new IterationRelation()
            {
                IterationName = "loop",
                Input = Read("t", null, "a"),
                LoopPlan = Read("t", null, "a")
            };
            var plan = Union(loop, Read("t", null, "a"));

            ReadMergeOptimizer.Optimize(plan);

            // The loop's input shares, the loop plan does not
            Assert.Equal(2, plan.Relations.Count);
            Assert.IsType<ReferenceRelation>(loop.Input);
            Assert.IsType<ReadRelation>(loop.LoopPlan);
        }

        [Fact]
        public void APlanOptimizedAgainIsLeftAsItIs()
        {
            var plan = Union(Read("t", IsNotNull(0), "a"), Read("t", null, "a"), Read("t", IsNotNull(0), "a"));
            ReadMergeOptimizer.Optimize(plan);
            int relations = plan.Relations.Count;
            var read = plan.Relations[1];

            ReadMergeOptimizer.Optimize(plan);

            Assert.Equal(relations, plan.Relations.Count);
            Assert.Same(read, plan.Relations[1]);
        }

        [Fact]
        public void APlanWithSubstreamsIsLeftAsItIs()
        {
            var plan = Union(Read("t", null, "a"), Read("t", null, "a"));
            plan.Relations[0] = new SubStreamRootRelation() { Name = "sub", Input = plan.Relations[0] };

            ReadMergeOptimizer.Optimize(plan);

            Assert.Single(plan.Relations);
        }

        [Fact]
        public void APlaceWithoutAFilterLeavesTheOneReadUnfiltered()
        {
            var plan = Optimized(@"
                INSERT INTO output
                SELECT a.firstname, b.lastname
                FROM users a
                LEFT JOIN users b ON a.userkey = b.company AND b.active = true;");
            var relations = Collect(plan);

            var read = Assert.Single(relations.OfType<ReadRelation>());
            Assert.Null(read.Filter);
            // Only the place that had a filter filters
            Assert.Single(relations.OfType<FilterRelation>());
            Assert.Equal(2, relations.OfType<ReferenceRelation>().Count());
        }

        [Fact]
        public void PlacesWithTheSameFilterDoNotFilterAgain()
        {
            var plan = Optimized(@"
                INSERT INTO output
                SELECT a.firstname, b.lastname
                FROM users a
                JOIN users b ON a.userkey = b.userkey
                WHERE a.active = true AND b.active = true;");
            var relations = Collect(plan);

            var read = Assert.Single(relations.OfType<ReadRelation>());
            Assert.NotNull(read.Filter);
            Assert.Empty(relations.OfType<FilterRelation>());
            Assert.Equal(2, relations.OfType<ReferenceRelation>().Count());
        }

        [Fact]
        public void ATableReadOnceIsLeftAsItIs()
        {
            var sql = "INSERT INTO output SELECT firstname FROM users WHERE active = true;";
            var merged = Optimized(sql);
            var plain = Optimized(sql, oneReadPerTable: false);

            Assert.Equal(plain.Relations, merged.Relations);
        }

        [Fact]
        public void TurnedOffEveryPlaceKeepsItsOwnRead()
        {
            var plan = Optimized(TwoFilters, oneReadPerTable: false);
            var relations = Collect(plan);

            Assert.Equal(2, relations.OfType<ReadRelation>().Count());
            Assert.Empty(relations.OfType<ReferenceRelation>());
        }

        [Fact]
        public void ThePlacesKeepTheirOutputColumns()
        {
            var merged = Optimized(TwoFilters);
            var plain = Optimized(TwoFilters, oneReadPerTable: false);

            // What replaces a read gives the columns the read gave
            var plainReads = Collect(plain).OfType<ReadRelation>().Select(r => r.OutputLength).OrderBy(x => x).ToList();
            var places = Collect(merged).OfType<FilterRelation>().Select(r => r.OutputLength).OrderBy(x => x).ToList();
            Assert.Equal(plainReads, places);
        }

        [Fact]
        public void AReadWhoseFilterIsNotABooleanKeepsItsOwnRead()
        {
            // A bare positive number passes a row, OR refuses it
            var flag = new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = 0 } };
            var plan = Union(Read("t", flag, "flag", "active"), Read("t", IsNotNull(1), "flag", "active"));

            ReadMergeOptimizer.Optimize(plan);

            Assert.Single(plan.Relations);
            var reads = Collect(plan).OfType<ReadRelation>().ToList();
            Assert.Equal(2, reads.Count);
            Assert.Equal(flag, reads[0].Filter);
            Assert.Equal(IsNotNull(1), reads[1].Filter);
        }

        [Fact]
        public void ADistributedPlanKeepsAReadPerPlace()
        {
            var sqlPlanBuilder = new SqlPlanBuilder();
            sqlPlanBuilder.Sql(Table + @"
                INSERT INTO output
                SELECT a.firstname, b.lastname
                FROM users a
                JOIN users b ON a.userkey = b.userkey;");
            var plan = ReadMergePlans.Optimize(sqlPlanBuilder.GetPlan(), new PlanOptimizerSettings()
            {
                OneReadPerTable = true,
                DistributedPlanOptions = new DistributedPlanOptions() { SubstreamCount = 3 }
            });

            // A read of its own would be built in every substream
            Assert.DoesNotContain(plan.Relations, r => r is ReadRelation);
        }

        [Fact]
        public void OneReadObjectStandingInTwoPlacesIsLeftAsItIs()
        {
            var sharedInstance = Read("t", IsNotNull(0), "a");
            var plan = Union(sharedInstance, sharedInstance);

            ReadMergeOptimizer.Optimize(plan);

            // One object in two places is one read already
            Assert.Single(plan.Relations);
        }

        private sealed class AskedSource : FlowtideDotNet.Core.Connectors.RegexConnectorSourceFactory
        {
            private readonly bool _answer;

            public AskedSource(bool answer) : base("*")
            {
                _answer = answer;
            }

            public ReadRelation? Shared { get; private set; }
            public int Places { get; private set; }

            public override bool CanShareRead(ReadRelation shared, IReadOnlyList<ReadRelation> places)
            {
                Shared = shared;
                Places = places.Count;
                return _answer;
            }

            public override FlowtideDotNet.Base.Vertices.IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, System.Threading.Tasks.Dataflow.DataflowBlockOptions dataflowBlockOptions)
                => throw new NotSupportedException();

            public override FlowtideDotNet.Core.Lineage.TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
                => throw new NotSupportedException();
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public void TheSourceOfATableDecidesWhetherItsReadsAreShared(bool answer)
        {
            var source = new AskedSource(answer);
            var connectors = new ConnectorManager();
            connectors.AddSource(source);
            var plan = Union(Read("t", IsNotNull(0), "a"), Read("t", IsNotNull(1), "a", "b"));

            ReadMergeOptimizer.Optimize(plan, connectors);

            // Asked with the shared read and the reads it stands for
            Assert.Equal(2, source.Places);
            Assert.Equal(new[] { "a", "b" }, source.Shared!.BaseSchema.Names);
            Assert.IsType<ScalarFunction>(source.Shared.Filter);
            Assert.Equal(answer ? 2 : 1, plan.Relations.Count);
            Assert.Equal(answer ? 1 : 2, Collect(plan).OfType<ReadRelation>().Count());
        }

        [Fact]
        public void ATableNoSourceTakesKeepsAReadPerPlace()
        {
            var plan = Union(Read("t", null, "a"), Read("t", null, "a"));

            ReadMergeOptimizer.Optimize(plan, new ConnectorManager());

            Assert.Single(plan.Relations);
        }
    }
}
