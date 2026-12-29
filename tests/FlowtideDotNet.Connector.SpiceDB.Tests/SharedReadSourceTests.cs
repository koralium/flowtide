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

using FlowtideDotNet.Connector.SpiceDB.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using Grpc.Net.Client;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.SpiceDB.Tests
{
    public class SharedReadSourceTests
    {
        private static List<ReadRelation> Reads(Substrait.Plan plan)
        {
            var reads = new List<ReadRelation>();
            void Walk(Relation relation)
            {
                switch (relation)
                {
                    case ReadRelation r: reads.Add(r); break;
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
            return reads;
        }

        // An OR inside an AND keeps what the AND pushed
        [Fact]
        public void AnOrInsideAnAndKeepsTheRelationOfTheAnd()
        {
            var read = new ReadRelation()
            {
                NamedTable = new FlowtideDotNet.Substrait.Type.NamedTable() { Names = ["spicedb"] },
                BaseSchema = new FlowtideDotNet.Substrait.Type.NamedStruct() { Names = ["subject_type", "subject_id", "relation", "resource_type", "resource_id"] }
            };
            FlowtideDotNet.Substrait.Expressions.Expression Equal(int field, string value) => new FlowtideDotNet.Substrait.Expressions.ScalarFunction()
            {
                ExtensionUrn = FlowtideDotNet.Substrait.FunctionExtensions.FunctionsComparison.Urn,
                ExtensionName = FlowtideDotNet.Substrait.FunctionExtensions.FunctionsComparison.Equal,
                Arguments = [
                    new FlowtideDotNet.Substrait.Expressions.DirectFieldReference() { ReferenceSegment = new FlowtideDotNet.Substrait.Expressions.StructReferenceSegment() { Field = field } },
                    new FlowtideDotNet.Substrait.Expressions.Literals.StringLiteral() { Value = value }]
            };
            FlowtideDotNet.Substrait.Expressions.Expression Bool(string name, params FlowtideDotNet.Substrait.Expressions.Expression[] args) => new FlowtideDotNet.Substrait.Expressions.ScalarFunction()
            {
                ExtensionUrn = FlowtideDotNet.Substrait.FunctionExtensions.FunctionsBoolean.Urn,
                ExtensionName = name,
                Arguments = args.ToList()
            };
            // type and relation, AND an OR of two subject types
            var filter = Bool(FlowtideDotNet.Substrait.FunctionExtensions.FunctionsBoolean.And,
                Equal(3, "document"),
                Equal(2, "viewer"),
                Bool(FlowtideDotNet.Substrait.FunctionExtensions.FunctionsBoolean.Or, Equal(0, "user"), Equal(0, "group")));

            var visitor = new SpiceDbFilterVisitor(read);
            Assert.True(visitor.Visit(filter, default));
            Assert.Equal("document", Assert.Single(visitor.ResourceTypes!));
            // Before the OR was read the relation was pushed
            Assert.Equal("viewer", visitor.Relation);
        }

        // Its reads differ in relation, one read cannot ask both
        [Fact]
        public void APermissionOverSeveralTypesKeepsAReadPerTypeAndRelation()
        {
            var builder = new SqlPlanBuilder();
            builder.AddPlanAsView("authdata", SpiceDbToFlowtide.Convert(File.ReadAllText("recursiveschema.txt"), "project", "can_view", "spicedb"));
            builder.Sql(@"
                INSERT INTO testverify
                SELECT subject_type, subject_id, relation, resource_type, resource_id
                FROM authdata");
            var plan = SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings());

            var options = new SpiceDbSourceOptions() { Channel = GrpcChannel.ForAddress("http://localhost:1") };
            var counts = new List<int>();
            foreach (var read in Reads(plan))
            {
                var source = new ColumnSpiceDbSource(options, read, new DataflowBlockOptions());
                var types = (List<string>)typeof(ColumnSpiceDbSource).GetField("readTypes", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(source)!;
                counts.Add(types.Count);
            }
            Assert.NotEmpty(counts);
            Assert.All(counts, x => Assert.Equal(1, x));
        }

        // A permission of two relations reads the table twice
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public void EverySourceOfAPermissionKnowsWhichTypesToRead(bool oneReadPerTable)
        {
            var builder = new SqlPlanBuilder();
            builder.AddPlanAsView("authdata", SpiceDbToFlowtide.Convert(File.ReadAllText("schema.txt"), "document", "view", "spicedb"));
            builder.Sql(@"
                INSERT INTO testverify
                SELECT subject_type, subject_id, relation, resource_type, resource_id
                FROM authdata");
            var plan = SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });

            var reads = Reads(plan);
            Assert.NotEmpty(reads);
            var options = new SpiceDbSourceOptions() { Channel = GrpcChannel.ForAddress("http://localhost:1") };
            foreach (var read in reads)
            {
                var source = new ColumnSpiceDbSource(options, read, new DataflowBlockOptions());
                var types = (List<string>)typeof(ColumnSpiceDbSource).GetField("readTypes", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(source)!;
                var watermarks = typeof(ColumnSpiceDbSource).GetField("watermarkNames", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(source);
                // Empty types load nothing, no watermark names throw at start
                Assert.NotEmpty(types);
                Assert.NotNull(watermarks);
            }
        }

        // A place without a relation must not drop the other's
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void MixedTypeAndRelationFiltersDoNotDropRelationPushdown(bool oneReadPerTable)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(@"
                CREATE TABLE spicedb (subject_id, subject_type, relation, resource_id, resource_type);
                INSERT INTO outdata
                SELECT resource_id FROM spicedb WHERE resource_type = 'document' AND relation = 'reader'
                UNION ALL
                SELECT resource_id FROM spicedb WHERE resource_type = 'folder';");
            var plan = SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });

            var reads = Reads(plan);
            Assert.NotEmpty(reads);
            foreach (var read in reads)
            {
                var visitor = new SpiceDbFilterVisitor(read);
                Assert.True(read.Filter != null && visitor.Visit(read.Filter, default));
                if (visitor.ResourceTypes != null && visitor.ResourceTypes.Contains("document"))
                {
                    Assert.Equal("reader", visitor.Relation);
                }
            }
        }

        // Type-filtered and relation-filtered reads must not merge into a full-store scan
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void OrthogonalTypeAndRelationFiltersDoNotBecomeFullStoreScan(bool oneReadPerTable)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(@"
                CREATE TABLE spicedb (subject_id, subject_type, relation, resource_id, resource_type);
                INSERT INTO outdata
                SELECT resource_id FROM spicedb WHERE resource_type = 'document'
                UNION ALL
                SELECT resource_id FROM spicedb WHERE relation = 'reader';");
            var plan = SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });

            var reads = Reads(plan);
            Assert.NotEmpty(reads);
            foreach (var read in reads)
            {
                var visitor = new SpiceDbFilterVisitor(read);
                bool pushed = read.Filter != null && visitor.Visit(read.Filter, default);
                Assert.True(pushed && (visitor.ResourceTypes != null || visitor.Relation != null));
            }
        }
    }
}
