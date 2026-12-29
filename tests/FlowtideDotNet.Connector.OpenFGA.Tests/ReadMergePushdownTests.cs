using FlowtideDotNet.Connector.OpenFGA.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;

namespace FlowtideDotNet.Connector.OpenFGA.Tests
{
    public class ReadMergePushdownTests
    {
        [Fact]
        public void CommonObjectTypePushdownSurvivesReadMerging()
        {
            AssertTypePushdown(oneReadPerTable: false);
            AssertTypePushdown(oneReadPerTable: true);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void DifferentObjectTypesDoNotBecomeAnUnfilteredSource(bool oneReadPerTable)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(@"
                CREATE TABLE tuples (object_type any, relation any, object_id any);
                INSERT INTO output
                SELECT object_id FROM tuples WHERE object_type = 'document'
                UNION ALL
                SELECT object_id FROM tuples WHERE object_type = 'folder';");
            var plan = SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings()
            {
                OneReadPerTable = oneReadPerTable
            });
            var reads = plan.Relations.SelectMany(Reads).ToList();
            Assert.NotEmpty(reads);
            foreach (var read in reads)
            {
                var type = new OpenFgaFilterVisitor(read).Visit(read.Filter!, null);
                Assert.NotNull(type);
                Assert.Contains(type, new[] { "document", "folder" });
            }
        }

        [Theory]
        [InlineData("object_type = 'document' OR relation = 'viewer'")]
        [InlineData("relation = 'viewer' OR object_type = 'document'")]
        public void AnOrWithASideThatNamesNoTypeGivesNoType(string filter)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql($@"
                CREATE TABLE tuples (object_type any, relation any, object_id any);
                INSERT INTO output
                SELECT object_id FROM tuples WHERE {filter};");
            var plan = SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings());
            var read = Assert.Single(plan.Relations.SelectMany(Reads));

            Assert.NotNull(read.Filter);
            Assert.Null(new OpenFgaFilterVisitor(read).Visit(read.Filter!, null));
        }

        private static void AssertTypePushdown(bool oneReadPerTable)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(@"
                CREATE TABLE tuples (object_type any, relation any, object_id any);
                INSERT INTO output
                SELECT object_id FROM tuples
                WHERE object_type = 'document' AND relation = 'viewer'
                UNION ALL
                SELECT object_id FROM tuples
                WHERE object_type = 'document' AND relation = 'editor';");
            var plan = SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings()
            {
                OneReadPerTable = oneReadPerTable
            });
            var reads = plan.Relations.SelectMany(Reads).ToList();
            Assert.NotEmpty(reads);
            if (oneReadPerTable)
            {
                // Both places ask for document, so they share
                Assert.Single(reads);
            }
            foreach (var read in reads)
            {
                Assert.NotNull(read.Filter);
                var type = new OpenFgaFilterVisitor(read).Visit(read.Filter!, null);
                Assert.Equal("document", type);
            }
        }

        private static IEnumerable<ReadRelation> Reads(Relation relation)
        {
            return relation switch
            {
                ReadRelation read => [read],
                ReferenceRelation => [],
                WriteRelation write => Reads(write.Input),
                RootRelation root => Reads(root.Input),
                ProjectRelation project => Reads(project.Input),
                FilterRelation filter => Reads(filter.Input),
                SetRelation set => set.Inputs.SelectMany(Reads),
                _ => throw new InvalidOperationException(relation.GetType().Name)
            };
        }
    }
}
