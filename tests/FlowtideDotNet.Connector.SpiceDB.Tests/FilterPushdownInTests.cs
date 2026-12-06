using FlowtideDotNet.Connector.SpiceDB.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;

namespace FlowtideDotNet.Connector.SpiceDB.Tests;

public class FilterPushdownInTests
{
    [Theory]
    [InlineData("subject_type = 'user' AND (resource_type = 'document') IN (false)")]
    [InlineData("subject_type = 'user' AND false IN (resource_type = 'document')")]
    public void AComparisonInsideInDoesNotBecomeARequiredConstraint(string where)
    {
        var builder = new SqlPlanBuilder();
        builder.Sql(@"
            CREATE TABLE spicedb (subject_type any, subject_id any, relation any, resource_type any, resource_id any);
            INSERT INTO o SELECT resource_id FROM spicedb WHERE " + where + ";");
        var plan = PlanOptimizer.Optimize(builder.GetPlan(), new PlanOptimizerSettings { OneReadPerTable = false });
        ReadRelation? found = null;
        void Walk(Relation relation)
        {
            switch (relation)
            {
                case ReadRelation read: found = read; break;
                case FilterRelation filter: Walk(filter.Input); break;
                case ProjectRelation project: Walk(project.Input); break;
                case WriteRelation write: Walk(write.Input); break;
                case RootRelation root: Walk(root.Input); break;
            }
        }
        plan.Relations.ForEach(Walk);
        Assert.NotNull(found);
        Assert.NotNull(found.Filter);
        var visitor = new SpiceDbFilterVisitor(found);
        Assert.True(visitor.Visit(found.Filter, default));
        Assert.Equal("user", visitor.SubjectType);
        Assert.Null(visitor.ResourceType);
    }
}
