using FlowtideDotNet.Connector.SpiceDB.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using Grpc.Net.Client;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.SpiceDB.Tests;

public class SharedReadConstraintTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnOrInsideAnAndKeepsTheResourceTypeOfTheAnd(bool orFirst)
    {
        var typeFilter = "resource_type = 'document'";
        var eitherType = "(resource_type = 'document' OR resource_type = 'folder')";
        var filter = orFirst ? eitherType + " AND " + typeFilter : typeFilter + " AND " + eitherType;
        var sql = new SqlPlanBuilder();
        sql.Sql($@"
            CREATE TABLE spicedb (subject_id, subject_type, relation, resource_id, resource_type);
            INSERT INTO outdata SELECT resource_id FROM spicedb WHERE {filter};");
        var plan = SharedReadPlans.Optimize(sql.GetPlan());
        using var channel = GrpcChannel.ForAddress("http://localhost:1");
        var source = new ColumnSpiceDbSource(new SpiceDbSourceOptions { Channel = channel },
            Assert.Single(Reads(plan)), new DataflowBlockOptions());

        Assert.True(Fetches(source, "document", "viewer", "user"));
        Assert.False(Fetches(source, "folder", "viewer", "user"),
            "The AND requires document, but the source is " + source.DisplayName);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void SharingPreservesTheCombinationOfPushedConstraints(bool oneReadPerTable, bool differentTypes)
    {
        var sql = new SqlPlanBuilder();
        var secondFilter = differentTypes
            ? "resource_type = 'folder'"
            : "resource_type = 'document' AND subject_type = 'user'";
        sql.Sql($@"
            CREATE TABLE spicedb (subject_id, subject_type, relation, resource_id, resource_type);
            INSERT INTO outdata
            SELECT resource_id FROM spicedb WHERE resource_type = 'document' AND relation = 'viewer'
            UNION ALL
            SELECT resource_id FROM spicedb WHERE {secondFilter};");
        var plan = SharedReadPlans.Optimize(sql.GetPlan(), new PlanOptimizerSettings { OneReadPerTable = oneReadPerTable });
        using var channel = GrpcChannel.ForAddress("http://localhost:1");
        var sources = Reads(plan).Select(read => new ColumnSpiceDbSource(
            new SpiceDbSourceOptions { Channel = channel }, read, new DataflowBlockOptions())).ToList();

        Assert.NotEmpty(sources);
        Assert.Contains(sources, source => Fetches(source, "document", "viewer", "group"));
        Assert.Contains(sources, source => differentTypes
            ? Fetches(source, "folder", "editor", "group")
            : Fetches(source, "document", "editor", "user"));
        Assert.True(sources.All(source => !Fetches(source, "document", "editor", "group")),
            "No original request fetched document#editor@group; shared sources: " +
            string.Join(", ", sources.Select(source => source.DisplayName)));
    }

    private static bool Fetches(ColumnSpiceDbSource source, string type, string relation, string subject)
    {
        object? Field(string name) => typeof(ColumnSpiceDbSource)
            .GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(source);
        var types = (List<string>)Field("readTypes")!;
        var allTypes = (bool)Field("readAllTypes")!;
        var relationFilter = (string?)Field("_relationFilter");
        var subjectFilter = (string?)Field("_subjectTypeFilter");
        return (allTypes || types.Contains(type)) &&
            (relationFilter == null || relationFilter == relation) &&
            (subjectFilter == null || subjectFilter == subject);
    }

    private static List<ReadRelation> Reads(Substrait.Plan plan)
    {
        var reads = new List<ReadRelation>();
        void Walk(Relation relation)
        {
            switch (relation)
            {
                case ReadRelation read: reads.Add(read); break;
                case RootRelation root: Walk(root.Input); break;
                case WriteRelation write: Walk(write.Input); break;
                case SetRelation set: set.Inputs.ForEach(Walk); break;
                case ProjectRelation project: Walk(project.Input); break;
                case FilterRelation filter: Walk(filter.Input); break;
                case NormalizationRelation normalization: Walk(normalization.Input); break;
            }
        }
        plan.Relations.ForEach(Walk);
        return reads;
    }
}
