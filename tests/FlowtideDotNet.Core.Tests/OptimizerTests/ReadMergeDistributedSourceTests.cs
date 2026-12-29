using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.DistributedMode;
using FlowtideDotNet.Core.Tests.Failure;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using Microsoft.Extensions.Logging.Abstractions;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.OptimizerTests;

public class ReadMergeDistributedSourceTests
{
    private sealed class CountingSource() : TestIngressFactory("*")
    {
        public int UsersCreated { get; private set; }

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
        {
            if (readRelation.NamedTable.DotSeperated == "users")
            {
                UsersCreated++;
            }
            return base.CreateSource(readRelation, functionsRegister, dataflowBlockOptions);
        }
    }

    private static int CountSources(bool merge, bool optimizeBeforeDistribution = false)
    {
        var sql = new SqlPlanBuilder();
        sql.Sql(@"
            CREATE TABLE users (userkey any);
            CREATE TABLE unrelated (userkey any);
            INSERT INTO output0 SELECT userkey FROM users WHERE userkey = 1;
            INSERT INTO output1 SELECT userkey FROM users WHERE userkey = 2;
            INSERT INTO output2 SELECT userkey FROM unrelated;");
        var plan = PlanOptimizer.Optimize(sql.GetPlan(), new PlanOptimizerSettings
        {
            OneReadPerTable = merge,
            DistributedPlanOptions = optimizeBeforeDistribution ? null : new DistributedPlanOptions { SubstreamCount = 3 }
        });
        if (optimizeBeforeDistribution)
        {
            // The builder's optimize:false path distributes an already optimized plan
            plan = DistributedPlanModifier.ToDistributedPlan(plan, new DistributedPlanOptions { SubstreamCount = 3 });
        }
        if (merge)
        {
            // What each substream's build does to the plan it is given
            plan = FlowtideDotNet.Core.Optimizer.ReadMerge.ReadMergeOptimizer.Optimize(plan);
        }
        var sources = new CountingSource();
        var connectors = new ConnectorManager();
        connectors.AddSource(sources);
        connectors.AddSink(new FailureEgressFactory("*", new FailureEgressOptions()));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        for (int i = 0; i < 3; i++)
        {
            var visitor = new SubstraitVisitor(
                plan, new DataflowStreamBuilder("count_sources_" + i), connectors, null,
                100, functions, 1, TimeSpan.FromSeconds(1), true,
                NullLoggerFactory.Instance, distributedOptions: new DistributedOptions("substream_" + i, null, null!));
            visitor.BuildPlan();
        }
        return sources.UsersCreated;
    }

    [Fact]
    public void MergingReadsDoesNotCreateAdditionalSourcesInUnrelatedSubstreams()
    {
        var originalSources = CountSources(false);
        var mergedSources = CountSources(true);
        Assert.Equal(2, originalSources);
        Assert.True(mergedSources <= originalSources,
            $"Merging created {mergedSources} users sources instead of {originalSources}.");
    }

    [Fact]
    public void SeparatelyOptimizedPlanDoesNotCreateSourcesInUnrelatedSubstreams()
    {
        var originalSources = CountSources(false, optimizeBeforeDistribution: true);
        var mergedSources = CountSources(true, optimizeBeforeDistribution: true);
        Assert.Equal(2, originalSources);
        Assert.True(mergedSources <= originalSources,
            $"Separately optimizing created {mergedSources} users sources instead of {originalSources}.");
    }
}
