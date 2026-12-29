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

using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.LateMaterialization;
using FlowtideDotNet.Substrait;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static (Plan Plan, ConnectorManager Connectors, FunctionsRegister Functions) TrialBudgetPlan()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks([0]));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var plan = FlowtideDotNet.Core.Optimizer.ReadMerge.ReadMergeOptimizer.Optimize(RowsBeside(SumBy(1, 3, 4, 5)), connectors);
        return (plan, connectors, functions);
    }

    [Theory]
    [InlineData(LateMaterializationMode.Auto)]
    [InlineData(LateMaterializationMode.Placebo)]
    public void ThePlannerUsesTheConfiguredTrialBudget(LateMaterializationMode mode)
    {
        LateMaterializationReport Decide(int budget)
        {
            var (plan, connectors, functions) = TrialBudgetPlan();
            var before = SubstraitSerializer.SerializeToJson(plan);
            var settings = new PlanOptimizerSettings() { LateMaterialization = mode, LateMaterializationTrialBudget = budget };
            var report = LateMaterializationOptimizer.Optimize(plan, settings, connectors, functions, 1, true);
            Assert.NotNull(report);
            Assert.Empty(report.Skipped);
            if (mode == LateMaterializationMode.Placebo)
            {
                Assert.Equal(before, SubstraitSerializer.SerializeToJson(plan));
            }
            return report;
        }

        Assert.Empty(Decide(0).Proposed);
        Assert.Single(Decide(LateMaterializationPass.DefaultTrialBudget).Proposed);
    }

    [Fact]
    public void TheLargestTrialBudgetReplaysTheRecordedStoreSelection()
    {
        var (plan, connectors, functions) = TrialBudgetPlan();
        var before = SubstraitSerializer.SerializeToJson(plan);
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: int.MaxValue);
        Assert.Empty(report.Skipped);
        Assert.NotEmpty(report.Proposed);
        Assert.Equal(before, SubstraitSerializer.SerializeToJson(plan));

        var copy = new SubstraitDeserializer().Deserialize(SubstraitSerializer.Serialize(plan));
        var replay = LateMaterializationPass.Decide(copy, connectors, functions, 1, report);
        Assert.Equal(report.ProposedAt, replay.ProposedAt);
        Assert.Equal(report.WithoutAt, replay.WithoutAt);
        Assert.Equal(report.ToString(), replay.ToString());
    }

    [Fact]
    public void APositiveTrialBudgetBelowOneAnalysisAddsNoStore()
    {
        var (plan, connectors, functions) = TrialBudgetPlan();
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: 1);
        Assert.Empty(report.Skipped);
        Assert.Empty(report.Proposed);
        Assert.Single(LateMaterializationPass.Decide(plan, connectors, functions, 1).Proposed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheBuilderCapturesTheTrialBudget(bool replaceAfterAddPlan)
    {
        var (plan, _, _) = TrialBudgetPlan();
        var settings = new PlanOptimizerSettings() { LateMaterializationTrialBudget = 0 };
        var builder = new FlowtideBuilder("trial-budget-copy");
        if (replaceAfterAddPlan)
        {
            builder.AddPlan(plan, false).SetOptimizerSettings(settings);
        }
        else
        {
            builder.AddPlan(plan, false, settings);
        }

        settings.LateMaterializationTrialBudget = int.MaxValue;
        Assert.Equal(0, builder.OptimizerSettings.LateMaterializationTrialBudget);
        var copied = builder.OptimizerSettings;
        copied.LateMaterializationTrialBudget = 1;
        Assert.Equal(0, builder.OptimizerSettings.LateMaterializationTrialBudget);
    }
}
