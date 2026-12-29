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
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;

namespace FlowtideDotNet.Core.Optimizer.LateMaterialization
{
    /// <summary>
    /// Places row stores, decided from plan, settings and connector keys.
    /// </summary>
    internal static class LateMaterializationOptimizer
    {
        // Null when the mode decides nothing
        public static LateMaterializationReport? Optimize(Plan plan, PlanOptimizerSettings settings, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, bool planSerializes)
        {
            var mode = settings.LateMaterialization;
            if (mode == LateMaterializationMode.Off)
            {
                return null;
            }
            if (mode == LateMaterializationMode.ForceOn)
            {
                // Every place an own store can go, whatever it saves
                var forced = LateMaterializationPass.Analyze(plan, connectorManager, functions, parallelism, everyPlace: true);
                LateMaterializationPass.Run(plan, connectorManager, functions, parallelism, null, forced.OwnStores(), null, forced.GroupKeys);
                return null;
            }
            int minimumSaving = settings.LateMaterializationMinimumSaving;
            // Placebo decides and places nothing
            LateMaterializationReport report;
            try
            {
                // Not analysed when no store can come of it
                report = planSerializes
                    ? LateMaterializationPass.Decide(plan, connectorManager, functions, parallelism, minimumSaving, settings.LateMaterializationTrialBudget)
                    : new LateMaterializationReport();
            }
            catch (Exception e) when (e is not RowStoreKeyLookupException)
            {
                // A plan it cannot read runs without stores
                report = new LateMaterializationReport();
                report.Skip("the plan could not be analysed: " + e.Message);
            }
            if (!planSerializes)
            {
                // A plan with stores must have a hash of its text
                report.Skip("the plan cannot be serialized, so its version could not follow its stores");
            }
            else if (report.Admitted > 0)
            {
                // The stores must give a valid plan that has a version
                var reason = WhyNotPlaced(plan, report, connectorManager, functions, parallelism, minimumSaving);
                if (reason != null)
                {
                    report.Skip(reason);
                }
            }
            if (mode == LateMaterializationMode.Auto && report.Admitted > 0 && report.Skipped.Length == 0)
            {
                LateMaterializationPass.Place(plan, report);
                LateMaterializationPass.Run(plan, connectorManager, functions, parallelism, report.Selection(), report.OwnStores(), report.Unions, report.GroupKeys, report.Narrowed(), report.ContentStores());
            }
            return report;
        }

        // Tried on a copy, null when its stores are valid
        private static string? WhyNotPlaced(Plan plan, LateMaterializationReport report, IConnectorManager? connectorManager, IFunctionsRegister functions, int parallelism, int minimumSaving)
        {
            Plan copy;
            LateMaterializationReport decided;
            try
            {
                // Connectors may have changed the plan since its first hash
                copy = new SubstraitDeserializer().Deserialize(SubstraitSerializer.Serialize(plan));
                decided = LateMaterializationPass.Decide(copy, connectorManager, functions, parallelism, report, minimumSaving);
            }
            catch (Exception e) when (e is not RowStoreKeyLookupException)
            {
                return "the plan cannot be copied through its serialized form: " + e.Message;
            }
            // The copy stands for the plan only when decided alike
            if (decided.Proposed.Count != report.Proposed.Count || !decided.Without.SequenceEqual(report.Without))
            {
                return "the plan reads back differently from its serialized form";
            }
            if (!decided.Hosts.Select(x => (x.Table, x.Admitted, string.Join(',', x.Columns))).SequenceEqual(report.Hosts.Select(x => (x.Table, x.Admitted, string.Join(',', x.Columns))))
                || !decided.MidPlan.Select(x => (x.Producer, x.Admitted, string.Join(',', x.Positions))).SequenceEqual(report.MidPlan.Select(x => (x.Producer, x.Admitted, string.Join(',', x.Positions)))))
            {
                return "the plan reads back differently from its serialized form";
            }
            try
            {
                LateMaterializationPass.Place(copy, decided);
                LateMaterializationPass.Run(copy, connectorManager, functions, parallelism, decided.Selection(), decided.OwnStores(), decided.Unions, decided.GroupKeys, decided.Narrowed(), decided.ContentStores());
                SubstraitSerializer.SerializeToJson(copy, includeHints: false);
            }
            catch (Exception e) when (e is not RowStoreKeyLookupException)
            {
                return "the plan with its stores cannot be serialized for its version: " + e.Message;
            }
            try
            {
                // A store at a new point is checked on the copy
                RowStorePlaces.Remove(copy.Relations);
                RowReferencePlanValidator.Validate(copy.Relations, functions, parallelism);
            }
            catch (Exception e) when (e is not RowStoreKeyLookupException)
            {
                return "the plan with its stores is not a valid plan: " + e.Message;
            }
            RowStoreHostCollector.Count(copy.Relations, out int stores, out _);
            if (stores == 0)
            {
                // A place whose one reference is left as it is
                return "no place that was asked for got a row store";
            }
            return null;
        }
    }
}
