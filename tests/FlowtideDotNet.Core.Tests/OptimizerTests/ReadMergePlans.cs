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

using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.ReadMerge;
using FlowtideDotNet.Substrait;

namespace FlowtideDotNet.Core.Tests.OptimizerTests
{
    // As a stream build does: reads shared after the optimizer
    internal static class ReadMergePlans
    {
        public static Plan Optimize(Plan plan, PlanOptimizerSettings? settings = null)
        {
            settings ??= new PlanOptimizerSettings();
            plan = PlanOptimizer.Optimize(plan, settings);
            return settings.OneReadPerTable ? ReadMergeOptimizer.Optimize(plan) : plan;
        }
    }
}
