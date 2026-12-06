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
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.ReadMerge;
using FlowtideDotNet.Substrait;
using Grpc.Net.Client;

namespace FlowtideDotNet.Connector.SpiceDB.Tests
{
    // Optimizes as a stream build does, with the SpiceDB source asked
    internal static class SharedReadPlans
    {
        public static Plan Optimize(Plan plan, PlanOptimizerSettings? settings = null)
        {
            settings ??= new PlanOptimizerSettings();
            plan = PlanOptimizer.Optimize(plan, settings);
            if (!settings.OneReadPerTable)
            {
                return plan;
            }
            var connectors = new ConnectorManager();
            connectors.AddSource(new SpiceDbSourceFactory("spicedb", new SpiceDbSourceOptions() { Channel = GrpcChannel.ForAddress("http://localhost:1") }));
            return ReadMergeOptimizer.Optimize(plan, connectors);
        }
    }
}
