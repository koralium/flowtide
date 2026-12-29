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

using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Benchmarks
{
    internal static class SpillStoreBenchModule
    {
        internal static bool? ConfiguredOverride { get; private set; }

        // Runs in both Program.Main and BenchmarkDotNet out-of-process benchmark workers.
        [ModuleInitializer]
        internal static void Initialize()
        {
            var spillEnv = Environment.GetEnvironmentVariable("FLOWTIDE_USE_SPILL_STORE");
            if (string.Equals(spillEnv, "1", StringComparison.Ordinal) ||
                string.Equals(spillEnv, "true", StringComparison.OrdinalIgnoreCase))
            {
                AppContext.SetSwitch("Flowtide.UseSpillStore", true);
                ConfiguredOverride = true;
            }
            else if (string.Equals(spillEnv, "0", StringComparison.Ordinal) ||
                string.Equals(spillEnv, "false", StringComparison.OrdinalIgnoreCase))
            {
                AppContext.SetSwitch("Flowtide.UseSpillStore", false);
                ConfiguredOverride = false;
            }
        }
    }
}
