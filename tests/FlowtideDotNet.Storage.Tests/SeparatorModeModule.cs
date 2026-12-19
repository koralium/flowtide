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

using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Tests
{
    internal static class SeparatorModeModule
    {
        // Read once, before any tree of this test process
        [ModuleInitializer]
        internal static void Initialize()
        {
            var value = Environment.GetEnvironmentVariable("FLOWTIDE_TEST_SEPARATOR_MODE");
            if (string.IsNullOrWhiteSpace(value))
            {
                return;
            }
            SeparatorModes.SetProcessDefault(Enum.Parse<SeparatorMode>(value, ignoreCase: true));
        }
    }
}
