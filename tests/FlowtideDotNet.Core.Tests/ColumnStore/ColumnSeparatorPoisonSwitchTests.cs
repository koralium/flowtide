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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnSeparatorPoisonSwitchTests
    {
        private static bool Asked(string name)
        {
            var value = Environment.GetEnvironmentVariable(name);
            return value == "1" || string.Equals(value, "true", StringComparison.OrdinalIgnoreCase);
        }

        // A run that asks for poison under either name gets it
        [Fact]
        public void TheProcessHoldsPoisonExactlyWhenAskedTo()
        {
            // As the module reads them: the plan's name first
            bool asked = Environment.GetEnvironmentVariable("FLOWTIDE_TEST_POISON_PLACEHOLDERS") != null
                ? Asked("FLOWTIDE_TEST_POISON_PLACEHOLDERS")
                : Asked("FLOWTIDE_TEST_SEPARATOR_POISON");

            Assert.Equal(asked, ColumnSeparatorPlaceholders.Poisoned);
            using var column = new Column(GlobalMemoryManager.Instance);
            column.Add(new Int64Value(5));
            Assert.Equal(asked ? -1 : 0, ColumnSeparatorPlaceholders.For(column).AsLong);
        }
    }
}
