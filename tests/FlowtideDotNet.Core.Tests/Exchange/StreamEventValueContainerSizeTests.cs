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

using FlowtideDotNet.Base;
using FlowtideDotNet.Core.Operators.Exchange;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.Exchange
{
    public class StreamEventValueContainerSizeTests
    {
        // The end of a range is its last index
        [Fact]
        public void ARangeCountsItsLastEvent()
        {
            using var container = new StreamEventValueContainer(GlobalMemoryManager.Instance);
            for (int i = 0; i < 3; i++)
            {
                container.Insert(i, new TriggerEvent("t", null));
            }

            Assert.Equal(container.GetByteSize(), container.GetByteSize(0, 2));
            Assert.Equal(container.GetByteSize() / 3, container.GetByteSize(1, 1));
        }
    }
}
