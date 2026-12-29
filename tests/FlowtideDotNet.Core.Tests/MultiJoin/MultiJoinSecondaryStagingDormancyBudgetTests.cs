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

using FlowtideDotNet.Core.Operators;
using System.Runtime.CompilerServices;
using Xunit;

namespace FlowtideDotNet.Core.Tests.MultiJoin
{
    public class MultiJoinSecondaryStagingDormancyBudgetTests
    {
        [Fact]
        public void OrdinaryPrimaryWorkItemsKeepTheirOriginalAllocationBudget()
        {
            if (IntPtr.Size != 8)
            {
                return;
            }

            const int count = 10_000;
            var pages = new List<BEpsilonBufferPageRef>();
            var retained = new BEpsilonWorkItem[count];
            retained[0] = new BEpsilonWorkItem(pages, 1, 1);
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < count; i++)
            {
                retained[i] = new BEpsilonWorkItem(pages, 1, 1);
            }
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            GC.KeepAlive(retained);

            Assert.Equal(40L * count, allocated);
        }

        [Fact]
        public void OrdinaryPrimaryChunkChannelKeepsItsOriginalSlotBudget()
        {
            if (IntPtr.Size != 8)
            {
                return;
            }

            Assert.Equal(32, Unsafe.SizeOf<BEpsilonChunkResult>());
        }
    }
}
