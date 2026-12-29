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

using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Storage.Tests.DataStructures
{
    public class NativeListShrinkTests
    {
        private static bool InReductionWindow(int count, int capacityBytes)
        {
            // Mirrors NativeList.CheckSizeReduction for a byte list.
            return ((count << 1) + (count >> 1)) < capacityBytes && capacityBytes > 256;
        }

        [Theory]
        [InlineData(512, 204, 162)]
        [InlineData(1024, 409, 386)]
        public void RemoveAt_SizeReductionLeavesTheReductionWindow(int initialCapacity, int fill, int stopAt)
        {
            var list = new NativeList<byte>(initialCapacity, GlobalMemoryManager.Instance);
            try
            {
                Assert.Equal(initialCapacity, list.CapacityBytes);
                for (int i = 0; i < fill + 1; i++)
                {
                    list.Add((byte)i, GlobalMemoryManager.Instance);
                }
                Assert.Equal(initialCapacity, list.CapacityBytes);

                // Each RemoveAt in the window runs CheckSizeReduction; once it has shrunk, the next call must not re-enter Realloc.
                while (list.Count > stopAt)
                {
                    list.RemoveAt(list.Count - 1, GlobalMemoryManager.Instance);
                    Assert.False(InReductionWindow(list.Count, list.CapacityBytes),
                        $"count={list.Count} capacity={list.CapacityBytes}: size reduction did not shrink, so every later RemoveAt re-runs Realloc");
                }
                for (int i = 0; i < list.Count; i++)
                {
                    Assert.Equal((byte)i, list.Get(i));
                }
            }
            finally
            {
                list.Dispose(GlobalMemoryManager.Instance);
            }
        }

        [Fact]
        public void RemoveAt_UShortList_SizeReductionLeavesTheReductionWindow()
        {
            var list = new NativeList<ushort>(512, GlobalMemoryManager.Instance);
            try
            {
                Assert.Equal(1024, list.CapacityBytes);
                for (int i = 0; i < 205; i++)
                {
                    list.Add((ushort)(i * 3), GlobalMemoryManager.Instance);
                }

                while (list.Count > 192)
                {
                    list.RemoveAt(list.Count - 1, GlobalMemoryManager.Instance);
                    int capacityElements = list.CapacityBytes / sizeof(ushort);
                    Assert.False(InReductionWindow(list.Count, capacityElements),
                        $"count={list.Count} capacityElements={capacityElements}: size reduction did not shrink");
                }
                for (int i = 0; i < list.Count; i++)
                {
                    Assert.Equal((ushort)(i * 3), list.Get(i));
                }
            }
            finally
            {
                list.Dispose(GlobalMemoryManager.Instance);
            }
        }
    }
}
