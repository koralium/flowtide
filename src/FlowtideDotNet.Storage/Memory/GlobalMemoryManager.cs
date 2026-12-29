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

using System.Buffers;
using System.Diagnostics.Metrics;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Memory
{
    /// <summary>
    /// Memory manager that is global in a process, should not be used as much as possible since
    /// the memory allocated with this does not contribute to metric gathering from a stream.
    /// </summary>
    public unsafe class GlobalMemoryManager : IMemoryAllocator, IStreamMemoryManager, IMemoryAllocationStats, IOperatorMemoryManager
    {
        internal static readonly void* NullPtr = (void*)0;

        public static readonly GlobalMemoryManager Instance = new GlobalMemoryManager();
        private long _allocatedMemory;
        private long _freedMemory;
        private long _allocationCount;
        private long _freeCount;
        private readonly Meter _meter;

        private GlobalMemoryManager()
        {
            _meter = new Meter("flowtide.GlobalMemoryManager");
            _meter.CreateObservableGauge("flowtide.global.memory.allocated_bytes", () =>
            {
                return new Measurement<long>(_allocatedMemory);
            }, "bytes");
            _meter.CreateObservableGauge("flowtide.global.memory.allocation_count", () =>
            {
                return new Measurement<long>(_allocationCount);
            });
            _meter.CreateObservableGauge("flowtide.global.memory.freed_bytes", () =>
            {
                return new Measurement<long>(_freedMemory);
            }, "bytes");
            _meter.CreateObservableGauge("flowtide.global.memory.free_count", () =>
            {
                return new Measurement<long>(_freeCount);
            });
        }
        public bool SupportsSlab => true;

        public IMemoryOwner<byte> Allocate(int size, int alignment)
        {
            var allocated = FlowtideMemoryAllocation.AllocateAligned(size, alignment);
            RegisterAllocationToMetrics(allocated.length);
            return NativeCreatedMemoryOwnerFactory.Get(allocated.ptr, allocated.length, (nuint)alignment, this);
        }

        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
        {
            if (memory is NativeCreatedMemoryOwner native)
            {
                var previousLength = native.length;
                var oldPtr = native.ptr;
                FlowtideAllocatedMemory allocated = FlowtideMemoryAllocation.ReallocAligned(oldPtr, previousLength, size, alignment);

                // If length is same and ptr is same, nothing happened
                if (allocated.length == previousLength && allocated.ptr == oldPtr)
                {
                    return memory;
                }
                var diff = allocated.length - previousLength;

                if (diff > 0)
                {
                    RegisterAllocationToMetrics(diff);
                }
                else if (diff < 0)
                {
                    RegisterFreeToMetrics(-diff);
                }

                native.ptr = allocated.ptr;
                native.length = allocated.length;
                return native;
            }
            else
            {
                var allocated = FlowtideMemoryAllocation.AllocateAligned(size, alignment);
                RegisterAllocationToMetrics(allocated.length);
                RegisterFreeToMetrics(memory.Memory.Length);
                // Copy the memory
                var existingMemory = memory.Memory;
                var copyLength = (nuint)Math.Min(existingMemory.Length, allocated.length);
                fixed (byte* srcPtr = existingMemory.Span)
                {
                    NativeMemory.Copy(srcPtr, allocated.ptr, copyLength);
                }
                memory.Dispose();
                return NativeCreatedMemoryOwnerFactory.Get(allocated.ptr, allocated.length, (nuint)alignment, this);
            }
        }

        public void RegisterAllocationToMetrics(int size)
        {
            Interlocked.Add(ref _allocatedMemory, size);
            Interlocked.Increment(ref _allocationCount);
        }

        public void RegisterFreeToMetrics(int size)
        {
            Interlocked.Add(ref _freedMemory, size);
            Interlocked.Increment(ref _freeCount);
        }

        public long GetAllocatedMemory()
        {
            return _allocatedMemory - _freedMemory;
        }

        public IOperatorMemoryManager CreateOperatorMemoryManager(string operatorName)
        {
            return this;
        }

        public void Dispose()
        {
            // Global singleton manager: disposing via the interface should be safe,
            // but there is no per-instance state to tear down here.
        }
    }
}
