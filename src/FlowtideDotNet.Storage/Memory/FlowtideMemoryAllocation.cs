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

using System;
using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Memory
{
    // note: alias inside the namespace, the FlowtideDotNet.MiMalloc NAMESPACE otherwise
    // shadows the type name when resolving from FlowtideDotNet.* namespaces
    using Mi = FlowtideDotNet.MiMalloc.Mi;
    using MiMalloc = FlowtideDotNet.MiMalloc.MiMalloc;

    internal unsafe struct FlowtideAllocatedMemory
    {
        public void* ptr;
        public int length;
    }
    internal unsafe static class FlowtideMemoryAllocation
    {
        // The managed mimalloc port requires a 64-bit process; on 32-bit fall back to NativeMemory.
        private static readonly bool _useMimalloc = IntPtr.Size == 8;
        private static readonly nuint _systemPageSize = (nuint)Environment.SystemPageSize;

        /// <summary>
        /// Whether <see cref="GetAllocationSize"/> can recover a block's size from its pointer alone.
        /// Only mimalloc can do this; the <see cref="NativeMemory"/> fallback has no equivalent, so a
        /// caller that needs the size on a free path must remember it itself when this is false.
        /// </summary>
        public static bool CanQueryAllocationSize => _useMimalloc;

        /// <summary>
        /// The size of a block previously returned by <see cref="AllocateAligned"/>. Only valid when
        /// <see cref="CanQueryAllocationSize"/> is true -- asking mimalloc about a pointer it did not
        /// hand out reads through a page map that has no entry for it.
        /// </summary>
        public static nuint GetAllocationSize(void* ptr)
        {
            Debug.Assert(_useMimalloc, "GetAllocationSize is only valid when mimalloc is in use");
            return MiMalloc.mi_usable_size(ptr);
        }

        static FlowtideMemoryAllocation()
        {
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                // mimalloc reads these on first use
                if (Environment.GetEnvironmentVariable("MIMALLOC_ALLOW_THP") == null)
                {
                    Environment.SetEnvironmentVariable("MIMALLOC_ALLOW_THP", "0");
                }

                if (Environment.GetEnvironmentVariable("MIMALLOC_PURGE_DECOMMITS") == null)
                {
                    Environment.SetEnvironmentVariable("MIMALLOC_PURGE_DECOMMITS", "1");
                }
            }
        }

        public static FlowtideAllocatedMemory AllocateAligned(int size, int alignment)
        {
            if (size < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(size));
            }
            if (!BitOperations.IsPow2(alignment))
            {
                throw new ArgumentOutOfRangeException(nameof(alignment), alignment, "Alignment must be a positive power of two.");
            }
            if (_useMimalloc)
            {
                return AllocateMimalloc(size, alignment, nameof(size));
            }
            return AllocateNativeMemory(size, alignment);
        }

        public static int PredictAllocatedBytes(int requestedBytes, int alignment)
        {
            if (requestedBytes <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(requestedBytes));
            }
            if (!BitOperations.IsPow2(alignment))
            {
                throw new ArgumentOutOfRangeException(nameof(alignment), alignment, "Alignment must be a positive power of two.");
            }
            if (_useMimalloc)
            {
                if (!TryPredictMimallocUpperBound(requestedBytes, alignment, out nuint predicted))
                {
                    throw new OverflowException($"Allocator rounded size for ({requestedBytes}, align {alignment}) exceeds Int32.MaxValue.");
                }
                return (int)predicted;
            }
            return PredictNativeFallbackAllocatedBytes(requestedBytes, alignment);
        }

        internal static int PredictNativeFallbackAllocatedBytes(int requestedBytes, int alignment)
        {
            if (requestedBytes <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(requestedBytes));
            }
            if (!BitOperations.IsPow2(alignment))
            {
                throw new ArgumentOutOfRangeException(nameof(alignment), alignment, "Alignment must be a positive power of two.");
            }
            if (requestedBytes > (int.MaxValue & ~(alignment - 1)))
            {
                throw new OverflowException($"Allocator rounded size for ({requestedBytes}, align {alignment}) exceeds Int32.MaxValue.");
            }
            return requestedBytes;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static nuint MimallocOsGoodAllocSize(nuint size)
        {
            nuint rounded = Mi._mi_os_good_alloc_size(size);
            if (rounded < _systemPageSize || (rounded & (_systemPageSize - 1)) != 0)
            {
                if (size <= nuint.MaxValue - _systemPageSize)
                {
                    rounded = (size + _systemPageSize - 1) & ~(_systemPageSize - 1);
                }
            }
            return rounded;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static nuint MimallocBlockSize(nuint size)
            => size <= Mi.MI_LARGE_MAX_OBJ_SIZE ? MiMalloc.mi_good_size(size) : MimallocOsGoodAllocSize(size);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool IsNaturallyAlignedBlock(nuint block)
            => (block <= Mi.MI_PAGE_MAX_START_BLOCK_ALIGN2 && BitOperations.IsPow2(block))
                || (block >= Mi.MI_PAGE_OSPAGE_BLOCK_ALIGN2 && (block & (Mi.MI_PAGE_OSPAGE_BLOCK_ALIGN2 - 1)) == 0);

        private static bool TryPredictMimallocUpperBound(int size, int alignment, out nuint upperBound)
        {
            if ((nuint)alignment <= (nuint)Mi.MI_MAX_ALIGN_SIZE)
            {
                upperBound = MimallocBlockSize((nuint)Math.Max(size, alignment));
                return upperBound <= int.MaxValue;
            }

            if ((nuint)alignment <= Mi.MI_PAGE_MAX_START_BLOCK_ALIGN2)
            {
                if (size > (int.MaxValue & ~(alignment - 1)))
                {
                    upperBound = 0;
                    return false;
                }
                int alignedSize = size == 0 ? alignment : (size + alignment - 1) & ~(alignment - 1);
                nuint block = MimallocBlockSize((nuint)alignedSize);
                if (block > int.MaxValue)
                {
                    upperBound = 0;
                    return false;
                }
                if (IsNaturallyAlignedBlock(block))
                {
                    upperBound = block;
                    return true;
                }
                nuint overReq = (nuint)alignedSize <= Mi.MI_SMALL_SIZE_MAX
                    ? (nuint)alignedSize
                    : (nuint)Math.Max(size, Mi.MI_MAX_ALIGN_SIZE);
                upperBound = MimallocBlockSize(overReq + (nuint)alignment - 1);
                return upperBound <= int.MaxValue;
            }

            if ((nuint)alignment <= Mi.MI_PAGE_MAX_OVERALLOC_ALIGN)
            {
                nuint rawReq = (nuint)Math.Max(size, Mi.MI_MAX_ALIGN_SIZE);
                upperBound = MimallocBlockSize(rawReq + (nuint)alignment - 1);
                return upperBound <= int.MaxValue;
            }

            nuint singletonReq = (nuint)size <= Mi.MI_SMALL_SIZE_MAX ? Mi.MI_SMALL_SIZE_MAX + 1 : (nuint)size;
            upperBound = MimallocOsGoodAllocSize(singletonReq);
            return upperBound <= int.MaxValue;
        }

        public static void FreeAligned(void* ptr, nuint alignment)
        {
            if (_useMimalloc)
            {
                if (ptr != null)
                {
                    MiMalloc.mi_free_aligned(ptr, alignment);
                }
            }
            else
            {
                NativeMemory.AlignedFree(ptr);
            }
        }

        public static FlowtideAllocatedMemory ReallocAligned(void* ptr, int oldSize, int newSize, int alignment)
        {
            if (newSize < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(newSize));
            }
            if (!BitOperations.IsPow2(alignment))
            {
                throw new ArgumentOutOfRangeException(nameof(alignment), alignment, "Alignment must be a positive power of two.");
            }
            if (_useMimalloc)
            {
                return ReallocMimalloc(ptr, oldSize, newSize, alignment);
            }
            return ReallocNativeMemory(ptr, newSize, alignment);
        }

        private static FlowtideAllocatedMemory ReallocNativeMemory(void* ptr, int newSize, int alignment)
        {
            var newPtr = NativeMemory.AlignedRealloc(ptr, (nuint)newSize, (nuint)alignment);
            if (newPtr == GlobalMemoryManager.NullPtr)
            {
                throw new InvalidOperationException("Could not reallocate memory");
            }
            return new FlowtideAllocatedMemory() { ptr = newPtr, length = newSize };
        }

        private static FlowtideAllocatedMemory ReallocMimalloc(void* ptr, int oldSize, int newSize, int alignment)
        {
            if (ptr == null)
            {
                return AllocateMimalloc(newSize, alignment, nameof(newSize));
            }

            bool aligned = ((nuint)ptr & ((nuint)alignment - 1)) == 0;
            if (newSize > 0 && newSize <= oldSize && aligned)
            {
                // Keep in-place shrink on the 50% rule or when the target bin cannot shrink.
                if (newSize >= oldSize - (oldSize >> 1)
                    || (TryPredictMimallocUpperBound(newSize, alignment, out nuint upperBound) && upperBound >= (nuint)oldSize))
                {
                    return new FlowtideAllocatedMemory { ptr = ptr, length = oldSize };
                }
            }

            var next = AllocateMimalloc(newSize, alignment, nameof(newSize));
            int copyBytes = Math.Min(oldSize, newSize);
            if (copyBytes > 0)
            {
                Buffer.MemoryCopy(ptr, next.ptr, next.length, copyBytes);
            }
            MiMalloc.mi_free(ptr);
            return next;
        }

        private static FlowtideAllocatedMemory AllocateNativeMemory(int size, int alignment)
        {
            var ptr = NativeMemory.AlignedAlloc((nuint)size, (nuint)alignment);
            if (ptr == GlobalMemoryManager.NullPtr)
            {
                throw new InvalidOperationException("Could not allocate memory");
            }
            return new FlowtideAllocatedMemory { ptr = ptr, length = size };
        }

        private static FlowtideAllocatedMemory AllocateMimalloc(int size, int alignment, string sizeParamName)
        {
            void* ptr;
            nuint usable = 0;

            if ((nuint)alignment <= (nuint)Mi.MI_MAX_ALIGN_SIZE)
            {
                // Natural <= 16 B alignment via mi_umalloc.
                nuint block = MimallocBlockSize((nuint)Math.Max(size, alignment));
                if (block > int.MaxValue)
                {
                    throw new ArgumentOutOfRangeException(sizeParamName);
                }
                ptr = Mi.mi_umalloc(block, &usable);
            }
            else if ((nuint)alignment <= Mi.MI_PAGE_MAX_START_BLOCK_ALIGN2)
            {
                if (size > (int.MaxValue & ~(alignment - 1)))
                {
                    throw new ArgumentOutOfRangeException(sizeParamName);
                }
                int alignedSize = size == 0 ? alignment : (size + alignment - 1) & ~(alignment - 1);
                nuint block = MimallocBlockSize((nuint)alignedSize);
                if (block > int.MaxValue)
                {
                    throw new ArgumentOutOfRangeException(sizeParamName);
                }

                if (IsNaturallyAlignedBlock(block))
                {
                    // Naturally aligned bin (pow2 <= 4 KiB or 4 KiB multiple).
                    ptr = Mi.mi_umalloc(block, &usable);
                }
                else
                {
                    // Aligned size <= 1 KiB for small-page peeks; raw size above 1 KiB.
                    nuint req = (nuint)alignedSize <= Mi.MI_SMALL_SIZE_MAX ? (nuint)alignedSize : (nuint)size;
                    ptr = Mi.mi_umalloc_aligned(req, (nuint)alignment, &usable);
                }
            }
            else if ((nuint)alignment <= Mi.MI_PAGE_MAX_OVERALLOC_ALIGN)
            {
                nuint rawReq = (nuint)Math.Max(size, Mi.MI_MAX_ALIGN_SIZE);
                if (MimallocBlockSize(rawReq + (nuint)alignment - 1) > int.MaxValue)
                {
                    throw new ArgumentOutOfRangeException(sizeParamName);
                }
                ptr = Mi.mi_umalloc_aligned((nuint)size, (nuint)alignment, &usable);
            }
            else
            {
                // Huge-singleton path for alignments > 64 KiB.
                nuint singletonReq = (nuint)size <= Mi.MI_SMALL_SIZE_MAX ? Mi.MI_SMALL_SIZE_MAX + 1 : (nuint)size;
                if (MimallocOsGoodAllocSize(singletonReq) > int.MaxValue)
                {
                    throw new ArgumentOutOfRangeException(sizeParamName);
                }
                ptr = Mi.mi_umalloc_aligned((nuint)size, (nuint)alignment, &usable);
            }

            if (ptr == GlobalMemoryManager.NullPtr)
            {
                throw new InvalidOperationException("Could not allocate memory");
            }
            Debug.Assert(((nuint)ptr & ((nuint)alignment - 1)) == 0);
            int length = usable > int.MaxValue ? int.MaxValue : (int)usable;
            return new FlowtideAllocatedMemory { ptr = ptr, length = length };
        }

        public static void Collect()
        {
            if (_useMimalloc)
            {
                // Overallocate a bunch of work items to try and hit all threads in the thread pool to run the collection.
                for (int i = 0; i < Environment.ProcessorCount * 8; i++)
                {
                    ThreadPool.QueueUserWorkItem<object?>((_) =>
                    {
                        MiMalloc.mi_collect(true);
                    }, default, false);
                }
            }
        }
    }
}
