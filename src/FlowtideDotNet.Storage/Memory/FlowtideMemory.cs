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

using System.Diagnostics;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Memory
{
    [StructLayout(LayoutKind.Explicit, Size = HeaderSize)]
    internal struct FlowtideSlabHeader
    {
        public const int HeaderSize = 64;

        [FieldOffset(0)]
        public int RefCount;

        [FieldOffset(4)]
        public int AllocatedBytes;
    }

    /// <summary>
    /// Refcounted native slab for carving 64-byte-aligned <see cref="FlowtideMemory"/> slices.
    /// </summary>
    public readonly unsafe struct FlowtideMemorySlab
    {
        internal readonly FlowtideSlabHeader* Header;
        public readonly int BodyLength;

        internal FlowtideMemorySlab(FlowtideSlabHeader* header, int bodyLength)
        {
            Header = header;
            BodyLength = bodyLength;
        }

        public bool IsNull => Header == null;

        public Span<byte> DataSpan => Header == null ? Span<byte>.Empty : new Span<byte>((byte*)Header + FlowtideSlabHeader.HeaderSize, BodyLength);

        /// <summary>
        /// Carves a 64-byte-aligned slice out of this slab. Caller must hold an active slab reference.
        /// </summary>
        public FlowtideMemory CreateSlice(int offset, int length)
        {
            if (Header == null)
            {
                throw new ObjectDisposedException(nameof(FlowtideMemorySlab));
            }
            if (offset < 0 || (offset & (IMemoryAllocator.FlowtideMemoryAlignment - 1)) != 0)
            {
                throw new ArgumentOutOfRangeException(nameof(offset));
            }
            if (length < 0 || offset > BodyLength - length)
            {
                throw new ArgumentOutOfRangeException(nameof(length));
            }
            if (Interlocked.Increment(ref Header->RefCount) <= 1)
            {
                throw new ObjectDisposedException(nameof(FlowtideMemorySlab));
            }
            int slabOffset = FlowtideSlabHeader.HeaderSize + offset;
            return new FlowtideMemory((byte*)Header + slabOffset, length, slabOffset);
        }
    }

    /// <summary>
    /// A 64-byte-aligned block of unmanaged memory, standalone or carved from a refcounted slab.
    /// </summary>
    public readonly unsafe struct FlowtideMemory
    {
        /// <summary>
        /// The raw pointer to the start of the block.
        /// </summary>
        public readonly void* Pointer;

        /// <summary>
        /// The allocated size, can be larger than requested.
        /// </summary>
        public readonly int Length;

        /// <summary>
        /// Zero for standalone blocks; byte offset from the owning slab header for slab slices.
        /// </summary>
        internal readonly int SlabOffset;

        internal FlowtideMemory(void* ptr, int length)
        {
            Pointer = ptr;
            Length = length;
            SlabOffset = 0;
        }

        internal FlowtideMemory(void* ptr, int length, int slabOffset)
        {
            Pointer = ptr;
            Length = length;
            SlabOffset = slabOffset;
        }

        /// <summary>
        /// True when no memory is attached.
        /// </summary>
        public bool IsNull => Pointer == null;

        /// <summary>
        /// A span over the whole block.
        /// </summary>
        public Span<byte> Span => new Span<byte>(Pointer, Length);
    }
}
