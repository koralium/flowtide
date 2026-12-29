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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Serializers
{
    public class PrimitiveListValueContainerSerializer<T> : IBplusTreeValueSerializer<T, PrimitiveListValueContainer<T>>
        where T : unmanaged
    {
        private readonly IMemoryAllocator _memoryAllocator;

        public PrimitiveListValueContainerSerializer(IMemoryAllocator memoryAllocator)
        {
            _memoryAllocator = memoryAllocator;
        }

        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context)
        {
            return Task.CompletedTask;
        }

        public PrimitiveListValueContainer<T> CreateEmpty()
        {
            return new PrimitiveListValueContainer<T>(_memoryAllocator);
        }

        public PrimitiveListValueContainer<T> Deserialize(ref SequenceReader<byte> reader)
        {
            if (!reader.TryReadLittleEndian(out int count))
            {
                throw new InvalidOperationException("Failed to read count");
            }
            if (!reader.TryReadLittleEndian(out int length))
            {
                throw new InvalidOperationException("Failed to read length");
            }
            if (count < 0 || length < 0 || (long)length != (long)count * Unsafe.SizeOf<T>())
            {
                throw new InvalidOperationException($"Invalid primitive list header (count={count}, length={length}, elementSize={Unsafe.SizeOf<T>()}).");
            }
            if (length == 0)
            {
                return new PrimitiveListValueContainer<T>(_memoryAllocator);
            }
            if (length > reader.Remaining)
            {
                throw new InvalidOperationException($"Primitive list payload length {length} exceeds remaining {reader.Remaining} bytes.");
            }
            var nativeMemory = _memoryAllocator.AllocateMemory(length);
            try
            {
                if (!reader.TryCopyTo(nativeMemory.Span.Slice(0, length)))
                {
                    throw new InvalidOperationException("Failed to read bytes");
                }
                reader.Advance(length);
                return new PrimitiveListValueContainer<T>(nativeMemory, count, _memoryAllocator);
            }
            catch
            {
                _memoryAllocator.Free(ref nativeMemory);
                throw;
            }
        }

        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context)
        {
            return Task.CompletedTask;
        }

        public void Serialize(in IBufferWriter<byte> writer, in PrimitiveListValueContainer<T> values)
        {
            var dataSpan = values.Data.SlicedSpan;

            var headerInfo = writer.GetSpan(8);
            BinaryPrimitives.WriteInt32LittleEndian(headerInfo, values.Count);
            BinaryPrimitives.WriteInt32LittleEndian(headerInfo.Slice(4), dataSpan.Length);
            writer.Advance(8);
            writer.Write(dataSpan);
        }
    }
}
