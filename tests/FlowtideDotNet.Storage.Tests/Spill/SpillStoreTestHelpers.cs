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
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using System.Buffers;
using System.Buffers.Binary;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    internal sealed class SpillTestPayload : ICacheObject
    {
        public byte[] Data { get; }
        public SpillTestPayload(byte[] data) => Data = data;
        public int RentCount => 1;
        public bool RemovedFromCache { get; set; }
        public void Dispose() { }
        public void Rent(int count) { }
        public bool TryRent() => true;
        public bool TryReclaimForEviction() => true;
        public void Return() { }
        public void EnterWriteLock() { }
        public void ExitWriteLock() { }
    }

    internal sealed class SpillTestPayloadSerializer : IStateSerializer<SpillTestPayload>
    {
        public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
        public void ClearTemporaryAllocations() { }
        public void Dispose() { }
        public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;

        public SpillTestPayload Deserialize(ReadOnlySequence<byte> bytes, int length)
        {
            var arr = new byte[length];
            bytes.Slice(0, length).CopyTo(arr);
            return new SpillTestPayload(arr);
        }

        public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);

        public void Serialize(in IBufferWriter<byte> bufferWriter, in SpillTestPayload value)
        {
            if (value.Data.Length > 0)
            {
                var span = bufferWriter.GetSpan(value.Data.Length);
                value.Data.AsSpan().CopyTo(span);
                bufferWriter.Advance(value.Data.Length);
            }
        }

        public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(bufferWriter, (SpillTestPayload)value);
    }

    internal static class SpillStoreTestHelpers
    {
        public static byte[] MakePattern(int length, byte seed, int multiplier = 31)
        {
            var data = new byte[length];
            for (int i = 0; i < length; i++)
            {
                data[i] = (byte)((i * multiplier + seed) & 0xFF);
            }
            return data;
        }

        public static byte[] MakeKeyStampedPayload(long key, long version, int len)
        {
            var buf = new byte[len];
            BinaryPrimitives.WriteInt64LittleEndian(buf.AsSpan(0, 8), key);
            BinaryPrimitives.WriteInt64LittleEndian(buf.AsSpan(8, 8), version);
            byte fill = (byte)((key * 31 + version * 17) & 0xFF);
            buf.AsSpan(16).Fill(fill);
            return buf;
        }

        public static void AssertKeyStampedPayload(long expectedKey, byte[] data)
        {
            Assert.True(data.Length >= 16);
            long actualKey = BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(0, 8));
            long actualVer = BinaryPrimitives.ReadInt64LittleEndian(data.AsSpan(8, 8));
            Assert.Equal(expectedKey, actualKey);
            byte expectedFill = (byte)((actualKey * 31 + actualVer * 17) & 0xFF);
            Assert.Equal(expectedFill, data[16]);
            Assert.Equal(expectedFill, data[data.Length - 1]);
        }

        public static void WriteFrame(SpillTreeHandle handle, long key, int frameBytes, SpillTestPayloadSerializer serializer)
        {
            int payloadLen = frameBytes - SpillLayout.RecordHeaderSize;
            Assert.Equal(frameBytes, SpillLayout.ComputeRecordFrameBytes(payloadLen));
            handle.Write(key, 1, new SerializableObject(new SpillTestPayload(new byte[payloadLen]), serializer));
        }
    }

    internal sealed class InterceptingRawFileTransport : IRawFileTransport
    {
        private readonly IRawFileTransport _inner;
        public Action<long>? BeforeSetLengthHook { get; set; }
        public Action<long>? BeforeReadHook { get; set; }

        public InterceptingRawFileTransport(IRawFileTransport inner) => _inner = inner;

        public int Alignment => _inner.Alignment;
        public long Length => _inner.Length;
        public bool RequiresAlignedTransfers => _inner.RequiresAlignedTransfers;
        public bool SupportsOverlappedAsyncReads => _inner.SupportsOverlappedAsyncReads;
        public bool SupportsOverlappedAsyncWrites => _inner.SupportsOverlappedAsyncWrites;
        public bool IsRetired => _inner.IsRetired;
        public int ReadAt(long offset, Span<byte> destination)
        {
            BeforeReadHook?.Invoke(offset);
            return _inner.ReadAt(offset, destination);
        }
        public int WriteAt(long offset, ReadOnlySpan<byte> source) => _inner.WriteAt(offset, source);
        public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            BeforeReadHook?.Invoke(offset);
            return _inner.ReadAtAsync(offset, destination, cancellationToken);
        }
        public ValueTask<int> WriteAtAsync(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default) => _inner.WriteAtAsync(offset, source, cancellationToken);
        public void SetLength(long length)
        {
            BeforeSetLengthHook?.Invoke(length);
            _inner.SetLength(length);
        }
        public void EnterTransfer() => _inner.EnterTransfer();
        public void ExitTransfer() => _inner.ExitTransfer();
        public int ReadAtInTransfer(long offset, Span<byte> destination)
        {
            BeforeReadHook?.Invoke(offset);
            return _inner.ReadAtInTransfer(offset, destination);
        }
        public int WriteAtInTransfer(long offset, ReadOnlySpan<byte> source) => _inner.WriteAtInTransfer(offset, source);
        public ValueTask<int> ReadAtAsyncInTransfer(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            BeforeReadHook?.Invoke(offset);
            return _inner.ReadAtAsyncInTransfer(offset, destination, cancellationToken);
        }
        public ValueTask<int> WriteAtAsyncInTransfer(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default) => _inner.WriteAtAsyncInTransfer(offset, source, cancellationToken);
        public void BeginRetire() => _inner.BeginRetire();
        public void Dispose() => _inner.Dispose();
    }

    internal sealed class ThrowOnSizeAllocator : IMemoryAllocator
    {
        private readonly IMemoryAllocator _inner;
        private readonly string _errorMessage;
        public int? ThrowOnSize { get; set; }

        public ThrowOnSizeAllocator(IMemoryAllocator inner, string errorMessage = "Injected allocation failure.")
        {
            _inner = inner;
            _errorMessage = errorMessage;
        }

        public IMemoryOwner<byte> Allocate(int size, int alignment)
        {
            if (size == ThrowOnSize)
            {
                throw new InvalidOperationException(_errorMessage);
            }
            return _inner.Allocate(size, alignment);
        }

        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
        public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
        public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);
    }

    internal sealed class GatedMetadataAllocator : IMemoryAllocator, IDisposable
    {
        private readonly IMemoryAllocator _inner;
        private int _gated;
        public readonly ManualResetEventSlim Entered = new(false);
        public readonly ManualResetEventSlim Release = new(false);
        public bool Arm;

        public GatedMetadataAllocator(IMemoryAllocator inner) => _inner = inner;

        public FlowtideMemory AllocateMemory(int size)
        {
            if (Arm && size == 4096 && Interlocked.Exchange(ref _gated, 1) == 0)
            {
                Entered.Set();
                if (!Release.Wait(TimeSpan.FromSeconds(20)))
                {
                    throw new TimeoutException("Metadata table-allocation gate timed out.");
                }
            }
            return _inner.AllocateMemory(size);
        }

        public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
        public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
        public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);

        public void Dispose()
        {
            Entered.Dispose();
            Release.Dispose();
        }
    }

    internal sealed class RecordingFaultStateClient : StateClient
    {
        private Exception? _fault;
        internal Exception? LastMarkedFailure;
        public override long MetadataId => 2;
        internal override bool HasCommitFault => Volatile.Read(ref _fault) != null;
        internal override Exception? CommitFault => Volatile.Read(ref _fault);

        internal override void MarkCommitFault(Exception error)
        {
            Volatile.Write(ref LastMarkedFailure, error);
            Interlocked.CompareExchange(ref _fault, error, null);
        }

        internal override void ClearCommitFault() => Volatile.Write(ref _fault, null);
        public override ValueTask Reset(bool clearMetadata) => ValueTask.CompletedTask;
        public override void Dispose() { }
    }
}
