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

using FlowtideDotNet.Storage.StateManager.Internal;
using System.Buffers;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Persistence.Reservoir.Internal.DiskReader
{
    /// <summary>
    /// Managed reader of local disk items
    /// Used to fetch pages from offsets
    /// </summary>
    internal class LocalDiskReaderManaged : ILocalDiskFile
    {
        private readonly string fileName;
        private readonly FileStream fileStream;
        private SemaphoreSlim semaphoreSlim;
        private bool disposedValue;
        private readonly Microsoft.Win32.SafeHandles.SafeFileHandle _handle;
        private readonly LocalDiskReadManager? _owner;
        // One for the owner, one per read in flight
        private int _rents = 1;

        public LocalDiskReaderManaged(string fileName, LocalDiskReadManager? owner = null)
        {
            _owner = owner;
            this.fileName = fileName;
            fileStream = new FileStream(fileName, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.ReadWrite | FileShare.Delete, 4096, FileOptions.RandomAccess | FileOptions.Asynchronous);
            semaphoreSlim = new SemaphoreSlim(1, 1);
            _handle = fileStream.SafeFileHandle;
        }

        public async ValueTask<ReadOnlyMemory<byte>> Read(long position, int length, uint crc32)
        {
            var bytes = new byte[length];
            await ReadAt(bytes, position);
            CrcUtils.CheckCrc32(bytes, crc32);
            return bytes;
        }

        public async ValueTask<T> Read<T>(long position, int length, uint crc32, IStateSerializer<T> serializer) where T : ICacheObject
        {
            // A buffer per read, so reads of one file run side by side
            var buffer = ArrayPool<byte>.Shared.Rent(length);
            try
            {
                var slice = buffer.AsMemory(0, length);
                await ReadAt(slice, position);
                CrcUtils.CheckCrc32(slice.Span, crc32);
                return serializer.Deserialize(new ReadOnlySequence<byte>(slice), length);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }

        // Reads at a position of its own, the stream's position is not used
        private async ValueTask ReadAt(Memory<byte> destination, long position)
        {
            // Held for the whole read: a dispose closes the file after it
            if (!TryRent())
            {
                throw new ObjectDisposedException(nameof(LocalDiskReaderManaged));
            }
            try
            {
                var hook = _owner?.ReadHookForTests;
                if (hook != null)
                {
                    // Off the caller's thread, a test may hold the read here
                    await Task.Run(hook);
                }
                int read = 0;
                while (read < destination.Length)
                {
                    int count = await RandomAccess.ReadAsync(_handle, destination.Slice(read), position + read);
                    if (count == 0)
                    {
                        throw new EndOfStreamException($"File '{fileName}' ends before position {position + destination.Length}.");
                    }
                    read += count;
                }
            }
            finally
            {
                Return();
            }
        }

        private bool TryRent()
        {
            int current = Volatile.Read(ref _rents);
            while (true)
            {
                if (current == 0)
                {
                    return false;
                }
                int old = Interlocked.CompareExchange(ref _rents, current + 1, current);
                if (old == current)
                {
                    return true;
                }
                current = old;
            }
        }

        private void Return()
        {
            // The stream also disposes the handle's thread pool binding on Windows
            if (Interlocked.Decrement(ref _rents) == 0)
            {
                fileStream.Dispose();
            }
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!disposedValue)
            {
                // First, so a failed close is not tried again
                disposedValue = true;
                if (disposing)
                {
                    semaphoreSlim.Wait();
                    try
                    {
                        Return();
                    }
                    finally
                    {
                        semaphoreSlim.Release();
                    }
                }
            }
        }

        public void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }

        public async Task Write(PipeReader reader)
        {
            await semaphoreSlim.WaitAsync();
            try
            {
                fileStream.Seek(0, SeekOrigin.Begin);
                await reader.CopyToAsync(fileStream);
                // A file written again shorter keeps no old tail
                fileStream.SetLength(fileStream.Position);
                await fileStream.FlushAsync();
                reader.Complete();
            }
            finally
            {
                semaphoreSlim.Release();
            }
        }

        public Task<PipeReader> ReadFile(CancellationToken cancellationToken = default)
        {
            return Task.FromResult(PipeReader.Create(new FileStream(fileName, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete, 4096)));
        }
    }
}
