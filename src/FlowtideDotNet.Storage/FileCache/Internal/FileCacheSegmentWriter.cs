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

using FlowtideDotNet.Storage.FileCache.Internal;
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.Win32.SafeHandles;
using System.Buffers;

namespace FlowtideDotNet.Storage.FileCache
{
    /// <summary>
    /// Handles reading and writing to a single segment file
    /// </summary>
    internal class FileCacheSegmentWriter : IFileCacheWriter
    {
        private readonly FileStream fileStream;
        private readonly SafeFileHandle? _overlappedReadHandle;
        private bool disposedValue;

        public FileCacheSegmentWriter(string fileName, FileCacheOptions fileCacheOptions)
            : this(fileName, fileCacheOptions, enableOverlappedReads: false)
        {
        }

        internal FileCacheSegmentWriter(string fileName, FileCacheOptions fileCacheOptions, bool enableOverlappedReads)
        {
            var directoryName = Path.GetDirectoryName(fileName);
            if (directoryName != null && !Directory.Exists(directoryName))
            {
                Directory.CreateDirectory(directoryName);
            }

            // Check if the file already exists, if so delete it
            if (File.Exists(fileName))
            {
                try
                {
                    File.Delete(fileName);
                }
                catch
                {
                    File.Delete(fileName);
                }
            }

            bool useOverlappedReadHandle = enableOverlappedReads && OperatingSystem.IsWindows();
            var share = useOverlappedReadHandle
                ? (fileCacheOptions.FileShare | FileShare.Read | FileShare.Delete)
                : fileCacheOptions.FileShare;

            fileStream = new FileStream(fileName, FileMode.Create, FileAccess.ReadWrite, share, 0, FileOptions.DeleteOnClose | FileOptions.RandomAccess);
            if (useOverlappedReadHandle)
            {
                try
                {
                    _overlappedReadHandle = File.OpenHandle(
                        fileName,
                        FileMode.Open,
                        FileAccess.Read,
                        FileShare.ReadWrite | FileShare.Delete,
                        FileOptions.Asynchronous | FileOptions.RandomAccess);
                }
                catch
                {
                    fileStream.Dispose();
                    throw;
                }
            }
        }

        // Read through the open handle, the file is DeleteOnClose
        internal long FileLengthForTests => RandomAccess.GetLength(fileStream.SafeFileHandle);

        internal bool SupportsAsyncOverlappedReads => _overlappedReadHandle != null;

        internal bool HasAsyncOverlappedHandleForTests => _overlappedReadHandle?.IsAsync == true;

        public void Write(long position, Memory<byte> data)
        {
            RandomAccess.Write(fileStream.SafeFileHandle, data.Span, position);
        }

        public void ReadInto(long position, Span<byte> destination)
        {
            int length = destination.Length;
            int totalRead = 0;
            while (totalRead < length)
            {
                int n = RandomAccess.Read(fileStream.SafeFileHandle, destination.Slice(totalRead), position + totalRead);
                if (n == 0)
                {
                    throw new EndOfStreamException();
                }
                totalRead += n;
            }
        }

        internal async ValueTask ReadIntoAsync(long position, Memory<byte> destination)
        {
            var handle = _overlappedReadHandle ?? fileStream.SafeFileHandle;
            int length = destination.Length;
            int totalRead = 0;
            while (totalRead < length)
            {
                int n = await RandomAccess.ReadAsync(handle, destination.Slice(totalRead), position + totalRead).ConfigureAwait(false);
                if (n == 0)
                {
                    throw new EndOfStreamException();
                }
                totalRead += n;
            }
        }

        internal async ValueTask<T> ReadAsync<T>(long position, int length, IStateSerializer<T> serializer)
            where T : ICacheObject
        {
            var handle = _overlappedReadHandle ?? fileStream.SafeFileHandle;
            var rented = ArrayPool<byte>.Shared.Rent(length);
            try
            {
                int totalRead = 0;
                while (totalRead < length)
                {
                    int n = await RandomAccess.ReadAsync(handle, rented.AsMemory(totalRead, length - totalRead), position + totalRead).ConfigureAwait(false);
                    if (n == 0)
                    {
                        throw new EndOfStreamException();
                    }
                    totalRead += n;
                }
                return serializer.Deserialize(new ReadOnlySequence<byte>(rented, 0, length), length);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }

        public T Read<T>(long position, int length, IStateSerializer<T> serializer)
            where T : ICacheObject
        {
            var rented = ArrayPool<byte>.Shared.Rent(length);
            try
            {
                ReadInto(position, rented.AsSpan(0, length));
                return serializer.Deserialize(new ReadOnlySequence<byte>(rented, 0, length), length);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }

        public ReadOnlyMemory<byte> Read(long position, int length)
        {
            var bytes = new byte[length];
            ReadInto(position, bytes.AsSpan());
            return bytes;
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!disposedValue)
            {
                if (disposing)
                {
                    _overlappedReadHandle?.Dispose();
                    fileStream.Dispose();
                }

                disposedValue = true;
            }
        }

        public void Flush()
        {
            fileStream.Flush(true);
            PosixUnix.SetAdvice(fileStream.SafeFileHandle, 0, 0, PosixUnix.FileAdvice.POSIX_FADV_DONTNEED);
        }

        public void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }

        public void ClearTemporaryAllocations()
        {
            // No extra cleanup required
        }
    }
}
