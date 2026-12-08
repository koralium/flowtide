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
using System.Buffers;

namespace FlowtideDotNet.Storage.FileCache
{
    /// <summary>
    /// Handles reading and writing to a single segment file
    /// </summary>
    internal class FileCacheSegmentWriter : IFileCacheWriter
    {
        private FileStream fileStream;
        private bool disposedValue;

        public FileCacheSegmentWriter(string fileName, FileCacheOptions fileCacheOptions)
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

            fileStream = new FileStream(fileName, FileMode.Create, FileAccess.ReadWrite, fileCacheOptions.FileShare, 0, FileOptions.DeleteOnClose | FileOptions.RandomAccess);
        }

        // Read through the open handle, the file is DeleteOnClose
        internal long FileLengthForTests => RandomAccess.GetLength(fileStream.SafeFileHandle);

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
