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
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.FileCache.Internal.Unix
{
    internal class FileCacheUnixDirectWriter : IFileCacheWriter
    {
        private const int O_RDWR = 2;
        private const int O_DIRECT = 16384;
        private const int O_CREAT = 64;
        private const int S_IRUSR = 256;
        private const int S_IWUSR = 128;
        private const int EINTR = 4;
        private const int MaxPooledReadBuffers = 16;
        private const int ClosingBit = unchecked((int)0x8000_0000);

        private sealed class AlignedBufferPool
        {
            private readonly AlignedBuffer?[] _slots;

            public AlignedBufferPool() : this(MaxPooledReadBuffers)
            {
            }

            public AlignedBufferPool(int capacity)
            {
                _slots = new AlignedBuffer?[capacity];
            }

            public bool TryPop([MaybeNullWhen(false)] out AlignedBuffer buffer)
            {
                var slots = _slots;
                for (int i = 0; i < slots.Length; i++)
                {
                    if (Volatile.Read(ref slots[i]) != null)
                    {
                        var found = Interlocked.Exchange(ref slots[i], null);
                        if (found != null)
                        {
                            buffer = found;
                            return true;
                        }
                    }
                }
                buffer = null;
                return false;
            }

            public bool TryPush(AlignedBuffer buffer)
            {
                var slots = _slots;
                for (int i = 0; i < slots.Length; i++)
                {
                    if (Volatile.Read(ref slots[i]) == null &&
                        Interlocked.CompareExchange(ref slots[i], buffer, null) == null)
                    {
                        return true;
                    }
                }
                return false;
            }

            public int GetMaxSize()
            {
                int max = 0;
                var slots = _slots;
                for (int i = 0; i < slots.Length; i++)
                {
                    var buf = Volatile.Read(ref slots[i]);
                    if (buf != null && buf.Size > max)
                    {
                        max = buf.Size;
                    }
                }
                return max;
            }
        }

        private readonly int fileDescriptor;
        private readonly int alignment;
        private readonly AlignedBufferPool _readBuffers = new AlignedBufferPool(MaxPooledReadBuffers);
        private int _pooledReadBufferCount;
        // Low 31 bits hold active I/O count; sign bit marks close requested.
        private int _ioState;
        private int _fdClosed;
        private volatile bool disposedValue;
        private readonly object _disposeLock = new object();

        internal int ReadBufferSizeForTests => _readBuffers.GetMaxSize();

        [DllImport("libc", SetLastError = true)]
        private static extern int open([MarshalAs(UnmanagedType.LPStr)] string pathname, int flags, uint mode);

        [DllImport("libc", SetLastError = true)]
        private static extern int close(int fd);

        [DllImport("libc", SetLastError = true)]
        private static extern IntPtr pread(int fd, IntPtr buffer, IntPtr count, IntPtr offset);

        [DllImport("libc", SetLastError = true)]
        private static extern IntPtr pwrite(int fd, IntPtr buffer, IntPtr count, IntPtr offset);

        private static string GetErrorMessage(int errorCode)
        {
            return new System.ComponentModel.Win32Exception(errorCode).Message;
        }

        private void EnterIo()
        {
            while (true)
            {
                int current = Volatile.Read(ref _ioState);
                if ((current & ClosingBit) != 0)
                {
                    throw new ObjectDisposedException(nameof(FileCacheUnixDirectWriter));
                }
                if (Interlocked.CompareExchange(ref _ioState, current + 1, current) == current)
                {
                    return;
                }
            }
        }

        private void ExitIo()
        {
            int next = Interlocked.Decrement(ref _ioState);
            if (next == ClosingBit)
            {
                CloseFdOnce();
            }
        }

        private void CloseFdOnce()
        {
            if (Interlocked.Exchange(ref _fdClosed, 1) == 0 && fileDescriptor != -1)
            {
                close(fileDescriptor);
            }
        }


        public FileCacheUnixDirectWriter(string fileName, int sectorSize, FileCacheOptions fileCacheOptions)
        {
            this.alignment = sectorSize;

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

            this.fileDescriptor = open(fileName, O_RDWR | O_DIRECT | O_CREAT, S_IRUSR | S_IWUSR);
            if (this.fileDescriptor == -1)
            {
                int errorCode = Marshal.GetLastWin32Error();

                throw new InvalidOperationException($"Open failed with error code {errorCode}: {GetErrorMessage(errorCode)}");
            }
        }

        public unsafe void Write(long position, Memory<byte> data)
        {
            if (data.Length == 0)
            {
                return;
            }
            EnterIo();
            try
            {
                using var handle = data.Pin();
                byte* basePtr = (byte*)handle.Pointer;
                int totalWritten = 0;
                int remaining = data.Length;
                while (remaining > 0)
                {
                    IntPtr written = pwrite(fileDescriptor, (nint)(basePtr + totalWritten), (IntPtr)remaining, (IntPtr)(position + totalWritten));
                    long n = written.ToInt64();
                    if (n < 0)
                    {
                        int errorCode = Marshal.GetLastWin32Error();
                        if (errorCode == EINTR)
                        {
                            continue;
                        }
                        throw new InvalidOperationException($"Failed to write data. {errorCode}: {GetErrorMessage(errorCode)}");
                    }
                    if (n == 0)
                    {
                        throw new IOException("Short pwrite returned 0 bytes.");
                    }
                    totalWritten += (int)n;
                    remaining -= (int)n;
                }
            }
            finally
            {
                ExitIo();
            }
        }

        private AlignedBuffer RentAndReadAligned(long position, int length)
        {
            if (position % alignment != 0)
            {
                throw new ArgumentException("Offset must be aligned to block size.");
            }
            var alignedLength = (length + alignment - 1) / alignment * alignment;

            EnterIo();
            AlignedBuffer? buf = null;
            try
            {
                if (_readBuffers.TryPop(out var pooled))
                {
                    Interlocked.Decrement(ref _pooledReadBufferCount);
                    if (pooled.Size >= alignedLength)
                    {
                        buf = pooled;
                    }
                    else
                    {
                        ((IDisposable)pooled).Dispose();
                    }
                }
                buf ??= new AlignedBuffer(alignedLength, alignment);

                int totalRead = 0;
                while (totalRead < length)
                {
                    int toRead = alignedLength - totalRead;
                    IntPtr bytesRead = pread(fileDescriptor, buf.Buffer + totalRead, (IntPtr)toRead, (IntPtr)(position + totalRead));
                    long n = bytesRead.ToInt64();
                    if (n < 0)
                    {
                        int errorCode = Marshal.GetLastWin32Error();
                        if (errorCode == EINTR)
                        {
                            continue;
                        }
                        throw new InvalidOperationException($"Failed to read data. {errorCode}: {GetErrorMessage(errorCode)}");
                    }
                    if (n == 0)
                    {
                        throw new EndOfStreamException($"Unexpected EOF reading {length} bytes at offset {position} (read {totalRead}).");
                    }
                    totalRead += (int)n;
                    if (totalRead < length && (totalRead % alignment) != 0)
                    {
                        throw new IOException($"Unaligned partial O_DIRECT pread of {n} bytes at offset {position}.");
                    }
                }
                return buf;
            }
            catch
            {
                if (buf != null)
                {
                    ((IDisposable)buf).Dispose();
                }
                throw;
            }
            finally
            {
                ExitIo();
            }
        }

        private void ReturnReadBuffer(AlignedBuffer buf)
        {
            if (disposedValue || Interlocked.Increment(ref _pooledReadBufferCount) > MaxPooledReadBuffers)
            {
                if (!disposedValue)
                {
                    Interlocked.Decrement(ref _pooledReadBufferCount);
                }
                ((IDisposable)buf).Dispose();
                return;
            }
            if (!_readBuffers.TryPush(buf))
            {
                Interlocked.Decrement(ref _pooledReadBufferCount);
                ((IDisposable)buf).Dispose();
                return;
            }
            if (disposedValue)
            {
                DrainReadBuffers();
            }
        }

        private void DrainReadBuffers()
        {
            while (_readBuffers.TryPop(out var buf))
            {
                Interlocked.Decrement(ref _pooledReadBufferCount);
                ((IDisposable)buf).Dispose();
            }
        }

        public ReadOnlyMemory<byte> Read(long position, int length)
        {
            var buf = RentAndReadAligned(position, length);
            try
            {
                byte[] buffer = new byte[length];
                Marshal.Copy(buf.Buffer, buffer, 0, length);
                return buffer;
            }
            finally
            {
                ReturnReadBuffer(buf);
            }
        }

        public void Flush()
        {
            // Flush is not required in direct i/o
        }

        public void ClearTemporaryAllocations()
        {
            DrainReadBuffers();
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!disposedValue)
            {
                if (disposing)
                {
                    lock (_disposeLock)
                    {
                        if (!disposedValue)
                        {
                            disposedValue = true;
                            DrainReadBuffers();
                            int prev = Interlocked.Or(ref _ioState, ClosingBit);
                            if ((prev & ~ClosingBit) == 0)
                            {
                                CloseFdOnce();
                            }
                        }
                    }
                }
                else
                {
                    disposedValue = true;
                    DrainReadBuffers();
                    int prev = Interlocked.Or(ref _ioState, ClosingBit);
                    if ((prev & ~ClosingBit) == 0)
                    {
                        CloseFdOnce();
                    }
                }
            }
        }
        ~FileCacheUnixDirectWriter()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: false);
        }

        public void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }

        public T Read<T>(long position, int length, IStateSerializer<T> serializer) where T : ICacheObject
        {
            var buf = RentAndReadAligned(position, length);
            try
            {
                return serializer.Deserialize(new ReadOnlySequence<byte>(buf.Memory.Slice(0, length)), length);
            }
            finally
            {
                ReturnReadBuffer(buf);
            }
        }
    }
}
