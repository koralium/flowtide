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
using FlowtideDotNet.Storage.StateManager.Internal;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Persistence.Reservoir.Internal.DiskReader
{
    internal class LocalDiskReadManager : IDisposable
    {
        private readonly Dictionary<string, ILocalDiskFile> _fileReaders = new Dictionary<string, ILocalDiskFile>();
        private readonly IMemoryAllocator memoryAllocator;
        private readonly AlignedBufferPool _readBuffers;
        private object _lock = new object();
        private bool _disposed;

        public LocalDiskReadManager(IMemoryAllocator memoryAllocator)
        {
            this.memoryAllocator = memoryAllocator;
            _readBuffers = new AlignedBufferPool(memoryAllocator);
        }

        /// <summary>
        /// Test hook, runs right before a page is read.
        /// </summary>
        internal Action? ReadHookForTests { get; set; }

        internal AlignedBufferPool ReadBuffers => _readBuffers;

        /// <summary>
        /// Test hook, the reader other systems than Unix get.
        /// </summary>
        internal bool ManagedReaderForTests { get; set; }

        // How many files were opened with the managed reader
        internal int ManagedReadersForTests { get; private set; }

        private ILocalDiskFile GetOrCreateReader(string fileName)
        {
            lock (_lock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (!_fileReaders.TryGetValue(fileName, out var reader))
                {
                    if (Environment.OSVersion.Platform == PlatformID.Unix && !ManagedReaderForTests)
                    {
                        reader = new LocalDiskReaderUnix(fileName, 4096, memoryAllocator, this);
                        _fileReaders.Add(fileName, reader);
                        return reader;
                    }
                    else
                    {
                        reader = new LocalDiskReaderManaged(fileName, this);
                        ManagedReadersForTests++;
                        _fileReaders.Add(fileName, reader);
                    }
                    return reader;
                }
                return reader;
            }
        }

        public ValueTask<ReadOnlyMemory<byte>> Read(string fileName, long position, int length, uint crc32)
        {
            ILocalDiskFile reader = GetOrCreateReader(fileName);
            return reader.Read(position, length, crc32);
        }

        public ValueTask<T> Read<T>(string fileName, long position, int length, uint crc32, IStateSerializer<T> serializer) where T : ICacheObject
        {
            ILocalDiskFile reader = GetOrCreateReader(fileName);
            return reader.Read(position, length, crc32, serializer);
        }

        public Task Write(string fileName, PipeReader reader)
        {
            ILocalDiskFile file = GetOrCreateReader(fileName);
            return file.Write(reader);
        }

        public Task<PipeReader> ReadFile(string fileName, CancellationToken cancellationToken = default)
        {
            ILocalDiskFile file = GetOrCreateReader(fileName);
            return file.ReadFile(cancellationToken);
        }

        public void DropFile(string fileName)
        {
            lock (_lock)
            {
                if (_fileReaders.TryGetValue(fileName, out var reader))
                {
                    reader.Dispose();
                    _fileReaders.Remove(fileName);
                }
            }
        }

        /// <summary>
        /// Closes every file it has opened, an open handle keeps Windows from deleting the file.
        /// </summary>
        public void Dispose()
        {
            lock (_lock)
            {
                if (_disposed) return;
                foreach (var reader in _fileReaders.Values)
                {
                    reader.Dispose();
                }
                _fileReaders.Clear();
                _disposed = true;
            }
            _readBuffers.Dispose();
        }

    }
}
