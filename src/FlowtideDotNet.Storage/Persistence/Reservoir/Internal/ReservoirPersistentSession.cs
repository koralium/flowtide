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

using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager.Internal;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;

namespace FlowtideDotNet.Storage.Persistence.Reservoir.Internal
{
    internal class ReservoirPersistentSession : IPersistentStorageSession
    {
        private readonly int _maxFileSize;
        private BlobFileWriter _fileWriter;

        private readonly object _lock = new object();
        private readonly object _writeLock = new object();
        private readonly ReservoirPersistentStorage _persistentStorage;
        private readonly IMemoryAllocator _memoryAllocator;
        private readonly HashSet<long> _deletedPages;
        private bool _disposed;

        public ReservoirPersistentSession(
            ReservoirPersistentStorage persistentStorage, 
            IMemoryAllocator memoryAllocator,
            int maxFileSize)
        {
            _maxFileSize = maxFileSize;
            this._persistentStorage = persistentStorage;
            this._memoryAllocator = memoryAllocator;
            _deletedPages = new HashSet<long>();
            SetupFileWriter();
        }

        /// <summary>
        /// Reads lock against the temporary locations, writers are serialized by the caller.
        /// </summary>
        public bool SupportsConcurrentReads => true;

        /// <summary>
        /// Runs right before the file writer is finished, so a test can hold the roll open.
        /// </summary>
        internal Action? FileRollHookForTests { get; set; }

        /// <summary>
        /// Runs right before a rolled file is summed, so a test can hold the checksum open.
        /// </summary>
        internal Action? FileChecksumHookForTests { get; set; }

        [MemberNotNull(nameof(_fileWriter))]
        private void SetupFileWriter()
        {
            _fileWriter = new BlobFileWriter(OnFileWritten, MemoryPool<byte>.Shared, _memoryAllocator);
        }

        private void OnFileWritten(PagesFile pagesFile)
        {
            lock (_lock)
            {
                for (int i = 0; i < pagesFile.PageIds.Count; i++)
                {
                    long pageId = pagesFile.PageIds[i];
                    _persistentStorage.RemoveTemporaryLocation(pageId);
                }
            }
        }

        public async Task Commit()
        {
            if (_fileWriter.PageIds.Count > 0)
            {
                // Send non full file to persistent storage, this allows for writing multiple files in a checkpoint
                // and then merging them together before writing to disk
                // Given away first: the storage owns it however the call ends
                var handed = _fileWriter;
                SetupFileWriter();
                await _persistentStorage.AddNonCompletedBlobFile(handed);
            }
            lock (_lock)
            {
                // Send the deleted pages
                if (_deletedPages.Count > 0)
                {
                    _persistentStorage.DeletePages(_deletedPages);
                    // Cleared deleted set allows subsequent reads after recreation.
                    _deletedPages.Clear();
                }
            }
        }

        public Task Delete(long key)
        {
            // Deletes are added to a local set, and will be passed on commit.
            // This is to ensure that only deletes for the current checkpoint are passed.
            lock (_lock)
            {
                // Remove from temporary written since its no longer active
                if (_persistentStorage.TemporaryLocationExists(key))
                {
                    _persistentStorage.RemoveTemporaryLocation(key);
                }
                _deletedPages.Add(key);
            }
            return Task.CompletedTask;
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }
            _disposed = true;
            // Deregister first, the storage keeps sessions alive for restore otherwise.
            _persistentStorage.RemoveSession(this);
            // A write in flight, its roll checksum included, still reads the writer's buffers.
            lock (_writeLock)
            {
                lock (_lock)
                {
                    _fileWriter.Return(); // Return the file which will dispose it if the counter is 0
                }
            }
        }

        public ValueTask<T> Read<T>(long key, IStateSerializer<T> stateSerializer) where T : ICacheObject
        {
            lock (_lock)
            {
                if (_deletedPages.Contains(key))
                {
                    throw new FlowtidePersistentStorageException($"Key {key} not found in persistent storage.");
                }
                if (_persistentStorage.TryGetTemporaryLocation(key, out var location) && location.file.TryRent())
                {
                    try
                    {
                        var result = stateSerializer.Deserialize(location.data, (int)location.data.Length);
                        return ValueTask.FromResult(result);
                    }
                    finally
                    {
                        location.file.Return();
                    }
                }
            }

            return _persistentStorage.ReadAsync(key, stateSerializer);
        }

        public ValueTask<ReadOnlyMemory<byte>> Read(long key)
        {
            lock (_lock)
            {
                if (_deletedPages.Contains(key))
                {
                    throw new FlowtidePersistentStorageException($"Key {key} not found in persistent storage.");
                }
                if (_persistentStorage.TryGetTemporaryLocation(key, out var location) && location.file.TryRent())
                {
                    try
                    {
                        // Copy temporary bytes to caller owned independent buffer.
                        var buffer = new byte[location.data.Length];
                        location.data.CopyTo(buffer);
                        return ValueTask.FromResult((ReadOnlyMemory<byte>)buffer);
                    }
                    finally
                    {
                        location.file.Return();
                    }
                }
            }

            // Fetch from storage if not found in temporary locations
            return Read_Slow(key);
        }

        private async ValueTask<ReadOnlyMemory<byte>> Read_Slow(long key)
        {
            var result = await _persistentStorage.ReadAsync(key);

            if (result.IsSingleSegment)
            {
                var start = result.Start;
                if (result.TryGet(ref start, out var value))
                {
                    return value;
                }
            }

            var buffer = new byte[result.Length];
            result.CopyTo(buffer);
            return buffer;
        }

        public async Task Write(long key, SerializableObject value)
        {
            BlobFileWriter? finished = null;
            lock (_writeLock)
            {
                var fileWriter = _fileWriter;
                var sequence = fileWriter.Write(key, value, out var crc32);
                var roll = false;
                lock (_lock)
                {
                    // If the page is in deleted pages, remove it from the set
                    // Since it has been written again
                    if (_deletedPages.Contains(key))
                    {
                        _deletedPages.Remove(key);
                    }
                    if (_persistentStorage.TemporaryLocationExists(key))
                    {
                        throw new FlowtidePersistentStorageException($"Key '{key}' has already been written.");
                    }
                    // Add info to lookup so reads can find the written data before its flushed to storage
                    _persistentStorage.AddTemporaryLocation(key, new PageWriteLocation() { data = sequence, file = fileWriter, crc32 = crc32 });

                    if (fileWriter.WrittenLength >= _maxFileSize)
                    {
                        FileRollHookForTests?.Invoke();
                        fileWriter.ChecksumHookForTests = FileChecksumHookForTests;
                        // The layout shifts the segment indices a concurrent read measures its bytes with, so it stays under the lock.
                        fileWriter.FinishLayout();
                        roll = true;
                    }
                }
                if (roll)
                {
                    // The bytes are final, reads go on while the file is summed.
                    fileWriter.ComputeChecksum();
                    lock (_lock)
                    {
                        // Swapped once summed, a failure before this leaves the writer to Reset.
                        finished = fileWriter;
                        SetupFileWriter();
                    }
                }
            }

            if (finished != null)
            {
                await _persistentStorage.AddCompleteBlobFile(finished);
            }
        }

        /// <summary>
        /// This method is used for testing only
        /// </summary>
        /// <returns></returns>
        internal async Task SendBlobFile_Testing()
        {
            BlobFileWriter finished;
            lock (_writeLock)
            {
                lock (_lock)
                {
                    _fileWriter.Finish();
                    finished = _fileWriter;
                    SetupFileWriter();
                }
            }
            await _persistentStorage.AddCompleteBlobFile(finished);
        }

        public void Reset()
        {
            // The write lock first, a roll may be summing the writer outside the inner lock.
            lock (_writeLock)
            {
                lock (_lock)
                {
                    // Purge uncommitted temporary locations before returning file writer.
                    var pageIds = _fileWriter.PageIds;
                    for (int i = 0; i < pageIds.Count; i++)
                    {
                        _persistentStorage.RemoveTemporaryLocation(pageIds[i]);
                    }
                    _deletedPages.Clear();
                    _fileWriter.Return();
                    SetupFileWriter();
                }
            }
        }
    }
}
