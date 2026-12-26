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
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal.DiskReader;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalCache;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.IO.Hashing;
using System.IO.Pipelines;
using System.Text.Json;

namespace FlowtideDotNet.Storage.Persistence.Reservoir.Internal
{
    public class ReservoirPersistentStorage : IPersistentStorage
    {
        private readonly int _maxFileSize;
        private IReservoirStorageProvider _fileProvider;
        private readonly MemoryPool<byte> _memoryPool;
        private IMemoryAllocator? _memoryAllocator;
        private readonly ReservoirStorageOptions _blobStorageOptions;
        private MergedBlobFileWriter? _mergedBlobFileWriter;
        private CheckpointHandler? _checkpointHandler;
        private ReservoirPersistentSession? _adminSession;
        private SemaphoreSlim _mergedBlobLock = new SemaphoreSlim(1);
        private List<ReservoirPersistentSession> _sessions = new List<ReservoirPersistentSession>();
        private object _sessionsLock = new object();
        private Meter? _meter;
        private ILoggerFactory _loggerFactory;


        private int _numberOfWrittenFiles;
        private bool _takingCheckpoint = false;
        // Held by a checkpoint and by a file hand-over
        private SemaphoreSlim _fileHandoverLock = new SemaphoreSlim(1, 1);
        private string? _streamVersion;
        private string? _streamName;
        private ReservoirStreamsMetadata? _storageMetadata;
        /// <summary>
        /// Temporary location of written pages from sessions
        /// This must be on this level and not on the individual sessions to allow compaction
        /// to check if a page has already been written (in combination with actual physical location lookup).
        /// </summary>
        private ConcurrentDictionary<long, PageWriteLocation> _temporaryPageLocations = new ConcurrentDictionary<long, PageWriteLocation>();

        private readonly IReservoirStorageProvider _rawFileProvider;
        private readonly IReservoirStorageProvider? _rawCacheProvider;
        internal LocalCacheProvider? CacheProvider { get; }
        internal IReservoirStorageProvider FileProvider => _fileProvider;

        internal bool UsesStorageProvider(IReservoirStorageProvider provider)
        {
            return ReferenceEquals(_fileProvider, provider)
                || ReferenceEquals(_rawFileProvider, provider)
                || ReferenceEquals(_rawCacheProvider, provider);
        }

        public bool SupportsDistributedCheckpoints => _fileProvider.SupportsFileListing;

        // True when the files are gone once the storage is closed
        internal bool IsTemporary { get; }

        public ReservoirPersistentStorage(ReservoirBuilder reservoirBuilder)
            : this(reservoirBuilder.Build())
        {
            
        }

        public ReservoirPersistentStorage(ReservoirStorageOptions blobStorageOptions)
        {
            if (blobStorageOptions.FileProvider == null)
            {
                throw new ArgumentNullException(nameof(blobStorageOptions.FileProvider), "FileProvider must be provided in BlobStorageOptions.");
            }
            this._rawFileProvider = blobStorageOptions.FileProvider;
            this._rawCacheProvider = blobStorageOptions.CacheProvider;
            this._fileProvider = blobStorageOptions.FileProvider;
            IsTemporary = blobStorageOptions.FileProvider is TemporaryDisk.TemporaryDiskProvider;
            _loggerFactory = NullLoggerFactory.Instance;

            // If the user provided a cache provider, we add the local cache provider
            if (blobStorageOptions.CacheProvider != null)
            {
                var cacheProvider = new LocalCacheProvider(
                    this, 
                    blobStorageOptions.CacheProvider, 
                    blobStorageOptions.FileProvider, 
                    blobStorageOptions.MaxCacheSizeBytes);

                _fileProvider = cacheProvider;
                CacheProvider = cacheProvider;
            }

            this._memoryPool = blobStorageOptions.MemoryPool;
            this._maxFileSize = blobStorageOptions.MaxFileSize;
            this._blobStorageOptions = blobStorageOptions;
        }

        public long CurrentVersion
        {
            get
            {
                Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before fetching current version");
                return _checkpointHandler.CheckpointVersion;
            }
        }

        internal bool TryGetTemporaryLocation(long pageId, out PageWriteLocation location)
        {
            return _temporaryPageLocations.TryGetValue(pageId, out location);
        }

        internal void RemoveTemporaryLocation(long pageId)
        {
            _temporaryPageLocations.TryRemove(pageId, out _);
        }

        internal bool TemporaryLocationExists(long pageId)
        {
            return _temporaryPageLocations.ContainsKey(pageId);
        }

        internal void AddTemporaryLocation(long pageId, PageWriteLocation pageWriteLocation)
        {
            _temporaryPageLocations[pageId] = pageWriteLocation;
        }

        internal async Task AddNonCompletedBlobFile(BlobFileWriter blobFileWriter)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before adding blob files");
            Debug.Assert(_mergedBlobFileWriter != null, "Merged blob file writer must be initialized before adding blob files");
            Debug.Assert(_memoryAllocator != null, "Memory allocator must be initialized before adding blob files");

            await _mergedBlobLock.WaitAsync();
            try
            {
                // Under the lock: no checkpoint scope runs between check and merge
                if (Volatile.Read(ref _takingCheckpoint))
                {
                    // The session gave it away, it is kept for its reads
                    Reject(blobFileWriter);
                    throw new InvalidOperationException("Cannot add blob file while taking checkpoint. This is to ensure that all data that is added during checkpointing is included in the checkpoint");
                }
                try
                {
                    _mergedBlobFileWriter.AddBlobFile(blobFileWriter);
                }
                catch
                {
                    // One owner: the merged file may have taken it already
                    if (!_mergedBlobFileWriter.Holds(blobFileWriter))
                    {
                        Reject(blobFileWriter);
                    }
                    throw;
                }

                if (_mergedBlobFileWriter.WrittenData.Length >= _maxFileSize)
                {
                    // Finish the file writer, this adds the page ids and offsets
                    var full = RollMergedFile();

                    // Send the file to checkpoint handler
                    Interlocked.Increment(ref _numberOfWrittenFiles);
                    await Enqueue(full);
                }
            }
            finally
            {
                // A rejected file must not hold up the next commit
                _mergedBlobLock.Release();
            }
        }

        // Files the write queue refused, readable until the storage lets go
        private readonly List<PagesFile> _rejectedFiles = new List<PagesFile>();

        private async Task Enqueue(PagesFile file)
        {
            try
            {
                await _checkpointHandler!.EnqueueFileAsync(file);
            }
            catch
            {
                Reject(file);
                throw;
            }
        }

        // Swaps in an empty merged file and finishes the full one
        private MergedBlobFileWriter RollMergedFile()
        {
            Debug.Assert(_mergedBlobFileWriter != null);
            Debug.Assert(_memoryAllocator != null);
            // Made first: a finished file never stays in place
            var next = new MergedBlobFileWriter(_memoryPool, _memoryAllocator);
            var full = _mergedBlobFileWriter;
            try
            {
                full.Finish();
            }
            catch
            {
                // Stays in place with its pages, the next roll tries again
                next.Return();
                throw;
            }
            _mergedBlobFileWriter = next;
            return full;
        }

        // Its sender gave it up: readable until the storage lets go
        private void Reject(PagesFile file)
        {
            lock (_rejectedFiles)
            {
                if (!_disposed)
                {
                    _rejectedFiles.Add(file);
                    return;
                }
            }
            // The storage is closed, nothing reads it any more
            file.Return();
        }

        private bool _disposed;

        private void ReturnRejectedFiles(bool closing)
        {
            PagesFile[] rejected;
            lock (_rejectedFiles)
            {
                _disposed = closing;
                rejected = _rejectedFiles.ToArray();
                _rejectedFiles.Clear();
            }
            foreach (var file in rejected)
            {
                file.Return();
            }
        }

        internal async Task AddCompleteBlobFile(BlobFileWriter blobFileWriter)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before adding blob files");
            // A file filled during a checkpoint goes into the next
            var handover = _fileHandoverLock;
            await handover.WaitAsync();
            try
            {
                Interlocked.Increment(ref _numberOfWrittenFiles);
                await Enqueue(blobFileWriter);
            }
            finally
            {
                handover.Release();
            }
        }

        internal bool TryGetFileInformation(ulong fileId, [NotNullWhen(true)] out FileInformation? fileInformation)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before fetching file information");
            return _checkpointHandler.TryGetFileInformation(fileId, out fileInformation);
        }

        private async Task CompactFiles()
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before compacting files");
            Debug.Assert(_mergedBlobFileWriter != null, "Merged blob file writer must be initialized before compacting files");
            // Fetch all files that where added in previous versions
            var files = _checkpointHandler.GetAllFileInformation()
                .Where(x => x.AddedAtVersion < _checkpointHandler.CheckpointVersion)
                .ToList();

            var currentSize = _mergedBlobFileWriter.FileSize;
            List<FileInformation> filesToCompact = new List<FileInformation>();
            // This list contains possible files to compact
            List<FileInformation> maybeFilesToCompact = new List<FileInformation>();

            bool mergedAtleastOnce = false;
            foreach(var file in files)
            {
                if ((file.FileId & 1UL << 63) != 0)
                {
                    var version = (long)(file.FileId & ~(1UL << 63));
                    if (version >= _checkpointHandler.LastSnapshotVersion)
                    {
                        // This is a bundle file with checkpoint info, we cannot compact it before a snapshot has been taken above this version
                        continue;
                    }
                }

                if (file.PageCount == file.NonActivePageCount)
                {
                    // We add the file to the delete list
                    _checkpointHandler.AddDeletedFile(file.FileId);
                    continue;
                }

                var actualSize = file.FileSize - file.DeletedSize;
                var sizeRatio = (double)actualSize / _maxFileSize;

                // If the actual size of the file is less than 33% of the max file size, we consider it for compaction.
                // This threshold can be tuned based on the workload and performance requirements.
                if (sizeRatio < _blobStorageOptions.CompactionFileSizeRatioThreshold)
                {
                    maybeFilesToCompact.Add(file);
                    currentSize += actualSize;

                    if (currentSize >= _maxFileSize)
                    {
                        filesToCompact.AddRange(maybeFilesToCompact);
                        maybeFilesToCompact.Clear();
                        currentSize = 0;
                        mergedAtleastOnce = true;
                    }
                }
            }

            // Either atleast five files to merge, or the new size must be atleast half of the max size
            // and either it should not have been merged before in this code (so we atleast remove one file)
            // otherwise at least two files must be in the list to make sure we actually reduce number of files
            // and dont copy the same file to a new file
            if (maybeFilesToCompact.Count > 5 ||
                (
                    (currentSize >= _maxFileSize / 2) && 
                    (
                        mergedAtleastOnce == false || 
                        (
                            mergedAtleastOnce && 
                            maybeFilesToCompact.Count > 1)
                    )
                )
            )
            {
                filesToCompact.AddRange(maybeFilesToCompact);
                maybeFilesToCompact.Clear();
                currentSize = 0;
            }

            if (filesToCompact.Count > 0)
            {
                foreach(var fileToCompact in filesToCompact)
                {
                    await CompactFile(fileToCompact.FileId, fileToCompact.FileSize, fileToCompact.Crc64);
                }
            }
        }

        internal async Task CompactFile(ulong fileId, int fileSize, ulong crc64)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before compacting files");
            Debug.Assert(_memoryAllocator != null, "Memory allocator must be initialized before compacting files");
            Debug.Assert(_mergedBlobFileWriter != null, "Merged blob file writer must be initialized before compacting files");

            var reader = await _fileProvider.ReadDataFileAsync(fileId, fileSize);

            try
            {
                Crc32 crc32 = new Crc32();
                DataFileReader dataFileReader = new DataFileReader(reader);
                await dataFileReader.Initialize();
                var pageIdsData = await dataFileReader.ReadPageIds();
                var pageLocations = new List<PageDataInfo>();
                ReadDataFilePageIds(fileId, pageIdsData, pageLocations);
                // Skip the offsets since they where taken from the lookup table
                await dataFileReader.SkipPageOffsets();

                if (pageLocations.Count > 0)
                {
                    long totalPageBytes = 0;
                    for (int i = 0; i < pageLocations.Count; i++)
                    {
                        totalPageBytes += pageLocations[i].Size;
                    }
                    long boundedInitialBytes = Math.Min(totalPageBytes, Math.Max(0, fileSize));

                    _mergedBlobFileWriter.StartAddingSequencesWithBytes(boundedInitialBytes);
                    try
                    {
                        for (int i = 0; i < pageLocations.Count; i++)
                        {
                            var location = pageLocations[i];
                            var pageData = await dataFileReader.ReadDataPage(location.Offset, location.Size);
                            // Check the checksum so there is no corruption before we add the data
                            CrcUtils.CheckPageCrc32(crc32, location.PageId, pageData, location.Crc32);
                            _mergedBlobFileWriter.AddSequence(location.PageId, location.Crc32, pageData);
                        }
                        _mergedBlobFileWriter.FinishAddingSequences();
                    }
                    catch
                    {
                        // If we leave the batch open later compactions fail.
                        _mergedBlobFileWriter.CancelAddingSequences();
                        throw;
                    }
                }
                // Read to the end of the file, this must be done to get correct crc64
                await dataFileReader.ReadToEnd();

                // Check crc64 for the entire file, this helps if there was any bit errors in pageId list
                // Which could cause the wrong data to be loaded or data to be missed.
                var actualCrc64 = dataFileReader.GetCrc64();
                if (actualCrc64 != crc64)
                {
                    throw new FlowtideChecksumMismatchException($"Missmatching file crc64 for fileId: '{fileId}'.");
                }
            }
            finally
            {
                await reader.CompleteAsync();
            }

            // After the read is completed, so no file is held
            if (_mergedBlobFileWriter.FileSize >= _maxFileSize)
            {
                var full = RollMergedFile();

                // Send the file to checkpoint handler
                Interlocked.Increment(ref _numberOfWrittenFiles);
                await Enqueue(full);
            }
        }

        private void ReadDataFilePageIds(ulong fileId, ReadOnlySequence<byte> data, List<PageDataInfo> pageFileLocations)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before reading data file page ids");

            var reader = new DataFilePageIdsReader(data);

            while(reader.TryGetNextPageId(out var pageId))
            {
                if ((!_temporaryPageLocations.ContainsKey(pageId)) &&
                    _checkpointHandler.TryGetReadablePageFileLocation(pageId, out var location) &&
                    location.FileId == fileId)
                {
                    pageFileLocations.Add(new PageDataInfo(pageId, location.Offset, location.Size, location.Crc32));
                }
            }
        }

        public async ValueTask CheckpointAsync(byte[] metadata, bool includeIndex)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before checkpointing");
            Debug.Assert(_adminSession != null, "Persistent storage must be initialized before checkpointing");
            Debug.Assert(_memoryAllocator != null, "Memory allocator must be initialized before checkpointing");
            Debug.Assert(_mergedBlobFileWriter != null, "Merged blob file writer must be initialized before checkpointing");

            await _adminSession.WriteAndCommitAsync(1, new SerializableObject(metadata));

            var handover = _fileHandoverLock;
            await handover.WaitAsync();
            Volatile.Write(ref _takingCheckpoint, true);
            try
            {
                // The finished file of a bundle checkpoint, no commit adds meanwhile
                MergedBlobFileWriter? bundle = null;
                // If there is any data in the merged blob file writer, we need to finish it and send it to the checkpoint handler
                await _mergedBlobLock.WaitAsync();
                try
                {
                    // Add compaction data
                    await CompactFiles();
                    if (_mergedBlobFileWriter.PageIds.Count > 0)
                    {
                        var full = RollMergedFile();
                        // Send the file to checkpoint handler
                        if (Volatile.Read(ref _numberOfWrittenFiles) > 0)
                        {
                            // If we already sent files, send another one since we will do a "big" checkpoint
                            // If not we will do a bundle checkpoint to do a single write to the storage
                            await Enqueue(full);
                        }
                        else
                        {
                            bundle = full;
                        }
                    }
                }
                finally
                {
                    _mergedBlobLock.Release();
                }

                if (Volatile.Read(ref _numberOfWrittenFiles) == 0)
                {
                    bool finishedCheckpoint = false;
                    await _mergedBlobLock.WaitAsync();
                    try
                    {
                        if (bundle != null)
                        {
                            var file = bundle;
                            try
                            {
                                await _checkpointHandler.FinishCheckpoint(file);
                            }
                            catch
                            {
                                // Returned with the storage, a second return of it does nothing
                                Reject(file);
                                throw;
                            }
                            finishedCheckpoint = true;
                        }
                    }
                    finally
                    {
                        _mergedBlobLock.Release();
                    }

                    if (!finishedCheckpoint)
                    {
                        // If we did not write any data at all, just finish with a normal checkpoint
                        await _checkpointHandler.FinishCheckpoint(default);
                    }
                }
                else
                {
                    await _checkpointHandler.FinishCheckpoint(default);
                }
            }
            finally
            {
                // Storage checkpoint teardown must always reset checkpoint flags.
                Volatile.Write(ref _numberOfWrittenFiles, 0);
                Volatile.Write(ref _takingCheckpoint, false);
                handover.Release();
            }
            await TryDeleteOldStreamVersions(default);
        }

        private Task TryDeleteOldStreamVersions(CancellationToken cancellationToken)
        {
            if (_storageMetadata == null ||
                _streamVersion == null ||
                _streamName == null ||
                _blobStorageOptions.KeepLastStreamVersions == -1 ||
                (_blobStorageOptions.KeepLastStreamVersions + 1) == _storageMetadata.Versions.Count)
            {
                return Task.CompletedTask;
            }

            return TryDeleteOldStreamVersions_Slow(cancellationToken);
        }

        private async Task TryDeleteOldStreamVersions_Slow(CancellationToken cancellationToken)
        {
            Debug.Assert(_storageMetadata != null);
            Debug.Assert(_streamVersion != null);
            Debug.Assert(_streamName != null);
            var sorted = _storageMetadata.Versions.OrderBy(x => x.LastInitializeTime).ToList();

            var index = sorted.FindIndex(x => x.Version == _streamVersion);
            if (index == -1)
            {
                sorted.Add(new ReservoirStreamVersion(_streamVersion, DateTime.UtcNow, DateTime.UtcNow));
            }

            for (int i = 0; i < sorted.Count - (_blobStorageOptions.KeepLastStreamVersions + 1); i++)
            {
                var versionToDelete = sorted[i];
                await _fileProvider.DeleteStreamVersionAsync(_streamName, versionToDelete.Version);
                sorted.RemoveAt(i);
                i--;
            }
            var metadataBytes = JsonSerializer.SerializeToUtf8Bytes(_storageMetadata.UpdateVersions(sorted), new JsonSerializerOptions()
            {
                WriteIndented = true
            });
            await _fileProvider.WriteStreamsMetadataFileAsync(_streamName, PipeReader.Create(new ReadOnlySequence<byte>(metadataBytes)), cancellationToken);
        }

        internal async ValueTask<ReadOnlySequence<byte>> ReadAsync(long key)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before reading data");

            if (_checkpointHandler.TryGetReadablePageFileLocation(key, out var location))
            {
                var memory = await _fileProvider.GetMemoryAsync(location.FileId, location.Offset, location.Size, location.Crc32);
                return new ReadOnlySequence<byte>(memory);
            }
            throw new FlowtidePersistentStorageException($"Key {key} not found in persistent storage.");
        }

        internal ValueTask<T> ReadAsync<T>(long key, IStateSerializer<T> stateSerializer) where T : ICacheObject
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before reading data");

            if (_checkpointHandler.TryGetReadablePageFileLocation(key, out var location))
            {
                return _fileProvider.ReadAsync<T>(location.FileId, location.Offset, location.Size, location.Crc32, stateSerializer);
            }
            throw new FlowtidePersistentStorageException($"Key {key} not found in persistent storage.");
        }

        /// <summary>
        /// The file map, for tests.
        /// </summary>
        internal ConcurrentDictionary<long, PageFileLocation> PageFileLocationsForTests => _checkpointHandler!.PageFileLocations_Test;

        /// <summary>
        /// Test hook, runs before the second lookup pass.
        /// </summary>
        internal Action? SecondReadPassHookForTests { get; set; }

        /// <summary>
        /// Reads a page for many readers, no lock over read or decode.
        /// </summary>
        /// <remarks>
        /// Each reader needs its own serializer, or one safe to share.
        /// A deleted page stays readable until a checkpoint, so read none.
        /// </remarks>
        internal ValueTask<T> ReadConcurrentAsync<T>(long key, IStateSerializer<T> stateSerializer) where T : ICacheObject
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before reading data");

            // Twice, a page moves between the maps when stored
            for (int attempt = 0; attempt < 2; attempt++)
            {
                if (attempt == 1)
                {
                    SecondReadPassHookForTests?.Invoke();
                }
                if (_temporaryPageLocations.TryGetValue(key, out var written) && written.file.TryRent())
                {
                    byte[] copy;
                    int length;
                    try
                    {
                        copy = written.file.CopyPage(written.data, out length);
                    }
                    finally
                    {
                        written.file.Return();
                    }
                    try
                    {
                        if (Crc32.HashToUInt32(copy.AsSpan(0, length)) == written.crc32)
                        {
                            return ValueTask.FromResult(stateSerializer.Deserialize(new ReadOnlySequence<byte>(copy, 0, length), length));
                        }
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(copy);
                    }
                    // Only an error if the page has not moved
                    if (attempt == 1)
                    {
                        throw new FlowtideChecksumMismatchException("Invalid CRC32 for page.");
                    }
                    continue;
                }
                if (_checkpointHandler.TryGetPageFileLocation(key, out var location))
                {
                    return ReadStored(key, location, stateSerializer);
                }
            }
            throw new FlowtidePersistentStorageException($"Key {key} not found in persistent storage.");
        }

        // Compaction can move a page after the lookup
        private bool TryGetMovedLocation(long key, PageFileLocation read, out PageFileLocation moved)
        {
            Debug.Assert(_checkpointHandler != null);
            return _checkpointHandler.TryGetPageFileLocation(key, out moved) && (moved.FileId != read.FileId || moved.Offset != read.Offset);
        }

        private ValueTask<T> ReadStored<T>(long key, PageFileLocation location, IStateSerializer<T> stateSerializer) where T : ICacheObject
        {
            try
            {
                var read = _fileProvider.ReadAsync<T>(location.FileId, location.Offset, location.Size, location.Crc32, stateSerializer);
                if (read.IsCompletedSuccessfully)
                {
                    return read;
                }
                return ReadStoredSlow(read, key, location, stateSerializer);
            }
            catch (Exception) when (TryGetMovedLocation(key, location, out var moved))
            {
                return _fileProvider.ReadAsync<T>(moved.FileId, moved.Offset, moved.Size, moved.Crc32, stateSerializer);
            }
        }

        private async ValueTask<T> ReadStoredSlow<T>(ValueTask<T> read, long key, PageFileLocation location, IStateSerializer<T> stateSerializer) where T : ICacheObject
        {
            try
            {
                return await read;
            }
            catch (Exception) when (TryGetMovedLocation(key, location, out var moved))
            {
                return await _fileProvider.ReadAsync<T>(moved.FileId, moved.Offset, moved.Size, moved.Crc32, stateSerializer);
            }
        }

        // Written since the last checkpoint, or in it and not deleted
        internal bool IsStored(long key)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before looking up pages");
            return _temporaryPageLocations.ContainsKey(key) || _checkpointHandler.TryGetReadablePageFileLocation(key, out _);
        }

        internal void DeletePages(IReadOnlySet<long> keys)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before deleting pages");

            _checkpointHandler.AddDeletedPages(keys);
        }

        public async ValueTask CompactAsync(ulong changesSinceLastCompact, ulong pageCount)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before compacting");

            await _checkpointHandler.Compact();
        }

        public IPersistentStorageSession CreateSession()
        {
            if (_checkpointHandler == null)
            {
                throw new InvalidOperationException("Persistent storage must be initialized before creating sessions");
            }
            if (_memoryAllocator == null)
            {
                throw new InvalidOperationException("Memory allocator must be initialized before creating sessions");
            }
            var session = new ReservoirPersistentSession(this, _memoryPool, _memoryAllocator, _maxFileSize);
            lock (_sessionsLock)
            {
                _sessions.Add(session);
            }
            return session;
        }

        // Open sessions, read by tests
        internal int SessionCount
        {
            get
            {
                lock (_sessionsLock)
                {
                    return _sessions.Count;
                }
            }
        }

        /// <summary>
        /// Drops a disposed session, it must not be reset or committed again.
        /// </summary>
        internal void RemoveSession(ReservoirPersistentSession session)
        {
            lock (_sessionsLock)
            {
                _sessions.Remove(session);
            }
        }

        public void Dispose()
        {
            try
            {
                if (_mergedBlobFileWriter != null)
                {
                    _mergedBlobFileWriter.Return(); // Return file, will dispose when counter is 0, might be others dependent on the file still
                }
            
                if (_checkpointHandler != null)
                {
                    _checkpointHandler.Dispose();
                }
                if (_adminSession != null)
                {
                    _adminSession.Dispose();
                }
            
                // Copied out, a session deregisters itself while it disposes.
                ReservoirPersistentSession[] sessions;
                lock (_sessionsLock)
                {
                    sessions = _sessions.ToArray();
                }
                foreach (var session in sessions)
                {
                    session.Dispose();
                }

                _temporaryPageLocations.Clear();
            }
            finally
            {
                ReturnRejectedFiles(closing: true);
                // Also after a failure above: the files and metrics must go
                _fileProvider.Dispose();
                _meter?.Dispose();
                _meter = null;
            }
        }

        private async Task<ReservoirStreamsMetadata> ReadMetadata(string streamName, CancellationToken cancellationToken)
        {
            var pipe = await _fileProvider.ReadStreamsMetadataFileAsync(streamName, cancellationToken);

            if (pipe != null)
            {
                ReadResult readResult;
                do
                {
                    readResult = await pipe.ReadAsync();
                    pipe.AdvanceTo(readResult.Buffer.Start, readResult.Buffer.End);
                } while (!readResult.IsCompleted);
                
                var parsedMetadata = ParseMetadata(readResult.Buffer);
                await pipe.CompleteAsync();
                if (parsedMetadata != null)
                {
                    return parsedMetadata;
                }
            }
            return new ReservoirStreamsMetadata(streamName, new List<ReservoirStreamVersion>());
        }

        private ReservoirStreamsMetadata? ParseMetadata(ReadOnlySequence<byte> data)
        {
            var reader = new Utf8JsonReader(data);
            return JsonSerializer.Deserialize<ReservoirStreamsMetadata>(ref reader);
        }

        private async Task FetchAndUpdateMetadata(string streamName, string streamVersion, CancellationToken cancellationToken)
        {
            var storageMetadata = await ReadMetadata(streamName, cancellationToken);
            var existingIndex = storageMetadata.Versions.FindIndex(x => x.Version == streamVersion);
            if (existingIndex >= 0)
            {
                var existing = storageMetadata.Versions[existingIndex];
                storageMetadata.Versions.Remove(existing);
                storageMetadata.Versions.Add(existing.UpdateLastInitializeTime(DateTime.UtcNow));
            }
            else
            {
                storageMetadata.Versions.Add(new ReservoirStreamVersion(streamVersion, DateTime.UtcNow, DateTime.UtcNow));
            }
            _storageMetadata = storageMetadata;
            var metadataBytes = JsonSerializer.SerializeToUtf8Bytes(storageMetadata, new JsonSerializerOptions()
            {
                WriteIndented = true
            });
            await _fileProvider.WriteStreamsMetadataFileAsync(streamName, PipeReader.Create(new ReadOnlySequence<byte>(metadataBytes)), cancellationToken);
        }

        public async Task InitializeAsync(StorageInitializationMetadata metadata)
        {
            _loggerFactory = metadata.LoggerFactory;
            // Kept across restores, the provider's metrics hold on to it
            _meter ??= new Meter($"flowtide.{metadata.StreamName}.storage");

            if (_memoryAllocator == null)
            {
                _memoryAllocator = metadata.StreamMemoryManager.CreateOperatorMemoryManager("reservoir");
            }

            if (_checkpointHandler != null)
            {
                await _checkpointHandler.DisposeAsync();
            }

            var checkpointHandlerLogger = _loggerFactory.CreateLogger("ReservoirCheckpointHandler");
            if (CacheProvider != null)
            {
                await CacheProvider.SuspendBackgroundWorkAsync().ConfigureAwait(false);
            }
            _checkpointHandler = new CheckpointHandler(_fileProvider, _memoryPool, _memoryAllocator, _blobStorageOptions.SnapshotCheckpointInterval, checkpointHandlerLogger, CacheProvider);
            // Reset taking checkpoint
            Volatile.Write(ref _takingCheckpoint, false);
            // A new lock, an unfinished checkpoint may hold the old
            _fileHandoverLock = new SemaphoreSlim(1, 1);

            _mergedBlobLock.Dispose();
            _mergedBlobLock = new SemaphoreSlim(1);
            await _mergedBlobLock.WaitAsync();
            try
            {
                // Create a new merged blob file writer to make sure there is no old data in it, and return the old one so it can be disposed when all readers are done with it
                if (_mergedBlobFileWriter != null)
                {
                    _mergedBlobFileWriter.Return();
                }
                _mergedBlobFileWriter = new MergedBlobFileWriter(_memoryPool, _memoryAllocator);
            }
            finally
            {
                _mergedBlobLock.Release();
            }
            

            // No read reaches them once the locations are cleared below
            ReturnRejectedFiles(closing: false);
            // The one before holds pooled buffers
            _adminSession?.Dispose();
            _adminSession = new ReservoirPersistentSession(this, _memoryPool, _memoryAllocator, _maxFileSize);
            _temporaryPageLocations.Clear();

            string streamVersion = "default";
            if (metadata.StreamVersion != null)
            {
                if (string.IsNullOrEmpty(metadata.StreamVersion.Version))
                {
                    streamVersion = metadata.StreamVersion.Hash;
                }
                else
                {
                    streamVersion = metadata.StreamVersion.Version;
                }
            }
            _streamName = metadata.StreamName;
            _streamVersion = streamVersion;
            var storageContext = new StorageProviderContext(metadata.StreamName, streamVersion, _memoryAllocator);
            await _fileProvider.InitializeAsync(storageContext, default);
            await FetchAndUpdateMetadata(metadata.StreamName, streamVersion, default);

            // CancellationToken needs to be added upstream
            await _checkpointHandler.RecoverToLatest(default);
            if (CacheProvider != null)
            {
                await CacheProvider.InitializeAsync(metadata, _meter, storageContext, default);
            }
            else if (!(_fileProvider is MetricsFileStorageProvider))
            {
                // Add the metrics proxy here so we get metrics
                _fileProvider = new MetricsFileStorageProvider(_meter, metadata.StreamName, _fileProvider);
            }
            
        }

        public async ValueTask RecoverAsync(long checkpointVersion)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before recovering");

            // CancellationToken needs to be added upstream
            await _checkpointHandler.RecoverTo(checkpointVersion, default);
        }

        public async ValueTask ResetAsync()
        {
            if (_memoryAllocator == null)
            {
                throw new InvalidOperationException("Memory allocator must be initialized before resetting persistent storage");
            }
            if (_checkpointHandler != null)
            {
                await _checkpointHandler.DisposeAsync();
            }

            // The reset starts version numbering from 1 again. Files from a previous timeline
            // must be removed, an old checkpoint bundle with a higher version would otherwise
            // be picked up as the newest registry on a later restart and reference files this
            // timeline overwrites with different content, permanently failing recovery on
            // checksum mismatches.
            if (_fileProvider.SupportsFileListing)
            {
                var staleCheckpointIds = await _fileProvider.ListCheckpointFilesAsync(default);
                foreach (var staleCheckpointId in staleCheckpointIds)
                {
                    await _fileProvider.DeleteCheckpointFileAsync(staleCheckpointId, default);
                }
                var staleDataFileIds = await _fileProvider.GetStoredDataFileIdsAsync(default);
                foreach (var staleDataFileId in staleDataFileIds)
                {
                    await _fileProvider.DeleteDataFileAsync(staleDataFileId, default);
                }
            }

            var checkpointHandlerLogger = _loggerFactory.CreateLogger("ReservoirCheckpointHandler");
            _checkpointHandler = new CheckpointHandler(_fileProvider, _memoryPool, _memoryAllocator, _blobStorageOptions.SnapshotCheckpointInterval, checkpointHandlerLogger, CacheProvider);
            _temporaryPageLocations.Clear();
            lock (_sessionsLock)
            {
                foreach(var session in _sessions)
                {
                    session.Reset();
                }
            }
        }
            
        public bool TryGetValue(long key, [NotNullWhen(true)] out ReadOnlyMemory<byte>? value)
        {
            Debug.Assert(_checkpointHandler != null, "Persistent storage must be initialized before fetching values");

            if (_checkpointHandler.TryGetReadablePageFileLocation(key, out var location))
            {
                value = _fileProvider.GetMemoryAsync(location.FileId, location.Offset, location.Size, location.Crc32).GetAwaiter().GetResult();
                return true;
            }
            value = null;
            return false;
        }

        public async ValueTask Write(long key, byte[] value)
        {
            Debug.Assert(_adminSession != null, "Persistent storage must be initialized before writing values");

            await _adminSession.Write(key, new SerializableObject(value));
        }

        public void ClearForRestore()
        {
            lock (_sessionsLock)
            {
                foreach (var session in _sessions)
                {
                    session.Reset();
                }
            }
        }
    }
}
