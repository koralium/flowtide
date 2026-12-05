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
using Microsoft.Win32.SafeHandles;
using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO.Pipelines;
using System.Text.RegularExpressions;

namespace FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk
{
    /// <summary>
    /// Keeps files on disk in its own folder until disposed.
    /// </summary>
    internal class TemporaryDiskProvider : IReservoirStorageProvider
    {
        private const string CheckpointRegistryFileName = "checkpoints.registry";
        private static readonly Regex s_dataFileName = new Regex(@"^dataFile_(?<fileId>\d+)\.data$", RegexOptions.Compiled | RegexOptions.CultureInvariant);
        private static readonly Regex s_checkpointFileName = new Regex(@"^(?<fileId>\d+)(?<isSnapshot>\.snapshot)?\.checkpoint$", RegexOptions.Compiled | RegexOptions.CultureInvariant);

        // Guards the open files, never held across a wait
        private readonly object _lock = new object();
        // One write at a time, no read of a half file
        private readonly SemaphoreSlim _writeLock = new SemaphoreSlim(1, 1);
        private readonly Dictionary<string, FileStream> _openFiles = new Dictionary<string, FileStream>();
        // Writes not yet published, a delete or dispose removes them
        private readonly List<PendingWrite> _pending = new List<PendingWrite>();
        // Held while the provider has files, a neighbour cannot open it
        private FileStream? _live;
        private long _fileNumber;

        private sealed class PendingWrite
        {
            public PendingWrite(string path)
            {
                Path = path;
            }

            public string Path { get; }
        }
        // Its own folder: two streams of one name do not meet
        private readonly string _root;
        private string _dataFileDirectory;
        private string _checkpointFileDirectory;
        private string? _streamVersion;

        public TemporaryDiskProvider(string path)
        {
            if (string.IsNullOrWhiteSpace(path))
            {
                throw new ArgumentException("A directory for the temporary storage must be given.", nameof(path));
            }
            RemoveAbandoned(path);
            _root = Path.Combine(path, Guid.NewGuid().ToString("N"));
            SetDirectories("default", "default");
        }

        // Younger folders may belong to a provider that is starting
        internal static readonly TimeSpan AbandonedAfter = TimeSpan.FromDays(1);
        private const string LiveExtension = ".live";
        // A lock file holds this, nothing else is swept
        internal static readonly byte[] LiveMarker = "FlowtideDotNet temporary storage"u8.ToArray();
        // Creation and dispose take it, page reads never do
        private readonly object _lifeLock = new object();

        private static void DeleteQuietly(string path)
        {
            try
            {
                File.Delete(path);
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        private static bool HoldsMarker(FileStream live)
        {
            if (live.Length != LiveMarker.Length)
            {
                return false;
            }
            var bytes = new byte[LiveMarker.Length];
            live.ReadExactly(bytes);
            return bytes.AsSpan().SequenceEqual(LiveMarker);
        }

        // Removes what providers of dead processes left behind
        private static void RemoveAbandoned(string path)
        {
            if (!Directory.Exists(path))
            {
                return;
            }
            foreach (var live in SafeEnumerate(() => Directory.EnumerateFiles(path, "*" + LiveExtension)))
            {
                try
                {
                    string folder = live.Substring(0, live.Length - LiveExtension.Length);
                    // Only a lock file this provider names, never a user's own
                    if (!Guid.TryParseExact(Path.GetFileName(folder), "N", out _))
                    {
                        continue;
                    }
                    // Opens only when no provider holds it
                    using (var stream = new FileStream(live, FileMode.Open, FileAccess.ReadWrite, FileShare.None))
                    {
                        // Another program's file of this name is left alone
                        if (!HoldsMarker(stream))
                        {
                            continue;
                        }
                    }
                    if (Directory.Exists(folder))
                    {
                        Directory.Delete(folder, true);
                    }
                    File.Delete(live);
                }
                catch (IOException)
                {
                    // Its provider lives, or another sweep has it
                }
                catch (UnauthorizedAccessException)
                {
                }
            }
            foreach (var folder in SafeEnumerate(() => Directory.EnumerateDirectories(path)))
            {
                try
                {
                    // Only folders this provider names, never a user's own
                    if (!Guid.TryParseExact(Path.GetFileName(folder), "N", out _) || File.Exists(folder + LiveExtension))
                    {
                        continue;
                    }
                    if (DateTime.UtcNow - Directory.GetLastWriteTimeUtc(folder) < AbandonedAfter)
                    {
                        continue;
                    }
                    if (!Directory.EnumerateFiles(folder, "*", SearchOption.AllDirectories).Any())
                    {
                        Directory.Delete(folder, true);
                    }
                }
                catch (IOException)
                {
                }
                catch (UnauthorizedAccessException)
                {
                }
            }
        }

        private static List<string> SafeEnumerate(Func<IEnumerable<string>> entries)
        {
            try
            {
                return entries().ToList();
            }
            catch (IOException)
            {
                return new List<string>();
            }
            catch (UnauthorizedAccessException)
            {
                return new List<string>();
            }
        }

        // A file for every write, gone at any exit
        private FileStream Create(PendingWrite pending, string directory, FileShare share)
        {
            // One lock: no dispose between the check and the files
            lock (_lifeLock)
            {
                string path = pending.Path;
                bool replaces;
                lock (_lock)
                {
                    if (!_pending.Contains(pending))
                    {
                        throw Dropped();
                    }
                    replaces = _openFiles.ContainsKey(path);
                }
                if (_live == null)
                {
                    Directory.CreateDirectory(Path.GetDirectoryName(_root)!);
                    FileStream? live = null;
                    try
                    {
                        // Inside the try: a failed open leaves no empty file
                        live = new FileStream(_root + LiveExtension, FileMode.Create, FileAccess.ReadWrite, FileShare.None);
                        live.Write(LiveMarker);
                        // To the disk: a half written one is never swept
                        live.Flush(flushToDisk: true);
                    }
                    catch
                    {
                        try
                        {
                            live?.Dispose();
                        }
                        catch
                        {
                            // The first failure is the one to report
                        }
                        // Without its marker no sweep would take it
                        DeleteQuietly(_root + LiveExtension);
                        throw;
                    }
                    _live = live;
                }
                Directory.CreateDirectory(directory);
                // A replacement gets its own name beside the old file
                string physical = replaces ? $"{path}.{++_fileNumber}" : path;
                if (OperatingSystem.IsWindows())
                {
                    return new FileStream(physical, FileMode.Create, FileAccess.ReadWrite, share, 512, FileOptions.DeleteOnClose | FileOptions.RandomAccess);
                }
                var fileStream = new FileStream(physical, FileMode.Create, FileAccess.ReadWrite, share, 512, FileOptions.RandomAccess);
                try
                {
                    // Unlinked while open: the system frees it at any exit
                    File.Delete(physical);
                }
                catch
                {
                    fileStream.Dispose();
                    throw;
                }
                return fileStream;
            }
        }

        // The folder this provider keeps its files in, for tests
        internal string RootDirectory => _root;

        [MemberNotNull(nameof(_dataFileDirectory), nameof(_checkpointFileDirectory))]
        private void SetDirectories(string streamName, string streamVersion)
        {
            _dataFileDirectory = $"{_root}/{streamName}/{streamVersion}/";
            _checkpointFileDirectory = $"{_root}/{streamName}/{streamVersion}/checkpoints/";
        }

        public bool SupportsFileListing => true;

        private string GetDataFileName(ulong fileId)
        {
            return $"{_dataFileDirectory}dataFile_{fileId}.data";
        }

        private static string GetCheckpointFileName(CheckpointId checkpointVersion)
        {
            if (checkpointVersion.IsSnapshot)
            {
                return $"{checkpointVersion.Version.ToString("D20")}.snapshot.checkpoint";
            }
            else
            {
                return $"{checkpointVersion.Version.ToString("D20")}.checkpoint";
            }
        }

        private string StreamsMetadataPath(string streamName)
        {
            return $"{_root}/{streamName}/streamVersions.json";
        }

        // The handle stays open until released, also past a delete
        private SafeFileHandle? Rent(string path)
        {
            lock (_lock)
            {
                if (!_openFiles.TryGetValue(path, out var fileStream))
                {
                    return null;
                }
                var handle = fileStream.SafeFileHandle;
                bool rented = false;
                handle.DangerousAddRef(ref rented);
                return handle;
            }
        }

        private static void ReadExactly(SafeFileHandle handle, Span<byte> buffer, long offset)
        {
            while (buffer.Length > 0)
            {
                int read = RandomAccess.Read(handle, buffer, offset);
                if (read == 0)
                {
                    throw new EndOfStreamException("A temporary file ended before the bytes asked for.");
                }
                buffer = buffer.Slice(read);
                offset += read;
            }
        }

        // The whole file in memory, the caller reads without a lock
        private async Task<PipeReader?> ReadFile(string path, bool waitForWrites, CancellationToken cancellationToken)
        {
            if (waitForWrites)
            {
                await _writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            try
            {
                var handle = Rent(path);
                if (handle == null)
                {
                    return null;
                }
                try
                {
                    var buffer = new byte[RandomAccess.GetLength(handle)];
                    ReadExactly(handle, buffer, 0);
                    return PipeReader.Create(new ReadOnlySequence<byte>(buffer));
                }
                finally
                {
                    handle.DangerousRelease();
                }
            }
            finally
            {
                if (waitForWrites)
                {
                    _writeLock.Release();
                }
            }
        }

        private static ObjectDisposedException Dropped()
        {
            return new ObjectDisposedException(nameof(TemporaryDiskProvider), "The file was deleted or the temporary storage disposed while it was written.");
        }

        private async Task WriteFile(string path, string directory, PipeReader data, FileShare share, CancellationToken cancellationToken)
        {
            // Known before the wait: a delete or dispose meanwhile drops it
            var pending = new PendingWrite(path);
            lock (_lock)
            {
                _pending.Add(pending);
            }
            try
            {
                await _writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    // A new file: a failed write leaves the one before it
                    var fileStream = Create(pending, directory, share);
                    try
                    {
                        await data.CopyToAsync(fileStream, cancellationToken).ConfigureAwait(false);
                        // Reads go past the stream's buffer
                        await fileStream.FlushAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch
                    {
                        fileStream.Dispose();
                        throw;
                    }
                    FileStream? replaced = null;
                    bool published;
                    lock (_lock)
                    {
                        published = _pending.Remove(pending);
                        if (published)
                        {
                            _openFiles.Remove(path, out replaced);
                            _openFiles[path] = fileStream;
                        }
                    }
                    if (!published)
                    {
                        fileStream.Dispose();
                        throw Dropped();
                    }
                    // A reader that rented it keeps its handle open
                    replaced?.Dispose();
                }
                finally
                {
                    _writeLock.Release();
                }
            }
            finally
            {
                lock (_lock)
                {
                    _pending.Remove(pending);
                }
            }
        }

        private void Close(string path)
        {
            FileStream? fileStream;
            lock (_lock)
            {
                // A write of it that is under way is not published
                _pending.RemoveAll(x => x.Path == path);
                if (!_openFiles.Remove(path, out fileStream))
                {
                    return;
                }
            }
            fileStream.Dispose();
        }

        public Task DeleteCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken cancellationToken = default)
        {
            Close(Path.Combine(_checkpointFileDirectory, GetCheckpointFileName(checkpointVersion)));
            return Task.CompletedTask;
        }

        public Task DeleteDataFileAsync(ulong fileId, CancellationToken cancellationToken = default)
        {
            Close(GetDataFileName(fileId));
            return Task.CompletedTask;
        }

        public ValueTask<ReadOnlyMemory<byte>> GetMemoryAsync(ulong fileId, int offset, int length, uint crc32, CancellationToken cancellationToken = default)
        {
            var handle = Rent(GetDataFileName(fileId));
            if (handle == null)
            {
                throw new InvalidOperationException("Tried to read a data file that has not been written, in temporary storage this is not supported.");
            }
            try
            {
                var buffer = new byte[length];
                ReadExactly(handle, buffer, offset);
                return ValueTask.FromResult<ReadOnlyMemory<byte>>(buffer);
            }
            finally
            {
                handle.DangerousRelease();
            }
        }

        // The stream version's data files, not its checkpoints
        private List<ulong> DataFileIds(ulong above)
        {
            var ids = new List<ulong>();
            lock (_lock)
            {
                foreach (var path in _openFiles.Keys)
                {
                    if (!path.StartsWith(_dataFileDirectory, StringComparison.Ordinal))
                    {
                        continue;
                    }
                    var match = s_dataFileName.Match(path.Substring(_dataFileDirectory.Length));
                    if (match.Success && ulong.TryParse(match.Groups["fileId"].Value, out var fileId) && fileId > above)
                    {
                        ids.Add(fileId);
                    }
                }
            }
            return ids;
        }

        public Task<IEnumerable<ulong>> GetStoredDataFileIdsAsync(CancellationToken cancellationToken = default)
        {
            var ids = new List<ulong>();
            lock (_lock)
            {
                foreach (var path in _openFiles.Keys)
                {
                    if (!path.StartsWith(_dataFileDirectory, StringComparison.Ordinal))
                    {
                        continue;
                    }
                    var match = s_dataFileName.Match(path.Substring(_dataFileDirectory.Length));
                    if (match.Success && ulong.TryParse(match.Groups["fileId"].Value, out var fileId))
                    {
                        ids.Add(fileId);
                    }
                }
            }
            return Task.FromResult<IEnumerable<ulong>>(ids);
        }

        public Task InitializeAsync(StorageProviderContext providerContext, CancellationToken cancellationToken = default)
        {
            _streamVersion = providerContext.StreamVersion;
            SetDirectories(providerContext.StreamName, providerContext.StreamVersion);
            return Task.CompletedTask;
        }

        public Task<IEnumerable<ulong>> ListDataFilesAboveVersionAsync(ulong minVersion, CancellationToken cancellationToken = default)
        {
            return Task.FromResult<IEnumerable<ulong>>(DataFileIds(minVersion));
        }

        public ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken cancellationToken = default) where T : ICacheObject
        {
            var handle = Rent(GetDataFileName(fileId));
            if (handle == null)
            {
                throw new InvalidOperationException("Tried to read a data file that has not been written, in temporary storage this is not supported.");
            }
            byte[] buffer;
            try
            {
                buffer = new byte[length];
                ReadExactly(handle, buffer, offset);
            }
            finally
            {
                handle.DangerousRelease();
            }
            // Decoded without a lock, readers do not wait for each other
            return ValueTask.FromResult(stateSerializer.Deserialize(new ReadOnlySequence<byte>(buffer), length));
        }

        public async Task<PipeReader> ReadCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken cancellationToken = default)
        {
            var filePath = Path.Combine(_checkpointFileDirectory, GetCheckpointFileName(checkpointVersion));
            return await ReadFile(filePath, true, cancellationToken).ConfigureAwait(false)
                ?? throw new InvalidOperationException("Tried to read a checkpoint file that has not been written, in temporary storage this is not supported.");
        }

        public Task<IEnumerable<CheckpointId>> ListCheckpointFilesAsync(CancellationToken cancellationToken = default)
        {
            var result = new List<CheckpointId>();
            lock (_lock)
            {
                foreach (var path in _openFiles.Keys)
                {
                    if (!path.StartsWith(_checkpointFileDirectory, StringComparison.Ordinal))
                    {
                        continue;
                    }
                    var match = s_checkpointFileName.Match(Path.GetFileName(path));
                    if (match.Success && ulong.TryParse(match.Groups["fileId"].Value, out var fileId))
                    {
                        result.Add(new CheckpointId(fileId, match.Groups["isSnapshot"].Success));
                    }
                }
            }
            return Task.FromResult<IEnumerable<CheckpointId>>(result);
        }

        public Task<PipeReader?> ReadCheckpointRegistryFileAsync(CancellationToken cancellationToken = default)
        {
            Debug.Assert(_streamVersion != null);
            return ReadFile(Path.Combine(_checkpointFileDirectory, CheckpointRegistryFileName), true, cancellationToken);
        }

        public async Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken cancellationToken = default)
        {
            // A data file is written once, its read waits for nothing
            return await ReadFile(GetDataFileName(fileId), false, cancellationToken).ConfigureAwait(false)
                ?? throw new InvalidOperationException("Tried to read a data file that has not been written, in temporary storage this is not supported.");
        }

        public Task WriteCheckpointFileAsync(CheckpointId checkpointVersion, PipeReader data, CancellationToken cancellationToken = default)
        {
            var filePath = Path.Combine(_checkpointFileDirectory, GetCheckpointFileName(checkpointVersion));
            return WriteFile(filePath, _checkpointFileDirectory, data, FileShare.None, cancellationToken);
        }

        public Task WriteCheckpointRegistryFile(PipeReader data, CancellationToken cancellationToken = default)
        {
            var filePath = Path.Combine(_checkpointFileDirectory, CheckpointRegistryFileName);
            return WriteFile(filePath, _checkpointFileDirectory, data, FileShare.None, cancellationToken);
        }

        public Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken cancellationToken = default)
        {
            return WriteFile(GetDataFileName(fileId), _dataFileDirectory, data, FileShare.None, cancellationToken);
        }

        public Task<PipeReader?> ReadStreamsMetadataFileAsync(string streamName, CancellationToken cancellationToken = default)
        {
            return ReadFile(StreamsMetadataPath(streamName), true, cancellationToken);
        }

        public Task WriteStreamsMetadataFileAsync(string streamName, PipeReader data, CancellationToken cancellationToken = default)
        {
            return WriteFile(StreamsMetadataPath(streamName), $"{_root}/{streamName}", data, FileShare.Read, cancellationToken);
        }

        public Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken cancellationToken = default)
        {
            // The files of that version, the list of versions stays
            string prefix = $"{_root}/{streamName}/{streamVersion}/";
            var closed = new List<FileStream>();
            lock (_lock)
            {
                _pending.RemoveAll(x => x.Path.StartsWith(prefix, StringComparison.Ordinal));
                foreach (var path in _openFiles.Keys.Where(x => x.StartsWith(prefix, StringComparison.Ordinal)).ToList())
                {
                    closed.Add(_openFiles[path]);
                    _openFiles.Remove(path);
                }
            }
            foreach (var fileStream in closed)
            {
                fileStream.Dispose();
            }
            return Task.CompletedTask;
        }

        /// <summary>
        /// Closes and removes every file, the provider can be used again.
        /// </summary>
        public void Dispose()
        {
            lock (_lifeLock)
            {
                DisposeFiles();
            }
        }

        private void DisposeFiles()
        {
            List<FileStream> files;
            FileStream? live;
            lock (_lock)
            {
                _pending.Clear();
                files = _openFiles.Values.ToList();
                _openFiles.Clear();
            }
            live = _live;
            _live = null;
            foreach (var fileStream in files)
            {
                fileStream.Dispose();
            }
            try
            {
                if (Directory.Exists(_root))
                {
                    Directory.Delete(_root, true);
                }
            }
            catch (IOException)
            {
                // A reader still holds a file, it goes at its close
            }
            catch (UnauthorizedAccessException)
            {
            }
            if (live != null)
            {
                live.Dispose();
                try
                {
                    File.Delete(_root + LiveExtension);
                }
                catch (IOException)
                {
                }
                catch (UnauthorizedAccessException)
                {
                }
            }
        }
    }
}
