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

using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using Microsoft.Extensions.Logging;
using System.Buffers.Binary;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace FlowtideDotNet.Storage.Spill
{
    internal sealed partial class SpillRemoteTier
    {
        private const string JournalMagic = "FLOWTIDE_SPILL_REMOTE_JOURNAL";
        private const int JournalVersion = 1;
        private static readonly Regex s_runIdRegex = new(@"^r_\d{16}_[0-9a-f]{32}\z", RegexOptions.Compiled | RegexOptions.CultureInvariant);

        private sealed class RemoteRunJournalPayload
        {
            public string Magic { get; set; } = JournalMagic;
            public int Version { get; set; } = JournalVersion;
            public string SpillStreamName { get; set; } = string.Empty;
            public string RunId { get; set; } = string.Empty;
            public string ProviderTypeName { get; set; } = string.Empty;
            public string BackendHint { get; set; } = string.Empty;
            public bool SweepEligible { get; set; }
            public List<ulong> PendingFileIds { get; set; } = new();
        }

        private sealed class AcquiredDeadJournal
        {
            public readonly string FilePath;
            public readonly FileStream LockStream;
            public readonly RemoteRunJournalPayload Payload;
            public bool CompanionReadIncomplete;

            public AcquiredDeadJournal(string filePath, FileStream lockStream, RemoteRunJournalPayload payload, bool companionReadIncomplete)
            {
                FilePath = filePath;
                LockStream = lockStream;
                Payload = payload;
                CompanionReadIncomplete = companionReadIncomplete;
            }
        }

        private readonly object _journalLock = new object();
        private readonly string? _localSpillDirectory;
        private readonly string _providerTypeName;
        private readonly string _backendHint;
        private FileStream? _ownJournalStream;
        private FileStream? _ownJournalIdsStream;
        private string? _ownJournalPath;
        private bool _ownJournalPrepared;
        private bool _ownLockingVerified;
        private bool _deadJournalsScanned;
        private int _journalIdsAppendedCount;
        private int _journalIdsCompactionThreshold = 256;
        private readonly HashSet<ulong> _journalPendingFileIds = new();
        private readonly List<AcquiredDeadJournal> _deadJournalsPending = new();
        private int _sweepActiveCount;

        internal Func<string, CancellationToken, ValueTask>? OnBeforeSweepDeadJournalForTests { get; set; }
        internal Action? OnDeadJournalSweepCompletedForTests { get; set; }
        internal Action<string>? OnBeforeJournalStateWriteForTests { get; set; }
        internal TimeSpan DisposeCleanupTimeoutForTests { get; set; } = TimeSpan.FromSeconds(15);
        internal string? OwnJournalPathForTests { get { lock (_journalLock) return _ownJournalPath; } }
        internal int PendingDeadJournalCountForTests { get { lock (_journalLock) return _deadJournalsPending.Count; } }

        private static string ComputeBackendHint(IReservoirStorageProvider provider)
        {
            if (provider is LocalDiskProvider localDisk)
            {
                return Path.GetFullPath(localDisk.DataDirectoryRoot);
            }
            var hintProp = provider.GetType().GetProperty("BackendHint", BindingFlags.Instance | BindingFlags.NonPublic);
            if (hintProp != null && hintProp.PropertyType == typeof(string))
            {
                return hintProp.GetValue(provider) as string ?? string.Empty;
            }
            return string.Empty;
        }

        private bool ProbeSecondOpenFails(string lockedFilePath)
        {
            if (_options.FileLockingProbeOverrideForTests.HasValue)
            {
                return _options.FileLockingProbeOverrideForTests.Value;
            }

            try
            {
                using var second = new FileStream(lockedFilePath, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
                return false;
            }
            catch (IOException)
            {
                return true;
            }
            catch (UnauthorizedAccessException)
            {
                return true;
            }
        }

        private bool ProbeDirectoryLockingEnforced(string directory)
        {
            if (_options.FileLockingProbeOverrideForTests.HasValue)
            {
                return _options.FileLockingProbeOverrideForTests.Value;
            }

            string probePath = Path.Combine(directory, $"spill_lock_probe_{Guid.NewGuid():N}.tmp");
            try
            {
                using var first = new FileStream(probePath, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, 4096, FileOptions.DeleteOnClose);
                return ProbeSecondOpenFails(probePath);
            }
            catch (IOException)
            {
                return false;
            }
            catch (UnauthorizedAccessException)
            {
                return false;
            }
        }

        internal void EnsureOwnJournalCreated()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(SpillRemoteTier));
            }
            if (string.IsNullOrWhiteSpace(_localSpillDirectory))
            {
                return;
            }

            lock (_journalLock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    throw new ObjectDisposedException(nameof(SpillRemoteTier));
                }
                if (_ownJournalPrepared)
                {
                    return;
                }

                System.IO.Directory.CreateDirectory(_localSpillDirectory);
                string path = Path.Combine(_localSpillDirectory, $"spill_remote_{_spillStreamName}_{_runId}.journal");
                FileStream? stream = null;
                try
                {
                    stream = new FileStream(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, 4096, FileOptions.None);
                    bool lockingVerified = ProbeSecondOpenFails(path);
                    var payload = new RemoteRunJournalPayload
                    {
                        Magic = JournalMagic,
                        Version = JournalVersion,
                        SpillStreamName = _spillStreamName,
                        RunId = _runId,
                        ProviderTypeName = _providerTypeName,
                        BackendHint = _backendHint,
                        SweepEligible = lockingVerified,
                        PendingFileIds = new List<ulong>()
                    };
                    WriteInitialJournalPayload_Locked(stream, payload);

                    _ownJournalPath = path;
                    _ownJournalStream = stream;
                    _ownLockingVerified = lockingVerified;
                    _ownJournalPrepared = true;
                    stream = null;
                }
                finally
                {
                    if (stream != null)
                    {
                        try { stream.Dispose(); } catch { }
                        TryDeleteFileQuietly(path);
                    }
                }
            }
        }

        internal void RecordPendingFileIdBeforeUpload(ulong fileId)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(SpillRemoteTier));
            }
            if (fileId == 0 || string.IsNullOrWhiteSpace(_localSpillDirectory))
            {
                return;
            }

            lock (_journalLock)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    throw new ObjectDisposedException(nameof(SpillRemoteTier));
                }
                if (!_ownJournalPrepared || _ownJournalPath == null)
                {
                    throw new InvalidOperationException("Remote spill journal is not prepared for upload.");
                }

                // Append one 8-byte little-endian ID record and fsync in O(1) before every upload.
                long alignedPos = -1;
                try
                {
                    if (_ownJournalIdsStream == null)
                    {
                        string idsPath = GetJournalIdsPath(_ownJournalPath);
                        _ownJournalIdsStream = new FileStream(idsPath, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.Read | FileShare.Delete, 4096, FileOptions.None);
                    }
                    alignedPos = _ownJournalIdsStream.Length;
                    alignedPos -= alignedPos % sizeof(ulong);
                    if (_ownJournalIdsStream.Length != alignedPos)
                    {
                        _ownJournalIdsStream.SetLength(alignedPos);
                    }
                    _ownJournalIdsStream.Seek(alignedPos, SeekOrigin.Begin);
                    Span<byte> entry = stackalloc byte[sizeof(ulong)];
                    BinaryPrimitives.WriteUInt64LittleEndian(entry, fileId);
                    _ownJournalIdsStream.Write(entry);
                    _ownJournalIdsStream.Flush(flushToDisk: true);
                }
                catch
                {
                    if (_ownJournalIdsStream != null)
                    {
                        if (alignedPos >= 0)
                        {
                            try { _ownJournalIdsStream.SetLength(alignedPos); } catch { }
                        }
                        // Drop a potentially broken stream handle so subsequent uploads reopen cleanly.
                        try { _ownJournalIdsStream.Dispose(); } catch { }
                        _ownJournalIdsStream = null;
                    }
                    throw;
                }

                Interlocked.Exchange(ref _consecutiveLocalJournalFailures, 0);
                _journalPendingFileIds.Add(fileId);
                _journalIdsAppendedCount++;

                // Periodically compact the append log into .state to keep restart ID lists bounded (amortized O(1) per upload).
                int compactionTarget = Math.Max(_journalIdsCompactionThreshold, _journalPendingFileIds.Count * 2);
                if (_journalIdsAppendedCount >= compactionTarget)
                {
                    bool stateWritten = false;
                    try
                    {
                        var pending = new List<ulong>(_journalPendingFileIds);
                        pending.Sort();
                        var payload = new RemoteRunJournalPayload
                        {
                            Magic = JournalMagic,
                            Version = JournalVersion,
                            SpillStreamName = _spillStreamName,
                            RunId = _runId,
                            ProviderTypeName = _providerTypeName,
                            BackendHint = _backendHint,
                            SweepEligible = _ownLockingVerified,
                            PendingFileIds = pending
                        };
                        WriteJournalStateAtomically_Locked(_ownJournalPath, payload);
                        stateWritten = true;
                        _ownJournalIdsStream.Seek(0, SeekOrigin.Begin);
                        _ownJournalIdsStream.SetLength(0);
                        _ownJournalIdsStream.Flush(flushToDisk: true);
                        _journalIdsAppendedCount = 0;
                        _journalIdsCompactionThreshold = 256;
                    }
                    catch (Exception ex)
                    {
                        if (stateWritten && _ownJournalIdsStream != null)
                        {
                            // Drop a potentially broken append handle if truncation/fsync failed so the next upload reopens cleanly.
                            try { _ownJournalIdsStream.Dispose(); } catch { }
                            _ownJournalIdsStream = null;
                        }
                        // Back off compaction threshold on local failure so later uploads do not repeat full rewrites every call.
                        _journalIdsCompactionThreshold = Math.Min(65536, _journalIdsCompactionThreshold * 2);
                        _journalIdsAppendedCount = 0;
                        _logger?.LogWarning(ex, "Optional remote spill journal compaction failed for stream '{StreamName}'; deferring next attempt.", _spillStreamName);
                    }
                }
            }
        }

        private void OnRemoteBlobDeletedForJournal(ulong fileId)
        {
            if (fileId == 0)
            {
                return;
            }
            lock (_journalLock)
            {
                _journalPendingFileIds.Remove(fileId);
            }
        }

        internal static bool IsJournalFileNameForStream(string fileName, string spillStreamName)
        {
            const string prefixHead = "spill_remote_";
            const string suffix = ".journal";
            if (!fileName.StartsWith(prefixHead, StringComparison.Ordinal) ||
                !fileName.EndsWith(suffix, StringComparison.Ordinal))
            {
                return false;
            }
            int expectedPrefixLen = prefixHead.Length + spillStreamName.Length + 1;
            if (fileName.Length <= expectedPrefixLen + suffix.Length)
            {
                return false;
            }
            if (!fileName.AsSpan(prefixHead.Length, spillStreamName.Length).Equals(spillStreamName.AsSpan(), StringComparison.Ordinal) ||
                fileName[prefixHead.Length + spillStreamName.Length] != '_')
            {
                return false;
            }
            string candidateRunId = fileName.Substring(expectedPrefixLen, fileName.Length - expectedPrefixLen - suffix.Length);
            return s_runIdRegex.IsMatch(candidateRunId);
        }

        private void ScanDeadJournalsLocallyOnce()
        {
            lock (_journalLock)
            {
                if (_deadJournalsScanned)
                {
                    return;
                }
                _deadJournalsScanned = true;

                if (string.IsNullOrWhiteSpace(_localSpillDirectory) || !System.IO.Directory.Exists(_localSpillDirectory))
                {
                    _uploadAdmissionOpen = true;
                    return;
                }

                string localDir = _localSpillDirectory;
                bool sweeperLockingVerified = _ownJournalPrepared && _ownJournalPath != null
                    ? ProbeSecondOpenFails(_ownJournalPath)
                    : ProbeDirectoryLockingEnforced(localDir);

                if (!sweeperLockingVerified)
                {
                    _logger?.LogWarning(
                        "Remote spill dead-journal sweep skipped for stream '{StreamName}': OS exclusive file locking is not enforced in '{Directory}'.",
                        _spillStreamName, localDir);
                    _uploadAdmissionOpen = true;
                    return;
                }

                IEnumerable<string> files;
                try
                {
                    // Scope scans to this stream's sanitized prefix so peer streams sharing a directory never contend on locks.
                    files = System.IO.Directory.EnumerateFiles(localDir, $"spill_remote_{_spillStreamName}_*.journal").ToList();
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    _uploadAdmissionOpen = true;
                    return;
                }

                ulong maxPendingId = 0;
                StringComparison pathCmp = OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
                string? ownFullPath = _ownJournalPath != null ? Path.GetFullPath(_ownJournalPath) : null;

                foreach (string file in files)
                {
                    if (!IsJournalFileNameForStream(Path.GetFileName(file), _spillStreamName))
                    {
                        continue;
                    }

                    string fullPath = Path.GetFullPath(file);
                    if (ownFullPath != null && string.Equals(fullPath, ownFullPath, pathCmp))
                    {
                        continue;
                    }

                    FileStream? fs = null;
                    try
                    {
                        fs = new FileStream(fullPath, FileMode.Open, FileAccess.ReadWrite, FileShare.None, 4096, FileOptions.None);
                    }
                    catch (IOException)
                    {
                        // Locked by an active peer run; never touch regardless of pause duration.
                        continue;
                    }
                    catch (UnauthorizedAccessException)
                    {
                        continue;
                    }

                    try
                    {
                        var payload = ReadJournalPayload_Locked(fullPath, fs, _logger, out bool companionReadIncomplete);
                        if (!IsMatchingSweepableDeadJournal(payload))
                        {
                            fs.Dispose();
                            continue;
                        }

                        if (payload!.PendingFileIds != null)
                        {
                            for (int i = 0; i < payload.PendingFileIds.Count; i++)
                            {
                                if (payload.PendingFileIds[i] > maxPendingId)
                                {
                                    maxPendingId = payload.PendingFileIds[i];
                                }
                            }
                        }

                        _deadJournalsPending.Add(new AcquiredDeadJournal(fullPath, fs, payload, companionReadIncomplete));
                        fs = null;
                    }
                    catch
                    {
                        // Malformed or unreadable journal; leave untouched.
                    }
                    finally
                    {
                        fs?.Dispose();
                    }
                }

                if (maxPendingId > 0)
                {
                    _directory.ApplyFileIdFloor(maxPendingId);
                }

                if (_deadJournalsPending.Count == 0)
                {
                    _uploadAdmissionOpen = true;
                }
                else
                {
                    _uploadAdmissionOpen = false;
                    _logger?.LogInformation(
                        "Remote spill stream '{StreamName}' acquired {DeadCount} dead local run journal(s) for cleanup before admitting remote uploads.",
                        _spillStreamName, _deadJournalsPending.Count);
                }

                SweepOrphanReadCacheDirectories_Locked(localDir);
            }
        }

        private void SweepOrphanReadCacheDirectories_Locked(string localDir)
        {
            string prefix = SpillRemoteReadCache.GetCacheDirectoryPrefix(_spillStreamName);
            IEnumerable<string> dirs;
            try
            {
                dirs = System.IO.Directory.EnumerateDirectories(localDir, $"{prefix}*");
            }
            catch
            {
                return;
            }

            foreach (string dir in dirs)
            {
                string dirName = Path.GetFileName(dir);
                if (!dirName.StartsWith(prefix, StringComparison.Ordinal))
                {
                    continue;
                }
                string candidateRunId = dirName.Substring(prefix.Length);
                if (string.Equals(candidateRunId, _runId, StringComparison.Ordinal) || !s_runIdRegex.IsMatch(candidateRunId))
                {
                    continue;
                }
                // Only remove cache directories that have no journal file (active runs lock their journal and dead journals clean up during sweep).
                string journalPath = Path.Combine(localDir, $"spill_remote_{_spillStreamName}_{candidateRunId}.journal");
                if (!File.Exists(journalPath))
                {
                    SpillRemoteReadCache.TryDeleteCacheDirectoryQuietly(dir);
                }
            }
        }

        private bool IsMatchingSweepableDeadJournal(RemoteRunJournalPayload? payload)
        {
            if (payload == null)
            {
                return false;
            }
            if (!string.Equals(payload.Magic, JournalMagic, StringComparison.Ordinal) ||
                payload.Version != JournalVersion ||
                !payload.SweepEligible)
            {
                return false;
            }
            if (string.IsNullOrEmpty(payload.RunId) ||
                !s_runIdRegex.IsMatch(payload.RunId) ||
                string.Equals(payload.RunId, _runId, StringComparison.Ordinal))
            {
                return false;
            }
            if (!string.Equals(payload.SpillStreamName, _spillStreamName, StringComparison.Ordinal) ||
                !string.Equals(payload.ProviderTypeName, _providerTypeName, StringComparison.Ordinal) ||
                !string.Equals(payload.BackendHint ?? string.Empty, _backendHint, StringComparison.Ordinal))
            {
                return false;
            }
            return true;
        }

        private async ValueTask<bool> SweepPendingDeadJournalsStepAsync(CancellationToken workerCt)
        {
            if (!_initialized)
            {
                return false;
            }

            if (TryEnterRemoteOp(out CancellationToken opToken) != RemoteOpAdmission.Admitted)
            {
                return false;
            }

            Interlocked.Increment(ref _sweepActiveCount);
            try
            {
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(opToken, workerCt);
                var ct = linked.Token;

                while (!ct.IsCancellationRequested)
                {
                    AcquiredDeadJournal? next;
                    lock (_journalLock)
                    {
                        if (_deadJournalsPending.Count == 0)
                        {
                            _uploadAdmissionOpen = true;
                            return true;
                        }
                        next = _deadJournalsPending[0];
                    }

                    bool swept = await SweepSingleDeadJournalAsync(next, ct).ConfigureAwait(false);
                    if (!swept)
                    {
                        return false;
                    }

                    lock (_journalLock)
                    {
                        int idx = _deadJournalsPending.IndexOf(next);
                        if (idx >= 0)
                        {
                            _deadJournalsPending.RemoveAt(idx);
                        }
                        if (_deadJournalsPending.Count == 0)
                        {
                            _uploadAdmissionOpen = true;
                            _logger?.LogInformation(
                                "Remote spill stream '{StreamName}' finished dead-journal cleanup; remote upload admission is now open.",
                                _spillStreamName);
                            OnDeadJournalSweepCompletedForTests?.Invoke();
                            return true;
                        }
                    }
                }

                return false;
            }
            finally
            {
                Interlocked.Decrement(ref _sweepActiveCount);
                ExitRemoteOp();
            }
        }

        private async ValueTask<bool> SweepSingleDeadJournalAsync(AcquiredDeadJournal dead, CancellationToken ct)
        {
            string deadRunId = dead.Payload.RunId;
            if (OnBeforeSweepDeadJournalForTests != null)
            {
                await OnBeforeSweepDeadJournalForTests(deadRunId, ct).ConfigureAwait(false);
            }
            if (ct.IsCancellationRequested || Volatile.Read(ref _disposed) != 0)
            {
                return false;
            }

            // Never delete a dead journal or open admission while companion .state/.ids files were transiently unreadable.
            if (dead.CompanionReadIncomplete)
            {
                bool stillIncomplete;
                ulong maxRefreshedId = 0;
                Exception? rereadError = null;
                lock (_journalLock)
                {
                    if (Volatile.Read(ref _disposed) != 0 || ct.IsCancellationRequested)
                    {
                        return false;
                    }
                    try
                    {
                        var refreshed = ReadJournalPayload_Locked(dead.FilePath, dead.LockStream, _logger, out stillIncomplete);
                        if (refreshed != null)
                        {
                            dead.Payload.PendingFileIds = refreshed.PendingFileIds;
                            if (refreshed.PendingFileIds != null)
                            {
                                for (int i = 0; i < refreshed.PendingFileIds.Count; i++)
                                {
                                    if (refreshed.PendingFileIds[i] > maxRefreshedId)
                                    {
                                        maxRefreshedId = refreshed.PendingFileIds[i];
                                    }
                                }
                            }
                        }
                        else
                        {
                            stillIncomplete = true;
                        }
                    }
                    catch (Exception ex)
                    {
                        rereadError = ex;
                        stillIncomplete = true;
                    }
                }

                if (maxRefreshedId > 0)
                {
                    _directory.ApplyFileIdFloor(maxRefreshedId);
                }

                if (stillIncomplete)
                {
                    RecordSweepFailure(rereadError ?? new IOException($"Companion metadata for dead remote spill run '{deadRunId}' is temporarily unreadable."));
                    return false;
                }

                // Clear only after ApplyFileIdFloor succeeds so an error never skips re-read or floor updates on retry.
                dead.CompanionReadIncomplete = false;
            }

            bool versionDeleteFailed = false;
            Exception? lastError = null;

            try
            {
                await _provider.DeleteStreamVersionAsync(_spillStreamName, deadRunId, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                return false;
            }
            catch (Exception ex) when (IsNotFoundException(ex))
            {
                // Already deleted; idempotent success.
            }
            catch (Exception ex)
            {
                versionDeleteFailed = true;
                lastError = NormalizeProviderException("sweep-delete-version", ex);
            }

            if (ct.IsCancellationRequested || Volatile.Read(ref _disposed) != 0)
            {
                return false;
            }

            var pendingIds = dead.Payload.PendingFileIds ?? new List<ulong>();
            var remainingIds = new List<ulong>();

            if (pendingIds.Count > 0)
            {
                if (_provider.SupportsFileListing)
                {
                    // Behavioral verification: upload admission is closed (0 blobs in currentRunId), so any
                    // PendingFileId still visible in GetStoredDataFileIdsAsync belongs to a flat/shared namespace.
                    HashSet<ulong>? visibleIds = null;
                    try
                    {
                        var listed = await _provider.GetStoredDataFileIdsAsync(ct).ConfigureAwait(false);
                        visibleIds = new HashSet<ulong>(listed);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        return false;
                    }
                    catch (Exception) when (ct.IsCancellationRequested)
                    {
                        return false;
                    }
                    catch (Exception ex)
                    {
                        lastError ??= NormalizeProviderException("sweep-list-files", ex);
                        remainingIds.AddRange(pendingIds);
                    }

                    if (visibleIds != null)
                    {
                        for (int i = 0; i < pendingIds.Count; i++)
                        {
                            if (ct.IsCancellationRequested || Volatile.Read(ref _disposed) != 0)
                            {
                                return false;
                            }
                            ulong id = pendingIds[i];
                            if (!visibleIds.Contains(id))
                            {
                                continue;
                            }
                            var (delOk, err) = await TryDeleteFileForSweepAsync(_provider, id, ct).ConfigureAwait(false);
                            if (!delOk)
                            {
                                if (ct.IsCancellationRequested)
                                {
                                    return false;
                                }
                                lastError ??= err;
                                remainingIds.Add(id);
                            }
                        }
                    }
                }
                else if (_providerFactory != null)
                {
                    IReservoirStorageProvider? tempProvider = null;
                    try
                    {
                        tempProvider = _providerFactory();
                        await tempProvider.InitializeAsync(new StorageProviderContext(_spillStreamName, deadRunId, _allocator), ct).ConfigureAwait(false);
                        for (int i = 0; i < pendingIds.Count; i++)
                        {
                            if (ct.IsCancellationRequested || Volatile.Read(ref _disposed) != 0)
                            {
                                return false;
                            }
                            ulong id = pendingIds[i];
                            var (delOk, err) = await TryDeleteFileForSweepAsync(tempProvider, id, ct).ConfigureAwait(false);
                            if (!delOk)
                            {
                                if (ct.IsCancellationRequested)
                                {
                                    return false;
                                }
                                lastError ??= err;
                                remainingIds.Add(id);
                            }
                        }
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        return false;
                    }
                    catch (Exception) when (ct.IsCancellationRequested)
                    {
                        return false;
                    }
                    catch (Exception ex)
                    {
                        lastError ??= NormalizeProviderException("sweep-temp-provider", ex);
                        if (remainingIds.Count == 0)
                        {
                            remainingIds.AddRange(pendingIds);
                        }
                    }
                    finally
                    {
                        try { tempProvider?.Dispose(); } catch { }
                    }
                }
                else
                {
                    // Caller-owned non-listing provider with upload admission strictly closed (0 blobs in currentRunId).
                    for (int i = 0; i < pendingIds.Count; i++)
                    {
                        if (ct.IsCancellationRequested || Volatile.Read(ref _disposed) != 0)
                        {
                            return false;
                        }
                        ulong id = pendingIds[i];
                        var (delOk, err) = await TryDeleteFileForSweepAsync(_provider, id, ct).ConfigureAwait(false);
                        if (!delOk)
                        {
                            if (ct.IsCancellationRequested)
                            {
                                return false;
                            }
                            lastError ??= err;
                            remainingIds.Add(id);
                        }
                    }
                }
            }

            if (ct.IsCancellationRequested || Volatile.Read(ref _disposed) != 0)
            {
                return false;
            }

            if (versionDeleteFailed || remainingIds.Count > 0)
            {
                // Preserve PendingFileIds when version deletion failed on a listing namespaced provider so _nextFileId floor stays intact.
                dead.Payload.PendingFileIds = (versionDeleteFailed && remainingIds.Count == 0 && pendingIds.Count > 0)
                    ? new List<ulong>(pendingIds)
                    : remainingIds;
                lock (_journalLock)
                {
                    if (Volatile.Read(ref _disposed) == 0 && !ct.IsCancellationRequested)
                    {
                        try
                        {
                            WriteJournalStateAtomically_Locked(dead.FilePath, dead.Payload);
                            TryDeleteFileQuietly(GetJournalIdsPath(dead.FilePath));
                        }
                        catch
                        {
                            // Keep existing durable journal, state, and append log intact on local rewrite error.
                        }
                    }
                }
                RecordSweepFailure(lastError ?? new IOException($"Failed to sweep dead remote spill run '{deadRunId}'."));
                _logger?.LogWarning(lastError,
                    "Remote spill dead-journal sweep for run '{DeadRunId}' failed ({Remaining} file(s) remaining); keeping remote upload admission closed.",
                    deadRunId, dead.Payload.PendingFileIds.Count);
                return false;
            }

            lock (_journalLock)
            {
                if (Volatile.Read(ref _disposed) != 0 || ct.IsCancellationRequested)
                {
                    return false;
                }
                DeleteJournalCompanionFilesQuietly(dead.FilePath);
                try { dead.LockStream.Dispose(); } catch { }
                TryDeleteFileQuietly(dead.FilePath);
                if (!string.IsNullOrEmpty(_localSpillDirectory))
                {
                    SpillRemoteReadCache.TryDeleteCacheDirectoryQuietly(
                        SpillRemoteReadCache.GetCacheDirectoryPath(_localSpillDirectory, _spillStreamName, deadRunId));
                }
            }
            Interlocked.Exchange(ref _consecutiveSweepFailures, 0);
            Volatile.Write(ref _nextSweepAttemptTickMs, 0);
            _logger?.LogInformation("Remote spill swept dead run '{DeadRunId}' and deleted its journal.", deadRunId);
            return true;
        }

        private async ValueTask<(bool Deleted, Exception? Error)> TryDeleteFileForSweepAsync(
            IReservoirStorageProvider targetProvider,
            ulong fileId,
            CancellationToken ct)
        {
            try
            {
                await targetProvider.DeleteDataFileAsync(fileId, ct).ConfigureAwait(false);
                return (true, null);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return (false, null);
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                return (false, null);
            }
            catch (Exception ex) when (IsNotFoundException(ex))
            {
                return (true, null);
            }
            catch (Exception ex)
            {
                return (false, NormalizeProviderException("sweep-delete-file", ex));
            }
        }

        private void ReleaseAcquiredDeadJournalsWithoutDeleting()
        {
            lock (_journalLock)
            {
                for (int i = 0; i < _deadJournalsPending.Count; i++)
                {
                    try { _deadJournalsPending[i].LockStream.Dispose(); } catch { }
                }
                _deadJournalsPending.Clear();
            }
        }

        private void CleanupRunOnDispose()
        {
            if (Volatile.Read(ref _hasUploadedAnyBlob) == 0)
            {
                // Unused-run fast path: zero remote cleanup calls; delete own journal if created.
                DeleteOwnJournalOnDispose();
                return;
            }

            var tracked = new List<(uint SlotId, uint Generation, ulong FileId)>();
            _directory.SnapshotTrackedBlobsForDispose(tracked);
            var uniqueIds = new HashSet<ulong>();
            for (int i = 0; i < tracked.Count; i++)
            {
                uniqueIds.Add(tracked[i].FileId);
            }
            lock (_deleteQueueLock)
            {
                foreach (var item in _deleteQueue)
                {
                    if (item.FileId != 0)
                    {
                        uniqueIds.Add(item.FileId);
                    }
                }
                _deleteQueue.Clear();
            }

            var failedIds = new List<ulong>();
            bool versionDeleteFailed = false;

            using var cleanupCts = new CancellationTokenSource(DisposeCleanupTimeoutForTests);
            var ct = cleanupCts.Token;

            // Delete the run version namespace first so namespaced providers reclaim all blobs in a single bulk operation.
            try
            {
                _provider.DeleteStreamVersionAsync(_spillStreamName, _runId, ct).GetAwaiter().GetResult();
            }
            catch (Exception ex) when (IsNotFoundException(ex))
            {
                // Already gone.
            }
            catch
            {
                versionDeleteFailed = true;
            }

            if (uniqueIds.Count > 0)
            {
                IEnumerable<ulong> idsToDelete = uniqueIds;
                if (!versionDeleteFailed && _provider.SupportsFileListing)
                {
                    try
                    {
                        var visible = new HashSet<ulong>(_provider.GetStoredDataFileIdsAsync(ct).GetAwaiter().GetResult());
                        var remainingVisible = new List<ulong>();
                        foreach (ulong id in uniqueIds)
                        {
                            if (visible.Contains(id))
                            {
                                remainingVisible.Add(id);
                            }
                        }
                        idsToDelete = remainingVisible;
                    }
                    catch
                    {
                        idsToDelete = uniqueIds;
                    }
                }

                foreach (ulong fileId in idsToDelete)
                {
                    if (ct.IsCancellationRequested)
                    {
                        failedIds.Add(fileId);
                        continue;
                    }
                    try
                    {
                        _provider.DeleteDataFileAsync(fileId, ct).GetAwaiter().GetResult();
                    }
                    catch (Exception ex) when (IsNotFoundException(ex))
                    {
                        // Already gone.
                    }
                    catch
                    {
                        failedIds.Add(fileId);
                    }
                }
            }

            if (failedIds.Count == 0 && !versionDeleteFailed)
            {
                DeleteOwnJournalOnDispose();
            }
            else
            {
                if (failedIds.Count == 0 && versionDeleteFailed && uniqueIds.Count > 0)
                {
                    failedIds.AddRange(uniqueIds);
                }
                PreserveOwnJournalOnIncompleteDispose(failedIds);
            }
        }

        private void DeleteOwnJournalOnDispose()
        {
            lock (_journalLock)
            {
                if (_ownJournalIdsStream != null)
                {
                    try { _ownJournalIdsStream.Dispose(); } catch { }
                    _ownJournalIdsStream = null;
                }
                if (_ownJournalPath != null)
                {
                    DeleteJournalCompanionFilesQuietly(_ownJournalPath);
                }
                if (_ownJournalStream != null)
                {
                    try { _ownJournalStream.Dispose(); } catch { }
                    _ownJournalStream = null;
                }
                if (_ownJournalPath != null)
                {
                    TryDeleteFileQuietly(_ownJournalPath);
                    _ownJournalPath = null;
                }
            }
        }

        private void PreserveOwnJournalOnIncompleteDispose(List<ulong> failedFileIds)
        {
            failedFileIds.Sort();
            lock (_journalLock)
            {
                if (_ownJournalStream != null && _ownJournalPath != null)
                {
                    bool stateUpdated = false;
                    try
                    {
                        var payload = new RemoteRunJournalPayload
                        {
                            Magic = JournalMagic,
                            Version = JournalVersion,
                            SpillStreamName = _spillStreamName,
                            RunId = _runId,
                            ProviderTypeName = _providerTypeName,
                            BackendHint = _backendHint,
                            SweepEligible = _ownLockingVerified,
                            PendingFileIds = failedFileIds
                        };
                        WriteJournalStateAtomically_Locked(_ownJournalPath, payload);
                        stateUpdated = true;
                    }
                    catch
                    {
                        // Immutable locked journal and pre-upload .ids/.state companions remain intact on local write error.
                    }
                    finally
                    {
                        if (_ownJournalIdsStream != null)
                        {
                            try { _ownJournalIdsStream.Dispose(); } catch { }
                            _ownJournalIdsStream = null;
                        }
                        if (stateUpdated)
                        {
                            TryDeleteFileQuietly(GetJournalIdsPath(_ownJournalPath));
                        }
                        try { _ownJournalStream.Dispose(); } catch { }
                        _ownJournalStream = null;
                    }
                }
            }
        }

        private static string GetJournalStatePath(string journalPath) => journalPath + ".state";
        private static string GetJournalTempPath(string journalPath) => journalPath + ".tmp";
        private static string GetJournalIdsPath(string journalPath) => journalPath + ".ids";

        private static void WriteInitialJournalPayload_Locked(FileStream stream, RemoteRunJournalPayload payload)
        {
            byte[] json = JsonSerializer.SerializeToUtf8Bytes(payload);
            stream.Seek(0, SeekOrigin.Begin);
            stream.Write(json, 0, json.Length);
            stream.Flush(flushToDisk: true);
        }

        private void WriteJournalStateAtomically_Locked(string journalPath, RemoteRunJournalPayload payload)
        {
            string tmpPath = GetJournalTempPath(journalPath);
            string statePath = GetJournalStatePath(journalPath);
            byte[] json = JsonSerializer.SerializeToUtf8Bytes(payload);
            try
            {
                using (var tmp = new FileStream(tmpPath, FileMode.Create, FileAccess.Write, FileShare.None, 4096, FileOptions.None))
                {
                    tmp.Write(json, 0, json.Length);
                    tmp.Flush(flushToDisk: true);
                }
                OnBeforeJournalStateWriteForTests?.Invoke(journalPath);
                File.Move(tmpPath, statePath, overwrite: true);
            }
            catch
            {
                TryDeleteFileQuietly(tmpPath);
                throw;
            }
        }

        private static RemoteRunJournalPayload? ReadJournalPayload_Locked(
            string journalPath,
            FileStream lockStream,
            ILogger? logger,
            out bool companionReadIncomplete)
        {
            companionReadIncomplete = false;
            lockStream.Seek(0, SeekOrigin.Begin);
            if (lockStream.Length <= 0)
            {
                return null;
            }
            var basePayload = JsonSerializer.Deserialize<RemoteRunJournalPayload>(lockStream);
            if (basePayload == null ||
                !string.Equals(basePayload.Magic, JournalMagic, StringComparison.Ordinal) ||
                basePayload.Version != JournalVersion ||
                string.IsNullOrEmpty(basePayload.RunId))
            {
                return null;
            }

            // Take identity and SweepEligible strictly from the OS-locked .journal; load PendingFileIds from .state union .ids.
            HashSet<ulong>? mergedIds = null;
            string statePath = GetJournalStatePath(journalPath);
            try
            {
                using var stateStream = new FileStream(statePath, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete);
                var statePayload = JsonSerializer.Deserialize<RemoteRunJournalPayload>(stateStream);
                if (statePayload != null &&
                    string.Equals(statePayload.Magic, JournalMagic, StringComparison.Ordinal) &&
                    statePayload.Version == JournalVersion &&
                    string.Equals(statePayload.RunId, basePayload.RunId, StringComparison.Ordinal) &&
                    string.Equals(statePayload.SpillStreamName, basePayload.SpillStreamName, StringComparison.Ordinal) &&
                    statePayload.PendingFileIds != null)
                {
                    mergedIds = new HashSet<ulong>(statePayload.PendingFileIds);
                }
                else
                {
                    logger?.LogWarning("Ignoring mismatched remote spill journal state file '{StatePath}' for run '{RunId}'.", statePath, basePayload.RunId);
                }
            }
            catch (FileNotFoundException)
            {
                // Companion .state absent; normal before compaction or incomplete dispose.
            }
            catch (DirectoryNotFoundException)
            {
                // Companion .state directory absent.
            }
            catch (JsonException ex)
            {
                logger?.LogWarning(ex, "Ignoring corrupt remote spill journal state file '{StatePath}' for run '{RunId}'.", statePath, basePayload.RunId);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                companionReadIncomplete = true;
                logger?.LogWarning(ex, "Temporarily unable to read remote spill journal state file '{StatePath}' for run '{RunId}'; will retry before cleanup.", statePath, basePayload.RunId);
            }

            string idsPath = GetJournalIdsPath(journalPath);
            try
            {
                using var idsStream = new FileStream(idsPath, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete);
                byte[] chunk = new byte[4096];
                int carry = 0;
                int read;
                while ((read = idsStream.Read(chunk, carry, chunk.Length - carry)) > 0)
                {
                    int available = carry + read;
                    int fullBytes = available - (available % sizeof(ulong));
                    for (int offset = 0; offset < fullBytes; offset += sizeof(ulong))
                    {
                        ulong id = BinaryPrimitives.ReadUInt64LittleEndian(chunk.AsSpan(offset, sizeof(ulong)));
                        if (id != 0)
                        {
                            mergedIds ??= new HashSet<ulong>(basePayload.PendingFileIds ?? new List<ulong>());
                            mergedIds.Add(id);
                        }
                    }
                    carry = available - fullBytes;
                    if (carry > 0)
                    {
                        Buffer.BlockCopy(chunk, fullBytes, chunk, 0, carry);
                    }
                }
            }
            catch (FileNotFoundException)
            {
                // Companion .ids absent; normal when .state already captured all IDs or no uploads ran.
            }
            catch (DirectoryNotFoundException)
            {
                // Companion .ids directory absent.
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                companionReadIncomplete = true;
                logger?.LogWarning(ex, "Temporarily unable to read remote spill journal append log '{IdsPath}' for run '{RunId}'; will retry before cleanup.", idsPath, basePayload.RunId);
            }

            if (mergedIds != null)
            {
                var sorted = new List<ulong>(mergedIds);
                sorted.Sort();
                basePayload.PendingFileIds = sorted;
            }

            return basePayload;
        }

        private static void DeleteJournalCompanionFilesQuietly(string journalPath)
        {
            TryDeleteFileQuietly(GetJournalStatePath(journalPath));
            TryDeleteFileQuietly(GetJournalTempPath(journalPath));
            TryDeleteFileQuietly(GetJournalIdsPath(journalPath));
        }

        private static void TryDeleteFileQuietly(string path)
        {
            try
            {
                if (File.Exists(path))
                {
                    File.Delete(path);
                }
            }
            catch
            {
                // Best-effort local journal cleanup.
            }
        }

        internal static bool IsNotFoundException(Exception ex)
        {
            if (ex is FileNotFoundException or DirectoryNotFoundException)
            {
                return true;
            }
            if (ex.InnerException != null && IsNotFoundException(ex.InnerException))
            {
                return true;
            }
            // Match Azure.RequestFailedException HTTP 404 without taking an Azure.Core reference in Storage.
            var statusProp = ex.GetType().GetProperty("Status", BindingFlags.Instance | BindingFlags.Public);
            if (statusProp != null && statusProp.PropertyType == typeof(int) && statusProp.GetValue(ex) is int status && status == 404)
            {
                return true;
            }
            return false;
        }
    }
}
