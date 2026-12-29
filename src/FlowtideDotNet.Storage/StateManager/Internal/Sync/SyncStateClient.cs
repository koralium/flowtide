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
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.Utils;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.ExceptionServices;

namespace FlowtideDotNet.Storage.StateManager.Internal.Sync
{
    internal class SyncStateClient<V, TMetadata> : StateClient, IStateClient<V, TMetadata>, ICacheEvictHandler, IStateSerializerInitializeReader, IStateSerializerCheckpointWriter
        where V : ICacheObject
        where TMetadata : class, IStorageMetadata
    {
        private enum EvictOutcome
        {
            HandledSkipped,
            HandledWrote,
            Declined,
            Impossible
        }

        /// <summary>
        /// A modified page: its write sequence, -1 for a delete.
        /// </summary>
        private readonly record struct Modified(long Sequence);

        /// <summary>
        /// One Commit's worth of pages, shared by the walk and on-fetch writes. Reused only
        /// after the previous worker, including its temporary-allocation cleanup, has finished.
        /// </summary>
        private sealed class CommitGeneration
        {
            /// <summary>
            /// Pending writes and the currently claimed key, guarded by the client's m_lock.
            /// The walk and fetch share these so each snapshot is written once.
            /// </summary>
            public Dictionary<long, Modified> Pending = new Dictionary<long, Modified>();
            public long WritingKey = -1;
            public long[] Keys = Array.Empty<long>();
            public readonly List<long> HeldKeys = new List<long>();
            public int Count;

            // Stored pages of a cleared tree, deleted after the walk
            public List<long>? ClearedPages;
            private int _smallGenerations;

            /// <summary>
            /// Net page count change, deletes in the walk take from it.
            /// </summary>
            public long NewPages;

            public bool PreviousCommitedOnce;
            public bool PreviousMetadataUpdated;
            public bool PreviousMetadataReplaced;

            /// <summary>
            /// The first preparation, write or cleanup failure. Cleared only once recovery has reset the client.
            /// </summary>
            public Exception? Failure;

            public void Capture(ref Dictionary<long, Modified> modified, ref List<long>? clearedPages, long newPages)
            {
                Debug.Assert(Pending.Count == 0 && WritingKey == -1 && ClearedPages == null);
                (Pending, modified) = (modified, Pending);
                (ClearedPages, clearedPages) = (clearedPages, null);
                Count = Pending.Count;
                NewPages = newPages;
                if (Keys.Length < Count)
                {
                    Keys = new long[Count + (Count >> 1) + 16];
                    _smallGenerations = 0;
                }
                else if (Count != 0)
                {
                    // An idle checkpoint says nothing about the size the client needs.
                    if (Keys.Length > Math.Max(4 * Count, 1024))
                    {
                        if (++_smallGenerations >= 8)
                        {
                            Keys = new long[Count + (Count >> 1) + 16];
                            _smallGenerations = 0;
                        }
                    }
                    else
                    {
                        _smallGenerations = 0;
                    }
                }
                Pending.Keys.CopyTo(Keys, 0);
            }
        }

        /// <summary>
        /// How long an eviction pass waits for the lock before it declines, one page write on most stores.
        /// </summary>
        private static readonly TimeSpan EvictWaitBudget = TimeSpan.FromMilliseconds(2);

        private bool disposedValue;
        private readonly StateManagerSync stateManager;
        private readonly string name;
        private readonly long metadataId;
        private StateClientMetadata<TMetadata> metadata;
        private readonly IPersistentStorageSession session;
        private readonly StateClientOptions<V> options;
        private readonly bool m_backgroundCommit;
        private readonly int m_bplusTreePageSize;
        private readonly int m_bplusTreePageSizeBytes;
        private readonly IMemoryAllocator memoryAllocator;

        /// <summary>
        /// Pages written since the last Commit, guarded by m_lock. Swapped with the generation at Commit.
        /// </summary>
        private Dictionary<long, Modified> m_modified;

        /// <summary>
        /// Reusable snapshot storage, including the last commit's failure until recovery.
        /// </summary>
        private readonly CommitGeneration m_commit = new CommitGeneration();

        /// <summary>
        /// The generation in flight, null when none, guarded by m_lock and read under m_commitEvictLock by the writers.
        /// </summary>
        private CommitGeneration? m_generation;
        // The worker can outlive the active snapshot during cleanup or a timed-out stop.
        // Keep its physical lifetime separate; disposal and recovery must join the actual task.
        private Task? m_commitTask;
        private Task? m_disposalTask;

        /// <summary>
        /// Set by a stop or an abandoned drain, the walk gives up at its next page. Cleared by the recovery pause.
        /// </summary>
        private bool m_stopRequested;

        /// <summary>
        /// Set by a structure reset, the next commit writes the metadata whatever its Updated flag says.
        /// </summary>
        private bool m_metadataReplaced;

        // Pages below this id may be stored, 0 for none
        private long m_storedBelow;

        // Stored pages of a cleared tree, the next commit deletes them
        private List<long>? m_clearedPages;

        private readonly object m_lock = new object();

        /// <summary>
        /// Per-page lock between the walk, the on-fetch writes and Evict, never disposed.
        /// </summary>
        private readonly SemaphoreSlim m_commitEvictLock = new SemaphoreSlim(1, 1);

        /// <summary>
        /// One session call at a time for a session that is not thread-safe, the walk writes
        /// while the operator reads. Taken inside m_commitEvictLock, never the other way.
        /// </summary>
        private readonly SemaphoreSlim? m_sessionLock;
        private readonly ISpillTree m_spillTree;

        /// <summary>
        /// Monotonic write generation, guarded by m_lock and never reset.
        /// The eviction dedup compares it against the stored spill version. Resetting it per commit
        /// would let a straddling eviction collide with a later write and drop a modified page.
        /// </summary>
        private long m_writeSequence;
        private long m_lifecycleEpoch;
        private bool m_warmPaused;
        private readonly Histogram<float>? m_persistenceReadMsHistogram;
        private readonly Histogram<float>? m_temporaryReadMsHistogram;
        private readonly Histogram<float>? m_temporaryWriteMsHistogram;
        private readonly TagList tagList;

        /// <summary>
        /// Direct mapped cache of entry references in front of the shared table.
        /// Slots are single references read atomically, the key is validated on the entry.
        /// Writes happen under m_lock, the GetValue fast path reads lock-free.
        /// </summary>
        private readonly S3FifoCacheEntry?[] _lookupTable;

        /// <summary>
        /// A constant divisor, so the hot path modulo is a multiply instead of a 64-bit divide.
        /// </summary>
        private const int LookupTableSize = 1009;

        /// <summary>
        /// Value of how many pages have changed since last commit.
        /// </summary>
        private long newPages;
        private long cacheMisses;

        /// <summary>
        /// Hits served by the lock-free lookup table, which bypass the shared table's hit
        /// counter. Plain increment, the client read path runs on one thread. Read with
        /// Volatile by the metric callback.
        /// </summary>
        private long m_lookupTableHits;


        public long CacheMisses => cacheMisses;

        private readonly Func<long, long> m_getPendingSpillVersionDelegate;

        public override long MetadataId => metadataId;

        public SyncStateClient(
            StateManagerSync stateManager,
            string name,
            long metadataId,
            StateClientMetadata<TMetadata> metadata,
            IPersistentStorageSession session,
            StateClientOptions<V> options,
            ISpillTree spillTree,
            Meter meter,
            bool backgroundCommit,
            int bplusTreePageSize,
            int bplusTreePageSizeBytes,
            IMemoryAllocator memoryAllocator)
        {
            this.stateManager = stateManager;
            this.name = name;
            this.metadataId = metadataId;
            this.metadata = metadata;
            this.session = session;
            this.options = options;
            this.m_spillTree = spillTree;
            this.m_backgroundCommit = backgroundCommit;
            this.m_bplusTreePageSize = bplusTreePageSize;
            this.m_bplusTreePageSizeBytes = bplusTreePageSizeBytes;
            this.memoryAllocator = memoryAllocator;
            m_getPendingSpillVersionDelegate = GetPendingSpillVersionForActiveGeneration;
            m_sessionLock = session.SupportsConcurrentReads ? null : new SemaphoreSlim(1, 1);
            m_modified = new Dictionary<long, Modified>();
            m_storedBelow = metadata.CommitedOnce ? stateManager.NextPageId : 0;
            if (!string.IsNullOrEmpty(name))
            {
                m_persistenceReadMsHistogram = meter.CreateHistogram<float>("flowtide_persistence_read_ms");
                m_temporaryReadMsHistogram = meter.CreateHistogram<float>("flowtide_temporary_read_ms");
                m_temporaryWriteMsHistogram = meter.CreateHistogram<float>("flowtide_temporary_write_ms");
            }
            tagList = options.TagList;
            tagList.Add("state_client", name);

            if (!string.IsNullOrEmpty(name))
            {
                meter.CreateObservableCounter("flowtide_state_client_lookup_hits", () =>
                {
                    return new Measurement<long>(Volatile.Read(ref m_lookupTableHits), tagList);
                });
            }

            _lookupTable = new S3FifoCacheEntry?[LookupTableSize];
            // The fast path bypasses the table's hit counters, feed its count to the idle check.
            stateManager.RegisterExternalHitCounter(() => Volatile.Read(ref m_lookupTableHits));
        }

        public TMetadata? Metadata
        {
            get
            {
                return metadata.Metadata;
            }
            set
            {
                metadata.Metadata = value;
            }
        }

        public int BPlusTreePageSize => m_bplusTreePageSize;

        public int BPlusTreePageSizeBytes => m_bplusTreePageSizeBytes;

        public bool AddOrUpdate(in long key, V value)
        {
            lock (m_lock)
            {
                if (m_generation != null && OwesCheckpointWrite_NoLock(key))
                {
                    // Pages retained across commits require a rent.
                    throw new InvalidOperationException($"Page '{key}' on state client '{name}' was written before its checkpoint write, a page kept across Commit must be rented.");
                }
                m_modified[key] = new Modified(++m_writeSequence);

                var modLookup = key % LookupTableSize;
                var lookupEntry = _lookupTable[modLookup];
                if (lookupEntry != null && lookupEntry.Key == key)
                {
                    bool updatedInPlace;
                    bool hadSpillCopy;
                    lock (lookupEntry)
                    {
                        lookupEntry.Version = lookupEntry.Version + 1;
                        // If it is not removed, we can return directly, otherwise it needs to be readded
                        updatedInPlace = !lookupEntry.Removed;
                        hadSpillCopy = lookupEntry.HasSpillCopy;
                        if (hadSpillCopy)
                        {
                            lookupEntry.HasSpillCopy = false;
                        }
                    }
                    if (updatedInPlace)
                    {
                        // Fast path only touches spill state when this entry actually has a spill copy.
                        if (hadSpillCopy)
                        {
                            m_spillTree.ReleaseCurrent(key);
                        }
                        return false;
                    }
                }

                var full = stateManager.AddOrUpdate(key, value, this, out var entry, out var slowHadSpill, out var insertedNew);
                Volatile.Write(ref _lookupTable[modLookup], entry);
                if (slowHadSpill || (insertedNew && m_spillTree.HasSpilledPages))
                {
                    m_spillTree.ReleaseCurrent(key);
                }
                return full;
            }
        }

        public Task WaitForNotFullAsync()
        {
            return stateManager.WaitForNotFullAsync();
        }

        /// <summary>
        /// Highest number of pages the caller may hold at once while working through a batch.
        /// Held pages cannot be evicted, so the cache decides how many it can spare.
        /// </summary>
        public int MaxHeldPages => stateManager.MaxHeldPages;

        /// <summary>
        /// Rents the page only when it is already cached, so a caller can hold pages it is
        /// certain to read without paying a read for the ones that are not there.
        /// </summary>
        public bool TryGetCachedValue(in long key, out V? value)
        {
            // A page owing its checkpoint write is handed out by GetValue only, which writes it first.
            var modLookup = key % LookupTableSize;
            var entry = Volatile.Read(ref _lookupTable[modLookup]);
            if (entry != null && entry.Key == key)
            {
                if (Volatile.Read(ref entry.OwesCheckpointWrite))
                {
                    value = default;
                    return false;
                }
                if (entry.TryRentValue())
                {
                    m_lookupTableHits++;
                    value = (V)entry.Value;
                    return true;
                }
            }
            // Lock-free probe, a miss never waits behind a commit.
            if (stateManager.TryRentCachedValue(key, out var cached))
            {
                if (Volatile.Read(ref cached.OwesCheckpointWrite))
                {
                    cached.Value.Return();
                    value = default;
                    return false;
                }
                // Publish under the lock like every other slot write.
                // A delete racing this leaves a stale slot the fast path already tolerates.
                lock (m_lock)
                {
                    Volatile.Write(ref _lookupTable[modLookup], cached);
                }
                value = (V)cached.Value;
                RecordFetch(Tree.Diagnostics.PageFetchCounters.SharedCacheHit, value);
                return true;
            }
            value = default;
            return false;
        }

        internal long LookupTableHitsForTests => Volatile.Read(ref m_lookupTableHits);

        public long DirectHits => Volatile.Read(ref m_lookupTableHits);

        // Null unless a diagnostics recorder lists this tree
        private Tree.Diagnostics.PageFetchCounters? m_fetchCounters;
        private Func<V, int>? m_fetchKind;

        public void SetFetchCounters(Tree.Diagnostics.PageFetchCounters counters, Func<V, int> kindOf)
        {
            m_fetchKind = kindOf;
            Volatile.Write(ref m_fetchCounters, counters);
        }

        private void RecordFetch(int outcome, V value)
        {
            var counters = Volatile.Read(ref m_fetchCounters);
            if (counters != null)
            {
                counters.Record(m_fetchKind!(value), outcome);
            }
        }

        internal List<long> ModifiedKeysForTests
        {
            get
            {
                lock (m_lock)
                {
                    return new List<long>(m_modified.Keys);
                }
            }
        }

        internal int ModifiedCountForTests
        {
            get
            {
                lock (m_lock)
                {
                    return m_modified.Count;
                }
            }
        }

        // EnsureCapacity(0) reports the capacity without growing it
        internal int ModifiedCapacityForTests
        {
            get
            {
                lock (m_lock)
                {
                    return m_modified.EnsureCapacity(0);
                }
            }
        }

        internal List<long> SpillVersionKeysForTests => m_spillTree.SpillVersionKeysForTests;

        internal bool HasSpillVersionForTests(long key) => m_spillTree.HasSpillVersionForTests(key);

        internal bool UsesOverlappedFileCacheReads => options.UseOverlappedFileCacheReads;

        internal bool IsDeletedForTests(long key)
        {
            lock (m_lock)
            {
                return IsDeleted_NoLock(key);
            }
        }

        internal bool IsOwedForTests(long key)
        {
            lock (m_lock)
            {
                return m_generation != null && OwesCheckpointWrite_NoLock(key);
            }
        }

        public bool HasSpilledPages => m_spillTree.HasSpilledPages;

        internal FlowtideDotNet.Storage.FileCache.IFileCache FileCacheForTests => m_spillTree.FileCacheForTests!;

        internal ISpillTreeDiagnostics SpillDiagnosticsForTests => m_spillTree;

        internal ISpillTree SpillTreeForTests => m_spillTree;

        internal SemaphoreSlim CommitEvictLockForTests => m_commitEvictLock;

        internal Func<long, int, ValueTask>? OnAfterCommitWalkPrepareForTests { get; set; }

        internal IStateSerializer<V>? ValueSerializerForTests => options.ValueSerializer;

        internal IStateSerializer<V>? PageSerializer => options.ValueSerializer;

        private bool OwesCheckpointWrite_NoLock(long key)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            return m_commit.Pending.ContainsKey(key) || m_commit.WritingKey == key;
        }

        private Task EnterSessionAsync()
        {
            return m_sessionLock?.WaitAsync() ?? Task.CompletedTask;
        }

        private void ExitSession()
        {
            m_sessionLock?.Release();
        }

        private Task SessionWrite(long key, SerializableObject value)
        {
            return m_sessionLock == null ? session.Write(key, value) : SessionWrite_Slow(key, value);
        }

        private async Task SessionWrite_Slow(long key, SerializableObject value)
        {
            await EnterSessionAsync();
            try
            {
                await session.Write(key, value);
            }
            finally
            {
                ExitSession();
            }
        }

        private Task SessionDelete(long key)
        {
            return m_sessionLock == null ? session.Delete(key) : SessionDelete_Slow(key);
        }

        private async Task SessionDelete_Slow(long key)
        {
            await EnterSessionAsync();
            try
            {
                await session.Delete(key);
            }
            finally
            {
                ExitSession();
            }
        }

        private ValueTask<ReadOnlyMemory<byte>> SessionRead(long key)
        {
            return m_sessionLock == null ? session.Read(key) : SessionRead_Slow(key);
        }

        private async ValueTask<ReadOnlyMemory<byte>> SessionRead_Slow(long key)
        {
            await EnterSessionAsync();
            try
            {
                return await session.Read(key);
            }
            finally
            {
                ExitSession();
            }
        }

        private ValueTask<T> SessionRead<T>(long key, IStateSerializer<T> serializer)
            where T : ICacheObject
        {
            return m_sessionLock == null ? session.Read(key, serializer) : SessionRead_Slow(key, serializer);
        }

        private async ValueTask<T> SessionRead_Slow<T>(long key, IStateSerializer<T> serializer)
            where T : ICacheObject
        {
            await EnterSessionAsync();
            try
            {
                return await session.Read(key, serializer);
            }
            finally
            {
                ExitSession();
            }
        }

        private Task SessionCommit()
        {
            return m_sessionLock == null ? session.Commit() : SessionCommit_Slow();
        }

        private async Task SessionCommit_Slow()
        {
            await EnterSessionAsync();
            try
            {
                await session.Commit();
            }
            finally
            {
                ExitSession();
            }
        }

        private async Task JoinQuietlyAsync(Task? commitTask, TimeSpan timeout)
        {
            if (commitTask == null)
            {
                return;
            }
            // A walk wedged on storage fails the recovery instead of hanging it, the retry joins again.
            if (!commitTask.IsCompleted && await Task.WhenAny(commitTask, Task.Delay(timeout)).ConfigureAwait(false) != commitTask)
            {
                throw new InvalidOperationException($"State client '{name}' is still writing its commit after {timeout}, storage may be wedged.");
            }
            // Completed here, its fault stays on the generation for the checkpoint.
            _ = commitTask.Exception;
        }

        internal override async Task PauseCommitsAsync(TimeSpan walkTimeout)
        {
            // The reset that follows is the response to a failed commit, its fault is not the caller's.
            // Commit publishes its walk under the lock, so a walk seen here after taking it is complete.
            while (true)
            {
                var commitTask = Volatile.Read(ref m_commitTask);
                await JoinQuietlyAsync(commitTask, walkTimeout);
                await m_commitEvictLock.WaitAsync();
                if (ReferenceEquals(Volatile.Read(ref m_commitTask), commitTask))
                {
                    // Consumed, the reset under this pause must not see the fault again.
                    Volatile.Write(ref m_commitTask, null);
                    // A stop request from an abandoned drain is done with, the client runs on after the reset.
                    Volatile.Write(ref m_stopRequested, false);
                    lock (m_lock)
                    {
                        m_warmPaused = true;
                        m_lifecycleEpoch++;
                    }
                    return;
                }
                // A commit slipped in between the join and the lock, join that one too.
                m_commitEvictLock.Release();
            }
        }

        internal override void ResumeCommits()
        {
            lock (m_lock)
            {
                m_warmPaused = false;
            }
            m_commitEvictLock.Release();
        }

        internal override bool HasCommitInFlight => Volatile.Read(ref m_commitTask) is { IsCompleted: false };
        internal override bool HasCommitFault => Volatile.Read(ref m_commit.Failure) != null;
        internal override Exception? CommitFault => Volatile.Read(ref m_commit.Failure);

        internal override void MarkCommitFault(Exception error)
        {
            Interlocked.CompareExchange(ref m_commit.Failure, error, null);
        }

        internal override void ClearCommitFault()
        {
            Volatile.Write(ref m_commit.Failure, null);
        }

        internal override void ForgetCheckpointedMetadata()
        {
            metadata.CommitedOnce = false;
        }

        internal override Task WaitForCommitAsync()
        {
            return Volatile.Read(ref m_commitTask) ?? Task.CompletedTask;
        }

        internal override void RequestStopCommits()
        {
            // The walk gives up at its next page, before the cache table goes away.
            Volatile.Write(ref m_stopRequested, true);
        }

        internal bool CommitedOnceForTests => metadata.CommitedOnce;

        public async ValueTask Commit()
        {
            Debug.Assert(options.ValueSerializer != null);

            // One generation in flight per client, a previous commit still running is joined first.
            await WaitForCommitAsync();
            lock (m_lock)
            {
                // Refused before anything is written, a failed commit only leaves with a recovery.
                var failure = Volatile.Read(ref m_commit.Failure);
                if (m_generation != null || failure != null)
                {
                    throw new InvalidOperationException($"State client '{name}' has a failed commit, it commits again after recovery.", failure);
                }
            }

            // The serializer checkpoint and the metadata are taken on the caller's thread, the
            // operator changes the tree metadata again as soon as this returns.
            var previousCommitedOnce = metadata.CommitedOnce;
            var previousMetadataUpdated = metadata.Metadata?.Updated ?? false;
            var previousMetadataReplaced = m_metadataReplaced;
            Task commitTask;
            await m_commitEvictLock.WaitAsync();
            try
            {
                lock (m_lock)
                {
                    var failure = Volatile.Read(ref m_commit.Failure);
                    if (m_generation != null || failure != null || HasCommitInFlight)
                    {
                        throw new InvalidOperationException(failure != null
                            ? $"State client '{name}' has a failed commit, it commits again after recovery."
                            : $"State client '{name}' already has a commit in flight.",
                            failure);
                    }
                }
                var generation = m_commit;
                generation.PreviousCommitedOnce = previousCommitedOnce;
                generation.PreviousMetadataUpdated = previousMetadataUpdated;
                generation.PreviousMetadataReplaced = previousMetadataReplaced;
                try
                {
                    await options.ValueSerializer.CheckpointAsync(this, metadata);
                    await WriteMetadata();
                    var nextPageId = stateManager.NextPageId;

                    lock (m_lock)
                    {
                        // Re-check lock-free MarkCommitFault before Capture so a concurrent FailStorage aborts cleanly.
                        ThrowIfFailed(generation);
                        generation.Capture(ref m_modified, ref m_clearedPages, Interlocked.Exchange(ref newPages, 0));
                        m_storedBelow = nextPageId;
                        m_generation = generation;
                        m_lifecycleEpoch++;
                    }

                    // A page someone still holds may be changed in place as soon as this returns, so
                    // its checkpoint copy is taken here. After this no pending page has a holder.
                    await WriteHeldPages(generation);

                    if (!m_backgroundCommit)
                    {
                        await CommitGenerationAsync(generation, lockHeld: true);
                        return;
                    }
                }
                catch (Exception e)
                {
                    // The metadata went into the session with the flag set, a failure before
                    // the session commit must take the flag back or recovery reads a page that never landed.
                    metadata.CommitedOnce = previousCommitedOnce;
                    m_metadataReplaced = previousMetadataReplaced;
                    if (metadata.Metadata != null)
                    {
                        metadata.Metadata.Updated = previousMetadataUpdated;
                    }
                    // Preparation failures use the same fault state as background and on-fetch writes.
                    generation.Failure ??= e;
                    throw;
                }

                // Published while the lock is held, so a pause that holds the lock has seen every walk.
                // Session writes mostly complete synchronously, run inline the walk would stay on the caller's thread.
                commitTask = Task.Factory.StartNew(static state =>
                {
                    var client = (SyncStateClient<V, TMetadata>)state!;
                    return client.CommitGenerationAsync(client.m_commit, lockHeld: false);
                }, this, CancellationToken.None, TaskCreationOptions.DenyChildAttach, TaskScheduler.Default).Unwrap();
                Volatile.Write(ref m_commitTask, commitTask);
            }
            finally
            {
                m_commitEvictLock.Release();
            }
        }

        /// <summary>
        /// Flags every cached generation page and writes the ones rented by someone other than
        /// the cache, caller holds m_commitEvictLock.
        /// </summary>
        private async Task WriteHeldPages(CommitGeneration generation)
        {
            var held = m_commit.HeldKeys;
            held.Clear();
            foreach (var kv in m_commit.Pending)
            {
                // A delete has no page, an evicted one has no entry until a reload makes a fresh one.
                if (kv.Value.Sequence == -1 || !stateManager.TryPeekCacheEntry(kv.Key, out var entry))
                {
                    continue;
                }
                // The fast paths decline the page until its write clears this.
                Volatile.Write(ref entry.OwesCheckpointWrite, true);
                if (entry.Value.RentCount > 1)
                {
                    held.Add(kv.Key);
                }
            }
            foreach (var key in held)
            {
                await WritePendingPage(key, generation);
            }
        }

        private enum WritePendingOutcome : byte
        {
            AlreadyWritten = 0,
            Written = 1,
            DeferForRemotePrefetch = 2
        }

        private long GetPendingSpillVersionForActiveGeneration(long key)
        {
            lock (m_lock)
            {
                var generation = m_generation;
                if (generation == null ||
                    Volatile.Read(ref m_stopRequested) ||
                    !generation.Pending.TryGetValue(key, out var p) ||
                    p.Sequence <= 0 ||
                    stateManager.TryPeekCacheEntry(key, out _))
                {
                    return -1;
                }
                return p.Sequence;
            }
        }

        private async Task CommitGenerationAsync(CommitGeneration generation, bool lockHeld)
        {
            Debug.Assert(options.ValueSerializer != null);
            try
            {
                var hook = stateManager.PageWriteHookForTests;
                if (generation.Count > 0)
                {
                    using var commitWalk = m_spillTree.BeginCommitWalk(
                        generation.Keys.AsMemory(0, generation.Count),
                        m_spillTree.IsRemoteEnabled ? m_getPendingSpillVersionDelegate : null);
                    var orderedKeys = commitWalk.OrderedKeys;
                    bool needsPrepare = commitWalk.NeedsPrepare;
                    for (int i = 0; i < orderedKeys.Length; i++)
                    {
                        var key = orderedKeys.Span[i];
                        ThrowIfStopRequested();
                        if (hook != null)
                        {
                            await hook(name, key);
                        }
                        bool wrotePage = false;
                        for (int attempt = 0; attempt < 2; attempt++)
                        {
                            if (!lockHeld)
                            {
                                if (needsPrepare)
                                {
                                    await commitWalk.PrepareAsync(i);
                                }
                                var afterPrepare = OnAfterCommitWalkPrepareForTests;
                                if (afterPrepare != null)
                                {
                                    await afterPrepare(key, attempt);
                                }
                                await m_commitEvictLock.WaitAsync();
                            }
                            else if (needsPrepare)
                            {
                                await commitWalk.PrepareAsync(i);
                            }
                            WritePendingOutcome outcome;
                            try
                            {
                                // Waited for the lock past a dispose, the table it reads from is gone.
                                ThrowIfStopRequested();
                                ThrowIfFailed(generation);
                                outcome = await WritePendingPageCore(key, generation, commitWalk, allowDeferRemote: !lockHeld && needsPrepare && attempt == 0);
                            }
                            finally
                            {
                                if (!lockHeld)
                                {
                                    m_commitEvictLock.Release();
                                }
                            }
                            if (outcome == WritePendingOutcome.DeferForRemotePrefetch)
                            {
                                continue;
                            }
                            wrotePage = outcome == WritePendingOutcome.Written;
                            break;
                        }
                        if (!wrotePage)
                        {
                            continue;
                        }
                        if (!lockHeld && (i & 255) == 255)
                        {
                            // Session writes mostly complete synchronously, hand the pool thread back now and then.
                            await Task.Yield();
                        }
                    }
                }
                var clearedPages = generation.ClearedPages;
                if (clearedPages != null)
                {
                    await DeleteClearedPages(clearedPages, generation, lockHeld);
                }
                ThrowIfStopRequested();

                // An on-fetch write still in flight holds the lock, it lands before the commit.
                if (!lockHeld)
                {
                    await m_commitEvictLock.WaitAsync();
                }
                try
                {
                    ThrowIfStopRequested();
                    ThrowIfFailed(generation);
                    lock (m_lock)
                    {
                        Debug.Assert(m_commit.Pending.Count == 0);
                    }

                    Debug.Assert(stateManager.m_metadata != null);
                    await SessionCommit();

                    // Update metadata counters only after commit succeeds.
                    Interlocked.Add(ref stateManager.m_metadata.PageCommits, (ulong)(generation.Count + (clearedPages?.Count ?? 0)));
                    Interlocked.Add(ref stateManager.m_metadata.PageCount, generation.NewPages);

                    lock (m_lock)
                    {
                        // Completed dictionaries must forget removed slots before reuse.
                        generation.Pending.Clear();
                        generation.ClearedPages = null;
                        m_generation = null;
                        m_lifecycleEpoch++;
                    }

                    // Worker cleanup shares the existing serialization gate.
                    m_spillTree.ClearTemporaryAllocations();
                    options.ValueSerializer.ClearTemporaryAllocations();
                }
                finally
                {
                    if (!lockHeld)
                    {
                        m_commitEvictLock.Release();
                    }
                }
            }
            catch (Exception e)
            {
                metadata.CommitedOnce = generation.PreviousCommitedOnce;
                m_metadataReplaced = generation.PreviousMetadataReplaced;
                if (metadata.Metadata != null)
                {
                    metadata.Metadata.Updated = generation.PreviousMetadataUpdated;
                }
                // A failure past the pages, the session commit, leaves the generation marked too.
                generation.Failure ??= e;
                throw;
            }
        }

        private async Task DeleteClearedPages(List<long> pages, CommitGeneration generation, bool lockHeld)
        {
            for (int i = 0; i < pages.Count; i++)
            {
                if (!lockHeld)
                {
                    await m_commitEvictLock.WaitAsync();
                }
                try
                {
                    ThrowIfStopRequested();
                    ThrowIfFailed(generation);
                    await SessionDelete(pages[i]);
                    generation.NewPages--;
                }
                finally
                {
                    if (!lockHeld)
                    {
                        m_commitEvictLock.Release();
                    }
                }
                if (!lockHeld && (i & 255) == 255)
                {
                    await Task.Yield();
                }
            }
        }

        private void ThrowIfStopRequested()
        {
            // Faulted, not returned, a checkpoint waiting on this walk must not take it as landed.
            if (Volatile.Read(ref m_stopRequested))
            {
                throw new FlowtideCommitStoppedException("The commit was given up on a stop request.");
            }
        }

        /// <summary>
        /// Rethrows an earlier page write failure as is, the checkpoint sees the storage error.
        /// </summary>
        private static void ThrowIfFailed(CommitGeneration generation)
        {
            var failure = Volatile.Read(ref generation.Failure);
            if (failure != null)
            {
                ExceptionDispatchInfo.Throw(failure);
            }
        }

        /// <summary>
        /// Claims and writes one snapshot, false if it was already written. Caller holds m_commitEvictLock.
        /// </summary>
        private async Task<bool> WritePendingPage(long key, CommitGeneration generation, ISpillCommitWalk? commitWalk = null)
        {
            return await WritePendingPageCore(key, generation, commitWalk, allowDeferRemote: false) == WritePendingOutcome.Written;
        }

        private async ValueTask<WritePendingOutcome> WritePendingPageCore(long key, CommitGeneration generation, ISpillCommitWalk? commitWalk, bool allowDeferRemote)
        {
            Debug.Assert(options.ValueSerializer != null);
            long version = 0;
            S3FifoCacheEntry? entry = null;
            try
            {
                lock (m_lock)
                {
                    if (!generation.Pending.Remove(key, out var pending))
                    {
                        return WritePendingOutcome.AlreadyWritten;
                    }
                    version = pending.Sequence;
                    generation.WritingKey = key;
                }
                if (version == -1)
                {
                    // deleted
                    await SessionDelete(key);

                    // Remove a page from the new pages counter
                    generation.NewPages--;
                    m_spillTree.Free(key);
                }
                else if (stateManager.TryRentCacheEntryForCommit(key, out entry))
                {
                    // Return the lookup's rent even when the write throws, a leaked rent keeps the page unevictable forever.
                    try
                    {
                        await SessionWrite(key, new SerializableObject(entry.Value, options.ValueSerializer));
                    }
                    finally
                    {
                        entry.Value.Return();
                    }
                    // The spill is older than what was just written.
                    m_spillTree.Free(key, version);
                }
                else
                {
                    OwnedSpillBytes ownedBytes;
                    if (commitWalk != null && commitWalk.TryTakePrefetchedOwned(key, version, out ownedBytes))
                    {
                        // Already prefetched outside m_commitEvictLock.
                    }
                    else if (allowDeferRemote && commitWalk != null && commitWalk.IsRemoteUncached(key, version))
                    {
                        // Offload moved this page to remote after PrepareAsync; restore Pending and prefetch outside m_commitEvictLock.
                        lock (m_lock)
                        {
                            generation.WritingKey = -1;
                            generation.Pending[key] = new Modified(version);
                        }
                        return WritePendingOutcome.DeferForRemotePrefetch;
                    }
                    else
                    {
                        ownedBytes = commitWalk != null
                            ? await commitWalk.ReadOwnedAsync(key, version)
                            : await m_spillTree.ReadOwnedAsync(key, version);
                    }
                    using (ownedBytes)
                    {
                        Volatile.Read(ref m_fetchCounters)?.RecordCheckpointCopyRead();
                        await SessionWrite(key, new SerializableObject(ownedBytes.Memory));
                        m_spillTree.Free(key, version);
                    }
                }
            }
            catch (Exception e)
            {
                // Still owed and never retried, the walk stops at its next page and reports this.
                lock (m_lock)
                {
                    generation.WritingKey = -1;
                    if (version != 0)
                    {
                        generation.Pending[key] = new Modified(version);
                    }
                }
                generation.Failure ??= e;
                throw;
            }
            lock (m_lock)
            {
                generation.WritingKey = -1;
                if (m_modified.TryGetValue(key, out var current) && current.Sequence == -1)
                {
                    // The delete waited for this write, see Delete.
                    Delete_NoLock(key);
                }
                else if (entry != null)
                {
                    // Deleted entries remain unavailable to racing cache probes.
                    Volatile.Write(ref entry.OwesCheckpointWrite, false);
                }
            }
            return WritePendingOutcome.Written;
        }

        /// <summary>
        /// Sets CommitedOnce before the write, Commit takes it back on any failure.
        /// </summary>
        private async Task WriteMetadata()
        {
            if (!metadata.CommitedOnce || m_metadataReplaced || (metadata.Metadata != null && metadata.Metadata.Updated))
            {
                metadata.CommitedOnce = true;
                m_metadataReplaced = false;
                var bytes = StateClientMetadataSerializer.Serialize(metadata);
                await SessionWrite(metadataId, new SerializableObject(bytes));
                if (metadata.Metadata != null)
                {
                    metadata.Metadata.Updated = false;
                }
            }
        }

        public void Delete(in long key)
        {
            lock (m_lock)
            {
                m_modified[key] = new Modified(-1);
                ClearLookupSlot_NoLock(key);
                if (m_generation != null && OwesCheckpointWrite_NoLock(key))
                {
                    // Keep the cache entry and spill until the checkpoint write lands.
                    return;
                }
                Delete_NoLock(key);
            }
        }

        /// <summary>
        /// Forgets a page that was never persisted.
        /// </summary>
        private protected void ForgetPage(long key, Action<long>? beforeCacheDelete)
        {
            lock (m_lock)
            {
                Debug.Assert(m_generation == null);
                m_modified.Remove(key);
                m_lifecycleEpoch++;
                ClearLookupSlot_NoLock(key);
                beforeCacheDelete?.Invoke(key);
                // Waits out an in-flight spill of the page
                stateManager.DeleteFromCache(key);
                m_spillTree.Free(key);
            }
        }

        private void Delete_NoLock(long key)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            ClearLookupSlot_NoLock(key);
            // Waits out any in-flight spill of the page before freeing spill storage.
            stateManager.DeleteFromCache(key);
            m_spillTree.Free(key);
        }

        /// <summary>
        /// Empties the slot only while it holds this key, a colliding page keeps its fast path.
        /// </summary>
        private void ClearLookupSlot_NoLock(long key)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            var modLookup = key % LookupTableSize;
            var slotEntry = _lookupTable[modLookup];
            if (slotEntry != null && slotEntry.Key == key)
            {
                Volatile.Write(ref _lookupTable[modLookup], null);
            }
        }

        public long AllocateTempPageId()
        {
            return stateManager.GetNewPageId();
        }

        public void FreeFromTempFileCache(in long key)
        {
            m_spillTree.FreeDirect(key);
        }

        public void ClearTempFileCacheAllocations()
        {
            m_spillTree.ClearTemporaryAllocations();
        }

        public ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, V?[] results)
        {
            ArgumentNullException.ThrowIfNull(results);
            int count = keys.Length;
            if (results.Length < count)
            {
                throw new ArgumentException("Results array is smaller than keys length.", nameof(results));
            }
            if (count == 0)
            {
                return ValueTask.CompletedTask;
            }
            Array.Clear(results, 0, count);
            if (count == 1)
            {
                var vt = GetValue(keys.Span[0]);
                if (vt.IsCompletedSuccessfully)
                {
                    results[0] = vt.Result;
                    return ValueTask.CompletedTask;
                }
                return FetchSingleSlowAsync(vt, results);
            }

            if (!m_spillTree.HasSpilledPages)
            {
                var span = keys.Span;
                for (int i = 0; i < count; i++)
                {
                    var vt = GetValue(span[i]);
                    if (vt.IsCompletedSuccessfully)
                    {
                        results[i] = vt.Result;
                    }
                    else
                    {
                        return FetchSequentialSlowAsync(keys, results, i, vt);
                    }
                }
                return ValueTask.CompletedTask;
            }

            if (Volatile.Read(ref m_generation) != null)
            {
                if (m_spillTree.SupportsBatchRead && m_spillTree.HasRemoteSpilledBlobs)
                {
                    return FetchUncachedBatchDuringCommitAsync(keys, results);
                }
                var span = keys.Span;
                for (int i = 0; i < count; i++)
                {
                    var vt = GetValue(span[i]);
                    if (vt.IsCompletedSuccessfully)
                    {
                        results[i] = vt.Result;
                    }
                    else
                    {
                        return FetchSequentialSlowAsync(keys, results, i, vt);
                    }
                }
                return ValueTask.CompletedTask;
            }

            return FetchUncachedBatchSpilledAsync(keys, results);
        }

        private CommitGeneration? ClassifyCommitBatchKeysSync(
            ReadOnlyMemory<long> keys,
            V?[] results,
            out long epochBefore,
            ref long[]? owedKeys,
            ref long[]? owedVers,
            ref int[]? owedFirstSlots,
            out int owedCount,
            ref (int FirstOwedIdx, int Slot)[]? dupOwedSlots,
            out int dupOwedCount,
            ref BatchSpillKeyMeta[]? nonOwedSpills,
            out int nonOwedCount,
            ref (int FirstNonOwedIdx, int Slot)[]? dupNonOwedSlots,
            out int dupNonOwedCount,
            ref int[]? remainingSlots,
            out int remainingCount)
        {
            int count = keys.Length;
            epochBefore = 0;
            owedCount = 0;
            dupOwedCount = 0;
            nonOwedCount = 0;
            dupNonOwedCount = 0;
            remainingCount = 0;
            Dictionary<long, int>? owedIndexMap = null;
            Dictionary<long, int>? nonOwedIndexMap = null;

            lock (m_lock)
            {
                var generation = m_generation;
                if (generation == null)
                {
                    return null;
                }
                epochBefore = m_lifecycleEpoch;
                var span = keys.Span;
                for (int i = 0; i < count; i++)
                {
                    long key = span[i];
                    if (IsDeleted_NoLock(key))
                    {
                        remainingSlots ??= System.Buffers.ArrayPool<int>.Shared.Rent(count);
                        remainingSlots[remainingCount++] = i;
                        continue;
                    }
                    bool owes = OwesCheckpointWrite_NoLock(key);
                    if (!owes && stateManager.TryRentCachedValue(key, out var cacheVal))
                    {
                        Volatile.Write(ref _lookupTable[key % LookupTableSize], cacheVal);
                        var shared = (V)cacheVal.Value;
                        results[i] = shared;
                        RecordFetch(Tree.Diagnostics.PageFetchCounters.SharedCacheHit, shared);
                        continue;
                    }
                    if (owes &&
                        !m_modified.ContainsKey(key) &&
                        generation.Pending.TryGetValue(key, out var pending) &&
                        pending.Sequence != -1 &&
                        !stateManager.TryPeekCacheEntry(key, out _) &&
                        m_spillTree.TryGetVersion(key, out long spillVer) &&
                        spillVer == pending.Sequence)
                    {
                        owedKeys ??= System.Buffers.ArrayPool<long>.Shared.Rent(count);
                        owedVers ??= System.Buffers.ArrayPool<long>.Shared.Rent(count);
                        owedFirstSlots ??= System.Buffers.ArrayPool<int>.Shared.Rent(count);
                        int existingIdx = FindIndexedKey(owedKeys, owedCount, ref owedIndexMap, key);
                        if (existingIdx >= 0)
                        {
                            dupOwedSlots ??= System.Buffers.ArrayPool<(int, int)>.Shared.Rent(count);
                            dupOwedSlots[dupOwedCount++] = (existingIdx, i);
                        }
                        else
                        {
                            if (owedIndexMap != null)
                            {
                                owedIndexMap[key] = owedCount;
                            }
                            owedKeys[owedCount] = key;
                            owedVers[owedCount] = pending.Sequence;
                            owedFirstSlots[owedCount] = i;
                            owedCount++;
                        }
                    }
                    else if (!owes && m_spillTree.TryGetVersion(key, out long nonOwedSpillVer))
                    {
                        nonOwedSpills ??= System.Buffers.ArrayPool<BatchSpillKeyMeta>.Shared.Rent(count);
                        int existingIdx = FindIndexedMetaKey(nonOwedSpills, nonOwedCount, ref nonOwedIndexMap, key);
                        if (existingIdx >= 0)
                        {
                            dupNonOwedSlots ??= System.Buffers.ArrayPool<(int, int)>.Shared.Rent(count);
                            dupNonOwedSlots[dupNonOwedCount++] = (existingIdx, i);
                        }
                        else
                        {
                            if (nonOwedIndexMap != null)
                            {
                                nonOwedIndexMap[key] = nonOwedCount;
                            }
                            bool hadMod = m_modified.TryGetValue(key, out var mod);
                            nonOwedSpills[nonOwedCount++] = new BatchSpillKeyMeta(key, i, hadMod, hadMod ? mod.Sequence : 0, nonOwedSpillVer);
                        }
                    }
                    else
                    {
                        remainingSlots ??= System.Buffers.ArrayPool<int>.Shared.Rent(count);
                        remainingSlots[remainingCount++] = i;
                    }
                }
                return generation;
            }
        }

        private static int FindIndexedKey(long[] keys, int count, ref Dictionary<long, int>? map, long key)
        {
            if (map != null)
            {
                return map.TryGetValue(key, out int idx) ? idx : -1;
            }
            if (count >= 16)
            {
                map = new Dictionary<long, int>(count * 2);
                for (int j = 0; j < count; j++)
                {
                    map[keys[j]] = j;
                }
                return map.TryGetValue(key, out int idx) ? idx : -1;
            }
            for (int j = 0; j < count; j++)
            {
                if (keys[j] == key)
                {
                    return j;
                }
            }
            return -1;
        }

        private static int FindIndexedMetaKey(BatchSpillKeyMeta[] items, int count, ref Dictionary<long, int>? map, long key)
        {
            if (map != null)
            {
                return map.TryGetValue(key, out int idx) ? idx : -1;
            }
            if (count >= 16)
            {
                map = new Dictionary<long, int>(count * 2);
                for (int j = 0; j < count; j++)
                {
                    map[items[j].Key] = j;
                }
                return map.TryGetValue(key, out int idx) ? idx : -1;
            }
            for (int j = 0; j < count; j++)
            {
                if (items[j].Key == key)
                {
                    return j;
                }
            }
            return -1;
        }

        private async ValueTask<bool> TryWriteClaimedOwnedPendingPageAsync(CommitGeneration generation, long epochBefore, long key, long ver, ReadOnlyMemory<byte> rawBytes)
        {
            await m_commitEvictLock.WaitAsync().ConfigureAwait(false);
            try
            {
                if (!ReferenceEquals(m_generation, generation) || Volatile.Read(ref m_stopRequested))
                {
                    return false;
                }
                ThrowIfFailed(generation);

                bool claimed;
                bool alreadyPersistedAndClean = false;
                lock (m_lock)
                {
                    if (m_lifecycleEpoch != epochBefore)
                    {
                        return false;
                    }
                    if (generation.Pending.TryGetValue(key, out var p) && p.Sequence == ver)
                    {
                        generation.Pending.Remove(key);
                        generation.WritingKey = key;
                        claimed = true;
                    }
                    else
                    {
                        claimed = false;
                        // If the background walk already persisted this exact snapshot and no new modification/delete occurred, reuse the bytes in hand.
                        alreadyPersistedAndClean = !Volatile.Read(ref m_stopRequested) &&
                            !generation.Pending.ContainsKey(key) &&
                            generation.WritingKey != key &&
                            !m_modified.ContainsKey(key) &&
                            !IsDeleted_NoLock(key);
                    }
                }

                if (!claimed)
                {
                    return alreadyPersistedAndClean;
                }

                try
                {
                    await SessionWrite(key, new SerializableObject(rawBytes)).ConfigureAwait(false);
                    Volatile.Read(ref m_fetchCounters)?.RecordCheckpointCopyRead();
                    m_spillTree.Free(key, ver);
                }
                catch (Exception e)
                {
                    lock (m_lock)
                    {
                        generation.WritingKey = -1;
                        generation.Pending[key] = new Modified(ver);
                    }
                    generation.Failure ??= e;
                    throw;
                }

                bool deletedAfter;
                bool hadModAfter;
                lock (m_lock)
                {
                    generation.WritingKey = -1;
                    hadModAfter = m_modified.TryGetValue(key, out var current);
                    deletedAfter = hadModAfter && current.Sequence == -1;
                    if (deletedAfter)
                    {
                        Delete_NoLock(key);
                    }
                }

                return !deletedAfter && !hadModAfter;
            }
            finally
            {
                m_commitEvictLock.Release();
            }
        }

        private void ResolveDuplicateOwedSlots(
            (int FirstIdx, int Slot)[]? dupSlots,
            int dupCount,
            int[] firstSlots,
            V?[] results,
            int totalCount,
            ref int[]? remainingSlots,
            ref int remainingCount)
        {
            if (dupSlots == null)
            {
                return;
            }
            for (int d = 0; d < dupCount; d++)
            {
                var (firstIdx, dupSlot) = dupSlots[d];
                var val = results[firstSlots[firstIdx]];
                if (val != null && val.TryRent())
                {
                    results[dupSlot] = val;
                    Interlocked.Increment(ref cacheMisses);
                    stateManager.RecordReadCacheMiss();
                    RecordFetch(Tree.Diagnostics.PageFetchCounters.SharedCacheHit, val);
                }
                else
                {
                    remainingSlots ??= System.Buffers.ArrayPool<int>.Shared.Rent(totalCount);
                    remainingSlots[remainingCount++] = dupSlot;
                }
            }
        }

        private void ResolveDuplicateNonOwedSlots(
            (int FirstIdx, int Slot)[]? dupSlots,
            int dupCount,
            BatchSpillKeyMeta[] firstMetas,
            V?[] results,
            int totalCount,
            ref int[]? remainingSlots,
            ref int remainingCount)
        {
            if (dupSlots == null)
            {
                return;
            }
            for (int d = 0; d < dupCount; d++)
            {
                var (firstIdx, dupSlot) = dupSlots[d];
                var val = results[firstMetas[firstIdx].Slot];
                if (val != null && val.TryRent())
                {
                    results[dupSlot] = val;
                    Interlocked.Increment(ref cacheMisses);
                    stateManager.RecordReadCacheMiss();
                    RecordFetch(Tree.Diagnostics.PageFetchCounters.SharedCacheHit, val);
                }
                else
                {
                    remainingSlots ??= System.Buffers.ArrayPool<int>.Shared.Rent(totalCount);
                    remainingSlots[remainingCount++] = dupSlot;
                }
            }
        }

        private async ValueTask FetchUncachedBatchDuringCommitAsync(ReadOnlyMemory<long> keys, V?[] results)
        {
            Debug.Assert(options.ValueSerializer != null);
            int count = keys.Length;
            long[]? owedKeys = null;
            long[]? owedVers = null;
            int[]? owedFirstSlots = null;
            (int FirstOwedIdx, int Slot)[]? dupOwedSlots = null;
            BatchSpillKeyMeta[]? nonOwedSpills = null;
            (int FirstNonOwedIdx, int Slot)[]? dupNonOwedSlots = null;
            int[]? remainingSlots = null;
            OwnedSpillBytes[]? ownedBufs = null;
            int owedCount = 0;

            try
            {
                var generation = ClassifyCommitBatchKeysSync(
                    keys,
                    results,
                    out long epochBefore,
                    ref owedKeys,
                    ref owedVers,
                    ref owedFirstSlots,
                    out owedCount,
                    ref dupOwedSlots,
                    out int dupOwedCount,
                    ref nonOwedSpills,
                    out int nonOwedCount,
                    ref dupNonOwedSlots,
                    out int dupNonOwedCount,
                    ref remainingSlots,
                    out int remainingCount);

                if (generation == null)
                {
                    await FetchUncachedBatchSpilledAsync(keys, results).ConfigureAwait(false);
                    return;
                }

                if (owedCount > 0)
                {
                    ownedBufs = System.Buffers.ArrayPool<OwnedSpillBytes>.Shared.Rent(owedCount);
                    Array.Clear(ownedBufs, 0, owedCount);

                    var sw = ValueStopwatch.StartNew();
                    await m_spillTree.ReadOwnedBatchAsync(
                        owedKeys.AsMemory(0, owedCount),
                        owedVers.AsMemory(0, owedCount),
                        ownedBufs).ConfigureAwait(false);
                    float perOpMs = m_temporaryReadMsHistogram != null
                        ? (float)(sw.GetElapsedTime().TotalMilliseconds / owedCount)
                        : 0f;

                    // Acquire and release m_commitEvictLock per page so concurrent evictions are never starved across a wave.
                    for (int i = 0; i < owedCount; i++)
                    {
                        if (!ownedBufs[i].IsValid)
                        {
                            remainingSlots ??= System.Buffers.ArrayPool<int>.Shared.Rent(count);
                            remainingSlots[remainingCount++] = owedFirstSlots![i];
                            continue;
                        }

                        long key = owedKeys![i];
                        long ver = owedVers![i];
                        var mem = ownedBufs[i].Memory;
                        bool ready = await TryWriteClaimedOwnedPendingPageAsync(generation, epochBefore, key, ver, mem).ConfigureAwait(false);
                        if (!ready)
                        {
                            ownedBufs[i].Dispose();
                            ownedBufs[i] = default;
                            remainingSlots ??= System.Buffers.ArrayPool<int>.Shared.Rent(count);
                            remainingSlots[remainingCount++] = owedFirstSlots![i];
                            continue;
                        }

                        var loaded = mem.Length == 0
                            ? options.ValueSerializer.Deserialize(System.Buffers.ReadOnlySequence<byte>.Empty, 0)
                            : options.ValueSerializer.Deserialize(new System.Buffers.ReadOnlySequence<byte>(mem), mem.Length);
                        ownedBufs[i].Dispose();
                        ownedBufs[i] = default;
                        var admitted = AdmitLoadedValue(key, loaded, checkModification: true, hadModBefore: false, modSeqBefore: 0, fromSpill: false);
                        results[owedFirstSlots![i]] = admitted;
                        Interlocked.Increment(ref cacheMisses);
                        stateManager.RecordReadCacheMiss();
                        RecordFetch(Tree.Diagnostics.PageFetchCounters.SpillRead, admitted);
                        if (m_temporaryReadMsHistogram != null)
                        {
                            m_temporaryReadMsHistogram.Record(perOpMs, tagList);
                        }
                    }

                    ResolveDuplicateOwedSlots(dupOwedSlots, dupOwedCount, owedFirstSlots!, results, count, ref remainingSlots, ref remainingCount);
                }

                if (nonOwedCount > 0)
                {
                    if (nonOwedCount == 1)
                    {
                        results[nonOwedSpills![0].Slot] = await GetValue(nonOwedSpills[0].Key).ConfigureAwait(false);
                    }
                    else
                    {
                        var batchKeys = System.Buffers.ArrayPool<long>.Shared.Rent(nonOwedCount);
                        var batchValues = System.Buffers.ArrayPool<V?>.Shared.Rent(nonOwedCount);
                        Array.Clear(batchValues, 0, nonOwedCount);
                        try
                        {
                            for (int k = 0; k < nonOwedCount; k++)
                            {
                                batchKeys[k] = nonOwedSpills![k].Key;
                            }
                            var sw = ValueStopwatch.StartNew();
                            await m_spillTree.ReadBatchAsync<V>(batchKeys.AsMemory(0, nonOwedCount), options.ValueSerializer, batchValues, allowMissing: true).ConfigureAwait(false);
                            float perOpMs = m_temporaryReadMsHistogram != null
                                ? (float)(sw.GetElapsedTime().TotalMilliseconds / nonOwedCount)
                                : 0f;

                            for (int k = 0; k < nonOwedCount; k++)
                            {
                                var meta = nonOwedSpills![k];
                                var value = batchValues[k];
                                batchValues[k] = default;
                                if (value != null && TryAdmitPrefetchedSpillValue(meta.Key, value, epochBefore, in meta, throwOnModification: true, allowActiveGeneration: true))
                                {
                                    results[meta.Slot] = value;
                                    Interlocked.Increment(ref cacheMisses);
                                    stateManager.RecordReadCacheMiss();
                                    RecordFetch(Tree.Diagnostics.PageFetchCounters.SpillRead, value);
                                    if (m_temporaryReadMsHistogram != null)
                                    {
                                        m_temporaryReadMsHistogram.Record(perOpMs, tagList);
                                    }
                                }
                                else
                                {
                                    remainingSlots ??= System.Buffers.ArrayPool<int>.Shared.Rent(count);
                                    remainingSlots[remainingCount++] = meta.Slot;
                                }
                            }
                        }
                        finally
                        {
                            for (int k = 0; k < nonOwedCount; k++)
                            {
                                if (batchValues[k] != null)
                                {
                                    batchValues[k]!.Return();
                                    batchValues[k] = default;
                                }
                            }
                            System.Buffers.ArrayPool<V?>.Shared.Return(batchValues);
                            System.Buffers.ArrayPool<long>.Shared.Return(batchKeys);
                        }
                    }

                    ResolveDuplicateNonOwedSlots(dupNonOwedSlots, dupNonOwedCount, nonOwedSpills!, results, count, ref remainingSlots, ref remainingCount);
                }

                if (remainingCount > 0)
                {
                    for (int r = 0; r < remainingCount; r++)
                    {
                        int slot = remainingSlots![r];
                        results[slot] = await GetValue(keys.Span[slot]).ConfigureAwait(false);
                    }
                }
            }
            catch
            {
                for (int i = 0; i < count; i++)
                {
                    var val = results[i];
                    if (val != null)
                    {
                        results[i] = default;
                        val.Return();
                    }
                }
                throw;
            }
            finally
            {
                if (ownedBufs != null)
                {
                    for (int i = 0; i < owedCount; i++)
                    {
                        ownedBufs[i].Dispose();
                    }
                    Array.Clear(ownedBufs, 0, owedCount);
                    System.Buffers.ArrayPool<OwnedSpillBytes>.Shared.Return(ownedBufs);
                }
                if (owedKeys != null) System.Buffers.ArrayPool<long>.Shared.Return(owedKeys);
                if (owedVers != null) System.Buffers.ArrayPool<long>.Shared.Return(owedVers);
                if (owedFirstSlots != null) System.Buffers.ArrayPool<int>.Shared.Return(owedFirstSlots);
                if (dupOwedSlots != null) System.Buffers.ArrayPool<(int, int)>.Shared.Return(dupOwedSlots);
                if (nonOwedSpills != null) System.Buffers.ArrayPool<BatchSpillKeyMeta>.Shared.Return(nonOwedSpills);
                if (dupNonOwedSlots != null) System.Buffers.ArrayPool<(int, int)>.Shared.Return(dupNonOwedSlots);
                if (remainingSlots != null) System.Buffers.ArrayPool<int>.Shared.Return(remainingSlots);
            }
        }

        private readonly struct BatchSpillKeyMeta
        {
            public readonly long Key;
            public readonly int Slot;
            public readonly bool HadModBefore;
            public readonly long ModSeqBefore;
            public readonly long SpillVersionBefore;

            public BatchSpillKeyMeta(long key, int slot, bool hadModBefore, long modSeqBefore, long spillVersionBefore)
            {
                Key = key;
                Slot = slot;
                HadModBefore = hadModBefore;
                ModSeqBefore = modSeqBefore;
                SpillVersionBefore = spillVersionBefore;
            }
        }

        private bool TryAdmitPrefetchedSpillValue(long key, V value, long epochBefore, in BatchSpillKeyMeta meta, bool throwOnModification, bool allowActiveGeneration = false)
        {
            if (!value.TryRent())
            {
                value.Return();
                throw new InvalidOperationException("Could not rent value when fetched from storage.");
            }
            bool admitted = false;
            try
            {
                lock (m_lock)
                {
                    if (m_lifecycleEpoch == epochBefore &&
                        (allowActiveGeneration ? !OwesCheckpointWrite_NoLock(key) : m_generation == null) &&
                        !IsDeleted_NoLock(key))
                    {
                        bool hadModNow = m_modified.TryGetValue(key, out var modNow);
                        if (hadModNow != meta.HadModBefore || (hadModNow && modNow.Sequence != meta.ModSeqBefore))
                        {
                            if (throwOnModification)
                            {
                                throw new InvalidOperationException("Cannot add a new value to the cache with the same key.");
                            }
                            return false;
                        }
                        if (m_spillTree.HasVersion(key, meta.SpillVersionBefore))
                        {
                            admitted = stateManager.TryAddIfAbsentNoSpin(key, value, this, hasSpillCopy: true);
                        }
                    }
                }
                return admitted;
            }
            finally
            {
                if (!admitted)
                {
                    // Release both the caller rent taken above and the initial deserialization rent.
                    value.Return();
                    value.Return();
                }
            }
        }

        private sealed class StateBatchPrefetchHandle : IStateBatchPrefetchHandle<V>
        {
            private const int StateOpen = 0;
            private const int StateCompleting = 1;
            private const int StateCleaning = 2;
            private const int StateDisposed = 3;

            private readonly SyncStateClient<V, TMetadata> _client;
            private readonly int _totalCount;
            private readonly long _epochBefore;
            private ISpillBatchReadHandle? _spillHandle;
            private long[]? _fileMissKeys;
            private BatchSpillKeyMeta[]? _fileMissMeta;
            private int _fileMissCount;
            private (int FirstMissIndex, int Slot)[]? _dupFileSlots;
            private int _dupFileCount;
            private (long Key, int Slot)[]? _otherSlots;
            private int _otherCount;
            private int _state;
            private TaskCompletionSource? _cleanupTcs;

            public StateBatchPrefetchHandle(
                SyncStateClient<V, TMetadata> client,
                int totalCount,
                long epochBefore,
                long[] fileMissKeys,
                BatchSpillKeyMeta[] fileMissMeta,
                int fileMissCount,
                (int FirstMissIndex, int Slot)[]? dupFileSlots,
                int dupFileCount,
                (long Key, int Slot)[]? otherSlots,
                int otherCount)
            {
                _client = client;
                _totalCount = totalCount;
                _epochBefore = epochBefore;
                _fileMissKeys = fileMissKeys;
                _fileMissMeta = fileMissMeta;
                _fileMissCount = fileMissCount;
                _dupFileSlots = dupFileSlots;
                _dupFileCount = dupFileCount;
                _otherSlots = otherSlots;
                _otherCount = otherCount;
            }

            public void AttachSpillHandle(ISpillBatchReadHandle spillHandle)
            {
                _spillHandle = spillHandle;
            }

            public async ValueTask CompleteAsync(V?[] results)
            {
                if (Interlocked.CompareExchange(ref _state, StateCompleting, StateOpen) != StateOpen)
                {
                    throw new ObjectDisposedException(nameof(StateBatchPrefetchHandle));
                }

                bool resultsCleared = false;
                V?[]? batchValues = null;
                try
                {
                    ArgumentNullException.ThrowIfNull(results);
                    if (results.Length < _totalCount)
                    {
                        throw new ArgumentException("Results array is smaller than prefetched keys length.", nameof(results));
                    }

                    Array.Clear(results, 0, _totalCount);
                    resultsCleared = true;

                    var fileMissMeta = _fileMissMeta!;
                    if (Volatile.Read(ref _client.m_lifecycleEpoch) != _epochBefore ||
                        Volatile.Read(ref _client.m_generation) != null)
                    {
                        var spill = _spillHandle;
                        _spillHandle = null;
                        if (spill != null)
                        {
                            await spill.DisposeAsync().ConfigureAwait(false);
                        }
                        for (int k = 0; k < _fileMissCount; k++)
                        {
                            results[fileMissMeta[k].Slot] = await _client.GetValue(fileMissMeta[k].Key).ConfigureAwait(false);
                        }
                    }
                    else
                    {
                        Debug.Assert(_client.options.ValueSerializer != null);
                        batchValues = System.Buffers.ArrayPool<V?>.Shared.Rent(_fileMissCount);
                        Array.Clear(batchValues, 0, _fileMissCount);
                        var sw = ValueStopwatch.StartNew();
                        var spill = _spillHandle!;
                        _spillHandle = null;
                        await spill.CompleteAsync<V>(_client.options.ValueSerializer, batchValues, allowMissing: true).ConfigureAwait(false);
                        float perOpMs = _client.m_temporaryReadMsHistogram != null
                            ? (float)(sw.GetElapsedTime().TotalMilliseconds / _fileMissCount)
                            : 0f;

                        for (int k = 0; k < _fileMissCount; k++)
                        {
                            var meta = fileMissMeta[k];
                            var value = batchValues[k];
                            batchValues[k] = default;
                            if (value != null && _client.TryAdmitPrefetchedSpillValue(meta.Key, value, _epochBefore, in meta, throwOnModification: false))
                            {
                                results[meta.Slot] = value;
                                Interlocked.Increment(ref _client.cacheMisses);
                                _client.stateManager.RecordReadCacheMiss();
                                _client.RecordFetch(Tree.Diagnostics.PageFetchCounters.SpillRead, value);
                                if (_client.m_temporaryReadMsHistogram != null)
                                {
                                    _client.m_temporaryReadMsHistogram.Record(perOpMs, _client.tagList);
                                }
                            }
                            else
                            {
                                results[meta.Slot] = await _client.GetValue(meta.Key).ConfigureAwait(false);
                            }
                        }
                    }

                    if (_dupFileSlots != null)
                    {
                        for (int d = 0; d < _dupFileCount; d++)
                        {
                            var (firstMissIdx, dupSlot) = _dupFileSlots[d];
                            var val = results[fileMissMeta[firstMissIdx].Slot];
                            if (val != null)
                            {
                                if (!val.TryRent())
                                {
                                    throw new InvalidOperationException("Could not rent value for duplicate prefetch slot.");
                                }
                                results[dupSlot] = val;
                                _client.RecordFetch(Tree.Diagnostics.PageFetchCounters.SharedCacheHit, val);
                            }
                        }
                    }

                    if (_otherSlots != null)
                    {
                        for (int o = 0; o < _otherCount; o++)
                        {
                            var (key, slot) = _otherSlots[o];
                            results[slot] = await _client.GetValue(key).ConfigureAwait(false);
                        }
                    }
                }
                catch
                {
                    if (resultsCleared)
                    {
                        for (int i = 0; i < _totalCount; i++)
                        {
                            var val = results[i];
                            if (val != null)
                            {
                                results[i] = default;
                                val.Return();
                            }
                        }
                    }
                    throw;
                }
                finally
                {
                    if (batchValues != null)
                    {
                        for (int k = 0; k < _fileMissCount; k++)
                        {
                            if (batchValues[k] != null)
                            {
                                batchValues[k]!.Return();
                                batchValues[k] = default;
                            }
                        }
                        System.Buffers.ArrayPool<V?>.Shared.Return(batchValues);
                    }
                    Volatile.Write(ref _state, StateCleaning);
                    try
                    {
                        await DisposeOwnedCoreAsync().ConfigureAwait(false);
                    }
                    finally
                    {
                        MarkDisposed();
                    }
                }
            }

            public ValueTask DisposeAsync()
            {
                int prev = Interlocked.CompareExchange(ref _state, StateCleaning, StateOpen);
                if (prev == StateOpen)
                {
                    return DisposeOwnedAsync();
                }
                if (prev == StateDisposed)
                {
                    return ValueTask.CompletedTask;
                }
                return WaitForCleanupAsync();
            }

            private async ValueTask DisposeOwnedAsync()
            {
                try
                {
                    await DisposeOwnedCoreAsync().ConfigureAwait(false);
                }
                finally
                {
                    MarkDisposed();
                }
            }

            private ValueTask WaitForCleanupAsync()
            {
                var tcs = Volatile.Read(ref _cleanupTcs);
                if (tcs == null)
                {
                    var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    tcs = Interlocked.CompareExchange(ref _cleanupTcs, created, null) ?? created;
                }
                if (Volatile.Read(ref _state) == StateDisposed)
                {
                    tcs.TrySetResult();
                    return ValueTask.CompletedTask;
                }
                return new ValueTask(tcs.Task);
            }

            private void MarkDisposed()
            {
                Interlocked.Exchange(ref _state, StateDisposed);
                Volatile.Read(ref _cleanupTcs)?.TrySetResult();
            }

            private async ValueTask DisposeOwnedCoreAsync()
            {
                var h = _spillHandle;
                _spillHandle = null;
                if (h != null)
                {
                    await h.DisposeAsync().ConfigureAwait(false);
                }
                if (_fileMissKeys != null)
                {
                    System.Buffers.ArrayPool<long>.Shared.Return(_fileMissKeys);
                    _fileMissKeys = null;
                }
                if (_fileMissMeta != null)
                {
                    System.Buffers.ArrayPool<BatchSpillKeyMeta>.Shared.Return(_fileMissMeta);
                    _fileMissMeta = null;
                }
                if (_dupFileSlots != null)
                {
                    System.Buffers.ArrayPool<(int, int)>.Shared.Return(_dupFileSlots);
                    _dupFileSlots = null;
                }
                if (_otherSlots != null)
                {
                    System.Buffers.ArrayPool<(long, int)>.Shared.Return(_otherSlots);
                    _otherSlots = null;
                }
            }
        }

        public IStateBatchPrefetchHandle<V>? StartPrefetchUncachedBatch(ReadOnlyMemory<long> keys)
        {
            int count = keys.Length;
            if (count < 2 || Volatile.Read(ref m_generation) != null || !m_spillTree.SupportsBatchRead || !m_spillTree.HasSpilledPages)
            {
                return null;
            }

            long[]? fileMissKeys = null;
            BatchSpillKeyMeta[]? fileMissMeta = null;
            int fileMissCount = 0;
            (int FirstMissIndex, int Slot)[]? dupFileSlots = null;
            int dupFileCount = 0;
            (long Key, int Slot)[]? otherSlots = null;
            int otherCount = 0;
            long epochBefore = 0;
            bool handedOff = false;

            try
            {
                lock (m_lock)
                {
                    if (m_generation != null)
                    {
                        return null;
                    }
                    epochBefore = m_lifecycleEpoch;
                    var span = keys.Span;
                    for (int i = 0; i < count; i++)
                    {
                        long key = span[i];
                        bool isCached = stateManager.TryPeekCacheEntry(key, out var cached) && !Volatile.Read(ref cached.Removed);
                        if (!isCached && !IsDeleted_NoLock(key) && m_spillTree.TryGetVersion(key, out long spillVer))
                        {
                            fileMissKeys ??= System.Buffers.ArrayPool<long>.Shared.Rent(count);
                            fileMissMeta ??= System.Buffers.ArrayPool<BatchSpillKeyMeta>.Shared.Rent(count);
                            int existingIdx = -1;
                            for (int j = 0; j < fileMissCount; j++)
                            {
                                if (fileMissKeys[j] == key)
                                {
                                    existingIdx = j;
                                    break;
                                }
                            }
                            if (existingIdx >= 0)
                            {
                                dupFileSlots ??= System.Buffers.ArrayPool<(int, int)>.Shared.Rent(count);
                                dupFileSlots[dupFileCount++] = (existingIdx, i);
                            }
                            else
                            {
                                bool hadMod = m_modified.TryGetValue(key, out var mod);
                                fileMissKeys[fileMissCount] = key;
                                fileMissMeta[fileMissCount] = new BatchSpillKeyMeta(key, i, hadMod, hadMod ? mod.Sequence : 0, spillVer);
                                fileMissCount++;
                            }
                        }
                        else
                        {
                            otherSlots ??= System.Buffers.ArrayPool<(long, int)>.Shared.Rent(count);
                            otherSlots[otherCount++] = (key, i);
                        }
                    }
                }

                if (fileMissCount == 0)
                {
                    return null;
                }

                // Allocate handle before StartBatchRead so an OOM cannot leak an already-started spill handle.
                var handle = new StateBatchPrefetchHandle(
                    this,
                    count,
                    epochBefore,
                    fileMissKeys!,
                    fileMissMeta!,
                    fileMissCount,
                    dupFileSlots,
                    dupFileCount,
                    otherSlots,
                    otherCount);

                var spillHandle = m_spillTree.StartBatchRead(fileMissKeys!.AsMemory(0, fileMissCount));
                if (spillHandle == null)
                {
                    return null;
                }

                handle.AttachSpillHandle(spillHandle);
                handedOff = true;
                return handle;
            }
            finally
            {
                if (!handedOff)
                {
                    if (fileMissKeys != null) System.Buffers.ArrayPool<long>.Shared.Return(fileMissKeys);
                    if (fileMissMeta != null) System.Buffers.ArrayPool<BatchSpillKeyMeta>.Shared.Return(fileMissMeta);
                    if (dupFileSlots != null) System.Buffers.ArrayPool<(int, int)>.Shared.Return(dupFileSlots);
                    if (otherSlots != null) System.Buffers.ArrayPool<(long, int)>.Shared.Return(otherSlots);
                }
            }
        }

        private static async ValueTask FetchSingleSlowAsync(ValueTask<V?> pending, V?[] results)
        {
            results[0] = await pending;
        }

        private async ValueTask FetchSequentialSlowAsync(ReadOnlyMemory<long> keys, V?[] results, int startIndex, ValueTask<V?> pending)
        {
            int count = keys.Length;
            try
            {
                results[startIndex] = await pending;
                for (int i = startIndex + 1; i < count; i++)
                {
                    results[i] = await GetValue(keys.Span[i]);
                }
            }
            catch
            {
                for (int i = 0; i < count; i++)
                {
                    var val = results[i];
                    if (val != null)
                    {
                        results[i] = default;
                        val.Return();
                    }
                }
                throw;
            }
        }

        private async ValueTask FetchUncachedBatchSpilledAsync(ReadOnlyMemory<long> keys, V?[] results)
        {
            int count = keys.Length;
            BatchSpillKeyMeta[]? fileMisses = null;
            int fileMissCount = 0;
            (int FirstMissIndex, int Slot)[]? dupFileSlots = null;
            int dupFileCount = 0;
            (long Key, int Slot)[]? persistMisses = null;
            int persistMissCount = 0;
            (int FirstMissIndex, int Slot)[]? dupPersistSlots = null;
            int dupPersistCount = 0;
            (long Key, int Slot)[]? deletedSlots = null;
            int deletedCount = 0;
            long epochBefore = 0;
            bool needCommitFallback = false;

            try
            {
                lock (m_lock)
                {
                    if (m_generation != null)
                    {
                        needCommitFallback = true;
                    }
                    else
                    {
                        epochBefore = m_lifecycleEpoch;
                        for (int i = 0; i < count; i++)
                        {
                            long key = keys.Span[i];
                            if (IsDeleted_NoLock(key))
                            {
                                deletedSlots ??= System.Buffers.ArrayPool<(long, int)>.Shared.Rent(count);
                                deletedSlots[deletedCount++] = (key, i);
                                continue;
                            }
                            if (stateManager.TryRentCachedValue(key, out var cacheVal))
                            {
                                Volatile.Write(ref _lookupTable[key % LookupTableSize], cacheVal);
                                var shared = (V)cacheVal.Value;
                                results[i] = shared;
                                RecordFetch(Tree.Diagnostics.PageFetchCounters.SharedCacheHit, shared);
                                continue;
                            }
                            if (m_spillTree.TryGetVersion(key, out long spillVer))
                            {
                                fileMisses ??= System.Buffers.ArrayPool<BatchSpillKeyMeta>.Shared.Rent(count);
                                int existingIdx = -1;
                                for (int j = 0; j < fileMissCount; j++)
                                {
                                    if (fileMisses[j].Key == key)
                                    {
                                        existingIdx = j;
                                        break;
                                    }
                                }
                                if (existingIdx >= 0)
                                {
                                    dupFileSlots ??= System.Buffers.ArrayPool<(int, int)>.Shared.Rent(count);
                                    dupFileSlots[dupFileCount++] = (existingIdx, i);
                                }
                                else
                                {
                                    bool hadMod = m_modified.TryGetValue(key, out var mod);
                                    fileMisses[fileMissCount++] = new BatchSpillKeyMeta(key, i, hadMod, hadMod ? mod.Sequence : 0, spillVer);
                                }
                            }
                            else
                            {
                                persistMisses ??= System.Buffers.ArrayPool<(long, int)>.Shared.Rent(count);
                                int existingIdx = -1;
                                for (int j = 0; j < persistMissCount; j++)
                                {
                                    if (persistMisses[j].Key == key)
                                    {
                                        existingIdx = j;
                                        break;
                                    }
                                }
                                if (existingIdx >= 0)
                                {
                                    dupPersistSlots ??= System.Buffers.ArrayPool<(int, int)>.Shared.Rent(count);
                                    dupPersistSlots[dupPersistCount++] = (existingIdx, i);
                                }
                                else
                                {
                                    persistMisses[persistMissCount++] = (key, i);
                                }
                            }
                        }
                    }
                }

                if (needCommitFallback)
                {
                    for (int i = 0; i < count; i++)
                    {
                        results[i] = await GetValue(keys.Span[i]).ConfigureAwait(false);
                    }
                    return;
                }

                if (fileMissCount > 0)
                {
                    Debug.Assert(options.ValueSerializer != null);
                    if (fileMissCount == 1)
                    {
                        var meta = fileMisses![0];
                        results[meta.Slot] = await GetValue(meta.Key).ConfigureAwait(false);
                    }
                    else
                    {
                        var batchValues = System.Buffers.ArrayPool<V?>.Shared.Rent(fileMissCount);
                        Array.Clear(batchValues, 0, fileMissCount);
                        long[]? batchKeys = null;
                        try
                        {
                            var sw = ValueStopwatch.StartNew();
                            if (m_spillTree.SupportsBatchRead)
                            {
                                batchKeys = System.Buffers.ArrayPool<long>.Shared.Rent(fileMissCount);
                                for (int k = 0; k < fileMissCount; k++)
                                {
                                    batchKeys[k] = fileMisses![k].Key;
                                }
                                await m_spillTree.ReadBatchAsync<V>(batchKeys.AsMemory(0, fileMissCount), options.ValueSerializer, batchValues, allowMissing: true).ConfigureAwait(false);
                            }
                            else
                            {
                                int workerCount = Math.Min(8, fileMissCount);
                                var tasks = new Task[workerCount];
                                for (int w = 0; w < workerCount; w++)
                                {
                                    int workerIdx = w;
                                    tasks[w] = Task.Run(async () =>
                                    {
                                        for (int k = workerIdx; k < fileMissCount; k += workerCount)
                                        {
                                            long key = fileMisses![k].Key;
                                            if (m_spillTree.TryReadAsync(key, options.ValueSerializer, out var readTask))
                                            {
                                                batchValues[k] = await readTask.ConfigureAwait(false);
                                            }
                                        }
                                    });
                                }
                                await Task.WhenAll(tasks).ConfigureAwait(false);
                            }

                            float perOpMs = m_temporaryReadMsHistogram != null
                                ? (float)(sw.GetElapsedTime().TotalMilliseconds / fileMissCount)
                                : 0f;

                            for (int k = 0; k < fileMissCount; k++)
                            {
                                var meta = fileMisses![k];
                                var value = batchValues[k];
                                batchValues[k] = default;
                                if (value != null && TryAdmitPrefetchedSpillValue(meta.Key, value, epochBefore, in meta, throwOnModification: true))
                                {
                                    results[meta.Slot] = value;
                                    Interlocked.Increment(ref cacheMisses);
                                    stateManager.RecordReadCacheMiss();
                                    RecordFetch(Tree.Diagnostics.PageFetchCounters.SpillRead, value);
                                    if (m_temporaryReadMsHistogram != null)
                                    {
                                        m_temporaryReadMsHistogram.Record(perOpMs, tagList);
                                    }
                                }
                                else
                                {
                                    results[meta.Slot] = await GetValue(meta.Key).ConfigureAwait(false);
                                }
                            }
                        }
                        finally
                        {
                            for (int k = 0; k < fileMissCount; k++)
                            {
                                if (batchValues[k] != null)
                                {
                                    batchValues[k]!.Return();
                                    batchValues[k] = default;
                                }
                            }
                            System.Buffers.ArrayPool<V?>.Shared.Return(batchValues);
                            if (batchKeys != null)
                            {
                                System.Buffers.ArrayPool<long>.Shared.Return(batchKeys);
                            }
                        }
                    }

                    if (dupFileSlots != null)
                    {
                        for (int d = 0; d < dupFileCount; d++)
                        {
                            var (firstMissIdx, dupSlot) = dupFileSlots[d];
                            var val = results[fileMisses![firstMissIdx].Slot];
                            if (val != null)
                            {
                                if (!val.TryRent())
                                {
                                    throw new InvalidOperationException("Could not rent value for duplicate prefetch slot.");
                                }
                                results[dupSlot] = val;
                                // Duplicate uncached slots in FetchUncachedBatchAsync still count as cache misses
                                // (matching the up-front cache probe contract), while sharing the deduplicated read.
                                Interlocked.Increment(ref cacheMisses);
                                stateManager.RecordReadCacheMiss();
                                RecordFetch(Tree.Diagnostics.PageFetchCounters.SharedCacheHit, val);
                            }
                        }
                    }
                }

                if (persistMissCount > 0)
                {
                    for (int i = 0; i < persistMissCount; i++)
                    {
                        var (key, slot) = persistMisses![i];
                        results[slot] = await GetValue(key).ConfigureAwait(false);
                    }
                    if (dupPersistSlots != null)
                    {
                        for (int d = 0; d < dupPersistCount; d++)
                        {
                            var (firstMissIdx, dupSlot) = dupPersistSlots[d];
                            var val = results[persistMisses![firstMissIdx].Slot];
                            if (val != null)
                            {
                                if (!val.TryRent())
                                {
                                    throw new InvalidOperationException("Could not rent value for duplicate persistent prefetch slot.");
                                }
                                results[dupSlot] = val;
                                Interlocked.Increment(ref cacheMisses);
                                stateManager.RecordReadCacheMiss();
                                RecordFetch(Tree.Diagnostics.PageFetchCounters.SharedCacheHit, val);
                            }
                        }
                    }
                }

                if (deletedCount > 0)
                {
                    for (int i = 0; i < deletedCount; i++)
                    {
                        var (key, slot) = deletedSlots![i];
                        results[slot] = await GetValue(key).ConfigureAwait(false);
                    }
                }
            }
            catch
            {
                for (int i = 0; i < count; i++)
                {
                    var val = results[i];
                    if (val != null)
                    {
                        results[i] = default;
                        val.Return();
                    }
                }
                throw;
            }
            finally
            {
                if (fileMisses != null) System.Buffers.ArrayPool<BatchSpillKeyMeta>.Shared.Return(fileMisses);
                if (dupFileSlots != null) System.Buffers.ArrayPool<(int, int)>.Shared.Return(dupFileSlots);
                if (persistMisses != null) System.Buffers.ArrayPool<(long, int)>.Shared.Return(persistMisses);
                if (dupPersistSlots != null) System.Buffers.ArrayPool<(int, int)>.Shared.Return(dupPersistSlots);
                if (deletedSlots != null) System.Buffers.ArrayPool<(long, int)>.Shared.Return(deletedSlots);
            }
        }

        public void WriteDirectToTempFileCache(in long key, V value)
        {
            Debug.Assert(options.ValueSerializer != null);
            var sw = ValueStopwatch.StartNew();
            m_spillTree.WriteDirect(key, new SerializableObject(value, options.ValueSerializer));
            if (m_temporaryWriteMsHistogram != null)
            {
                m_temporaryWriteMsHistogram.Record((float)sw.GetElapsedTime().TotalMilliseconds, tagList);
            }
        }

        public async ValueTask<V> ReadAndFreeFromTempFileCacheAsync(long key)
        {
            Debug.Assert(options.ValueSerializer != null);
            var sw = ValueStopwatch.StartNew();
            var value = await m_spillTree.ReadAndFreeDirectAsync<V>(key, options.ValueSerializer);
            if (m_temporaryReadMsHistogram != null)
            {
                m_temporaryReadMsHistogram.Record((float)sw.GetElapsedTime().TotalMilliseconds, tagList);
            }
            return value;
        }

        public bool SupportsBatchDirectRead => m_spillTree.SupportsBatchRead;

        public async ValueTask ReadAndFreeBatchFromTempFileCacheAsync(ReadOnlyMemory<long> keys, V?[] results, CancellationToken cancellationToken = default)
        {
            Debug.Assert(options.ValueSerializer != null);
            ArgumentNullException.ThrowIfNull(results);
            int n = keys.Length;
            if (results.Length < n)
            {
                throw new ArgumentException("Results array is smaller than keys length.", nameof(results));
            }
            if (n == 0)
            {
                return;
            }
            var sw = ValueStopwatch.StartNew();
            await m_spillTree.ReadAndFreeDirectBatchAsync<V>(keys, options.ValueSerializer, results, cancellationToken).ConfigureAwait(false);
            if (m_temporaryReadMsHistogram != null)
            {
                float perOpMs = (float)(sw.GetElapsedTime().TotalMilliseconds / n);
                for (int i = 0; i < n; i++)
                {
                    m_temporaryReadMsHistogram.Record(perOpMs, tagList);
                }
            }
        }

        public long GetNewPageId()
        {
            // Add to the new pages counter
            Interlocked.Increment(ref newPages);
            return stateManager.GetNewPageId();
        }

        private bool IsDeleted_NoLock(long key)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            if (m_modified.TryGetValue(key, out var mod) && mod.Sequence == -1)
            {
                return true;
            }
            if (m_generation != null && m_generation.Pending.TryGetValue(key, out var genMod) && genMod.Sequence == -1)
            {
                return true;
            }
            return false;
        }

        protected virtual bool AllowPersistentWarmRead => true;

        public async ValueTask TryWarmPageAsync(long key)
        {
            var modLookup = key % LookupTableSize;
            for (int attempt = 0; attempt < 2; attempt++)
            {
                var fastEntry = Volatile.Read(ref _lookupTable[modLookup]);
                if (fastEntry != null && fastEntry.Key == key && !Volatile.Read(ref fastEntry.OwesCheckpointWrite) && fastEntry.TryRentValue())
                {
                    fastEntry.Value.Return();
                    return;
                }

                bool owedToCommit = false;
                bool readFromTemp = false;
                long epochBefore = 0;
                bool hadModified = false;
                Modified modBefore = default;
                bool hadSpill = false;
                long spillVerBefore = 0;

                lock (m_lock)
                {
                    if (m_warmPaused || Volatile.Read(ref m_stopRequested) || IsDeleted_NoLock(key))
                    {
                        return;
                    }
                    if (m_generation != null && OwesCheckpointWrite_NoLock(key))
                    {
                        owedToCommit = true;
                    }
                    else
                    {
                        if (stateManager.TryGetCacheValueFromCache(key, out var cacheVal))
                        {
                            Volatile.Write(ref _lookupTable[modLookup], cacheVal);
                            cacheVal.Value.Return();
                            return;
                        }
                        epochBefore = m_lifecycleEpoch;
                        hadModified = m_modified.TryGetValue(key, out modBefore);
                        hadSpill = m_spillTree.TryGetVersion(key, out spillVerBefore);
                        if (hadModified && !hadSpill)
                        {
                            // Page has an uncommitted modification not present in spill storage; nothing safe to warm.
                            return;
                        }
                        if (!hadSpill && !AllowPersistentWarmRead)
                        {
                            return;
                        }
                        readFromTemp = hadSpill;
                    }
                }

                if (owedToCommit)
                {
                    // Flush only the pending checkpoint copy under m_commitEvictLock (without calling unguarded GetValue),
                    // then loop back to validate liveness/version under m_lock and warm safely if not already cached.
                    // Advisory warm returns quietly if commits are stopping, paused for recovery, or already failed.
                    await m_commitEvictLock.WaitAsync().ConfigureAwait(false);
                    try
                    {
                        if (Volatile.Read(ref m_stopRequested) || Volatile.Read(ref m_warmPaused))
                        {
                            return;
                        }
                        var generation = Volatile.Read(ref m_generation);
                        if (generation != null)
                        {
                            if (generation.Failure != null)
                            {
                                return;
                            }
                            await WritePendingPage(key, generation).ConfigureAwait(false);
                        }
                    }
                    catch (FlowtideCommitStoppedException)
                    {
                        return;
                    }
                    finally
                    {
                        m_commitEvictLock.Release();
                    }
                    continue;
                }

                Debug.Assert(options.ValueSerializer != null);
                V loaded;
                if (readFromTemp)
                {
                    if (!m_spillTree.TryReadAsync(key, options.ValueSerializer, out var readTask))
                    {
                        return;
                    }
                    loaded = await readTask.ConfigureAwait(false);
                }
                else
                {
                    try
                    {
                        loaded = await SessionRead(key, options.ValueSerializer).ConfigureAwait(false);
                    }
                    catch (Exception e)
                    {
                        throw new FlowtidePersistentStorageException($"Error reading persistent data in client '{name}' with key '{key}'", e);
                    }
                }

                bool admitted = false;
                try
                {
                    lock (m_lock)
                    {
                        if (m_warmPaused ||
                            Volatile.Read(ref m_stopRequested) ||
                            m_lifecycleEpoch != epochBefore ||
                            IsDeleted_NoLock(key) ||
                            (m_generation != null && OwesCheckpointWrite_NoLock(key)))
                        {
                            return;
                        }

                        bool hadModifiedNow = m_modified.TryGetValue(key, out var modNow);
                        if (hadModifiedNow != hadModified || (hadModifiedNow && modNow.Sequence != modBefore.Sequence))
                        {
                            return;
                        }

                        bool hadSpillNow = m_spillTree.TryGetVersion(key, out var spillVerNow);
                        if (hadSpillNow != hadSpill || (hadSpillNow && spillVerNow != spillVerBefore))
                        {
                            return;
                        }

                        // Atomically admit under m_lock using non-spinning TryAddIfAbsentNoSpin so concurrent
                        // AddOrUpdate/Delete/Commit/Reset cannot interleave and EvictPage cannot deadlock.
                        admitted = stateManager.TryAddIfAbsentNoSpin(key, loaded, this, hasSpillCopy: readFromTemp);
                    }
                }
                finally
                {
                    if (!admitted)
                    {
                        loaded.Return();
                    }
                }
                return;
            }
        }

        public ValueTask<V?> GetValue(in long key)
        {
            var modLookup = key % LookupTableSize;

            // Lock-free fast path. The slot is one reference, the key is validated on the entry,
            // and TryRentValue is safe against eviction. A stale slot, or a page owing its
            // checkpoint write, falls through to the lock.
            var entry = Volatile.Read(ref _lookupTable[modLookup]);
            if (entry != null && entry.Key == key && !Volatile.Read(ref entry.OwesCheckpointWrite) && entry.TryRentValue())
            {
                m_lookupTableHits++;
                return ValueTask.FromResult<V?>((V)entry.Value);
            }

            lock (m_lock)
            {
                // The pending set is exact, asked only while a commit is in flight.
                if (m_generation == null || !OwesCheckpointWrite_NoLock(key))
                {
                    return GetValue_Locked(key, modLookup);
                }
            }
            // Written first, outside m_lock, the caller may modify what it gets.
            return GetValue_CommitFirst(key);
        }

        private ValueTask<V?> GetValue_Locked(long key, long modLookup)
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            if (stateManager.TryGetCacheValueFromCache(key, out var cacheVal))
            {
                Volatile.Write(ref _lookupTable[modLookup], cacheVal);
                var shared = (V)cacheVal.Value;
                RecordFetch(Tree.Diagnostics.PageFetchCounters.SharedCacheHit, shared);
                return ValueTask.FromResult<V?>(shared);
            }
            Interlocked.Increment(ref cacheMisses);
            bool hadModBefore = m_modified.TryGetValue(key, out var modBefore);
            long modSeqBefore = hadModBefore ? modBefore.Sequence : 0;
            // Read from temporary spill storage
            if (m_spillTree.ContainsKey(key))
            {
                return GetValue_FromCache(key, hadModBefore, modSeqBefore);
            }
            // Read from persistent store
            return GetValue_Persistent(key, hadModBefore, modSeqBefore);
        }

        private async ValueTask<V?> GetValue_CommitFirst(long key)
        {
            await m_commitEvictLock.WaitAsync();
            try
            {
                var generation = m_generation;
                if (generation != null)
                {
                    ThrowIfFailed(generation);
                    await WritePendingPage(key, generation);
                }
            }
            finally
            {
                m_commitEvictLock.Release();
            }
            return await GetValue(key);
        }

        private V AdmitLoadedValue(long key, V value, bool checkModification = false, bool hadModBefore = false, long modSeqBefore = 0, bool fromSpill = false)
        {
            // Rented before it is published to the cache. The other way round leaves a window
            // where an evictor sees the page at the cache's single rent, returns it to zero and
            // disposes it, and this rent then fails on an already dead page.
            if (!value.TryRent())
            {
                throw new InvalidOperationException("Could not rent value when fetched from storage.");
            }
            int rents = 2;
            try
            {
                while (true)
                {
                    if (stateManager.AddIfAbsent(key, value, this, out var entry))
                    {
                        if (fromSpill)
                        {
                            lock (entry)
                            {
                                entry.HasSpillCopy = true;
                            }
                        }
                        // Cache owns one rent, caller owns the other.
                        rents = 0;
                        return value;
                    }
                    if (checkModification)
                    {
                        lock (m_lock)
                        {
                            bool hadModNow = m_modified.TryGetValue(key, out var modNow);
                            if (hadModNow != hadModBefore || (hadModNow && modNow.Sequence != modSeqBefore))
                            {
                                throw new InvalidOperationException("Cannot add a new value to the cache with the same key.");
                            }
                        }
                    }
                    if (entry.TryRentValue())
                    {
                        // Another concurrent reader already admitted this page; return the cached instance
                        // and release both rents on our duplicate copy in finally.
                        return (V)entry.Value;
                    }
                    // Synchronize with an in-flight eviction removing this entry; if it is still live
                    // with zero rent count (rent imbalance), fail fast instead of spinning forever.
                    lock (entry)
                    {
                        if (!entry.Removed)
                        {
                            if (entry.TryRentValue())
                            {
                                return (V)entry.Value;
                            }
                            throw new InvalidOperationException("Cached entry could not be rented during page admission.");
                        }
                    }
                }
            }
            finally
            {
                for (int i = 0; i < rents; i++)
                {
                    value.Return();
                }
            }
        }

        private async ValueTask<V?> GetValue_FromCache(long key, bool hadModBefore = false, long modSeqBefore = 0)
        {
            Debug.Assert(options.ValueSerializer != null);
            var sw = ValueStopwatch.StartNew();
            var value = await m_spillTree.ReadAsync<V>(key, options.ValueSerializer);
            value = AdmitLoadedValue(key, value, checkModification: true, hadModBefore, modSeqBefore, fromSpill: true);

            if (m_temporaryReadMsHistogram != null)
            {
                m_temporaryReadMsHistogram.Record((float)sw.GetElapsedTime().TotalMilliseconds, tagList);
            }
            RecordFetch(Tree.Diagnostics.PageFetchCounters.SpillRead, value);

            return value;
        }

        private async ValueTask<V?> GetValue_Persistent(long key, bool hadModBefore = false, long modSeqBefore = 0)
        {
            Debug.Assert(options.ValueSerializer != null);
            var sw = ValueStopwatch.StartNew();
            V? value = default;
            try
            {
                value = await SessionRead(key, options.ValueSerializer);
            }
            catch (Exception e)
            {
                throw new FlowtidePersistentStorageException($"Error reading persistent data in client '{name}' with key '{key}'", e);
            }

            value = AdmitLoadedValue(key, value, checkModification: true, hadModBefore, modSeqBefore);

            if (m_persistenceReadMsHistogram != null)
            {
                m_persistenceReadMsHistogram.Record((float)sw.GetElapsedTime().TotalMilliseconds, tagList);
            }
            RecordFetch(Tree.Diagnostics.PageFetchCounters.PersistentRead, value);
            return value;
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!disposedValue)
            {
                if (disposing)
                {
                    // A walk still running writes through the serializer and the session, the last one out disposes them.
                    RequestStopCommits();
                    var commitTask = Volatile.Read(ref m_commitTask);
                    if (commitTask != null && !commitTask.IsCompleted)
                    {
                        m_disposalTask = commitTask.ContinueWith(static (t, state) => ((SyncStateClient<V, TMetadata>)state!).DisposeAfterWalk(t), this, TaskScheduler.Default);
                    }
                    else
                    {
                        // Nobody awaits a walk the stop gave up on, its fault ends here.
                        _ = commitTask?.Exception;
                        DisposeResources();
                    }
                }

                disposedValue = true;
            }
        }

        internal override Task DisposalTask => m_disposalTask ?? Task.CompletedTask;

        private void DisposeAfterWalk(Task walk)
        {
            // Nobody awaits a walk the stop gave up on, its fault ends here.
            _ = walk.Exception;
            try
            {
                DisposeResources();
            }
            catch
            {
                // A teardown fallback, there is nobody left to tell.
            }
        }

        private void DisposeResources()
        {
            // Disposal failures must not skip other owned resources.
            try
            {
                m_spillTree.Dispose();
            }
            finally
            {
                try
                {
                    options.ValueSerializer?.Dispose();
                }
                finally
                {
                    session.Dispose();
                }
            }
        }

        public override void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }

        public async ValueTask<bool> PrepareClearAsync()
        {
            await WaitForCommitAsync();
            // A commit can also fail outside its walk
            ThrowIfFailed(m_commit);
            return m_storedBelow != 0;
        }

        public bool IsStored(long pageId)
        {
            return pageId < m_storedBelow;
        }

        public ValueTask ClearAsync(List<long>? storedPages)
        {
            // A second clear before the commit keeps the first one's
            return Reset(true, storedPages ?? m_clearedPages);
        }

        public override ValueTask Reset(bool clearMetadata)
        {
            return Reset(clearMetadata, null);
        }

        private async ValueTask Reset(bool clearMetadata, List<long>? clearedPages)
        {
            // A structure clearing itself between checkpoints may still have a walk in flight.
            // A failed walk surfaces here, recovery consumed it in PauseCommitsAsync already.
            var commitTask = Volatile.Read(ref m_commitTask);
            try
            {
                if (commitTask != null)
                {
                    await commitTask;
                }
            }
            finally
            {
                Volatile.Write(ref m_commitTask, null);
                // The fault stays for the checkpoint to see, only a completed recovery reset clears it.
                lock (m_lock)
                {
                    foreach (var (key, change) in m_modified)
                    {
                        // Deleted since the commit, no walk sees it
                        if (clearedPages != null && change.Sequence == -1 && IsStored(key))
                        {
                            clearedPages.Add(key);
                        }
                        stateManager.DeleteFromCache(key);
                    }
                    // Only the first clear after a commit has them cached
                    if (clearedPages != null && m_storedBelow != 0)
                    {
                        foreach (var key in clearedPages)
                        {
                            stateManager.DeleteFromCache(key);
                        }
                    }
                    if (m_generation != null)
                    {
                        // Purge generation pages written before walk failed.
                        for (int i = 0; i < m_generation.Count; i++)
                        {
                            stateManager.DeleteFromCache(m_generation.Keys[i]);
                        }
                    }
                    else
                    {
                        // Purge uncommitted pending pages from cache table.
                        foreach (var key in m_commit.Pending.Keys)
                        {
                            stateManager.DeleteFromCache(key);
                        }
                    }
                    for (int i = 0; i < _lookupTable.Length; i++)
                    {
                        Volatile.Write(ref _lookupTable[i], null);
                    }
                    m_spillTree.ResetTree();
                    m_modified.Clear();
                    m_commit.Pending.Clear();
                    m_commit.WritingKey = -1;
                    m_commit.HeldKeys.Clear();
                    m_commit.Count = 0;
                    m_commit.ClearedPages = null;
                    m_clearedPages = clearedPages;
                    m_storedBelow = 0;
                    m_generation = null;
                    m_lifecycleEpoch++;
                    // Reset clears uncommitted new page counter.
                    Interlocked.Exchange(ref newPages, 0);
                }
                if (clearMetadata)
                {
                    // The checkpointed metadata page stays until a commit replaces it, a recovery before that still reads it.
                    Metadata = default;
                    m_metadataReplaced = true;
                }
                else if (!metadata.CommitedOnce)
                {
                    Metadata = default;
                    m_metadataReplaced = false;
                }
                else
                {
                    var bytes = await SessionRead(metadataId);
                    metadata = StateClientMetadataSerializer.Deserialize<TMetadata>(bytes, bytes.Length);
                    m_metadataReplaced = false;
                    m_storedBelow = stateManager.NextPageId;
                }
                m_spillTree.ClearTemporaryAllocations();
                if (options.ValueSerializer != null)
                {
                    options.ValueSerializer.ClearTemporaryAllocations();
                }
            }
        }

        public async Task<int> Evict(List<(S3FifoCacheEntry, long)> valuesToEvict, bool isCleanup)
        {
            Debug.Assert(options.ValueSerializer != null);
            if (stateManager.IsEvictionAdmissionClosed)
            {
                return 0;
            }
            // One page write at most, an inline commit holds the lock throughout and lets this time out.
            if (!await m_commitEvictLock.WaitAsync(EvictWaitBudget))
            {
                return 0;
            }
            var wroteAny = false;
            var held = true;
            var handled = 0;
            try
            {
                for (int i = 0; i < valuesToEvict.Count; i++)
                {
                    if (stateManager.IsEvictionAdmissionClosed)
                    {
                        break;
                    }
                    var outcome = EvictPage(valuesToEvict[i].Item1, valuesToEvict[i].Item2);
                    if (outcome == EvictOutcome.Declined || outcome == EvictOutcome.Impossible)
                    {
                        break;
                    }
                    var wrote = outcome == EvictOutcome.HandledWrote;
                    wroteAny |= wrote;
                    handled = i + 1;
                    // A spill write is the long part of a pass, waiters get their turn after each one.
                    if ((wrote || (i & 255) == 255) && i + 1 < valuesToEvict.Count)
                    {
                        m_commitEvictLock.Release();
                        held = false;
                        if (!await m_commitEvictLock.WaitAsync(EvictWaitBudget))
                        {
                            break;
                        }
                        held = true;
                    }
                }

                // Eviction cleanup shares the existing serialization gate.
                if (held && isCleanup)
                {
                    try
                    {
                        m_spillTree.ClearTemporaryAllocations();
                        options.ValueSerializer.ClearTemporaryAllocations();
                    }
                    catch (Exception ex)
                    {
                        stateManager.FailStorage(ex);
                        return 0;
                    }
                }
            }
            finally
            {
                if (held)
                {
                    m_commitEvictLock.Release();
                }
            }

            try
            {
                m_spillTree.OnEvictionPassEnded(wroteAny);
            }
            catch (Exception ex)
            {
                stateManager.FailStorage(ex);
                return 0;
            }
            // Short of the count when the lock did not come back in time or a victim was declined/impossible; the table requeues the rest.
            return handled;
        }

        private EvictOutcome EvictPage(S3FifoCacheEntry entry, long candidateVersion)
        {
            Debug.Assert(options.ValueSerializer != null);
            var modLookup = entry.Key % LookupTableSize;
            bool isModified;
            long val;
            lock (m_lock)
            {
                // A page owing its checkpoint write spills at that version whatever the new
                // generation says about it, the commit reads the spill back.
                if (m_commit.Pending.TryGetValue(entry.Key, out var pending))
                {
                    isModified = true;
                    val = pending.Sequence;
                }
                else if (m_modified.TryGetValue(entry.Key, out var modified))
                {
                    isModified = true;
                    val = modified.Sequence;
                }
                else
                {
                    isModified = false;
                    val = default;
                }
                if (ReferenceEquals(_lookupTable[modLookup], entry))
                {
                    Volatile.Write(ref _lookupTable[modLookup], null);
                }
            }

            // Skip writing if not modified or deleted.
            if (!isModified || val == -1)
            {
                return EvictOutcome.HandledSkipped;
            }

            if (m_spillTree.HasVersion(entry.Key, val))
            {
                return EvictOutcome.HandledSkipped;
            }

            entry.Value.EnterWriteLock();
            var sw = ValueStopwatch.StartNew();
            var outcome = EvictOutcome.HandledSkipped;
            Exception? terminalFailure = null;
            try
            {
                // Check !Removed and entry.Version == candidateVersion under lock(entry) to block stale installs.
                lock (entry)
                {
                    if (!entry.Removed && entry.Version == candidateVersion)
                    {
                        try
                        {
                            using (CodecWorkspacePool.EnterDeclinableScope())
                            {
                                m_spillTree.Write(entry.Key, val, new SerializableObject(entry.Value, options.ValueSerializer));
                            }
                            entry.HasSpillCopy = true;
                            outcome = EvictOutcome.HandledWrote;
                        }
                        catch (SpillAdmissionDeclinedException)
                        {
                            outcome = EvictOutcome.Declined;
                        }
                        catch (SpillStoreFailedException ex)
                        {
                            terminalFailure = ex.InnerException ?? ex;
                            outcome = EvictOutcome.Impossible;
                        }
                        catch (Exception ex)
                        {
                            terminalFailure = ex;
                            outcome = EvictOutcome.Impossible;
                        }
                    }
                }
            }
            finally
            {
                entry.Value.ExitWriteLock();
            }

            if (terminalFailure != null)
            {
                stateManager.FailStorage(terminalFailure);
                return EvictOutcome.Impossible;
            }

            if (outcome == EvictOutcome.HandledWrote && m_temporaryWriteMsHistogram != null)
            {
                m_temporaryWriteMsHistogram.Record((float)sw.GetElapsedTime().TotalMilliseconds, tagList);
            }
            return outcome;
        }

        public async Task InitializeSerializerAsync()
        {
            Debug.Assert(options.ValueSerializer != null);
            await options.ValueSerializer.InitializeAsync(this, metadata);
        }

        public Task<ReadOnlyMemory<byte>> ReadPage(long pageId)
        {
            return SessionRead(pageId).AsTask();
        }

        Memory<byte> IStateSerializerCheckpointWriter.RequestPageMemory(int expectedSize)
        {
            // Can be changed later to request memory from persistent storage
            return new byte[expectedSize];
        }

        Task IStateSerializerCheckpointWriter.WritePageMemory(long pageId, Memory<byte> memory)
        {
            return SessionWrite(pageId, new SerializableObject(memory));
        }

        Task IStateSerializerCheckpointWriter.RemovePage(long pageId)
        {
            return SessionDelete(pageId);
        }

    }
}
