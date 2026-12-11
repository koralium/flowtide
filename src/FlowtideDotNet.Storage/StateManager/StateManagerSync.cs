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

using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.StateManager.Internal.ObjectState;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using Microsoft.Extensions.Logging;
using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Runtime.ExceptionServices;

namespace FlowtideDotNet.Storage.StateManager
{
    public class StateManagerSync<TMetadata> : StateManagerSync
    {
        public StateManagerSync(StateManagerOptions options, ILoggerFactory loggerFactory, Meter meter, string streamName, IStreamMemoryManager streamMemoryManager) : base(new StateManagerMetadataSerializer<TMetadata>(), options, loggerFactory, meter, streamName, streamMemoryManager)
        {
        }

        public TMetadata? Metadata
        {
            get
            {
                if (m_metadata is StateManagerMetadata<TMetadata> val)
                {
                    return val.Metadata;
                }
                throw new InvalidOperationException("Metadata type missmatch");
            }
            set
            {
                if (m_metadata is StateManagerMetadata<TMetadata> val)
                {
                    val.Metadata = value;
                    return;
                }
                throw new InvalidOperationException("Metadata type missmatch");
            }
        }

        internal override StateManagerMetadata NewMetadata()
        {
            return new StateManagerMetadata<TMetadata>();
        }
    }

    internal interface IStreamMergeMemoryBudget
    {
        long MergeMemoryBudgetBytes { get; }
        long MergeMemoryInUseBytes { get; }
        bool TryAcquireMergeMemory(long bytes);
        void ReleaseMergeMemory(long bytes);
    }

    public abstract class StateManagerSync : IStateManager, IDisposable
    {
        private S3FifoTableSync? m_cacheTable;
        //private readonly FasterKV<long, SpanByte> m_persistentStorage;
        private readonly IStateSerializer<StateManagerMetadata> m_metadataSerializer;
        private readonly StateManagerOptions options;
        private readonly ILoggerFactory m_loggerFactory;
        private readonly ILogger logger;
        private Meter meter;
        private readonly string m_meterName;
        private readonly string streamName;
        private readonly IStreamMemoryManager _streamMemoryManager;
        private readonly object m_lock = new object();
        internal StateManagerMetadata? m_metadata;
        //private Functions m_functions;
        private FileCacheOptions? m_fileCacheOptions;
        private IFileCacheFactory? m_fileCacheFactory;
        private bool disposedValue;
        private bool m_ownsPersistentStorage;

        //private ClientSession<long, SpanByte, SpanByte, byte[], long, Functions> m_adminSession;
        readonly Dictionary<string, IStateManagerClient> _clients = new Dictionary<string, IStateManagerClient>();
        private readonly Dictionary<string, StateClient> _stateClients = new Dictionary<string, StateClient>();
        private Task? m_pendingDisposals;
        // Where a stream without a storage keeps its temporary state
        internal const string DefaultStorageDirectory = "./data/temporaryState";

        private IPersistentStorage? m_persistentStorage;

        /// <summary>
        /// Used for unit testing only
        /// </summary>
        internal S3FifoTableSync CacheTable => m_cacheTable ?? throw new InvalidOperationException("Manager must be initialized before getting cache table");

        /// <summary>
        /// The table for the client paths, gone once Dispose ran so a walk given up sees the stop, not a null.
        /// </summary>
        private S3FifoTableSync TableForClients => m_cacheTable ?? throw new ObjectDisposedException(nameof(StateManagerSync));

        /// <summary>
        /// Awaited by every client's background walk before it claims each page, with the client name and page id.
        /// </summary>
        internal Func<string, long, Task>? PageWriteHookForTests { get; set; }

        internal StateClient? RegisteredClientForTests(string client)
        {
            lock (m_lock)
            {
                return _stateClients.TryGetValue(client, out var stateClient) ? stateClient : null;
            }
        }

        internal int RegisteredClientCountForTests
        {
            get
            {
                lock (m_lock)
                {
                    return _stateClients.Count;
                }
            }
        }

        /// <summary>
        /// True while a client's background commit is still writing. A walk starts at the
        /// operator's Commit and is only joined by the checkpoint, a teardown drains it here.
        /// </summary>
        public bool HasCommitsInFlight
        {
            get
            {
                lock (m_lock)
                {
                    foreach (var stateClient in _stateClients.Values)
                    {
                        if (stateClient.HasCommitInFlight)
                        {
                            return true;
                        }
                    }
                    return false;
                }
            }
        }

        /// <summary>
        /// Tells every walk to give up at its next page, for a caller whose own drain wait ran out.
        /// </summary>
        public void RequestStopCommits()
        {
            lock (m_lock)
            {
                foreach (var stateClient in _stateClients.Values)
                {
                    stateClient.RequestStopCommits();
                }
            }
        }

        public bool Initialized { get; private set; }

        internal int LookupCacheSize => 0;

        internal Tree.Diagnostics.TreeDiagnosticsRecorder? TreeDiagnostics => options?.TreeDiagnostics;

        internal StateSerializeOptions SerializeOptions => options?.SerializeOptions ?? throw new InvalidOperationException("Manager must be initialized before getting serialize options");

        public ulong PageCommits => m_metadata != null ? Volatile.Read(ref m_metadata.PageCommits) : throw new InvalidOperationException("Manager must be initialized before getting page commits");

        public ulong PageCommitsAtLastCompaction => m_metadata != null ? m_metadata.PageCommitsAtLastCompaction : throw new InvalidOperationException("Manager must be initialized before getting page commits");

        public long PageCommitsSinceLastCompaction => (long)(PageCommits - PageCommitsAtLastCompaction);

        public long PageCount => m_metadata != null ? Volatile.Read(ref m_metadata.PageCount) : throw new InvalidOperationException("Manager must be initialized before getting page count");

        public long CurrentVersion => m_persistentStorage?.CurrentVersion ?? 0;

        public long LastCompletedCheckpointVersion { get; private set; }

        private const long DefaultStreamMergeBudgetBytes = 256L * 1024 * 1024;
        private long _mergeMemoryInUseBytes;

        internal long MergeMemoryBudgetBytes
        {
            get
            {
                if (options.MaxProcessMemory > 0)
                {
                    // Cap shared single-pass merge burst at 12.5% of MaxProcessMemory (max 256 MB)
                    // so the page cache retains >= 87.5% and 100 concurrent operators cannot OOM.
                    return Math.Clamp(options.MaxProcessMemory / 8, 0, DefaultStreamMergeBudgetBytes);
                }
                long excessPages = Math.Max(0, (long)options.CachePageCount - Math.Max(0, options.MinCachePageCount));
                long excessBytes = excessPages * Math.Max(4096, options.DefaultBPlusTreePageSizeBytes);
                // Cutover without mutating S3FifoTableSync.maxSize: small caches near MinCachePageCount stay in
                // bounded Pass-1/Pass-2 streaming; large caches allow up to 25% of excess headroom (max 256 MB).
                return Math.Clamp(excessBytes / 4, 0, DefaultStreamMergeBudgetBytes);
            }
        }

        internal long MergeMemoryInUseBytes => Volatile.Read(ref _mergeMemoryInUseBytes);

        internal bool TryAcquireMergeMemory(long bytes)
        {
            if (bytes <= 0)
            {
                return true;
            }
            long limit = MergeMemoryBudgetBytes;
            if (bytes > limit)
            {
                return false;
            }
            while (true)
            {
                long current = Volatile.Read(ref _mergeMemoryInUseBytes);
                if (current + bytes > limit)
                {
                    return false;
                }
                if (Interlocked.CompareExchange(ref _mergeMemoryInUseBytes, current + bytes, current) == current)
                {
                    return true;
                }
            }
        }

        internal void ReleaseMergeMemory(long bytes)
        {
            if (bytes <= 0)
            {
                return;
            }
            while (true)
            {
                long current = Volatile.Read(ref _mergeMemoryInUseBytes);
                Debug.Assert(current >= bytes, "Released more merge memory than was acquired.");
                long next = current > bytes ? current - bytes : 0;
                if (Interlocked.CompareExchange(ref _mergeMemoryInUseBytes, next, current) == current)
                {
                    return;
                }
            }
        }

        private protected StateManagerSync(
            IStateSerializer<StateManagerMetadata> metadataSerializer, 
            StateManagerOptions options, 
            ILoggerFactory loggerFactory, 
            Meter meter, 
            string streamName,
            IStreamMemoryManager streamMemoryManager)
        {
            this.m_metadataSerializer = metadataSerializer;
            this.options = options;
            m_loggerFactory = loggerFactory;
            this.logger = loggerFactory.CreateLogger("StateManager");
            this.meter = meter;
            this.m_meterName = meter.Name;
            this.streamName = streamName;
            this._streamMemoryManager = streamMemoryManager;
        }

        private void Setup()
        {
            if (disposedValue)
            {
                // The engine disposes the manager when a stream stops and initializes it again if
                // the stream starts back up. A fresh meter replaces the instruments that went with
                // the disposed one, the state clients register on it again as they are recreated.
                meter = new Meter(m_meterName);
                disposedValue = false;
            }
            if (m_cacheTable == null)
            {
                m_cacheTable = new S3FifoTableSync(new CacheTableOptions(streamName, logger, meter, new MemoryStatsWithGC(_streamMemoryManager))
                {
                    MaxSize = options.CachePageCount,
                    MaxMemoryUsageInBytes = options.MaxProcessMemory,
                    MinSize = options.MinCachePageCount,
                    DrainSmallQueueEarly = options.DrainSmallQueueEarly,
                    AdaptiveSmallQueueSize = options.AdaptiveSmallQueueSize
                });
            }

            if (m_persistentStorage != null)
            {
                // Kept, the clients' sessions belong to this instance.
                m_persistentStorage.ClearForRestore();
            }
            else if (options.PersistentStorage == null)
            {
                // Without a storage the state is temporary, kept by Reservoir
                m_persistentStorage = new ReservoirPersistentStorage(new Persistence.Reservoir.ReservoirStorageOptions()
                {
                    FileProvider = new Persistence.Reservoir.TemporaryDisk.TemporaryDiskProvider(DefaultStorageDirectory)
                });
                m_ownsPersistentStorage = true;
            }
            else
            {
                m_persistentStorage = options.PersistentStorage;
                m_ownsPersistentStorage = false;
            }
            m_fileCacheOptions = options.TemporaryStorageOptions ?? new FileCacheOptions()
            {
                DirectoryPath = "./data/tempFiles"
            };
            m_fileCacheFactory = options.FileCacheFactory ?? new DefaultFileCacheFactory(m_fileCacheOptions);
        }

        internal long GetNewPageId()
        {
            lock (m_lock)
            {
                return GetNewPageId_Internal();
            }
        }

        private long GetNewPageId_Internal()
        {
            Debug.Assert(Monitor.IsEntered(m_lock));
            Debug.Assert(m_metadata != null);
            long id = m_metadata.PageCounter;
            m_metadata.PageCounter++;
            return id;
        }

        internal bool AddOrUpdate<V>(in long key, in V value, in ICacheEvictHandler evictHandler)
            where V : ICacheObject
        {
            return TableForClients.Add(key, value, evictHandler);
        }

        internal bool AddOrUpdate<V>(in long key, in V value, in ICacheEvictHandler evictHandler, out S3FifoCacheEntry entry)
            where V : ICacheObject
        {
            return TableForClients.Add(key, value, evictHandler, out entry);
        }

        internal bool AddIfAbsent<V>(in long key, in V value, in ICacheEvictHandler evictHandler, out S3FifoCacheEntry entry)
            where V : ICacheObject
        {
            return TableForClients.AddIfAbsent(key, value, evictHandler, out entry);
        }

        internal bool TryAddIfAbsentNoSpin<V>(in long key, in V value, in ICacheEvictHandler evictHandler)
            where V : ICacheObject
        {
            return TableForClients.TryAddIfAbsentNoSpin(key, value, evictHandler);
        }

        internal Task WaitForNotFullAsync()
        {
            return TableForClients.Wait();
        }

        internal void DeleteFromCache(in long key)
        {
            TableForClients.Delete(key);
        }

        internal void ClearCache()
        {
            TableForClients.Clear();
        }

        internal int MaxHeldPages => m_cacheTable?.MaxHeldPages ?? 1;

        internal bool TryRentCachedValue(in long key, [NotNullWhen(true)] out S3FifoCacheEntry? entry)
        {
            return TableForClients.TryRentCached(key, out entry);
        }

        internal void RegisterExternalHitCounter(Func<long> hitCounter)
        {
            TableForClients.RegisterExternalHitCounter(hitCounter);
        }

        internal bool TryPeekCacheEntry(in long key, [NotNullWhen(true)] out S3FifoCacheEntry? entry)
        {
            return TableForClients.TryPeekEntry(key, out entry);
        }

        internal bool TryGetCacheValueFromCache(in long key, [NotNullWhen(true)] out S3FifoCacheEntry? value)
        {
            return TableForClients.TryGetCacheValue(key, out value);
        }

        internal bool TryRentCacheEntryForCommit(in long key, [NotNullWhen(true)] out S3FifoCacheEntry? entry)
        {
            return TableForClients.TryRentForCommit(key, out entry);
        }

        public async ValueTask CheckpointAsync(bool includeIndex = false)
        {
            Debug.Assert(m_metadata != null);
            Debug.Assert(m_persistentStorage != null);
            Debug.Assert(options != null);

            // Every client's background commit must have landed before the checkpoint seals them.
            await WaitForCommitsAsync();

            byte[] bytes;
            lock (m_lock)
            {
                m_metadata.CheckpointVersion = m_persistentStorage.CurrentVersion;
                var bufferWriter = new ArrayBufferWriter<byte>();
                m_metadataSerializer.Serialize(bufferWriter, m_metadata);
                bytes = bufferWriter.WrittenSpan.ToArray();
            }

            await m_persistentStorage.CheckpointAsync(bytes, includeIndex);
            LastCompletedCheckpointVersion = m_metadata.CheckpointVersion;
        }

        /// <summary>
        /// Waits until every client's background commit has landed and been counted, throws when one failed.
        /// </summary>
        public async Task WaitForCommitsAsync()
        {
            if (disposedValue)
            {
                throw new ObjectDisposedException(nameof(StateManagerSync));
            }

            List<StateClient> stateClients;
            lock (m_lock)
            {
                stateClients = _stateClients.Values.ToList();
            }
            foreach (var stateClient in stateClients)
            {
                try
                {
                    await stateClient.WaitForCommitAsync();
                }
                catch (OperationCanceledException)
                {
                    throw new ObjectDisposedException(nameof(StateManagerSync), "The commits were abandoned on a stop request.");
                }
                if (stateClient.HasCommitFault)
                {
                    // Faulted commit on state client aborts checkpoint.
                    throw new Exception("Commit failed on state client.", stateClient.CommitFault);
                }
            }
            if (disposedValue)
            {
                throw new ObjectDisposedException(nameof(StateManagerSync));
            }
        }

        public async Task Compact()
        {
            Debug.Assert(m_metadata != null);
            Debug.Assert(m_persistentStorage != null);

            ulong changesSinceLastCompaction = m_metadata.PageCommits - m_metadata.PageCommitsAtLastCompaction;

            await m_persistentStorage.CompactAsync(changesSinceLastCompaction, PageCommits);
            m_metadata.PageCommitsAtLastCompaction = m_metadata.PageCommits;
        }

        /// <summary>
        /// Creates a state for a single object
        /// </summary>
        /// <typeparam name="T"></typeparam>
        /// <param name="client"></param>
        /// <returns></returns>
        internal ValueTask<IObjectState<T>> CreateObjectStateAsync<T>(string client)
        {
            Debug.Assert(m_metadata != null);
            Debug.Assert(m_persistentStorage != null);
            Debug.Assert(m_fileCacheOptions != null);

            bool foundStateClient = false;
            StateClient? cachedClient;
            lock (m_lock)
            {
                foundStateClient = _stateClients.TryGetValue(client, out cachedClient);
            }

            if (foundStateClient)
            {
                if (cachedClient is IEphemeralStateClient)
                {
                    throw LifecycleCollision(client);
                }
                return ValueTask.FromResult(cachedClient as IObjectState<T> ?? throw KindCollision(client));
            }

            long location;
            bool holdsPages;
            lock (m_lock)
            {
                foundStateClient = m_metadata.ClientMetadataLocations.TryGetValue(client, out location);
                holdsPages = m_metadata.PageIdRanges.ContainsKey(client);
            }
            if (holdsPages)
            {
                // The ids after this binding belong to its pages
                throw KindCollision(client);
            }

            if (foundStateClient)
            {
                if (m_persistentStorage.TryGetValue(location, out var bytes))
                {
                    var metadata = StateClientMetadataSerializer.Deserialize<T>(bytes.Value, bytes.Value.Length);
                    var persistentSession = m_persistentStorage.CreateSession();
                    var stateClient = new ObjectStateClient<T>(location, metadata, persistentSession);
                    lock (m_lock)
                    {
                        _stateClients.Add(client, stateClient);
                    }
                    return ValueTask.FromResult<IObjectState<T>>(stateClient);
                }
                else
                {
                    // Temporary tree or similar, return an empty metadata with the same id
                    var clientMetadata = new StateClientMetadata<T>();
                    var persistentSession = m_persistentStorage.CreateSession();
                    var stateClient = new ObjectStateClient<T>(location, clientMetadata, persistentSession);
                    lock (m_lock)
                    {
                        _stateClients.Add(client, stateClient);
                    }
                    return ValueTask.FromResult<IObjectState<T>>(stateClient);
                }
            }
            else
            {
                // Allocate a new page id for the client metadata.
                long clientMetadataPageId;
                lock (m_lock)
                {
                    clientMetadataPageId = GetNewPageId_Internal();
                    m_metadata.ClientMetadataLocations.Add(client, clientMetadataPageId);
                }

                var clientMetadata = new StateClientMetadata<T>();

                lock (m_lock)
                {
                    var session = m_persistentStorage.CreateSession();
                    var stateClient = new ObjectStateClient<T>(clientMetadataPageId, clientMetadata, session);
                    _stateClients.Add(client, stateClient);
                    return ValueTask.FromResult<IObjectState<T>>(stateClient);
                }
            }
        }

        /// <summary>
        /// Checks whether a state client with the given name has been registered, without creating it.
        /// </summary>
        internal bool StateExists(string client)
        {
            Debug.Assert(m_metadata != null);
            lock (m_lock)
            {
                return _stateClients.ContainsKey(client) || m_metadata.ClientMetadataLocations.ContainsKey(client);
            }
        }

        internal ValueTask<IStateClient<TValue, TMetadata>> CreateClientAsync<TValue, TMetadata>(string client, StateClientOptions<TValue> options, IMemoryAllocator memoryAllocator, bool ephemeral = false)
            where TValue : ICacheObject
            where TMetadata : class, IStorageMetadata
        {
            Debug.Assert(m_metadata != null);
            Debug.Assert(m_persistentStorage != null);
            Debug.Assert(m_fileCacheOptions != null);
            Debug.Assert(m_fileCacheFactory != null);

            Monitor.Enter(m_lock);
            if (_stateClients.TryGetValue(client, out var cachedClient))
            {
                Monitor.Exit(m_lock);
                // Thrown after the exit, a throw under Monitor.Enter would wedge the manager
                if ((cachedClient is IEphemeralStateClient) != ephemeral)
                {
                    throw LifecycleCollision(client);
                }
                var typedClient = cachedClient as SyncStateClient<TValue, TMetadata> ?? throw KindCollision(client);
                Debug.Assert(
                    typedClient.UsesOverlappedFileCacheReads == options.UseOverlappedFileCacheReads,
                    $"Cached state client '{client}' overlapped-read setting ({typedClient.UsesOverlappedFileCacheReads}) does not match request ({options.UseOverlappedFileCacheReads}).");
                return ValueTask.FromResult<IStateClient<TValue, TMetadata>>(typedClient);
            }
            if (m_metadata.PageIdRanges.ContainsKey(client))
            {
                Monitor.Exit(m_lock);
                // The ids after this binding belong to its pages
                throw KindCollision(client);
            }
            if (m_metadata.ClientMetadataLocations.TryGetValue(client, out var location))
            {
                Monitor.Exit(m_lock);
                if (m_persistentStorage.TryGetValue(location, out var bytes))
                {
                    if (ephemeral)
                    {
                        throw new InvalidOperationException($"State '{client}' has persisted contents and cannot be opened as an ephemeral tree, use a new name.");
                    }
                    var metadata = StateClientMetadataSerializer.Deserialize<TMetadata>(bytes.Value, bytes.Value.Length);
                    var persistentSession = m_persistentStorage.CreateSession();
                    var stateClient = NewSyncStateClient(ephemeral, client, location, metadata, persistentSession, options, memoryAllocator);

                    lock (m_lock)
                    {
                        _stateClients.Add(client, stateClient);
                    }
                    return ValueTask.FromResult<IStateClient<TValue, TMetadata>>(stateClient);
                }
                else
                {
                    // Temporary tree or similar, return an empty metadata with the same id
                    var clientMetadata = new StateClientMetadata<TMetadata>();
                    var persistentSession = m_persistentStorage.CreateSession();
                    var stateClient = NewSyncStateClient(ephemeral, client, location, clientMetadata, persistentSession, options, memoryAllocator);
                    lock (m_lock)
                    {
                        _stateClients.Add(client, stateClient);
                    }
                    return ValueTask.FromResult<IStateClient<TValue, TMetadata>>(stateClient);
                }
            }
            else
            {
                // Allocate a new page id for the client metadata.
                var clientMetadataPageId = GetNewPageId_Internal();
                var clientMetadata = new StateClientMetadata<TMetadata>();
                m_metadata.ClientMetadataLocations.Add(client, clientMetadataPageId);
                Monitor.Exit(m_lock);

                lock (m_lock)
                {
                    var session = m_persistentStorage.CreateSession();
                    var stateClient = NewSyncStateClient(ephemeral, client, clientMetadataPageId, clientMetadata, session, options, memoryAllocator);
                    _stateClients.Add(client, stateClient);
                    return ValueTask.FromResult<IStateClient<TValue, TMetadata>>(stateClient);
                }
            }
        }

        /// <summary>
        /// The client for pages that never change, Reservoir storage only.
        /// </summary>
        internal ImmutablePageClient<TValue> CreateImmutablePageClient<TValue>(string client, ImmutablePageClientOptions<TValue> options)
            where TValue : class, ICacheObject
        {
            return CreateImmutablePageClient(client, options, out _);
        }

        /// <summary>
        /// Removes and disposes a just created page client that was not used.
        /// </summary>
        internal void RemoveImmutablePageClient<TValue>(string client, ImmutablePageClient<TValue> pageClient)
            where TValue : class, ICacheObject
        {
            lock (m_lock)
            {
                if (_stateClients.TryGetValue(client, out var registered) && ReferenceEquals(registered, pageClient))
                {
                    _stateClients.Remove(client);
                }
            }
            pageClient.Dispose();
        }

        internal ImmutablePageClient<TValue> CreateImmutablePageClient<TValue>(string client, ImmutablePageClientOptions<TValue> options, out bool created)
            where TValue : class, ICacheObject
        {
            Debug.Assert(m_metadata != null);
            created = false;
            if (m_persistentStorage is not ReservoirPersistentStorage reservoir)
            {
                throw new NotSupportedException("Immutable pages need Reservoir storage.");
            }
            options.Validate();
            lock (m_lock)
            {
                if (_stateClients.TryGetValue(client, out var cachedClient))
                {
                    return cachedClient as ImmutablePageClient<TValue> ?? throw KindCollision(client);
                }
                // The id only binds the name, nothing is stored under it
                bool newBinding = !m_metadata.ClientMetadataLocations.TryGetValue(client, out var metadataId);
                if (newBinding)
                {
                    metadataId = GetNewPageId_Internal();
                    // The ids after it are the client's own, see ImmutablePageIds
                    m_metadata.PageCounter += ImmutablePageIds.RangeSize;
                    m_metadata.ClientMetadataLocations.Add(client, metadataId);
                    m_metadata.PageIdRanges.Add(client, ImmutablePageIds.RangeSize);
                }
                else if (!m_metadata.PageIdRanges.TryGetValue(client, out long range) || range != ImmutablePageIds.RangeSize)
                {
                    // The ids after this binding were handed out to other state
                    throw new InvalidOperationException($"State '{client}' is stored as another kind of state, it cannot be opened for pages that never change.");
                }
                var session = reservoir.CreateSession();
                try
                {
                    var pageClient = new ImmutablePageClient<TValue>(TableForClients, client, metadataId, session, reservoir.ReadConcurrentAsync, reservoir.IsStored, options, meter);
                    _stateClients.Add(client, pageClient);
                    created = true;
                    return pageClient;
                }
                catch
                {
                    session.Dispose();
                    if (newBinding)
                    {
                        m_metadata.ClientMetadataLocations.Remove(client);
                        m_metadata.PageIdRanges.Remove(client);
                        // The ids go back when nobody took one since
                        if (m_metadata.PageCounter == metadataId + 1 + ImmutablePageIds.RangeSize)
                        {
                            m_metadata.PageCounter = metadataId;
                        }
                    }
                    throw;
                }
            }
        }

        private static InvalidOperationException KindCollision(string client)
        {
            return new InvalidOperationException($"State '{client}' is stored or open as another kind of state.");
        }

        private static InvalidOperationException LifecycleCollision(string client)
        {
            return new InvalidOperationException($"State '{client}' is already open with the other lifecycle, ephemeral and persisted state cannot share a name.");
        }

        private SyncStateClient<TValue, TMetadata> NewSyncStateClient<TValue, TMetadata>(bool ephemeral, string client, long metadataId, StateClientMetadata<TMetadata> metadata, IPersistentStorageSession session, StateClientOptions<TValue> options, IMemoryAllocator memoryAllocator)
            where TValue : ICacheObject
            where TMetadata : class, IStorageMetadata
        {
            Debug.Assert(m_fileCacheFactory != null);
            if (ephemeral)
            {
                return new EphemeralSyncStateClient<TValue, TMetadata>(this, client, metadataId, metadata, session, options, m_fileCacheFactory, meter, this.options.UseReadCache, this.options.BackgroundCommit, this.options.DefaultBPlusTreePageSize, this.options.DefaultBPlusTreePageSizeBytes, memoryAllocator);
            }
            return new SyncStateClient<TValue, TMetadata>(this, client, metadataId, metadata, session, options, m_fileCacheFactory, meter, this.options.UseReadCache, this.options.BackgroundCommit, this.options.DefaultBPlusTreePageSize, this.options.DefaultBPlusTreePageSizeBytes, memoryAllocator);
        }

        public IStateManagerClient GetOrCreateClient(string name, TagList tagList = default)
        {
            lock (m_lock)
            {
                if (_clients.TryGetValue(name, out var client))
                {
                    return client;
                }
                else
                {
                    client = new StateManagerSyncClient(name, this, tagList);
                    _clients.Add(name, client);
                    return client;
                }
            }
        }

        internal abstract StateManagerMetadata NewMetadata();

        public async Task InitializeAsync(StreamVersionInformation? streamVersionInformation = null, long? checkpointVersion = null)
        {
            if (checkpointVersion < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(checkpointVersion));
            }
            Initialized = false;
            bool newMetadata = false;

            // Recovery waits for abandoned writers and their resources.
            if (m_pendingDisposals != null)
            {
                try
                {
                    await m_pendingDisposals.WaitAsync(options.RecoveryCommitWaitTimeout).ConfigureAwait(false);
                }
                catch (TimeoutException e)
                {
                    throw new InvalidOperationException("State clients are still disposing abandoned commits, storage may be wedged.", e);
                }
                m_pendingDisposals = null;
            }

            // Pause eviction for the whole reset. An in-flight eviction could otherwise write a
            // stale page after the reset and route later reads to it.
            // The instance is captured, the finally must resume the table it paused.
            var cacheTable = m_cacheTable;
            if (cacheTable != null)
            {
                await cacheTable.PauseEvictionAsync();
            }

            // Drain in-flight client commits and hold new ones out for the whole reset.
            // A recovery that starts under a walk must join the walk before it resets the
            // sessions, or a page the walk writes afterwards lands in the new epoch's writer
            // and the next checkpoint seals it over the checkpointed one.
            var pausedClients = new List<StateClient>();
            // Snapshot the clients under their registration lock.
            List<StateClient> stateClients;
            lock (m_lock)
            {
                stateClients = _stateClients.Values.ToList();
            }
            try
            {
                foreach (var stateClient in stateClients)
                {
                    await stateClient.PauseCommitsAsync(options.RecoveryCommitWaitTimeout);
                    pausedClients.Add(stateClient);
                }

                Setup();
                // The trees of the run before are made again
                options?.TreeDiagnostics?.Clear();
                Debug.Assert(m_cacheTable != null);
                Debug.Assert(m_persistentStorage != null);

                // Returns the cache rents, the clients are reset below so no lookup handle
                // keeps serving a cleared entry.
                m_cacheTable.ClearAndReturnRents();
                await m_persistentStorage.InitializeAsync(new StorageInitializationMetadata(streamName, m_loggerFactory, _streamMemoryManager, streamVersionInformation)).ConfigureAwait(false);

                // A storage that keeps nothing once closed starts from empty.
                var startsEmptyWithoutMetadata = m_persistentStorage is FileCachePersistentStorage || m_persistentStorage is ReservoirPersistentStorage { IsTemporary: true };
                long restoreVersion = checkpointVersion ?? 0;
                bool restore = restoreVersion > 0;
                if (!checkpointVersion.HasValue)
                {
                    if (m_persistentStorage.TryGetValue(1, out var latestBytes))
                    {
                        var latest = latestBytes ?? throw new InvalidOperationException("Metadata page was found but empty.");
                        restoreVersion = m_metadataSerializer.Deserialize(new ReadOnlySequence<byte>(latest), latest.Length).CheckpointVersion;
                        if (restoreVersion < 0)
                        {
                            throw new InvalidOperationException("Persisted metadata must identify a completed checkpoint.");
                        }
                        // A persisted page restores even at 0, SQL Server numbers its first checkpoint 0.
                        restore = true;
                    }
                    else if (m_persistentStorage.CurrentVersion > 1 && !startsEmptyWithoutMetadata)
                    {
                        throw new InvalidOperationException("Completed checkpoint is missing its state manager metadata.");
                    }
                }
                if (restore && startsEmptyWithoutMetadata && !m_persistentStorage.TryGetValue(1, out _))
                {
                    restoreVersion = 0;
                    restore = false;
                }

                if (restore)
                {
                    await m_persistentStorage.RecoverAsync(restoreVersion).ConfigureAwait(false);
                    // Recover can select an older timeline. Only its metadata may describe the
                    // restored pages, client locations and engine checkpoint time.
                    if (!m_persistentStorage.TryGetValue(1, out var metadataBytes) || metadataBytes == null)
                    {
                        throw new InvalidOperationException($"Checkpoint {restoreVersion} is missing its state manager metadata.");
                    }
                    var metadata = metadataBytes.Value;
                    var restoredMetadata = m_metadataSerializer.Deserialize(new ReadOnlySequence<byte>(metadata), metadata.Length);
                    if (restoredMetadata.CheckpointVersion != restoreVersion)
                    {
                        throw new InvalidOperationException($"Checkpoint {restoreVersion} contains metadata for checkpoint {restoredMetadata.CheckpointVersion}.");
                    }
                    lock (m_lock)
                    {
                        m_metadata = restoredMetadata;
                    }
                }
                else
                {
                    lock (m_lock)
                    {
                        m_metadata = NewMetadata();
                        newMetadata = true;
                    }
                    await m_persistentStorage.ResetAsync();
                }

                // Clients survive in-process recovery. Preserve their bindings even if they
                // were created after this cut, and keep their IDs out of the page allocator.
                lock (m_lock)
                {
                    foreach (var (name, client) in _stateClients)
                    {
                        if (m_metadata.ClientMetadataLocations.TryGetValue(name, out var location) && location != client.MetadataId)
                        {
                            throw new InvalidOperationException($"Restored metadata changed the page binding for state client '{name}'.");
                        }
                        m_metadata.ClientMetadataLocations[name] = client.MetadataId;
                        m_metadata.PageCounter = Math.Max(m_metadata.PageCounter, client.LastReservedPageId + 1);
                        if (client.LastReservedPageId != client.MetadataId)
                        {
                            m_metadata.PageIdRanges[name] = client.LastReservedPageId - client.MetadataId;
                        }
                    }
                }

                // Reset cached values in the state clients
                foreach (var stateClient in stateClients)
                {
                    var metadataMissing = newMetadata || !m_persistentStorage.TryGetValue(stateClient.MetadataId, out _);
                    await stateClient.Reset(metadataMissing);
                    if (metadataMissing)
                    {
                        stateClient.ForgetCheckpointedMetadata();
                    }
                    // Rolled back, the aborted epoch's failed commit no longer applies.
                    stateClient.ClearCommitFault();
                }
                LastCompletedCheckpointVersion = restoreVersion;
            }
            finally
            {
                foreach (var pausedClient in pausedClients)
                {
                    pausedClient.ResumeCommits();
                }
                cacheTable?.ResumeEviction();
            }

            logger.LogDebug("State manager initialized, requested version: {requestedVersion}, recovered version: {recoveredVersion}, new metadata: {newMetadata}, reset {stateClientCount} state clients", checkpointVersion, LastCompletedCheckpointVersion, newMetadata, _stateClients.Count);

            Initialized = true;
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!disposedValue)
            {
                Exception? disposalException = null;
                if (disposing)
                {
                    // Walks give up at their next page, the last one out disposes its client's resources.
                    List<StateClient> stateClients;
                    lock (m_lock)
                    {
                        stateClients = _stateClients.Values.ToList();
                    }
                    foreach (var stateClient in stateClients)
                    {
                        stateClient.RequestStopCommits();
                        stateClient.StopCacheUse();
                    }

                    // Dispose the cache table first so it stops the cleanup task.
                    // Otherwise an in-flight eviction writes through an already disposed client.
                    // Cleared so a later initialize builds a fresh one, the disposed table's
                    // eviction gate and cleanup task cannot be reused.
                    if (m_cacheTable != null)
                    {
                        m_cacheTable.Dispose();
                        m_cacheTable = null;
                    }

                    // Before the storage, the clients return their sessions to it.
                    List<Task>? pendingDisposals = null;
                    foreach (var stateClient in stateClients)
                    {
                        try
                        {
                            stateClient.Dispose();
                        }
                        catch (Exception e)
                        {
                            // Finish client cleanup before reporting the first failure.
                            disposalException ??= e;
                        }
                        var disposal = stateClient.DisposalTask;
                        if (!disposal.IsCompleted)
                        {
                            (pendingDisposals ??= new List<Task>()).Add(disposal);
                        }
                    }
                    m_pendingDisposals = pendingDisposals == null ? null : Task.WhenAll(pendingDisposals);
                    lock (m_lock)
                    {
                        _stateClients.Clear();
                    }
                    options?.TreeDiagnostics?.Clear();

                    // A supplied storage belongs to the caller and must outlive a stop, otherwise
                    // the next start has nothing to recover from. Setup resets it for restore.
                    if (m_persistentStorage != null && m_ownsPersistentStorage)
                    {
                        var ownedStorage = m_persistentStorage;
                        m_persistentStorage = null;
                        if (m_pendingDisposals == null)
                        {
                            ownedStorage.Dispose();
                        }
                        else
                        {
                            // A walk the stop gave up on still writes through its session, the storage goes after it.
                            m_pendingDisposals = m_pendingDisposals.ContinueWith(static (_, state) =>
                            {
                                var (storage, disposalLogger) = ((IPersistentStorage, ILogger))state!;
                                try
                                {
                                    storage.Dispose();
                                }
                                catch (Exception e)
                                {
                                    // A teardown fallback, a fault here would fail every later initialize.
                                    try
                                    {
                                        disposalLogger.LogWarning(e, "Disposing the state manager's own persistent storage after an abandoned commit failed.");
                                    }
                                    catch
                                    {
                                        // A failing logger must not fault the task either.
                                    }
                                }
                            }, (ownedStorage, logger), CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
                        }
                    }

                    // Released after the clients, they register instruments on it.
                    meter.Dispose();
                    Initialized = false;
                }

                disposedValue = true;
                if (disposalException != null)
                {
                    ExceptionDispatchInfo.Throw(disposalException);
                }
            }
        }

        public void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }
    }
}
