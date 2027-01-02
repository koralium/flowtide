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

using FlowtideDotNet.Storage.AppendTree.Internal;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Immutable;
using System.Runtime.ExceptionServices;

namespace FlowtideDotNet.AspNetCore.TimeSeries
{
    internal class MetricSeries : IDisposable
    {
        private readonly Dictionary<string, Dictionary<string, MetricSerie>> _series;
        private readonly MetricOptions metricOptions;
        private readonly int _cachePageCount;
        private IStateClient<IBPlusTreeNode, AppendTreeMetadata>? _client;
        private TimestampKeySerializer? _keySerializer;
        private DoubleValueSerializer? _valueSerializer;
        private FileCachePersistentStorage? _persistentStorage;
        private StateManagerSync<object>? _stateManager;
        private readonly SemaphoreSlim _lock = new SemaphoreSlim(1);
        private int _disposed;

        public MetricSeries(MetricOptions metricOptions)
            : this(metricOptions, cachePageCount: 1000)
        {
        }

        internal MetricSeries(MetricOptions metricOptions, int cachePageCount)
        {
            _series = new Dictionary<string, Dictionary<string, MetricSerie>>();
            this.metricOptions = metricOptions;
            _cachePageCount = cachePageCount;
        }

        public TimeSpan Rate => metricOptions.CaptureRate;

        private readonly List<long> _captureTimes = new List<long>();

        /// <summary>
        /// Latest capture at or before the time, null if none.
        /// </summary>
        public long? GetCaptureTime(long time)
        {
            var index = _captureTimes.BinarySearch(time);
            if (index < 0)
            {
                index = ~index - 1;
            }
            return index >= 0 ? _captureTimes[index] : null;
        }

        public async Task Lock()
        {
            if (!await TryLockAsync().ConfigureAwait(false))
            {
                throw new ObjectDisposedException(nameof(MetricSeries));
            }
        }

        public async Task<bool> TryLockAsync(CancellationToken cancellationToken = default)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return false;
            }
            await _lock.WaitAsync(cancellationToken).ConfigureAwait(false);
            if (Volatile.Read(ref _disposed) != 0)
            {
                _lock.Release();
                return false;
            }
            return true;
        }

        public void Unlock()
        {
            _lock.Release();
        }

        internal bool IsEphemeralClientForTests => _client is IEphemeralStateClient;

        internal bool UsesCompressedSerializerForTests =>
            (_client as SyncStateClient<IBPlusTreeNode, AppendTreeMetadata>)?.PageSerializer is CompressedStateSerializer<IBPlusTreeNode>;

        internal int ModifiedPageCountForTests => (_client as SyncStateClient<IBPlusTreeNode, AppendTreeMetadata>)?.ModifiedCountForTests ?? -1;

        internal int SpilledPageCountForTests => (_client as SyncStateClient<IBPlusTreeNode, AppendTreeMetadata>)?.SpillVersionKeysForTests.Count ?? -1;

        internal long SpillStoreLivePackedBytesForTests => _stateManager?.SpillStoreForTests?.TileAllocator.LivePackedBytes ?? 0;

        internal Task FlushSpillStoreForTestsAsync() => _stateManager?.SpillStoreForTests?.FlushAllAsync() ?? Task.CompletedTask;

        internal long SpillBufferBudgetBytesForTests => _stateManager?.SpillStoreForTests?.ChunkPool.BudgetBytes ?? 0;

        internal long SpillScratchBudgetBytesForTests => _stateManager?.SpillStoreForTests?.ScratchPool.BudgetBytes ?? 0;

        internal long CodecPoolBudgetBytesForTests => _stateManager?.CodecWorkspacePool?.BudgetBytes ?? 0;

        internal int CacheCountForTests => _stateManager?.CacheTable.Count ?? -1;

        internal long CacheSelectionLocksForTests => _stateManager!.CacheTable.SelectionLockAcquisitionsForTests;

        internal long CacheMissesForTests => (_client as SyncStateClient<IBPlusTreeNode, AppendTreeMetadata>)?.CacheMisses ?? 0;

        internal bool IsDisposedForTests => Volatile.Read(ref _disposed) != 0;

        internal Action<StateManagerSync<object>>? OnStateManagerCreatedForTests { get; set; }

        internal Task StopCacheCleanupTaskForTestsAsync() => _stateManager!.CacheTable.StopCleanupTask();

        internal Task ForceCacheCleanupForTestsAsync() => _stateManager!.CacheTable.ForceCleanup();

        public async Task Initialize()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(MetricSeries));
            }

            var persistentStorage = new FileCachePersistentStorage(new FlowtideDotNet.Storage.FileCacheOptions()
            {
                DirectoryPath = "./data/fileCachePersistence"
            });
            var meter = new System.Diagnostics.Metrics.Meter(string.Empty);
            StateManagerSync<object>? stateManager = null;
            try
            {
                stateManager = new StateManagerSync<object>(new StateManagerOptions()
                {
                    MinCachePageCount = 0,
                    CachePageCount = _cachePageCount,
                    // Every series holds its newest leaf page; below the eviction threshold keep resident pages
                    // instead of early-draining the small queue.
                    DrainSmallQueueEarly = false,
                    // Never checkpointed: the file cache store, as before
                    PersistentStorage = persistentStorage,
                    SpillStoreOptions = new SpillStoreOptions()
                    {
                        BufferBytes = 2 * 1024 * 1024,
                        ScratchBytes = 4 * 1024 * 1024,
                        CodecPoolBytes = 4 * 1024 * 1024,
                        DisableRemoteSpill = true
                    }
                }, NullLoggerFactory.Instance, meter, string.Empty, GlobalMemoryManager.Instance);
                OnStateManagerCreatedForTests?.Invoke(stateManager);

                await stateManager.InitializeAsync();

                var keySerializer = new TimestampKeySerializer(GlobalMemoryManager.Instance);
                var valueSerializer = new DoubleValueSerializer(GlobalMemoryManager.Instance);
                var rawSerializer = new BPlusTreeSerializer<long, double, TimestampKeyContainer, DoubleValueContainer>(keySerializer, valueSerializer, GlobalMemoryManager.Instance);
                var compressedSerializer = new CompressedStateSerializer<IBPlusTreeNode>(
                    rawSerializer,
                    compressionLevel: 3,
                    GlobalMemoryManager.Instance,
                    stateManager.CodecWorkspacePool,
                    stateManager.SpillStoreOptions.MaxRecordBytes);

                IStateClient<IBPlusTreeNode, AppendTreeMetadata> client;
                try
                {
                    client = await stateManager.CreateClientAsync<IBPlusTreeNode, AppendTreeMetadata>(string.Empty, new StateClientOptions<IBPlusTreeNode>()
                    {
                        ValueSerializer = compressedSerializer,
                    }, GlobalMemoryManager.Instance, ephemeral: true);
                }
                catch
                {
                    try { compressedSerializer.Dispose(); } catch { }
                    throw;
                }

                _persistentStorage = persistentStorage;
                _stateManager = stateManager;
                _keySerializer = keySerializer;
                _valueSerializer = valueSerializer;
                _client = client;
            }
            catch
            {
                if (stateManager != null)
                {
                    try { stateManager.Dispose(); } catch { }
                }
                else
                {
                    try { meter.Dispose(); } catch { }
                }
                try { persistentStorage.Dispose(); } catch { }
                throw;
            }
        }

        public async Task Prune(long timestamp)
        {
            foreach (var serie in GetAllSeries())
            {
                await serie.Prune(timestamp);
            }

            var index = _captureTimes.BinarySearch(timestamp);
            _captureTimes.RemoveRange(0, index < 0 ? ~index : index);
        }

        public async ValueTask SetValueToSerie(string name, IReadOnlyDictionary<string, string> tags, long timestamp, double value)
        {
            if (_captureTimes.Count == 0 || timestamp > _captureTimes[^1])
            {
                _captureTimes.Add(timestamp);
            }
            var key = string.Join(",", tags.Select(x => $"{x.Key}={x.Value}"));

            if (!_series.TryGetValue(name, out var series))
            {
                series = new Dictionary<string, MetricSerie>();
                _series.Add(name, series);
            }
            if (!series.TryGetValue(key, out var serie))
            {
                var tmp = new TemporarySyncStateClient<IBPlusTreeNode, AppendTreeMetadata>(new StateClientMetadata<AppendTreeMetadata>(), _client!);
                var tree = new AppendTree<long, double, TimestampKeyContainer, DoubleValueContainer>(tmp, new BPlusTreeOptions<long, double, TimestampKeyContainer, DoubleValueContainer>()
                {
                    Comparer = new TimestampComparer(),
                    KeySerializer = _keySerializer!,
                    ValueSerializer = _valueSerializer!,
                    BucketSize = 1024,
                    UseByteBasedPageSizes = false,
                    PageSizeBytes = 32 * 1024,
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
                await tree.InitializeAsync();
                serie = new MetricSerie(name, tags, tree);
                series.Add(key, serie);
            }
            await serie.SetValue(timestamp, value);
        }

        public IEnumerable<MetricSerie> GetAllSeries()
        {
            return _series.Values.SelectMany(x => x.Values);
        }

        public IEnumerable<MetricSerie> GetSeries(string name)
        {
            if (_series.TryGetValue(name, out var series))
            {
                return series.Values;
            }
            return ImmutableArray<MetricSerie>.Empty;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            // Drain any active gather or query pass holding the series lock before tearing down storage.
            _lock.Wait();
            Exception? disposalException = null;
            try
            {
                var stateManager = _stateManager;
                var persistentStorage = _persistentStorage;
                _stateManager = null;
                _persistentStorage = null;
                _client = null;
                _keySerializer = null;
                _valueSerializer = null;

                // Stop the cache cleanup loop and drain cache rents before releasing tree right-leaf rents.
                if (stateManager != null)
                {
                    try
                    {
                        stateManager.Dispose();
                    }
                    catch (Exception e)
                    {
                        disposalException ??= e;
                    }
                }

                foreach (var serie in GetAllSeries())
                {
                    serie.ReleaseResources();
                }
                _series.Clear();
                _captureTimes.Clear();

                if (persistentStorage != null)
                {
                    try
                    {
                        persistentStorage.Dispose();
                    }
                    catch (Exception e)
                    {
                        disposalException ??= e;
                    }
                }
            }
            finally
            {
                _lock.Release();
            }

            if (disposalException != null)
            {
                ExceptionDispatchInfo.Throw(disposalException);
            }
        }
    }
}
