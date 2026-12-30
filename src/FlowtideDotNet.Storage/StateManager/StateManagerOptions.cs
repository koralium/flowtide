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
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Spill;

using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Storage.StateManager
{
    public class StateManagerOptions
    {
        public int CachePageCount { get; set; } = 10000;

        /// <summary>
        /// The minimum cache page count, used to keep pages in memory to reduce latency.
        /// </summary>
        public int MinCachePageCount { get; set; } = 1000;

        /// <summary>
        /// Hold the small queue at its share below the threshold too.
        /// On by default. Off keeps more pages resident for a better hit rate.
        /// </summary>
        public bool DrainSmallQueueEarly { get; set; } = true;

        /// <summary>
        /// Size the small queue from what the ghost queue observes.
        /// On by default. Off holds the fixed 10% share from the paper.
        /// </summary>
        public bool AdaptiveSmallQueueSize { get; set; } = true;

        /// <summary>
        /// Wait longer between cleanup rounds that free nothing.
        /// Off by default, a stream must evict without delay.
        /// </summary>
        internal bool BackOffOnHeldPages { get; set; }

        /// <summary>
        /// Optional: Set a maximum process memory limit for the state manager. If the limit is reached, the state manager will start evicting pages from the cache.
        /// This can help keep the application at a steady memory usage, but can also cause performance issues if the limit is too low.
        /// Setting this value increases cache page count if memory usage is low.
        /// 
        /// -1 disables the limit and only uses cache page count.
        /// </summary>
        public long MaxProcessMemory { get; set; } = -1;

        /// <summary>
        /// Overrides the default separator mode (<see cref="SeparatorMode.Truncated"/>) for eligible trees that set none; set <see cref="SeparatorMode.FullKeys"/> before upgrading to keep checkpoints downgradable (after a truncated run it opens as <see cref="SeparatorMode.Lengths"/>).
        /// </summary>
        public SeparatorMode? SeparatorModeOverride { get; set; }

        /// <summary>
        /// When rows are added after the last row of a tree sized by bytes,
        /// a full leaf keeps almost all its rows and the new ones start the next leaf.
        /// False: a full leaf is split into even parts, wherever its rows came from.
        /// </summary>
        public bool InOrderLeafSplits { get; set; } = true;

        public IPersistentStorage? PersistentStorage { get; set; }

        /// <summary>
        /// Temporary directory options used by the default file cache and, unless <see cref="SpillStoreOptions.LocalDirectory"/> is set, as the base for the default-on <c>spill</c> directory opened during initialization.
        /// </summary>
        public FileCacheOptions? TemporaryStorageOptions { get; set; }

        public IFileCacheFactory? FileCacheFactory { get; set; }

        public StateSerializeOptions SerializeOptions { get; set; } = new StateSerializeOptions();

        /// <summary>
        /// Configuration for the default-on per-stream spill store (opened during initialization) and shared codec workspace pool.
        /// </summary>
        public SpillStoreOptions SpillStoreOptions { get; set; } = new SpillStoreOptions();

        /// <summary>
        /// Invoked at most once per failure epoch when storage enters a terminal failure state
        /// (for example, an impossible spill victim or terminal background flush failure).
        /// </summary>
        public Func<Exception, Task>? OnStorageFailure { get; set; }

        /// <summary>
        /// Writes committed pages on a background task while the operator keeps running.
        /// Off, a commit writes every page inline before it returns. Defaults to the
        /// <c>FlowtideDotNet.DisableBackgroundCommit</c> AppContext switch.
        /// </summary>
        public bool BackgroundCommit { get; set; } = Internal.Sync.BackgroundCommit.Enabled;

        /// <summary>
        /// How long a recovery waits for a commit still writing before it fails.
        /// </summary>
        public TimeSpan RecoveryCommitWaitTimeout { get; set; } = TimeSpan.FromSeconds(10);

        /// <summary>
        /// Lists the trees so their pages can be counted.
        /// Not set by default: no list is kept.
        /// </summary>
        public Tree.Diagnostics.TreeDiagnosticsRecorder? TreeDiagnostics { get; set; }

        public int DefaultBPlusTreePageSize { get; set; } = 1024;

        public int DefaultBPlusTreePageSizeBytes { get; set; } = 32 * 1024;
    }
}
