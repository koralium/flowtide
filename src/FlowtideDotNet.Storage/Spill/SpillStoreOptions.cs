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

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Configuration for the per-stream spill store and shared codec workspace pool.
    /// </summary>
    public sealed class SpillStoreOptions
    {
        public const long DefaultLocalOffloadTargetBytes = 16L * 1024 * 1024 * 1024;
        public const long DefaultBufferBytes = 8L * 1024 * 1024;
        public const long DefaultScratchBytes = 32L * 1024 * 1024;
        public const long DefaultCodecPoolBytes = 64L * 1024 * 1024;
        public const long DefaultMaxRecordBytes = 256L * 1024 * 1024;

        /// <summary>
        /// Directory for local spill files, opened during <c>InitializeAsync</c>; defaults to <c>&lt;TemporaryStorageOptions.DirectoryPath&gt;/spill</c>.
        /// </summary>
        public string? LocalDirectory { get; set; }

        /// <summary>
        /// Soft local disk target used only when a remote spill store is configured (reserved for Tier-2 cloud offload).
        /// </summary>
        public long LocalOffloadTargetBytes { get; set; } = DefaultLocalOffloadTargetBytes;

        /// <summary>
        /// Optional hard cap on local spill bytes; -1 is unbounded.
        /// </summary>
        public long MaxLocalDiskBytes { get; set; } = -1;

        /// <summary>
        /// Optional hard cap on remote spill bytes; -1 is unbounded (reserved for Tier-2 cloud offload).
        /// </summary>
        public long MaxRemoteBytes { get; set; } = -1;

        /// <summary>
        /// Memory budget for in-flight spill write chunks (default 8 MiB; values &gt; 8 MiB enable write-back ring hysteresis).
        /// </summary>
        public long BufferBytes { get; set; } = DefaultBufferBytes;

        /// <summary>
        /// Memory budget for eviction serialization and read scratch buffers (default 32 MiB).
        /// </summary>
        public long ScratchBytes { get; set; } = DefaultScratchBytes;

        /// <summary>
        /// Memory budget for shared codec workspaces across all trees in a stream; capped at 2% of MaxProcessMemory when smaller, floored to fit at least one retained workspace.
        /// </summary>
        public long CodecPoolBytes { get; set; } = DefaultCodecPoolBytes;

        /// <summary>
        /// Optional ceiling for native spill metadata bytes; -1 is unbounded.
        /// </summary>
        public long MetadataBytes { get; set; } = -1;

        /// <summary>
        /// Maximum serialized record size and maximum uncompressed page size accepted or produced by the compression wrapper.
        /// </summary>
        public long MaxRecordBytes { get; set; } = DefaultMaxRecordBytes;

        /// <summary>
        /// Maximum concurrent one-off codec workspaces permitted within the shared one-off budget.
        /// </summary>
        public int MaxOneOffWorkspaces { get; set; } = Math.Max(4, Environment.ProcessorCount);

        /// <summary>
        /// Forces local-disk-only spill mode even when remote storage is configured (reserved for Tier-2 cloud offload).
        /// </summary>
        public bool DisableRemoteSpill { get; set; }

        /// <summary>
        /// Uses <see cref="SpillStore"/> by default (fail-fast dir/file open on <c>InitializeAsync</c>) when no custom <see cref="FileCache.IFileCacheFactory"/> is set; overridable via <c>Flowtide.UseSpillStore</c>.
        /// </summary>
        public bool? UseSpillStore { get; set; }

        /// <summary>
        /// Optional raw transport factory for deterministic unit/fault tests.
        /// </summary>
        internal Func<string, IRawFileTransport>? TransportFactoryForTests { get; set; }

        internal const string UseSpillStoreSwitchName = "Flowtide.UseSpillStore";

        internal bool ResolveUseSpillStore()
        {
            if (UseSpillStore.HasValue)
            {
                return UseSpillStore.Value;
            }
            if (AppContext.TryGetSwitch(UseSpillStoreSwitchName, out bool enabled))
            {
                return enabled;
            }
            return true;
        }

        internal long ResolveEffectiveCodecPoolBytes(long maxProcessMemory)
        {
            // Always guarantee room to retain at least one real Zstd workspace so spills never crash-loop or thrash contexts.
            long floor = CodecWorkspacePool.MinRetainableWorkspaceBytes;
            long budget = Math.Max(CodecPoolBytes, floor);
            if (maxProcessMemory > 0)
            {
                long twoPercent = maxProcessMemory / 50;
                long capped = Math.Max(twoPercent, floor);
                if (capped < budget)
                {
                    budget = capped;
                }
            }
            return budget;
        }

        internal long ResolveEffectiveBufferBytes(long maxProcessMemory)
        {
            long floor = SpillLayout.ChunkSizeBytes;
            long budget = BufferBytes > 0 ? Math.Max(BufferBytes, floor) : 4L * SpillLayout.ChunkSizeBytes;
            if (maxProcessMemory > 0)
            {
                long capped = Math.Max(maxProcessMemory / 16, 4L * SpillLayout.ChunkSizeBytes);
                if (capped < budget)
                {
                    budget = Math.Max(capped, floor);
                }
            }
            return budget;
        }

        internal long ResolveEffectiveScratchBytes(long maxProcessMemory)
        {
            long floor = SpillLayout.TileSizeBytes * 2L;
            long budget = ScratchBytes > 0 ? Math.Max(ScratchBytes, floor) : DefaultScratchBytes;
            if (maxProcessMemory > 0)
            {
                long capped = Math.Max(maxProcessMemory / 16, floor);
                if (capped < budget)
                {
                    budget = capped;
                }
            }
            return budget;
        }
    }
}
