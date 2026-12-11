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
        /// Directory for local spill files (reserved for the upcoming tiered spill store).
        /// </summary>
        public string? LocalDirectory { get; set; }

        /// <summary>
        /// Soft local disk target used only when a remote spill store is configured (reserved for the upcoming tiered spill store).
        /// </summary>
        public long LocalOffloadTargetBytes { get; set; } = DefaultLocalOffloadTargetBytes;

        /// <summary>
        /// Optional hard cap on local spill bytes; -1 is unbounded (reserved for the upcoming tiered spill store).
        /// </summary>
        public long MaxLocalDiskBytes { get; set; } = -1;

        /// <summary>
        /// Optional hard cap on remote spill bytes; -1 is unbounded (reserved for the upcoming tiered spill store).
        /// </summary>
        public long MaxRemoteBytes { get; set; } = -1;

        /// <summary>
        /// Memory budget for in-flight spill write chunks (reserved for the upcoming tiered spill store).
        /// </summary>
        public long BufferBytes { get; set; } = DefaultBufferBytes;

        /// <summary>
        /// Memory budget for eviction serialization scratch buffers (reserved for the upcoming tiered spill store).
        /// </summary>
        public long ScratchBytes { get; set; } = DefaultScratchBytes;

        /// <summary>
        /// Memory budget for shared codec workspaces across all trees in a stream; capped at 2% of MaxProcessMemory when smaller, floored to fit at least one retained workspace.
        /// </summary>
        public long CodecPoolBytes { get; set; } = DefaultCodecPoolBytes;

        /// <summary>
        /// Optional ceiling for native spill metadata bytes; -1 is unbounded (reserved for the upcoming tiered spill store).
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
        /// Forces local-disk-only spill mode even when remote storage is configured (reserved for the upcoming tiered spill store).
        /// </summary>
        public bool DisableRemoteSpill { get; set; }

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
    }
}
