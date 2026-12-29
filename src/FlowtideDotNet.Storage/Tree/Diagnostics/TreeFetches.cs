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

namespace FlowtideDotNet.Storage.Tree.Diagnostics
{
    /// <summary>
    /// Where the fetches of one kind of page were answered.
    /// A fetch from the client's own table is not counted here.
    /// </summary>
    public readonly record struct TreeFetchCounts(long SharedCacheHits, long SpillReads, long PersistentReads)
    {
        /// <summary>
        /// Fetches that had to read the page from a file.
        /// </summary>
        public long Reads => SpillReads + PersistentReads;
    }

    /// <summary>
    /// Page fetches of one tree since listed or reset.
    /// A census walk fetches pages too and is counted.
    /// Asked for twice in one batch: one read, one shared hit.
    /// A leaf a search holds ahead counts when it is held.
    /// Reads of staging buffer pages are not fetches, not counted.
    /// </summary>
    public sealed class TreeFetches
    {
        internal TreeFetches(string name, long directHits, long checkpointCopyReads, TreeFetchCounts leaf, TreeFetchCounts @internal, TreeFetchCounts other)
        {
            Name = name;
            DirectHits = directHits;
            CheckpointCopyReads = checkpointCopyReads;
            Leaf = leaf;
            Internal = @internal;
            Other = other;
        }

        public string Name { get; }

        /// <summary>
        /// Fetches answered by the client's own table, leaf and internal together.
        /// Approximate when threads fetch at once: not counted under a lock.
        /// </summary>
        public long DirectHits { get; }

        /// <summary>
        /// Spilled pages read to copy them to a checkpoint.
        /// </summary>
        public long CheckpointCopyReads { get; }

        public TreeFetchCounts Leaf { get; }

        public TreeFetchCounts Internal { get; }

        /// <summary>
        /// Pages that are neither, none in a healthy tree.
        /// </summary>
        public TreeFetchCounts Other { get; }
    }

    internal interface ITreeFetchSource
    {
        void EnableFetchCounters();

        TreeFetches GetFetches(string name);

        void ResetFetches();
    }

    // Counts by page kind and by where the fetch was answered
    internal sealed class PageFetchCounters
    {
        public const int Leaf = 0;
        public const int Internal = 1;
        public const int Other = 2;
        public const int SharedCacheHit = 0;
        public const int SpillRead = 1;
        public const int PersistentRead = 2;

        private readonly long[] _counts = new long[9];
        private long _checkpointCopyReads;

        public long CheckpointCopyReads => Volatile.Read(ref _checkpointCopyReads);

        public void RecordCheckpointCopyRead()
        {
            Interlocked.Increment(ref _checkpointCopyReads);
        }

        public void Record(int kind, int outcome)
        {
            Interlocked.Increment(ref _counts[kind * 3 + outcome]);
        }

        public TreeFetchCounts Read(int kind)
        {
            return new TreeFetchCounts(Volatile.Read(ref _counts[kind * 3]), Volatile.Read(ref _counts[kind * 3 + 1]), Volatile.Read(ref _counts[kind * 3 + 2]));
        }

        public void Reset()
        {
            for (int i = 0; i < _counts.Length; i++)
            {
                Volatile.Write(ref _counts[i], 0);
            }
            Volatile.Write(ref _checkpointCopyReads, 0);
        }
    }
}
