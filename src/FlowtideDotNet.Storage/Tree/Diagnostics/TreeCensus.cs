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
    /// One level of a tree, counted by walking its pages.
    /// </summary>
    public sealed class TreeCensusLevel
    {
        internal TreeCensusLevel(int height)
        {
            Height = height;
            SmallestPageBytes = long.MaxValue;
        }

        /// <summary>
        /// Levels above the leaves, a leaf level is 0.
        /// </summary>
        public int Height { get; }

        public long Pages { get; internal set; }

        /// <summary>
        /// Rows on a leaf level, separators on an internal level.
        /// </summary>
        public long Keys { get; internal set; }

        /// <summary>
        /// Child pages an internal level points at, 0 for leaves.
        /// </summary>
        public long Children { get; internal set; }

        /// <summary>
        /// The bytes the tree counts when it sizes a page.
        /// 0 for a tree sized by key count.
        /// </summary>
        public long LogicalBytes { get; internal set; }

        /// <summary>
        /// The bytes of the pages as written, before any compression.
        /// </summary>
        public long SerializedBytes { get; internal set; }

        public long LargestPageBytes { get; internal set; }

        public long SmallestPageBytes { get; internal set; }

        /// <summary>
        /// Pages whose logical bytes are above the tree's page size.
        /// </summary>
        public long PagesOverPageSize { get; internal set; }

        /// <summary>
        /// Of those, pages the tree does not split: too few keys.
        /// The rest may be halves a split left over the size.
        /// </summary>
        public long PagesOverPageSizeWithFewKeys { get; internal set; }

        /// <summary>
        /// Pages a write would merge, the root left out.
        /// </summary>
        public long PagesUnderMinimum { get; internal set; }

        /// <summary>
        /// Children per internal page, keys per leaf page.
        /// </summary>
        public double Fanout => Pages == 0 ? 0 : (Height == 0 ? Keys : Children) / (double)Pages;

        /// <summary>
        /// Logical bytes over the room the pages have.
        /// </summary>
        public double Fill(int pageSizeBytes)
        {
            return Pages == 0 || pageSizeBytes <= 0 ? 0 : LogicalBytes / ((double)Pages * pageSizeBytes);
        }
    }

    /// <summary>
    /// The pages of one tree, level by level.
    /// Leaves are level 0 wherever the walk found them.
    /// </summary>
    public sealed class TreeCensus
    {
        internal TreeCensus(string name, bool ephemeral, bool byteBased, int pageSizeBytes, int metadataDepth, int walkedDepth, bool balanced, IReadOnlyList<TreeCensusLevel> levels)
        {
            Name = name;
            Ephemeral = ephemeral;
            ByteBased = byteBased;
            PageSizeBytes = pageSizeBytes;
            MetadataDepth = metadataDepth;
            WalkedDepth = walkedDepth;
            Balanced = balanced;
            Levels = levels;
        }

        public string Name { get; }

        public bool Ephemeral { get; }

        /// <summary>
        /// False for a tree that sizes its pages by key count.
        /// </summary>
        public bool ByteBased { get; }

        public int PageSizeBytes { get; }

        /// <summary>
        /// The metadata's depth, 0 for a single leaf.
        /// A tree sized by key count does not keep it.
        /// </summary>
        public int MetadataDepth { get; }

        /// <summary>
        /// The levels the walk found, 1 for a single leaf.
        /// </summary>
        public int WalkedDepth { get; }

        /// <summary>
        /// False for a damaged tree: leaves at different depths or none,
        /// or an internal page without children.
        /// </summary>
        public bool Balanced { get; }

        /// <summary>
        /// By height above the leaves, the leaf level first.
        /// </summary>
        public IReadOnlyList<TreeCensusLevel> Levels { get; }

        /// <summary>
        /// False when the metadata depth is not the walked one.
        /// </summary>
        public bool DepthAgrees => !ByteBased || MetadataDepth == WalkedDepth - 1;

        public long Rows => Levels.Count == 0 ? 0 : Levels[0].Keys;

        public long LeafPages => Levels.Count == 0 ? 0 : Levels[0].Pages;

        public long InternalPages
        {
            get
            {
                long pages = 0;
                for (int i = 1; i < Levels.Count; i++)
                {
                    pages += Levels[i].Pages;
                }
                return pages;
            }
        }

        public long InternalLogicalBytes
        {
            get
            {
                long bytes = 0;
                for (int i = 1; i < Levels.Count; i++)
                {
                    bytes += Levels[i].LogicalBytes;
                }
                return bytes;
            }
        }
    }
}
