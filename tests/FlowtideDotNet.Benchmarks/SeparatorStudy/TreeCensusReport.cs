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

using FlowtideDotNet.Storage.Tree.Diagnostics;
using System.Globalization;
using System.Text;

namespace FlowtideDotNet.Benchmarks.SeparatorStudy
{
    /// <summary>
    /// Tree censuses as text, a line per level.
    /// </summary>
    internal static class TreeCensusReport
    {
        public static string Write(IReadOnlyList<TreeCensus> trees)
        {
            var text = new StringBuilder();
            foreach (var tree in trees)
            {
                Write(text, tree);
            }
            return text.ToString();
        }

        public static void Write(StringBuilder text, TreeCensus tree)
        {
            var culture = CultureInfo.InvariantCulture;
            long pages = tree.LeafPages + tree.InternalPages;
            long bytes = 0;
            foreach (var level in tree.Levels)
            {
                bytes += level.LogicalBytes;
            }
            text.Append(culture, $"{tree.Name}: {tree.Rows} rows, {pages} pages, {tree.WalkedDepth} levels");
            text.Append(tree.DepthAgrees ? string.Empty : string.Create(culture, $" (METADATA DEPTH {tree.MetadataDepth})"));
            text.Append(culture, $", page size {tree.PageSizeBytes}");
            text.Append(tree.ByteBased ? string.Empty : ", sized by key count");
            text.Append(tree.Ephemeral ? ", ephemeral" : string.Empty);
            text.Append(tree.Balanced ? string.Empty : ", DAMAGED: LEAVES AT DIFFERENT DEPTHS, NONE, OR A CHILDLESS PAGE");
            text.AppendLine();
            text.Append(culture, $"  internal: {tree.InternalPages} pages ({Share(tree.InternalPages, pages)} of pages)");
            text.Append(culture, $", {tree.InternalLogicalBytes} bytes ({Share(tree.InternalLogicalBytes, bytes)} of bytes)");
            text.AppendLine();
            text.AppendLine("  sizes are logical and written bytes, allocated capacity is not measured");
            text.AppendLine("  height      pages       keys   children   fanout  logical bytes  written bytes   fill    largest   smallest   over (few keys)  under");
            for (int i = tree.Levels.Count - 1; i >= 0; i--)
            {
                var level = tree.Levels[i];
                text.Append(culture, $"  {level.Height,6} {level.Pages,10} {level.Keys,10} {level.Children,10} {level.Fanout,8:F1}");
                text.Append(culture, $" {level.LogicalBytes,14} {level.SerializedBytes,14} {level.Fill(tree.PageSizeBytes),6:P0}");
                text.Append(culture, $" {level.LargestPageBytes,10} {level.SmallestPageBytes,10} {level.PagesOverPageSize,6} {level.PagesOverPageSizeWithFewKeys,10} {level.PagesUnderMinimum,6}");
                text.AppendLine();
            }
        }

        private static string Share(long part, long whole)
        {
            return whole == 0 ? "0.00%" : (100.0 * part / whole).ToString("F2", CultureInfo.InvariantCulture) + "%";
        }
    }
}
