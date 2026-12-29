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

namespace FlowtideDotNet.Storage.Tree
{
    /// <summary>
    /// How a tree stores the separators of its internal pages.
    /// </summary>
    public enum SeparatorMode
    {
        /// <summary>
        /// Every separator is a full key.
        /// </summary>
        FullKeys = 0,

        /// <summary>
        /// The layout is recorded, new separators are still full keys.
        /// </summary>
        Lengths = 1,

        /// <summary>
        /// The layout is recorded and the comparer builds new separators.
        /// </summary>
        Truncated = 2
    }

    /// <summary>
    /// The search that reads a tree's separators.
    /// </summary>
    public enum SeparatorSearchPath
    {
        /// <summary>
        /// One key at a time, as an iterator's seek.
        /// </summary>
        ScalarSeek = 0,

        /// <summary>
        /// A sorted batch of keys, as a bulk search.
        /// </summary>
        BulkBoundary = 1
    }
}
