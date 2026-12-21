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
    /// Optional, on a search comparer: lets a search stop at a leaf's
    /// separator instead of reading the next leaf.
    /// </summary>
    internal interface IBPlusTreeSearchEnd<TKeyContainer>
    {
        /// <summary>
        /// False when a key can match rows it does not equal.
        /// </summary>
        bool MatchesEqualOnly { get; }

        /// <summary>
        /// For a separator that matches the searched key: true when
        /// every row of the key sorts at or before it.
        /// </summary>
        bool EndsAtSeparator(in TKeyContainer keys, int index);
    }
}
