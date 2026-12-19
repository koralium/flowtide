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
    /// A tree comparer that builds its internal pages' separators.
    /// It builds them only in a tree with the mode Truncated.
    /// Otherwise a separator is the left page's last key.
    /// A separator bounds its left subtree inclusively and its right strictly.
    /// A builder must not throw: the tree would be left damaged.
    /// It runs inside the parent page's lock.
    /// The key container must be a class.
    /// The two keys are the leaves' own, valid during the call.
    /// It runs on the writer, beside routing reads of the comparer.
    /// A separator must sort between them under every search comparer.
    /// </summary>
    public interface IBPlusTreeSeparatorComparer<K, TKeyContainer>
        where TKeyContainer : IKeyContainer<K>
    {
        /// <summary>
        /// Names the separator layout; stored and checked when opened.
        /// It must not change with the data or between processes.
        /// </summary>
        string SeparatorFingerprint { get; }

        /// <summary>
        /// False when a search with this comparer may misread built separators.
        /// An accepted comparer is not asked again: it must not change.
        /// Asked about the tree's own comparer when the tree is opened.
        /// May be called from several threads.
        /// </summary>
        bool TryValidateSeparatorSearch(IBplusTreeComparer<K, TKeyContainer> searchComparer, SeparatorSearchPath path, out string reason);

        /// <summary>
        /// Writes the separator between two leaves into the destination.
        /// </summary>
        void InsertSeparator(TKeyContainer destination, int destinationIndex, in K leftMax, in K rightMin);

        /// <summary>
        /// Replaces a separator with the one between two leaves.
        /// </summary>
        void UpdateSeparator(TKeyContainer destination, int destinationIndex, in K leftMax, in K rightMin);
    }
}
