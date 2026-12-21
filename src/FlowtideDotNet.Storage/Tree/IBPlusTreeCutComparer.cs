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
    /// Optional: lets a tree that cuts its separators split a leaf where
    /// the separator gets short.
    /// </summary>
    internal interface IBPlusTreeCutComparer<K>
    {
        /// <summary>
        /// How many leading key positions tell the two keys apart.
        /// More than the key has when they are equal.
        /// </summary>
        int DecidingPositions(in K left, in K right);

        /// <summary>
        /// Bytes a page can take beyond the sum of its rows' estimates.
        /// False: not known for a page that holds rows like both.
        /// </summary>
        bool TryGetSizeSlack(in K oldRow, in K newRow, out int slack);
    }
}
