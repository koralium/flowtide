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
    /// A key container that moves separators between internal pages itself.
    /// Without it a separator moves as a key.
    /// For classes: a struct moves separators as keys.
    /// The source is never the destination.
    /// </summary>
    public interface ISeparatorKeyContainer<K>
    {
        /// <summary>
        /// Inserts another internal page's separator as stored there.
        /// </summary>
        void InsertSeparatorFrom(int destinationIndex, IKeyContainer<K> source, int sourceIndex);

        /// <summary>
        /// Replaces a separator with another page's, as stored there.
        /// </summary>
        void UpdateSeparatorFrom(int destinationIndex, IKeyContainer<K> source, int sourceIndex);

        /// <summary>
        /// Appends another internal page's separator as stored there.
        /// </summary>
        void AddSeparatorFrom(IKeyContainer<K> source, int sourceIndex);

        /// <summary>
        /// Appends a run of another page's separators as stored.
        /// </summary>
        void AddSeparatorRangeFrom(IKeyContainer<K> source, int start, int count);
    }
}
