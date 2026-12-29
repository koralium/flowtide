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

using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Storage.Tree
{
    public class BPlusTreeOptions<K, V, TKeyContainer, TValueContainer>
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        /// <summary>
        /// Override the default page size. This should only be set if the operator works best with a specific size.
        /// </summary>
        public int? BucketSize { get; set; }

        public required IBplusTreeComparer<K, TKeyContainer> Comparer { get; set; }

        /// <summary>
        /// Serializer for the keys
        /// </summary>
        public required IBPlusTreeKeySerializer<K, TKeyContainer> KeySerializer { get; set; }

        /// <summary>
        /// Serializer for values
        /// </summary>
        public required IBplusTreeValueSerializer<V, TValueContainer> ValueSerializer { get; set; }

        public bool UseByteBasedPageSizes { get; set; }

        public int? PageSizeBytes { get; set; }

        public required IMemoryAllocator MemoryAllocator { get; set; }

        /// <summary>
        /// Allows backwards iteration, comes with an extra cost of one more write per split and merge
        /// </summary>
        public bool UsePreviousPointers { get; set; }

        /// <summary>
        /// Opts this tree's temporary file cache into a Windows overlapped read handle (used exclusively by B-epsilon buffer stores).
        /// </summary>
        internal bool UseOverlappedFileCacheReads { get; set; }

        /// <summary>
        /// Separator mode (unsupported modes throw; null uses the state manager's mode, else truncated for eligible trees and full keys otherwise).
        /// </summary>
        public SeparatorMode? SeparatorMode { get; set; }

        /// <summary>
        /// True when the default truncated separator mode and the state manager's mode may apply.
        /// </summary>
        public bool SeparatorEligible { get; set; }

        /// <summary>
        /// False: leaves are split by bytes alone, also when separators are cut.
        /// </summary>
        internal bool SeparatorCutChoice { get; set; } = true;

        /// <summary>
        /// False: a leaf is split into even parts also when its rows came in order.
        /// </summary>
        internal bool InOrderSplits { get; set; } = true;
    }
}
