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

using System.Buffers;

namespace FlowtideDotNet.Storage.Tree
{
    /// <summary>
    /// A key serializer with its own operations for internal pages.
    /// Without it an internal page's keys are handled as a leaf's.
    /// Until UseSeparators names a mode they act as the plain ones.
    /// </summary>
    public interface IBPlusTreeInternalKeySerializer<K, TKeyContainer>
        where TKeyContainer : IKeyContainer<K>
    {
        /// <summary>
        /// Creates an empty key container for an internal page.
        /// </summary>
        TKeyContainer CreateEmptyInternal();

        /// <summary>
        /// The type its internal pages are written as.
        /// 3: keys written as a leaf's. 4: its own format.
        /// </summary>
        byte InternalPageType { get; }

        /// <summary>
        /// Reads an internal page's keys, of the given type.
        /// Type 3 holds keys as the plain operation writes them.
        /// </summary>
        TKeyContainer DeserializeInternal(ref SequenceReader<byte> reader, byte pageType);

        /// <summary>
        /// Writes an internal page's keys as the given type.
        /// The type is what InternalPageType said for this page.
        /// </summary>
        void SerializeInternal(in IBufferWriter<byte> writer, in TKeyContainer values, byte pageType);

        /// <summary>
        /// Tells the mode its tree runs as, at every open.
        /// The comparer is null for full keys.
        /// Called after InitializeAsync, on the serializer that reads the pages.
        /// It must not throw. InitializeAsync keeps what it told.
        /// One serializer serves one tree at a time.
        /// </summary>
        void UseSeparators(SeparatorMode mode, IBPlusTreeSeparatorComparer<K, TKeyContainer>? comparer);
    }
}
