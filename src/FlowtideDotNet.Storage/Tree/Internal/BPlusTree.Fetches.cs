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

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal partial class BPlusTree<K, V, TKeyContainer, TValueContainer> : ITreeFetchSource
    {
        private PageFetchCounters? m_fetchCounters;
        // The client's direct hits at the last reset
        private long m_directHitsBase;

        void ITreeFetchSource.EnableFetchCounters()
        {
            if (m_fetchCounters != null)
            {
                return;
            }
            m_fetchCounters = new PageFetchCounters();
            m_directHitsBase = m_stateClient.DirectHits;
            m_stateClient.SetFetchCounters(m_fetchCounters, static node =>
                node is LeafNode<K, V, TKeyContainer, TValueContainer> ? PageFetchCounters.Leaf :
                node is InternalNode<K, V, TKeyContainer> ? PageFetchCounters.Internal : PageFetchCounters.Other);
        }

        TreeFetches ITreeFetchSource.GetFetches(string name)
        {
            var counters = m_fetchCounters ?? throw new InvalidOperationException($"Tree '{name}' does not count its fetches.");
            // A lost increment may leave the base ahead
            return new TreeFetches(name, Math.Max(0, m_stateClient.DirectHits - m_directHitsBase), counters.CheckpointCopyReads,
                counters.Read(PageFetchCounters.Leaf), counters.Read(PageFetchCounters.Internal), counters.Read(PageFetchCounters.Other));
        }

        void ITreeFetchSource.ResetFetches()
        {
            m_fetchCounters?.Reset();
            m_directHitsBase = m_stateClient.DirectHits;
        }
    }
}
