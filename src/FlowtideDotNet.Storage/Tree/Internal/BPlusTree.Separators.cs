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

using System.Diagnostics;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal partial class BPlusTree<K, V, TKeyContainer, TValueContainer>
    {
        // Null: separators are full keys
        private readonly IBPlusTreeSeparatorComparer<K, TKeyContainer>? m_separatorComparer;

        // A new separator; the right boundary is read only when built
        internal void InsertBoundary(ref TKeyContainer parentKeys, int index, in K leftMax, TKeyContainer rightKeys, int rightMin)
        {
            if (m_separatorComparer != null)
            {
                m_separatorComparer.InsertSeparator(parentKeys, index, in leftMax, rightKeys.Get(rightMin));
            }
            else
            {
                parentKeys.Insert_Internal(index, leftMax);
            }
        }

        // The separator between two leaves whose rows moved
        internal void UpdateBoundary(ref TKeyContainer parentKeys, int index, in K leftMax, TKeyContainer rightKeys, int rightMin)
        {
            if (m_separatorComparer != null)
            {
                m_separatorComparer.UpdateSeparator(parentKeys, index, in leftMax, rightKeys.Get(rightMin));
            }
            else
            {
                parentKeys.Update(index, leftMax);
            }
        }

        // By ref: the container may be a struct
        internal static void InsertSeparatorFrom(ref TKeyContainer destination, int destinationIndex, TKeyContainer source, int sourceIndex)
        {
            Debug.Assert(!typeof(TKeyContainer).IsClass || !ReferenceEquals(destination, source));
            if (!typeof(TKeyContainer).IsValueType && destination is ISeparatorKeyContainer<K> mover)
            {
                mover.InsertSeparatorFrom(destinationIndex, source, sourceIndex);
            }
            else
            {
                destination.Insert_Internal(destinationIndex, source.Get(sourceIndex));
            }
        }

        internal static void UpdateSeparatorFrom(ref TKeyContainer destination, int destinationIndex, TKeyContainer source, int sourceIndex)
        {
            Debug.Assert(!typeof(TKeyContainer).IsClass || !ReferenceEquals(destination, source));
            if (!typeof(TKeyContainer).IsValueType && destination is ISeparatorKeyContainer<K> mover)
            {
                mover.UpdateSeparatorFrom(destinationIndex, source, sourceIndex);
            }
            else
            {
                destination.Update(destinationIndex, source.Get(sourceIndex));
            }
        }

        internal static void AddSeparatorFrom(ref TKeyContainer destination, TKeyContainer source, int sourceIndex)
        {
            Debug.Assert(!typeof(TKeyContainer).IsClass || !ReferenceEquals(destination, source));
            if (!typeof(TKeyContainer).IsValueType && destination is ISeparatorKeyContainer<K> mover)
            {
                mover.AddSeparatorFrom(source, sourceIndex);
            }
            else
            {
                destination.Add(source.Get(sourceIndex));
            }
        }

        internal static void AddSeparatorRangeFrom(ref TKeyContainer destination, TKeyContainer source, int start, int count)
        {
            Debug.Assert(!typeof(TKeyContainer).IsClass || !ReferenceEquals(destination, source));
            if (!typeof(TKeyContainer).IsValueType && destination is ISeparatorKeyContainer<K> mover)
            {
                mover.AddSeparatorRangeFrom(source, start, count);
            }
            else
            {
                destination.AddRangeFrom(source, start, count);
            }
        }
    }
}
