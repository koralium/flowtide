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
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal partial class BPlusTree<K, V, TKeyContainer, TValueContainer>
    {
        // Null: new separators are full keys
        private IBPlusTreeSeparatorComparer<K, TKeyContainer>? m_separatorComparer;
        private readonly SeparatorMode m_requestedSeparatorMode;
        // What the tree runs as, settled against its metadata
        internal SeparatorMode m_separatorMode;
        // Null: no layout is recorded for this tree
        private string? m_separatorFingerprint;
        // Why only full keys fit this tree; null: any mode
        private readonly string? m_separatorsUnsupported;
        // The last search comparer accepted on each path
        private object? m_validScalarSearch;
        private object? m_validBulkSearch;

        // Settles the mode from the request and the metadata
        private void ResolveSeparators(string? stored)
        {
            var separators = m_keyComparer as IBPlusTreeSeparatorComparer<K, TKeyContainer>;
            SeparatorMode mode;
            if (stored != null)
            {
                if (separators == null)
                {
                    throw new InvalidOperationException($"The tree stores separators with the layout '{stored}' and its comparer builds none.");
                }
                if (m_separatorsUnsupported != null)
                {
                    throw new InvalidOperationException($"The tree stores separators with the layout '{stored}'. {m_separatorsUnsupported}");
                }
                if (!string.Equals(separators.SeparatorFingerprint, stored, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException($"The tree stores separators with the layout '{stored}', its comparer has '{separators.SeparatorFingerprint}'.");
                }
                // Stored separators keep their form: full keys is not on offer
                mode = m_requestedSeparatorMode == SeparatorMode.FullKeys ? SeparatorMode.Lengths : m_requestedSeparatorMode;
            }
            else
            {
                mode = m_requestedSeparatorMode;
            }
            string? fingerprint = null;
            if (mode != SeparatorMode.FullKeys)
            {
                fingerprint = separators!.SeparatorFingerprint;
                if (string.IsNullOrWhiteSpace(fingerprint))
                {
                    throw new InvalidOperationException("A comparer that builds separators must name its layout.");
                }
                // The tree's own comparer routes its writes and lookups
                if (!separators.TryValidateSeparatorSearch(m_keyComparer, SeparatorSearchPath.ScalarSeek, out var reason) ||
                    !separators.TryValidateSeparatorSearch(m_keyComparer, SeparatorSearchPath.BulkBoundary, out reason))
                {
                    throw new NotSupportedException($"The tree's comparer cannot read its own separators: {reason}");
                }
            }
            // One request per state; a handle kept across restores runs alone
            SeparatorModes.Bind(m_stateClient, m_requestedSeparatorMode, m_requestedSeparatorMode == SeparatorMode.FullKeys ? null : fingerprint);
            m_separatorMode = mode;
            m_separatorFingerprint = fingerprint;
            m_separatorComparer = mode == SeparatorMode.Truncated ? separators : null;
            // Told at every open: the mode may differ after a restore
            m_internalKeySerializer?.UseSeparators(mode, mode == SeparatorMode.FullKeys ? null : separators);
            // Full keys: internal pages are handled as a leaf's
            bool internalOperations = mode != SeparatorMode.FullKeys;
            m_pageSerializer?.UseInternalOperations(internalOperations);
            m_internalKeyFactory = internalOperations ? InternalKeySerializerAdapter<K, TKeyContainer>.For(m_pageKeySerializer) : m_pageKeySerializer;
        }

        // Recorded again after a restore to an older checkpoint
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void RecordSeparatorLayout()
        {
            // No metadata: restored to before the tree existed
            if (m_separatorFingerprint != null && m_stateClient.Metadata is { SeparatorFingerprint: null } metadata)
            {
                PublishMetadata(metadata.WithSeparatorFingerprint(m_separatorFingerprint));
            }
        }

        // A foreign search comparer is asked about once
        internal void ValidateSeparatorSearch(IBplusTreeComparer<K, TKeyContainer> searchComparer, SeparatorSearchPath path)
        {
            ArgumentNullException.ThrowIfNull(searchComparer);
            if (ReferenceEquals(searchComparer, m_keyComparer))
            {
                return;
            }
            ref var accepted = ref (path == SeparatorSearchPath.ScalarSeek ? ref m_validScalarSearch : ref m_validBulkSearch);
            if (ReferenceEquals(accepted, searchComparer))
            {
                return;
            }
            AskAboutSeparatorSearch(searchComparer, path);
            accepted = searchComparer;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void AskAboutSeparatorSearch(IBplusTreeComparer<K, TKeyContainer> searchComparer, SeparatorSearchPath path)
        {
            var separators = (IBPlusTreeSeparatorComparer<K, TKeyContainer>)m_keyComparer;
            if (!separators.TryValidateSeparatorSearch(searchComparer, path, out var reason))
            {
                throw new NotSupportedException($"This search cannot read the tree's separators: {reason}");
            }
        }

        // A new separator; the right boundary is read only when built
        internal void InsertBoundary(ref TKeyContainer parentKeys, int index, in K leftMax, TKeyContainer rightKeys, int rightMin)
        {
            RecordSeparatorLayout();
            if (m_separatorComparer != null)
            {
                m_separatorComparer.InsertSeparator(parentKeys, index, in leftMax, rightKeys.Get(rightMin));
            }
            else
            {
                parentKeys.Insert_Internal(index, leftMax);
            }
        }

        // True when new boundaries are built from both neighbours
        internal bool BuildsSeparators => m_separatorComparer != null;

        // A new separator between two keys that are both at hand
        internal void InsertBoundary(ref TKeyContainer parentKeys, int index, in K leftMax, in K rightMin)
        {
            RecordSeparatorLayout();
            if (m_separatorComparer != null)
            {
                m_separatorComparer.InsertSeparator(parentKeys, index, in leftMax, in rightMin);
            }
            else
            {
                parentKeys.Insert_Internal(index, leftMax);
            }
        }

        // The separator between two leaves whose rows moved
        internal void UpdateBoundary(ref TKeyContainer parentKeys, int index, in K leftMax, TKeyContainer rightKeys, int rightMin)
        {
            RecordSeparatorLayout();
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
