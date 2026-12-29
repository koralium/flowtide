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

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal static class SeparatorModes
    {
        private static int s_processDefault = -1;

        // For eligible trees with no other setting; null: none
        internal static SeparatorMode? ProcessDefault
        {
            get
            {
                var value = Volatile.Read(ref s_processDefault);
                return value < 0 ? null : (SeparatorMode)value;
            }
        }

        // Set once, by a test or benchmark process before any tree
        internal static void SetProcessDefault(SeparatorMode mode)
        {
            SetOnce(ref s_processDefault, mode);
        }

        internal static void SetOnce(ref int slot, SeparatorMode mode)
        {
            Defined(mode);
            var previous = Interlocked.CompareExchange(ref slot, (int)mode, -1);
            if (previous >= 0 && previous != (int)mode)
            {
                throw new InvalidOperationException($"The separator mode of this process is already {(SeparatorMode)previous}.");
            }
        }

        private sealed record Binding(SeparatorMode Requested, string? Fingerprint);

        private static readonly Binding s_fullKeys = new Binding(SeparatorMode.FullKeys, null);

        // One mode and layout per state, for its life
        internal static void Bind(object stateClient, SeparatorMode requested, string? fingerprint)
        {
            if (stateClient is not StateManager.Internal.StateClient client)
            {
                return;
            }
            var bound = (Binding?)Volatile.Read(ref client.SeparatorBinding);
            if (bound == null)
            {
                var mine = requested == SeparatorMode.FullKeys ? s_fullKeys : new Binding(requested, fingerprint);
                bound = (Binding?)Interlocked.CompareExchange(ref client.SeparatorBinding, mine, null) ?? mine;
            }
            Check(bound, requested, fingerprint);
        }

        // Refuses a request the state's live handles do not share
        internal static void CheckBound(object stateClient, SeparatorMode requested, string? fingerprint)
        {
            if (stateClient is StateManager.Internal.StateClient client && Volatile.Read(ref client.SeparatorBinding) is Binding bound)
            {
                Check(bound, requested, fingerprint);
            }
        }

        private static void Check(Binding bound, SeparatorMode requested, string? fingerprint)
        {
            if (bound.Requested != requested || (requested != SeparatorMode.FullKeys && !string.Equals(bound.Fingerprint, fingerprint, StringComparison.Ordinal)))
            {
                throw new InvalidOperationException($"The state is open with the separator mode {Named(bound.Requested, bound.Fingerprint)}; it cannot also be opened with {Named(requested, fingerprint)}.");
            }
        }

        private static string Named(SeparatorMode mode, string? fingerprint)
        {
            return fingerprint == null ? mode.ToString() : $"{mode} and the layout '{fingerprint}'";
        }

        // Null when the options allow a mode besides full keys
        internal static string? Unsupported<K, V, TKeyContainer, TValueContainer>(BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            if (!options.UseByteBasedPageSizes)
            {
                return "A separator mode other than full keys needs a tree sized by bytes.";
            }
            if (typeof(TKeyContainer).IsValueType)
            {
                return "A separator mode other than full keys needs a key container that is a class.";
            }
            if (options.Comparer is not IBPlusTreeSeparatorComparer<K, TKeyContainer>)
            {
                return "A separator mode other than full keys needs a comparer that builds separators.";
            }
            return null;
        }

        // The mode asked for; an unsupported explicit one throws
        internal static SeparatorMode Requested<K, V, TKeyContainer, TValueContainer>(BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options, SeparatorMode? managerMode, SeparatorMode? processDefault)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            if (options.SeparatorMode.HasValue)
            {
                var asked = Defined(options.SeparatorMode.Value);
                if (asked != SeparatorMode.FullKeys)
                {
                    var reason = Unsupported(options);
                    if (reason != null)
                    {
                        throw new NotSupportedException(reason);
                    }
                }
                return asked;
            }
            if (!options.SeparatorEligible)
            {
                return SeparatorMode.FullKeys;
            }
            var automatic = Defined(managerMode ?? processDefault ?? SeparatorMode.Truncated);
            if (automatic != SeparatorMode.FullKeys && (Unsupported(options) != null || !ReadsItsOwnSeparators(options)))
            {
                return SeparatorMode.FullKeys;
            }
            return automatic;
        }

        // False for a key with no positions: full keys stay
        private static bool ReadsItsOwnSeparators<K, V, TKeyContainer, TValueContainer>(BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            var separators = (IBPlusTreeSeparatorComparer<K, TKeyContainer>)options.Comparer;
            return separators.TryValidateSeparatorSearch(options.Comparer, SeparatorSearchPath.ScalarSeek, out _) &&
                separators.TryValidateSeparatorSearch(options.Comparer, SeparatorSearchPath.BulkBoundary, out _);
        }

        internal static SeparatorMode Defined(SeparatorMode mode)
        {
            if (mode != SeparatorMode.FullKeys && mode != SeparatorMode.Lengths && mode != SeparatorMode.Truncated)
            {
                throw new ArgumentOutOfRangeException(nameof(mode), mode, "Not a separator mode.");
            }
            return mode;
        }
    }
}
