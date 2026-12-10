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

namespace FlowtideDotNet.Storage.Tree.Diagnostics
{
    internal interface ITreeCensusSource
    {
        ValueTask<TreeCensus> TakeCensusAsync(string name, bool ephemeral, CancellationToken cancellationToken = default);
    }

    /// <summary>
    /// Knows the trees of one state manager, counts their pages.
    /// Set on <see cref="StateManager.StateManagerOptions.TreeDiagnostics"/>.
    /// Give each state manager its own, a shared one mixes trees.
    /// </summary>
    public sealed class TreeDiagnosticsRecorder
    {
        private readonly object _lock = new object();
        private readonly Dictionary<string, (ITreeCensusSource source, bool ephemeral)> _trees = new Dictionary<string, (ITreeCensusSource source, bool ephemeral)>();
        // A stopped or restarted state manager's trees are gone
        internal void Clear()
        {
            lock (_lock)
            {
                _trees.Clear();
            }
        }

        // The tree itself, for diagnostics that read its pages
        internal bool TryGetTree(string name, out object? tree)
        {
            lock (_lock)
            {
                if (_trees.TryGetValue(name, out var entry))
                {
                    tree = entry.source;
                    return true;
                }
            }
            tree = null;
            return false;
        }

        // A tree made again under its name replaces the earlier one
        internal void Register(string name, ITreeCensusSource source, bool ephemeral)
        {
            // A listed tree counts where its fetches are answered
            (source as ITreeFetchSource)?.EnableFetchCounters();
            lock (_lock)
            {
                _trees[name] = (source, ephemeral);
            }
        }

        /// <summary>
        /// Page fetches of every known tree since listed or reset.
        /// Counted while the trees run, read at any time.
        /// A census taken in between adds its own fetches.
        /// </summary>
        public IReadOnlyList<TreeFetches> GetFetches()
        {
            lock (_lock)
            {
                return _trees.OrderBy(x => x.Key, StringComparer.Ordinal)
                    .Where(x => x.Value.source is ITreeFetchSource)
                    .Select(x => ((ITreeFetchSource)x.Value.source).GetFetches(x.Key)).ToList();
            }
        }

        /// <summary>
        /// Starts the fetch counts of every known tree at zero.
        /// </summary>
        public void ResetFetches()
        {
            lock (_lock)
            {
                foreach (var tree in _trees.Values)
                {
                    (tree.source as ITreeFetchSource)?.ResetFetches();
                }
            }
        }

        public IReadOnlyList<string> TreeNames
        {
            get
            {
                lock (_lock)
                {
                    return _trees.Keys.OrderBy(x => x, StringComparer.Ordinal).ToList();
                }
            }
        }

        /// <summary>
        /// Walks every known tree.
        /// No other thread may read or write the trees meanwhile.
        /// It reads through the cache: take it after a measured pass.
        /// </summary>
        public async Task<IReadOnlyList<TreeCensus>> TakeCensusAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            List<KeyValuePair<string, (ITreeCensusSource source, bool ephemeral)>> trees;
            lock (_lock)
            {
                trees = _trees.OrderBy(x => x.Key, StringComparer.Ordinal).ToList();
            }
            var result = new List<TreeCensus>(trees.Count);
            foreach (var tree in trees)
            {
                result.Add(await tree.Value.source.TakeCensusAsync(tree.Key, tree.Value.ephemeral, cancellationToken));
            }
            return result;
        }

        /// <summary>
        /// Walks one tree by its name, under the same rules.
        /// </summary>
        public async Task<TreeCensus> TakeCensusAsync(string name, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            (ITreeCensusSource source, bool ephemeral) tree;
            lock (_lock)
            {
                if (!_trees.TryGetValue(name, out tree))
                {
                    throw new InvalidOperationException($"No tree named '{name}' is known.");
                }
            }
            return await tree.source.TakeCensusAsync(name, tree.ephemeral, cancellationToken);
        }
    }
}
