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

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace FlowtideDotNet.Storage.Tree.Internal
{

    internal class BPlusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer, TMatches> : IBplusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer>
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
        where TComparer : IBplusTreeComparer<K ,TKeyContainer>
        where TMatches : struct, IBulkSearchMatches
    {
        private int[] _sortedIndices = Array.Empty<int>();
        private int[] _lowerBounds = Array.Empty<int>();
        private int[] _upperBounds = Array.Empty<int>();
        private int[] _lookupBuffer = Array.Empty<int>();
        private readonly BPlusTree<K, V, TKeyContainer, TValueContainer> _tree;
        private readonly TComparer _comparer;
        private readonly List<BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping> _mappings;

        // Null: a key at the end of a leaf goes on to the next
        private readonly IBPlusTreeSearchEnd<TKeyContainer>? _searchEnd;
        private int[] _leavesAfter = Array.Empty<int>();

        private K[] _keys = Array.Empty<K>();
        private int _mappingIndex;
        private LeafNode<K, V, TKeyContainer, TValueContainer>? _currentLeaf;

        // Keys that carry over from the previous leaf.
        private List<int> _carryOverRead = new List<int>(64);
        private List<int> _carryOverWrite = new List<int>(64);

        // Results for the current leaf.
        private readonly List<BulkSearchKeyResult> _currentResults = new List<BulkSearchKeyResult>();

        /// <summary>
        /// Mapped leaves that were already cached when the search started, held so eviction
        /// cannot drop one before the traversal reaches it. Holding takes no read, a leaf that
        /// is not cached has nothing to protect and is read at its turn.
        /// </summary>
        private LeafNode<K, V, TKeyContainer, TValueContainer>?[] _heldLeaves = Array.Empty<LeafNode<K, V, TKeyContainer, TValueContainer>?>();
        private int _heldLeafCount;
        private int _activeHeldCount;
        private bool _prefetchEnabled;
        private int _spilledMappingIndex;
        private List<int>? _spilledCarryOverRead;
        private List<int>? _spilledCarryOverWrite;
        private List<long>? _leafVisitPlan;
        private List<int>? _mappingPlanIndices;
        private int _lastPlanCount;
        private int _planCursor;
        private long[]? _waveIds;
        private LeafNode<K, V, TKeyContainer, TValueContainer>?[]? _waveLeaves;
        private int _wavePos;
        private int _waveCount;
        private long[]? _prefetchKeys;
        private int[]? _prefetchSlots;
        private IBPlusTreeNode?[]? _prefetchResults;
        private const int PrefetchWaveSize = 32;
        private const int MaxRetainedPlanCapacity = 4096;

        public BPlusTreeBulkSearch(BPlusTree<K, V, TKeyContainer, TValueContainer> tree, TComparer comparer)
        {
            _tree = tree;
            this._comparer = comparer;
            if (TMatches.StopsAtSeparator)
            {
                _searchEnd = (IBPlusTreeSearchEnd<TKeyContainer>)(object)comparer;
            }
            _mappings = new List<BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping>();
        }

        /// <summary>
        /// The current leaf node. Only valid after <see cref="MoveNextLeaf"/> returns true.
        /// </summary>
        public LeafNode<K, V, TKeyContainer, TValueContainer> CurrentLeaf
        {
            get
            {
                Debug.Assert(_currentLeaf != null);
                return _currentLeaf;
            }
        }

        /// <summary>
        /// The search results for the current leaf. Each entry describes one search key
        /// and its found boundaries within the leaf.
        /// </summary>
        public IReadOnlyList<BulkSearchKeyResult> CurrentResults => _currentResults;

        public ValueTask Start(K[] keys, int keyLength)
        {
            if (keyLength > _sortedIndices.Length)
            {
                _sortedIndices = new int[keyLength];
                _lowerBounds = new int[keyLength];
                _upperBounds = new int[keyLength];
                _lookupBuffer = new int[keyLength];
            }

            for (int i = 0; i < keyLength; i++)
            {
                _sortedIndices[i] = i;
            }

            var indicesSpan = _sortedIndices.AsSpan().Slice(0, keyLength);
            indicesSpan.Sort(new ExternalKeyComparer<K, TKeyContainer, TComparer>(keys, _comparer));

            return Start(keys, keyLength, _sortedIndices);
        }

        public ValueTask Start(K[] keys, int keyLength, int[] sortedIndices)
        {
            _keys = keys;
            _sortedIndices = sortedIndices;
            _mappingIndex = 0;
            _spilledMappingIndex = 0;
            _carryOverRead.Clear();
            _carryOverWrite.Clear();
            _spilledCarryOverRead?.Clear();
            _spilledCarryOverWrite?.Clear();
            _currentResults.Clear();
            if (_currentLeaf != null)
            {
                _currentLeaf.Return();
                _currentLeaf = null;
            }
            // A pass the consumer abandoned part way still holds leaves, let them go.
            ReleaseHeldLeaves();
            ReleaseWaveLeaves();
            _prefetchEnabled = false;
            _mappings.Clear();
            if (keyLength > _lowerBounds.Length)
            {
                _lowerBounds = new int[keyLength];
                _upperBounds = new int[keyLength];
                _lookupBuffer = new int[keyLength];
            }
            if (_comparer is IRouteToLeftmost routeToLeftmost && routeToLeftmost.RouteToLeftmost)
            {
                ResetPlanBuffers(MaxRetainedPlanCapacity);
                // One mapping, the traversal follows next pointers from the leftmost leaf, so
                // there is nothing mapped ahead to hold.
                _mappings.Add(new BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping(_tree.m_stateClient.Metadata!.Left, 0, keyLength, -1));
                return ValueTask.CompletedTask;
            }

            if (TMatches.StopsAtSeparator && _leavesAfter.Length < keys.Length)
            {
                _leavesAfter = new int[keys.Length];
            }

            bool spilled = keyLength > 0 && _tree.m_stateClient.HasSpilledPages;
            if (!spilled)
            {
                ResetPlanBuffers(MaxRetainedPlanCapacity);
                var task = _tree.RouteBatchRootAsync<TMatches>(keys, keyLength, sortedIndices, _comparer, _mappings, _lowerBounds, _upperBounds, _lookupBuffer, _searchEnd, _leavesAfter);
                if (task.IsCompletedSuccessfully)
                {
                    if (_comparer.SeekPreviousPageForValue)
                    {
                        _mappings.Reverse();
                    }
                    HoldMappedLeaves();
                    return ValueTask.CompletedTask;
                }
                return StartSlow(task);
            }

            long retainLimitLong = Math.Max((long)MaxRetainedPlanCapacity, Math.Max((long)keyLength * 4, (long)_lastPlanCount * 4));
            ResetPlanBuffers(retainLimitLong > int.MaxValue ? int.MaxValue : (int)retainLimitLong);
            _prefetchEnabled = true;
            // Park _mappingIndex so MoveNextLeaf()'s existing terminal check diverts directly to MoveNextLeaf_Spilled().
            _mappingIndex = int.MaxValue;
            _spilledCarryOverRead ??= new List<int>(64);
            _spilledCarryOverWrite ??= new List<int>(64);

            ValueTask spilledTask;
            if (!TMatches.FirstOnly &&
                _comparer.SeekNextPageForValue &&
                !_comparer.SeekPreviousPageForValue)
            {
                var visitPlan = _leafVisitPlan ??= new List<long>(Math.Max(64, keyLength * 2));
                visitPlan.Clear();
                var planIndices = _mappingPlanIndices ??= new List<int>(Math.Max(64, keyLength));
                planIndices.Clear();
                spilledTask = _tree.RouteBatchWithVisitPlanRootAsync<TMatches>(keys, keyLength, sortedIndices, _comparer, _mappings, _lowerBounds, _upperBounds, _lookupBuffer, visitPlan, planIndices, _searchEnd, _leavesAfter);
            }
            else
            {
                spilledTask = _tree.RouteBatchRootAsync<TMatches>(keys, keyLength, sortedIndices, _comparer, _mappings, _lowerBounds, _upperBounds, _lookupBuffer, _searchEnd, _leavesAfter);
            }
            if (spilledTask.IsCompletedSuccessfully)
            {
                _lastPlanCount = _leafVisitPlan?.Count ?? 0;
                if (_comparer.SeekPreviousPageForValue)
                {
                    _mappings.Reverse();
                }
                HoldMappedLeaves_Spilled();
                return ValueTask.CompletedTask;
            }
            return StartSlow_Spilled(spilledTask);
        }

        private async ValueTask StartSlow(ValueTask task)
        {
            await task;
            if (_comparer.SeekPreviousPageForValue)
            {
                _mappings.Reverse();
            }
            HoldMappedLeaves();
        }

        private async ValueTask StartSlow_Spilled(ValueTask task)
        {
            await task;
            _lastPlanCount = _leafVisitPlan?.Count ?? 0;
            if (_comparer.SeekPreviousPageForValue)
            {
                _mappings.Reverse();
            }
            HoldMappedLeaves_Spilled();
        }

        /// <summary>
        /// Every mapped leaf will be read before the search ends, so the ones already cached are
        /// held for its duration. The traversal still fetches each leaf at its turn, which now
        /// finds it cached, the extra rent is only what keeps it there.
        /// </summary>
        private void HoldMappedLeaves()
        {
            var maxHeld = _tree.m_stateClient.MaxHeldPages;
            var holdCount = Math.Min(_mappings.Count, maxHeld);
            if (_heldLeaves.Length < holdCount)
            {
                _heldLeaves = new LeafNode<K, V, TKeyContainer, TValueContainer>?[holdCount];
            }
            for (int i = 0; i < holdCount; i++)
            {
                if (_tree.m_stateClient.TryGetCachedValue(_mappings[i].LeafId, out var cached))
                {
                    if (cached is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
                    {
                        _heldLeaves[i] = leaf;
                    }
                    else
                    {
                        cached?.Return();
                        _heldLeaves[i] = null;
                    }
                }
                else
                {
                    _heldLeaves[i] = null;
                }
            }
            _heldLeafCount = holdCount;
        }

        private void HoldMappedLeaves_Spilled()
        {
            var maxHeld = _tree.m_stateClient.MaxHeldPages;
            var holdCount = Math.Min(_mappings.Count, maxHeld);
            if (_heldLeaves.Length < holdCount)
            {
                _heldLeaves = new LeafNode<K, V, TKeyContainer, TValueContainer>?[holdCount];
            }
            // Cap Start-held pages so early prefetch waves retain budget while preserving the -1 reserve.
            int activeHoldCap = holdCount;
            if (maxHeld >= 4)
            {
                int waveReserve = maxHeld >= 6
                    ? Math.Min(PrefetchWaveSize, Math.Max(2, (maxHeld - 1) / 2))
                    : 2;
                activeHoldCap = Math.Min(holdCount, Math.Max(0, maxHeld - waveReserve - 1));
            }
            int activeHeld = 0;
            _heldLeafCount = 0;
            _activeHeldCount = 0;
            try
            {
                for (int i = 0; i < holdCount && activeHeld < activeHoldCap; i++)
                {
                    _heldLeaves[i] = null;
                    _heldLeafCount = i + 1;
                    if (_tree.m_stateClient.TryGetCachedValue(_mappings[i].LeafId, out var cached))
                    {
                        if (cached is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
                        {
                            _heldLeaves[i] = leaf;
                            activeHeld++;
                            _activeHeldCount = activeHeld;
                        }
                        else
                        {
                            cached?.Return();
                        }
                    }
                }
            }
            catch
            {
                ReleaseHeldLeaves();
                throw;
            }
        }

        /// <summary>
        /// Hands over the leaf held for a mapping, leaving the slot empty so the rent is not
        /// released twice. Null when it was not cached at the start, or when the mapping no
        /// longer points at it.
        /// </summary>
        private LeafNode<K, V, TKeyContainer, TValueContainer>? TakeHeldLeaf(int mappingIndex, long leafId)
        {
            if (mappingIndex >= _heldLeafCount)
            {
                return null;
            }
            var held = _heldLeaves[mappingIndex];
            if (held == null)
            {
                return null;
            }
            _heldLeaves[mappingIndex] = null;
            if (held.Id != leafId)
            {
                held.Return();
                return null;
            }
            return held;
        }

        private LeafNode<K, V, TKeyContainer, TValueContainer>? TakeHeldLeaf_Spilled(int mappingIndex, long leafId)
        {
            if (mappingIndex >= _heldLeafCount)
            {
                return null;
            }
            var held = _heldLeaves[mappingIndex];
            if (held == null)
            {
                return null;
            }
            _heldLeaves[mappingIndex] = null;
            _activeHeldCount--;
            if (held.Id != leafId)
            {
                held.Return();
                return null;
            }
            return held;
        }

        private void ReleaseHeldLeaves()
        {
            for (int i = 0; i < _heldLeafCount; i++)
            {
                _heldLeaves[i]?.Return();
                _heldLeaves[i] = null;
            }
            _heldLeafCount = 0;
            _activeHeldCount = 0;
        }

        private void ResetPlanBuffers(int retainLimit)
        {
            if (_leafVisitPlan != null)
            {
                if (_leafVisitPlan.Capacity > retainLimit)
                {
                    _leafVisitPlan = null;
                }
                else
                {
                    _leafVisitPlan.Clear();
                }
            }
            if (_mappingPlanIndices != null)
            {
                if (_mappingPlanIndices.Capacity > retainLimit)
                {
                    _mappingPlanIndices = null;
                }
                else
                {
                    _mappingPlanIndices.Clear();
                }
            }
            _planCursor = 0;
        }

        private void AdvancePlanCursorForMapping(int mappingIndex)
        {
            var planIndices = _mappingPlanIndices;
            if (planIndices != null && mappingIndex < planIndices.Count)
            {
                int nextCursor = planIndices[mappingIndex] + 1;
                if (nextCursor > _planCursor)
                {
                    _planCursor = nextCursor;
                }
            }
        }

        private void AdvancePlanCursorForCarryOver(long leafId)
        {
            var plan = _leafVisitPlan;
            if (plan != null && _planCursor < plan.Count && plan[_planCursor] == leafId)
            {
                _planCursor++;
            }
        }

        private void ReleaseWaveLeaves()
        {
            if (_waveLeaves != null)
            {
                for (int i = _wavePos; i < _waveCount; i++)
                {
                    _waveLeaves[i]?.Return();
                    _waveLeaves[i] = null;
                }
            }
            _wavePos = 0;
            _waveCount = 0;
        }

        private LeafNode<K, V, TKeyContainer, TValueContainer>? TryTakeWaveLeaf(long leafId)
        {
            var ids = _waveIds!;
            var leaves = _waveLeaves!;
            for (int k = _wavePos; k < _waveCount; k++)
            {
                if (ids[k] == leafId)
                {
                    for (int r = _wavePos; r < k; r++)
                    {
                        leaves[r]?.Return();
                        leaves[r] = null;
                    }
                    var leaf = leaves[k];
                    leaves[k] = null;
                    _wavePos = k + 1;
                    if (leaf != null && leaf.Id != leafId)
                    {
                        leaf.Return();
                        return null;
                    }
                    return leaf;
                }
            }
            return null;
        }

        private int ComputeWaveBudget()
        {
            // Unconditionally reserve one slot for _currentLeaf or a wave-miss swap so live rents stay <= MaxHeldPages.
            int remaining = _tree.m_stateClient.MaxHeldPages - _activeHeldCount - 1;
            return remaining < PrefetchWaveSize ? remaining : PrefetchWaveSize;
        }

        private void EnsureWaveBuffers()
        {
            _waveIds ??= new long[PrefetchWaveSize];
            _waveLeaves ??= new LeafNode<K, V, TKeyContainer, TValueContainer>?[PrefetchWaveSize];
            _prefetchKeys ??= new long[PrefetchWaveSize];
            _prefetchSlots ??= new int[PrefetchWaveSize];
            _prefetchResults ??= new IBPlusTreeNode?[PrefetchWaveSize];
        }

        private bool TryPreparePlanWave(long targetLeafId, int knownPlanIdx, out int missCount)
        {
            missCount = 0;
            var plan = _leafVisitPlan;
            if (plan == null || plan.Count == 0)
            {
                return false;
            }
            int waveBudget = ComputeWaveBudget();
            if (waveBudget < 2)
            {
                return false;
            }

            int foundIdx = knownPlanIdx;
            if (foundIdx < 0)
            {
                int searchLimit = Math.Min(plan.Count, _planCursor + 256);
                for (int i = _planCursor; i < searchLimit; i++)
                {
                    if (plan[i] == targetLeafId)
                    {
                        foundIdx = i;
                        break;
                    }
                }
                if (foundIdx < 0)
                {
                    return false;
                }
            }

            ReleaseWaveLeaves();
            EnsureWaveBuffers();

            int waveCount = 0;
            int idx = foundIdx;
            _wavePos = 0;
            _waveCount = 0;
            try
            {
                while (idx < plan.Count && waveCount < waveBudget)
                {
                    long id = plan[idx];
                    _waveIds![waveCount] = id;
                    _waveLeaves![waveCount] = null;
                    _waveCount = waveCount + 1;

                    if (idx == foundIdx)
                    {
                        // Target leaf already missed the cache probe in the caller.
                        _prefetchKeys![missCount] = id;
                        _prefetchSlots![missCount] = waveCount;
                        missCount++;
                    }
                    else if (_tree.m_stateClient.TryGetCachedValue(id, out var cached))
                    {
                        if (cached is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
                        {
                            _waveLeaves[waveCount] = leaf;
                        }
                        else
                        {
                            cached?.Return();
                        }
                    }
                    else
                    {
                        _prefetchKeys![missCount] = id;
                        _prefetchSlots![missCount] = waveCount;
                        missCount++;
                    }
                    waveCount++;
                    idx++;
                }
            }
            catch
            {
                ReleaseWaveLeaves();
                throw;
            }

            if (missCount < 2)
            {
                ReleaseWaveLeaves();
                if (foundIdx + 1 > _planCursor)
                {
                    _planCursor = foundIdx + 1;
                }
                return false;
            }

            if (idx > _planCursor)
            {
                _planCursor = idx;
            }
            return true;
        }

        private bool TryPrepareMappingWave(int mappingIndex, out int missCount)
        {
            missCount = 0;
            if (_wavePos < _waveCount)
            {
                return false;
            }
            int waveBudget = ComputeWaveBudget();
            if (waveBudget < 2)
            {
                return false;
            }

            EnsureWaveBuffers();

            int waveCount = 0;
            int scanLimit = Math.Min(_mappings.Count, mappingIndex + waveBudget * 2);
            _wavePos = 0;
            _waveCount = 0;
            try
            {
                for (int j = mappingIndex; j < scanLimit && waveCount < waveBudget; j++)
                {
                    if (j < _heldLeafCount && _heldLeaves[j] != null)
                    {
                        continue;
                    }
                    long id = _mappings[j].LeafId;
                    if (waveCount > 0 && _waveIds![waveCount - 1] == id)
                    {
                        continue;
                    }

                    _waveIds![waveCount] = id;
                    _waveLeaves![waveCount] = null;
                    _waveCount = waveCount + 1;

                    if (j == mappingIndex || j < _heldLeafCount)
                    {
                        // Current mapping already missed cache; unheld slots below _heldLeafCount were probed and missed at Start.
                        _prefetchKeys![missCount] = id;
                        _prefetchSlots![missCount] = waveCount;
                        missCount++;
                    }
                    else if (_tree.m_stateClient.TryGetCachedValue(id, out var cached))
                    {
                        if (cached is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
                        {
                            _waveLeaves[waveCount] = leaf;
                        }
                        else
                        {
                            cached?.Return();
                        }
                    }
                    else
                    {
                        _prefetchKeys![missCount] = id;
                        _prefetchSlots![missCount] = waveCount;
                        missCount++;
                    }
                    waveCount++;
                }
            }
            catch
            {
                ReleaseWaveLeaves();
                throw;
            }

            if (missCount < 2)
            {
                ReleaseWaveLeaves();
                return false;
            }

            return true;
        }

        private void AbortSearchOnFailure()
        {
            if (_currentLeaf != null)
            {
                _currentLeaf.Return();
                _currentLeaf = null;
            }
            ReleaseWaveLeaves();
            ReleaseHeldLeaves();
            _spilledCarryOverRead?.Clear();
            _spilledCarryOverWrite?.Clear();
            _currentResults.Clear();
            _spilledMappingIndex = _mappings.Count;
        }

        /// <summary>
        /// Advances to the next leaf that has search keys mapped to it.
        /// Returns false when all leaves have been visited.
        /// Await this only when moving between leaves; iteration within a leaf is synchronous via <see cref="CurrentResults"/>.
        /// </summary>
        public ValueTask<bool> MoveNextLeaf()
        {
            // If there are no more mappings and no carry-over keys, we are done.
            if (_mappingIndex >= _mappings.Count && _carryOverRead.Count == 0)
            {
                // Spilled searches park _mappingIndex at int.MaxValue and keep _carryOverRead empty so unspilled per-page traversal executes zero added branches.
                if (_prefetchEnabled)
                {
                    return MoveNextLeaf_Spilled();
                }
                if (_currentLeaf != null)
                {
                    _currentLeaf.Return();
                    _currentLeaf = null;
                }
                return ValueTask.FromResult(false);
            }

            if (_mappingIndex >= _mappings.Count)
            {
                return MoveNextLeaf_FollowLinkedList();
            }

            var mapping = _mappings[_mappingIndex];

            // Carry-over keys exist: check if we need to visit intermediate leaves first.
            if (_carryOverRead.Count > 0 && _currentLeaf != null)
            {
                var nextOrPrev = _comparer.SeekPreviousPageForValue ? _currentLeaf.previous : _currentLeaf.next;
                if (nextOrPrev == 0)
                {
                    // No next/prev leaf - drop carry-over, proceed to mapping below.
                    _carryOverRead.Clear();
                }
                else if (nextOrPrev != mapping.LeafId)
                {
                    // Intermediate leaf exists between current position and the mapping's leaf.
                    // Follow the linked list without consuming the mapping.
                    return MoveNextLeaf_FollowLinkedList();
                }
                // else: next/prev leaf IS the mapping's leaf - fall through to process both.
            }

            var mappingIndex = _mappingIndex;
            _mappingIndex++;

            // Held since the search started, so it is already the current page for this mapping.
            // Taking it hands the rent over to _currentLeaf, fetching again would only repeat the
            // lookup and count the same read twice.
            var held = TakeHeldLeaf(mappingIndex, mapping.LeafId);
            if (held != null)
            {
                if (_currentLeaf != null)
                {
                    _currentLeaf.Return();
                }
                _currentLeaf = held;
                ProcessLeaf(mapping);
                return ValueTask.FromResult(true);
            }

            var getLeafTask = _tree.m_stateClient.GetValue(mapping.LeafId);
            if (!getLeafTask.IsCompletedSuccessfully)
            {
                return MoveNextLeaf_Slow(getLeafTask, mapping);
            }

            if (_currentLeaf != null)
            {
                _currentLeaf.Return();
            }
            _currentLeaf = (getLeafTask.Result as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            ProcessLeaf(mapping);
            return ValueTask.FromResult(true);
        }

        private ValueTask<bool> MoveNextLeaf_Spilled()
        {
            var carryOverRead = _spilledCarryOverRead!;
            if (_spilledMappingIndex >= _mappings.Count && carryOverRead.Count == 0)
            {
                if (_currentLeaf != null)
                {
                    _currentLeaf.Return();
                    _currentLeaf = null;
                }
                ReleaseWaveLeaves();
                return ValueTask.FromResult(false);
            }

            if (_spilledMappingIndex >= _mappings.Count)
            {
                return MoveNextLeaf_FollowLinkedList_Spilled();
            }

            var mapping = _mappings[_spilledMappingIndex];

            if (carryOverRead.Count > 0 && _currentLeaf != null)
            {
                var nextOrPrev = _comparer.SeekPreviousPageForValue ? _currentLeaf.previous : _currentLeaf.next;
                if (nextOrPrev == 0)
                {
                    carryOverRead.Clear();
                }
                else if (nextOrPrev != mapping.LeafId)
                {
                    return MoveNextLeaf_FollowLinkedList_Spilled();
                }
            }

            var mappingIndex = _spilledMappingIndex;
            _spilledMappingIndex++;

            var held = TakeHeldLeaf_Spilled(mappingIndex, mapping.LeafId);
            if (held != null)
            {
                AdvancePlanCursorForMapping(mappingIndex);
                if (_wavePos < _waveCount)
                {
                    var dupWave = TryTakeWaveLeaf(mapping.LeafId);
                    dupWave?.Return();
                }
                if (_currentLeaf != null)
                {
                    _currentLeaf.Return();
                }
                _currentLeaf = held;
                ProcessLeafSpilled(mapping);
                return ValueTask.FromResult(true);
            }

            if (_wavePos < _waveCount)
            {
                var waveLeaf = TryTakeWaveLeaf(mapping.LeafId);
                if (waveLeaf != null)
                {
                    AdvancePlanCursorForMapping(mappingIndex);
                    if (_currentLeaf != null)
                    {
                        _currentLeaf.Return();
                    }
                    _currentLeaf = waveLeaf;
                    ProcessLeafSpilled(mapping);
                    return ValueTask.FromResult(true);
                }
            }

            if (_tree.m_stateClient.TryGetCachedValue(mapping.LeafId, out var cachedNode))
            {
                if (cachedNode is LeafNode<K, V, TKeyContainer, TValueContainer> cachedLeaf)
                {
                    AdvancePlanCursorForMapping(mappingIndex);
                    if (_currentLeaf != null)
                    {
                        _currentLeaf.Return();
                    }
                    _currentLeaf = cachedLeaf;
                    ProcessLeafSpilled(mapping);
                    return ValueTask.FromResult(true);
                }
                cachedNode?.Return();
            }

            if (_leafVisitPlan != null && _leafVisitPlan.Count > 0)
            {
                int knownPlanIdx = _mappingPlanIndices != null && mappingIndex < _mappingPlanIndices.Count
                    ? _mappingPlanIndices[mappingIndex]
                    : -1;
                if (TryPreparePlanWave(mapping.LeafId, knownPlanIdx, out int planMissCount))
                {
                    return MoveNextLeaf_PrefetchWave(mapping, mappingIndex, planMissCount);
                }
            }
            else if (TryPrepareMappingWave(mappingIndex, out int mappingMissCount))
            {
                return MoveNextLeaf_PrefetchWave(mapping, mappingIndex, mappingMissCount);
            }

            AdvancePlanCursorForMapping(mappingIndex);

            var getLeafTask = _tree.m_stateClient.GetValue(mapping.LeafId);
            if (!getLeafTask.IsCompletedSuccessfully)
            {
                return MoveNextLeaf_SpilledSlow(getLeafTask, mapping);
            }

            if (_currentLeaf != null)
            {
                _currentLeaf.Return();
            }
            _currentLeaf = (getLeafTask.Result as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            ProcessLeafSpilled(mapping);
            return ValueTask.FromResult(true);
        }

        private async ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> FetchWaveAndTakeAsync(long targetLeafId, int missCount)
        {
            try
            {
                await _tree.m_stateClient.FetchUncachedBatchAsync(_prefetchKeys.AsMemory(0, missCount), _prefetchResults!);
                for (int m = 0; m < missCount; m++)
                {
                    var node = _prefetchResults![m];
                    _prefetchResults[m] = null;
                    if (node != null)
                    {
                        if (node is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
                        {
                            _waveLeaves![_prefetchSlots![m]] = leaf;
                        }
                        else
                        {
                            node.Return();
                        }
                    }
                }

                var prefetched = TryTakeWaveLeaf(targetLeafId);
                if (prefetched == null)
                {
                    var node = await _tree.m_stateClient.GetValue(targetLeafId);
                    if (node is not LeafNode<K, V, TKeyContainer, TValueContainer> fallbackLeaf)
                    {
                        node?.Return();
                        throw new InvalidOperationException($"Expected leaf node {targetLeafId} during bulk search.");
                    }
                    prefetched = fallbackLeaf;
                }

                if (_currentLeaf != null)
                {
                    _currentLeaf.Return();
                    _currentLeaf = null;
                }
                return prefetched;
            }
            catch
            {
                for (int m = 0; m < missCount; m++)
                {
                    var node = _prefetchResults![m];
                    if (node != null)
                    {
                        node.Return();
                        _prefetchResults[m] = null;
                    }
                }
                AbortSearchOnFailure();
                throw;
            }
        }

        private async ValueTask<bool> MoveNextLeaf_PrefetchWave(
            BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping mapping,
            int mappingIndex,
            int missCount)
        {
            _currentLeaf = await FetchWaveAndTakeAsync(mapping.LeafId, missCount);
            AdvancePlanCursorForMapping(mappingIndex);
            ProcessLeafSpilled(mapping);
            return true;
        }

        private async ValueTask<bool> MoveNextLeaf_CarryOverPrefetchWave(long nextLeafId, int missCount)
        {
            _currentLeaf = await FetchWaveAndTakeAsync(nextLeafId, missCount);
            AdvancePlanCursorForCarryOver(nextLeafId);
            ProcessCarryOverOnlySpilled();
            return true;
        }

        private async ValueTask<bool> MoveNextLeaf_Slow(
            ValueTask<IBPlusTreeNode?> getLeafTask,
            BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping mapping)
        {
            var node = await getLeafTask;
            if (_currentLeaf != null)
            {
                _currentLeaf.Return();
            }
            _currentLeaf = (node as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            ProcessLeaf(mapping);
            return true;
        }

        private async ValueTask<bool> MoveNextLeaf_SpilledSlow(
            ValueTask<IBPlusTreeNode?> getLeafTask,
            BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping mapping)
        {
            var node = await getLeafTask;
            if (_currentLeaf != null)
            {
                _currentLeaf.Return();
            }
            _currentLeaf = (node as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            ProcessLeafSpilled(mapping);
            return true;
        }

        private async ValueTask<bool> MoveNextLeaf_CarryOverSlow(ValueTask<IBPlusTreeNode?> getNextTask)
        {
            var node = await getNextTask;
            _currentLeaf!.Return();
            _currentLeaf = (node as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            ProcessCarryOverOnly();
            return true;
        }

        private async ValueTask<bool> MoveNextLeaf_CarryOverSpilledSlow(ValueTask<IBPlusTreeNode?> getNextTask)
        {
            var node = await getNextTask;
            _currentLeaf!.Return();
            _currentLeaf = (node as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            ProcessCarryOverOnlySpilled();
            return true;
        }

        /// <summary>
        /// Follows the leaf linked list to process carry-over keys in the adjacent leaf.
        /// </summary>
        private ValueTask<bool> MoveNextLeaf_FollowLinkedList()
        {
            Debug.Assert(_currentLeaf != null);
            Debug.Assert(_carryOverRead.Count > 0);

            var nextOrPrev = _comparer.SeekPreviousPageForValue ? _currentLeaf.previous : _currentLeaf.next;
            if (nextOrPrev == 0)
            {
                // No next/prev leaf, carry-over keys have no more matches.
                _currentLeaf.Return();
                _currentLeaf = null;
                _carryOverRead.Clear();
                return ValueTask.FromResult(false);
            }

            var getNextTask = _tree.m_stateClient.GetValue(nextOrPrev);
            if (!getNextTask.IsCompletedSuccessfully)
            {
                return MoveNextLeaf_CarryOverSlow(getNextTask);
            }

            _currentLeaf.Return();
            _currentLeaf = (getNextTask.Result as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            ProcessCarryOverOnly();
            return ValueTask.FromResult(true);
        }

        private ValueTask<bool> MoveNextLeaf_FollowLinkedList_Spilled()
        {
            Debug.Assert(_currentLeaf != null);
            Debug.Assert(_spilledCarryOverRead!.Count > 0);

            var nextOrPrev = _comparer.SeekPreviousPageForValue ? _currentLeaf.previous : _currentLeaf.next;
            if (nextOrPrev == 0)
            {
                _currentLeaf.Return();
                _currentLeaf = null;
                _spilledCarryOverRead.Clear();
                ReleaseWaveLeaves();
                return ValueTask.FromResult(false);
            }

            if (_wavePos < _waveCount)
            {
                var planned = TryTakeWaveLeaf(nextOrPrev);
                if (planned != null)
                {
                    AdvancePlanCursorForCarryOver(nextOrPrev);
                    _currentLeaf.Return();
                    _currentLeaf = planned;
                    ProcessCarryOverOnlySpilled();
                    return ValueTask.FromResult(true);
                }
            }

            if (_leafVisitPlan != null && _leafVisitPlan.Count > 0)
            {
                if (_tree.m_stateClient.TryGetCachedValue(nextOrPrev, out var cachedNext))
                {
                    if (cachedNext is LeafNode<K, V, TKeyContainer, TValueContainer> cachedLeaf)
                    {
                        AdvancePlanCursorForCarryOver(nextOrPrev);
                        _currentLeaf.Return();
                        _currentLeaf = cachedLeaf;
                        ProcessCarryOverOnlySpilled();
                        return ValueTask.FromResult(true);
                    }
                    cachedNext?.Return();
                }

                if (TryPreparePlanWave(nextOrPrev, knownPlanIdx: -1, out int planMissCount))
                {
                    return MoveNextLeaf_CarryOverPrefetchWave(nextOrPrev, planMissCount);
                }

                AdvancePlanCursorForCarryOver(nextOrPrev);
            }

            var getNextTask = _tree.m_stateClient.GetValue(nextOrPrev);
            if (!getNextTask.IsCompletedSuccessfully)
            {
                return MoveNextLeaf_CarryOverSpilledSlow(getNextTask);
            }

            _currentLeaf.Return();
            _currentLeaf = (getNextTask.Result as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            ProcessCarryOverOnlySpilled();
            return ValueTask.FromResult(true);
        }

        // Asked once when a key reaches the end of a leaf
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool MayContinue(int keyIndex)
        {
            if (!TMatches.StopsAtSeparator)
            {
                return true;
            }
            int left = _leavesAfter[keyIndex];
            if (left == 0)
            {
                return false;
            }
            if (left != int.MaxValue)
            {
                _leavesAfter[keyIndex] = left - 1;
            }
            return true;
        }

        private void ProcessLeaf(BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping mapping)
        {
            _currentResults.Clear();
            var leaf = _currentLeaf!;
            var leafKeyCount = leaf.keys.Count;
            var lastIndex = leafKeyCount - 1;
            var comparer = _comparer;

            _carryOverWrite.Clear();
            for (int c = 0; c < _carryOverRead.Count; c++)
            {
                var keyIndex = _carryOverRead[c];
                var boundries = comparer.FindBoundries(_keys[keyIndex], leaf.keys, 0, lastIndex);

                var result = new BulkSearchKeyResult
                {
                    KeyIndex = keyIndex,
                    LowerBound = boundries.lowerBounds,
                    UpperBound = boundries.upperBounds,
                    ContinuesToNextLeaf = false,
                    ContinuesToPreviousLeaf = false
                };

                if (comparer.SeekNextPageForValue && leaf.next != 0 &&
                    ((!TMatches.FirstOnly && boundries.lowerBounds >= 0 && boundries.upperBounds == lastIndex) ||
                     (boundries.lowerBounds < 0 && (~boundries.lowerBounds) > lastIndex)) &&
                    MayContinue(keyIndex))
                {
                    result.ContinuesToNextLeaf = true;
                    _carryOverWrite.Add(keyIndex);
                }
                else if (comparer.SeekPreviousPageForValue && leaf.previous != 0 &&
                         ((boundries.lowerBounds == 0 && boundries.upperBounds >= 0) ||
                          (boundries.lowerBounds < 0 && (~boundries.lowerBounds) == 0)))
                {
                    result.ContinuesToPreviousLeaf = true;
                    _carryOverWrite.Add(keyIndex);
                }

                if (TMatches.FirstOnly || !(boundries.lowerBounds == -1 && boundries.upperBounds == -1))
                {
                    _currentResults.Add(result);
                }
            }

            var sortedIndicesSpan = _sortedIndices.AsSpan(mapping.Offset, mapping.Length);
            var lowerBoundsSpan = _lowerBounds.AsSpan(0, mapping.Length);
            var upperBoundsSpan = _upperBounds.AsSpan(0, mapping.Length);
            var lookupBufferSpan = _lookupBuffer.AsSpan(0, mapping.Length);
            _comparer.FindBoundriesBulk(_keys, sortedIndicesSpan, leaf.keys, lowerBoundsSpan, upperBoundsSpan, lookupBufferSpan);

            for (int i = 0; i < mapping.Length; i++)
            {
                var keyIndex = sortedIndicesSpan[i];
                var foundLowerBound = lowerBoundsSpan[i];
                var foundUpperBound = upperBoundsSpan[i];

                var result = new BulkSearchKeyResult
                {
                    KeyIndex = keyIndex,
                    LowerBound = foundLowerBound,
                    UpperBound = foundUpperBound,
                    ContinuesToNextLeaf = false,
                    ContinuesToPreviousLeaf = false
                };
                
                if (comparer.SeekNextPageForValue && leaf.next != 0 &&
                    ((!TMatches.FirstOnly && foundLowerBound >= 0 && foundUpperBound == lastIndex) ||
                     (foundLowerBound < 0 && (~foundLowerBound) > lastIndex)) &&
                    MayContinue(keyIndex))
                {
                    result.ContinuesToNextLeaf = true;
                    _carryOverWrite.Add(keyIndex);
                }
                else if (comparer.SeekPreviousPageForValue && leaf.previous != 0 &&
                         ((foundLowerBound == 0 && foundUpperBound >= 0) ||
                          (foundLowerBound < 0 && (~foundLowerBound) == 0)))
                {
                    result.ContinuesToPreviousLeaf = true;
                    _carryOverWrite.Add(keyIndex);
                }

                _currentResults.Add(result);
            }

            var temp = _carryOverRead;
            _carryOverRead = _carryOverWrite;
            _carryOverWrite = temp;
        }

        private void ProcessLeafSpilled(BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping mapping)
        {
            _currentResults.Clear();
            var leaf = _currentLeaf!;
            var leafKeyCount = leaf.keys.Count;
            var lastIndex = leafKeyCount - 1;
            var comparer = _comparer;
            var carryOverRead = _spilledCarryOverRead!;
            var carryOverWrite = _spilledCarryOverWrite!;

            carryOverWrite.Clear();
            for (int c = 0; c < carryOverRead.Count; c++)
            {
                var keyIndex = carryOverRead[c];
                var boundries = comparer.FindBoundries(_keys[keyIndex], leaf.keys, 0, lastIndex);

                var result = new BulkSearchKeyResult
                {
                    KeyIndex = keyIndex,
                    LowerBound = boundries.lowerBounds,
                    UpperBound = boundries.upperBounds,
                    ContinuesToNextLeaf = false,
                    ContinuesToPreviousLeaf = false
                };

                if (comparer.SeekNextPageForValue && leaf.next != 0 &&
                    ((!TMatches.FirstOnly && boundries.lowerBounds >= 0 && boundries.upperBounds == lastIndex) ||
                     (boundries.lowerBounds < 0 && (~boundries.lowerBounds) > lastIndex)) &&
                    MayContinue(keyIndex))
                {
                    result.ContinuesToNextLeaf = true;
                    carryOverWrite.Add(keyIndex);
                }
                else if (comparer.SeekPreviousPageForValue && leaf.previous != 0 &&
                         ((boundries.lowerBounds == 0 && boundries.upperBounds >= 0) ||
                          (boundries.lowerBounds < 0 && (~boundries.lowerBounds) == 0)))
                {
                    result.ContinuesToPreviousLeaf = true;
                    carryOverWrite.Add(keyIndex);
                }

                if (TMatches.FirstOnly || !(boundries.lowerBounds == -1 && boundries.upperBounds == -1))
                {
                    _currentResults.Add(result);
                }
            }

            var sortedIndicesSpan = _sortedIndices.AsSpan(mapping.Offset, mapping.Length);
            var lowerBoundsSpan = _lowerBounds.AsSpan(0, mapping.Length);
            var upperBoundsSpan = _upperBounds.AsSpan(0, mapping.Length);
            var lookupBufferSpan = _lookupBuffer.AsSpan(0, mapping.Length);
            _comparer.FindBoundriesBulk(_keys, sortedIndicesSpan, leaf.keys, lowerBoundsSpan, upperBoundsSpan, lookupBufferSpan);

            for (int i = 0; i < mapping.Length; i++)
            {
                var keyIndex = sortedIndicesSpan[i];
                var foundLowerBound = lowerBoundsSpan[i];
                var foundUpperBound = upperBoundsSpan[i];

                var result = new BulkSearchKeyResult
                {
                    KeyIndex = keyIndex,
                    LowerBound = foundLowerBound,
                    UpperBound = foundUpperBound,
                    ContinuesToNextLeaf = false,
                    ContinuesToPreviousLeaf = false
                };

                if (comparer.SeekNextPageForValue && leaf.next != 0 &&
                    ((!TMatches.FirstOnly && foundLowerBound >= 0 && foundUpperBound == lastIndex) ||
                     (foundLowerBound < 0 && (~foundLowerBound) > lastIndex)) &&
                    MayContinue(keyIndex))
                {
                    result.ContinuesToNextLeaf = true;
                    carryOverWrite.Add(keyIndex);
                }
                else if (comparer.SeekPreviousPageForValue && leaf.previous != 0 &&
                         ((foundLowerBound == 0 && foundUpperBound >= 0) ||
                          (foundLowerBound < 0 && (~foundLowerBound) == 0)))
                {
                    result.ContinuesToPreviousLeaf = true;
                    carryOverWrite.Add(keyIndex);
                }

                _currentResults.Add(result);
            }

            _spilledCarryOverRead = carryOverWrite;
            _spilledCarryOverWrite = carryOverRead;
        }

        private void ProcessCarryOverOnly()
        {
            _currentResults.Clear();
            var leaf = _currentLeaf!;
            var leafKeyCount = leaf.keys.Count;
            var lastIndex = leafKeyCount - 1;
            var comparer = _comparer;

            _carryOverWrite.Clear();
            for (int c = 0; c < _carryOverRead.Count; c++)
            {
                var keyIndex = _carryOverRead[c];
                var boundries = comparer.FindBoundries(_keys[keyIndex], leaf.keys, 0, lastIndex);

                var result = new BulkSearchKeyResult
                {
                    KeyIndex = keyIndex,
                    LowerBound = boundries.lowerBounds,
                    UpperBound = boundries.upperBounds,
                    ContinuesToNextLeaf = false,
                    ContinuesToPreviousLeaf = false
                };

                if (comparer.SeekNextPageForValue && leaf.next != 0 &&
                    ((!TMatches.FirstOnly && boundries.lowerBounds >= 0 && boundries.upperBounds == lastIndex) ||
                     (boundries.lowerBounds < 0 && (~boundries.lowerBounds) > lastIndex)) &&
                    MayContinue(keyIndex))
                {
                    result.ContinuesToNextLeaf = true;
                    _carryOverWrite.Add(keyIndex);
                }
                else if (comparer.SeekPreviousPageForValue && leaf.previous != 0 &&
                         ((boundries.lowerBounds == 0 && boundries.upperBounds >= 0) ||
                          (boundries.lowerBounds < 0 && (~boundries.lowerBounds) == 0)))
                {
                    result.ContinuesToPreviousLeaf = true;
                    _carryOverWrite.Add(keyIndex);
                }

                if (TMatches.FirstOnly || !(boundries.lowerBounds == -1 && boundries.upperBounds == -1))
                {
                    _currentResults.Add(result);
                }
            }

            var temp = _carryOverRead;
            _carryOverRead = _carryOverWrite;
            _carryOverWrite = temp;
        }

        private void ProcessCarryOverOnlySpilled()
        {
            _currentResults.Clear();
            var leaf = _currentLeaf!;
            var leafKeyCount = leaf.keys.Count;
            var lastIndex = leafKeyCount - 1;
            var comparer = _comparer;
            var carryOverRead = _spilledCarryOverRead!;
            var carryOverWrite = _spilledCarryOverWrite!;

            carryOverWrite.Clear();
            for (int c = 0; c < carryOverRead.Count; c++)
            {
                var keyIndex = carryOverRead[c];
                var boundries = comparer.FindBoundries(_keys[keyIndex], leaf.keys, 0, lastIndex);

                var result = new BulkSearchKeyResult
                {
                    KeyIndex = keyIndex,
                    LowerBound = boundries.lowerBounds,
                    UpperBound = boundries.upperBounds,
                    ContinuesToNextLeaf = false,
                    ContinuesToPreviousLeaf = false
                };

                if (comparer.SeekNextPageForValue && leaf.next != 0 &&
                    ((!TMatches.FirstOnly && boundries.lowerBounds >= 0 && boundries.upperBounds == lastIndex) ||
                     (boundries.lowerBounds < 0 && (~boundries.lowerBounds) > lastIndex)) &&
                    MayContinue(keyIndex))
                {
                    result.ContinuesToNextLeaf = true;
                    carryOverWrite.Add(keyIndex);
                }
                else if (comparer.SeekPreviousPageForValue && leaf.previous != 0 &&
                         ((boundries.lowerBounds == 0 && boundries.upperBounds >= 0) ||
                          (boundries.lowerBounds < 0 && (~boundries.lowerBounds) == 0)))
                {
                    result.ContinuesToPreviousLeaf = true;
                    carryOverWrite.Add(keyIndex);
                }

                if (TMatches.FirstOnly || !(boundries.lowerBounds == -1 && boundries.upperBounds == -1))
                {
                    _currentResults.Add(result);
                }
            }

            _spilledCarryOverRead = carryOverWrite;
            _spilledCarryOverWrite = carryOverRead;
        }

        public void Dispose()
        {
            if (_currentLeaf != null)
            {
                _currentLeaf.Return();
                _currentLeaf = null;
            }
            ReleaseHeldLeaves();
            ReleaseWaveLeaves();
            ResetPlanBuffers(MaxRetainedPlanCapacity);
            _lastPlanCount = 0;
            _prefetchEnabled = false;
            _carryOverRead.Clear();
            _carryOverWrite.Clear();
            _spilledCarryOverRead?.Clear();
            _spilledCarryOverWrite?.Clear();
            _currentResults.Clear();
        }
    }
}
