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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public class BPlusTreeBulkInserterTests : IDisposable
    {
        private readonly BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> _tree;
        private readonly StateManagerSync _stateManager;

        public BPlusTreeBulkInserterTests()
        {
            (_tree, _stateManager) = Init().GetAwaiter().GetResult();
        }

        private static async Task<(BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>, StateManagerSync)> Init()
        {
            var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("bulk_inserter_test"), "bulk_inserter_test", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            
            var nodeClient = stateManager.GetOrCreateClient("node1");
            var tree = await nodeClient.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>("tree",
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                {
                    PageSizeBytes = 100,
                    UseByteBasedPageSizes = true,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });

            return ((BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)tree, stateManager);
        }

        #region Mutators

        /// <summary>
        /// Always upserts: inserts new keys, updates existing ones.
        /// </summary>
        private struct UpsertMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 8 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                return GenericWriteOperation.Upsert;
            }
        }

        /// <summary>
        /// Always deletes if the key exists, otherwise does nothing.
        /// </summary>
        private struct DeleteIfExistsMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 8 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
            }
        }

        /// <summary>
        /// Upserts if the key does not exist, deletes if it does exist.
        /// Useful for toggle-like behavior.
        /// </summary>
        private struct ToggleMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 8 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                return exists ? GenericWriteOperation.Delete : GenericWriteOperation.Upsert;
            }
        }

        /// <summary>
        /// Conditionally upserts: only inserts/updates if incomingData > existingData (or key is new).
        /// </summary>
        private struct ConditionalUpsertMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 8 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                if (!exists || incomingData > existingData)
                {
                    return GenericWriteOperation.Upsert;
                }
                return GenericWriteOperation.None;
            }
        }

        /// <summary>
        /// No-op mutator: never modifies the tree.
        /// </summary>
        private struct NoOpMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 8 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                return GenericWriteOperation.None;
            }
        }

        /// <summary>
        /// Stateful mutator: deletes a key on first encounter, re-inserts on second.
        /// Uses a class wrapper to maintain state across calls within a single batch.
        /// </summary>
        private class DeleteThenReinsertMutator : IRowMutator<long, long>
        {
            private readonly HashSet<long> _deletedInThisBatch = new();

            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 8 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                if (exists && !_deletedInThisBatch.Contains(key))
                {
                    // First encounter: delete the existing key
                    _deletedInThisBatch.Add(key);
                    return GenericWriteOperation.Delete;
                }
                // Second encounter (or key didn't exist): re-insert
                return GenericWriteOperation.Upsert;
            }
        }

        #endregion

        #region Helpers

        private BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> CreateBulkInserter()
        {
            return new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(_tree);
        }

        /// <summary>
        /// Iterates the entire tree and returns keys and values in sorted order.
        /// </summary>
        private async Task<List<(long key, long value)>> ReadAllFromTree()
        {
            var result = new List<(long key, long value)>();
            using var it = _tree.CreateIterator();
            await it.SeekFirst();
            await foreach (var page in it)
            {
                foreach (var kv in page)
                {
                    result.Add((kv.Key, kv.Value));
                }
            }
            return result;
        }

        /// <summary>
        /// Asserts that the tree contains exactly the given key-value pairs in sorted key order.
        /// </summary>
        private async Task AssertTreeContents(SortedDictionary<long, long> expected)
        {
            var actual = await ReadAllFromTree();
            var expectedList = expected.ToList();

            Assert.Equal(expectedList.Count, actual.Count);
            for (int i = 0; i < expectedList.Count; i++)
            {
                Assert.Equal(expectedList[i].Key, actual[i].key);
                Assert.Equal(expectedList[i].Value, actual[i].value);
            }
        }

        /// <summary>
        /// Verifies each key individually via GetValue.
        /// </summary>
        private async Task AssertGetValueForAll(SortedDictionary<long, long> expected)
        {
            foreach (var kv in expected)
            {
                var (found, value) = await _tree.GetValue(kv.Key);
                Assert.True(found, $"Key {kv.Key} not found in tree");
                Assert.Equal(kv.Value, value);
            }
        }

        /// <summary>
        /// Generates an array of unique random keys.
        /// </summary>
        private long[] GenerateUniqueRandomKeys(Random rng, int count, int maxValue)
        {
            var set = new HashSet<long>();
            while (set.Count < count)
            {
                set.Add(rng.Next(0, maxValue));
            }
            return set.ToArray();
        }

        #endregion

        #region Insert Tests

        [Fact]
        public async Task InsertIntoEmptyTree_AscendingOrder()
        {
            var bulkInserter = CreateBulkInserter();
            var count = 50;
            var keys = new long[count];
            var values = new long[count];

            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i * 10;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            var expected = new SortedDictionary<long, long>();
            for (int i = 0; i < count; i++)
                expected[i] = i * 10;

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        [Fact]
        public async Task InsertIntoEmptyTree_DescendingOrder()
        {
            var bulkInserter = CreateBulkInserter();
            var count = 50;
            var keys = new long[count];
            var values = new long[count];

            for (int i = 0; i < count; i++)
            {
                keys[i] = count - 1 - i; // Descending order
                values[i] = (count - 1 - i) * 10;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            var expected = new SortedDictionary<long, long>();
            for (int i = 0; i < count; i++)
                expected[i] = i * 10;

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task InsertIntoEmptyTree_RandomOrder_UniqueKeys()
        {
            var bulkInserter = CreateBulkInserter();
            var rng = new Random(42);
            var count = 100;
            var keys = GenerateUniqueRandomKeys(rng, count, 10000);
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();

            for (int i = 0; i < count; i++)
            {
                values[i] = keys[i] * 10;
                expected[keys[i]] = keys[i] * 10;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task InsertSingleElement()
        {
            var bulkInserter = CreateBulkInserter();
            var keys = new long[] { 42 };
            var values = new long[] { 420 };

            await bulkInserter.ApplyBatch(keys, values, 1, new UpsertMutator(), 8);

            var (found, value) = await _tree.GetValue(42);
            Assert.True(found);
            Assert.Equal(420, value);

            var all = await ReadAllFromTree();
            Assert.Single(all);
        }

        [Fact]
        public async Task InsertWithPartialArrayLength()
        {
            var bulkInserter = CreateBulkInserter();
            var keys = new long[100];
            var values = new long[100];

            // Fill all 100, but only use the first 10
            for (int i = 0; i < 100; i++)
            {
                keys[i] = i;
                values[i] = i * 10;
            }

            await bulkInserter.ApplyBatch(keys, values, 10, new UpsertMutator(), 10 * 8);

            var expected = new SortedDictionary<long, long>();
            for (int i = 0; i < 10; i++)
                expected[i] = i * 10;

            await AssertTreeContents(expected);

            // Keys 10-99 should NOT be in the tree
            for (int i = 10; i < 100; i++)
            {
                var (found, _) = await _tree.GetValue(i);
                Assert.False(found, $"Key {i} should not be in tree (beyond keyLength)");
            }
        }

        [Fact]
        public async Task DuplicateKeysInBatch_ShouldHaveOneEntryPerUniqueKey()
        {
            // BUG: When duplicate keys appear in the same batch, the bulk inserter
            // inserts the key multiple times because FindIndex runs against the
            // original leaf (inserts are deferred to InsertFrom at the end).
            // The second occurrence doesn't see the pending first insert, so it
            // also queues an insert — resulting in duplicate entries in the tree.
            //
            // Expected behavior: only one entry per unique key, last value wins.

            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 5, 5, 5 };
            var values = new long[] { 100, 200, 300 };

            await bulkInserter.ApplyBatch(keys, values, 3, new UpsertMutator(), 3 * 8);

            // There should be exactly 1 entry for key 5
            var all = await ReadAllFromTree();
            var entriesForKey5 = all.Where(x => x.key == 5).ToList();
            Assert.Single(entriesForKey5);

            // Total tree size should be 1, not 3
            Assert.Single(all);
        }

        [Fact]
        public async Task DuplicateKeysInBatch_LastValueShouldWin()
        {
            // When duplicate keys are in a batch, the last occurrence's value
            // should be the one stored (standard upsert semantics).

            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 1, 2, 1, 2, 1 };
            var values = new long[] { 10, 20, 100, 200, 1000 };

            await bulkInserter.ApplyBatch(keys, values, 5, new UpsertMutator(), 5 * 8);

            var all = await ReadAllFromTree();

            // Should have exactly 2 unique keys
            Assert.Equal(2, all.Count);

            // Key 1: last occurrence has value 1000
            var (found1, val1) = await _tree.GetValue(1);
            Assert.True(found1);
            Assert.Equal(1000, val1);

            // Key 2: last occurrence has value 200
            var (found2, val2) = await _tree.GetValue(2);
            Assert.True(found2);
            Assert.Equal(200, val2);
        }

        [Fact]
        public async Task DuplicateKeysInBatch_MixedWithUniqueKeys()
        {
            // Mix of unique and duplicate keys in a single batch.

            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 1, 2, 3, 2, 4, 3 };
            var values = new long[] { 10, 20, 30, 200, 40, 300 };

            await bulkInserter.ApplyBatch(keys, values, 6, new UpsertMutator(), 6 * 8);

            var all = await ReadAllFromTree();

            // Should have exactly 4 unique keys: 1, 2, 3, 4
            Assert.Equal(4, all.Count);

            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 2, 200 },  // last value for key 2
                { 3, 300 },  // last value for key 3
                { 4, 40 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task DuplicateKeysInBatch_WithPreExistingData()
        {
            // When duplicates appear in a batch and the key already exists in the tree.

            var bulkInserter = CreateBulkInserter();

            // Pre-populate key 5
            var setupKeys = new long[] { 5 };
            var setupValues = new long[] { 50 };
            await bulkInserter.ApplyBatch(setupKeys, setupValues, 1, new UpsertMutator(), 1 * 8);

            // Batch with key 5 appearing twice
            var keys = new long[] { 5, 5 };
            var values = new long[] { 500, 5000 };
            await bulkInserter.ApplyBatch(keys, values, 2, new UpsertMutator(), 2 * 8);

            var all = await ReadAllFromTree();
            Assert.Single(all);

            var (found, val) = await _tree.GetValue(5);
            Assert.True(found);
            Assert.Equal(5000, val); // Last value should win
        }

        [Fact]
        public async Task RandomBatchWithDuplicates_TreeCountMatchesUniqueKeys()
        {
            // Generates random keys (with inevitable duplicates) and verifies
            // the tree has exactly one entry per unique key.

            var bulkInserter = CreateBulkInserter();
            var rng = new Random(42);
            var count = 100;
            var keys = new long[count];
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();

            for (int i = 0; i < count; i++)
            {
                keys[i] = rng.Next(0, 50); // Small range → many duplicates
                values[i] = i;
                expected[keys[i]] = i; // SortedDictionary keeps last value per key
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            var all = await ReadAllFromTree();
            Assert.Equal(expected.Count, all.Count);
        }
        [Fact]
        public async Task DuplicateKeysInBatchPreserveOrder()
        {
            // When duplicates appear in a batch, they should be processed in the original sequence
            // to ensure standard upsert semantics where the chronologically last occurrence wins.
            
            var bulkInserter = CreateBulkInserter();
            var count = 10000;
            var keys = new long[count];
            var values = new long[count];
            
            int targetKeyCount = 0;
            var rng = new Random(1234);

            for (int i = 0; i < count; i++)
            {
                if (i % 2 == 0)
                {
                    keys[i] = 42;
                    values[i] = targetKeyCount++;
                }
                else
                {
                    do
                    {
                        keys[i] = rng.Next(0, 100);
                    } while (keys[i] == 42);

                    values[i] = -1;
                }
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            var (found, val) = await _tree.GetValue(42);
            Assert.True(found);
            Assert.Equal(targetKeyCount - 1, val); 
        }

        #endregion

        #region Update Tests

        [Fact]
        public async Task UpdateExistingKeys()
        {
            var bulkInserter = CreateBulkInserter();

            // First batch: insert keys 0-9
            var keys = new long[10];
            var values = new long[10];
            for (int i = 0; i < 10; i++)
            {
                keys[i] = i;
                values[i] = i * 10;
            }
            await bulkInserter.ApplyBatch(keys, values, 10, new UpsertMutator(), 10 * 8);

            // Second batch: update keys 0-9 with new values
            for (int i = 0; i < 10; i++)
            {
                values[i] = i * 100; // Updated values
            }
            await bulkInserter.ApplyBatch(keys, values, 10, new UpsertMutator(), 10 * 8);

            var expected = new SortedDictionary<long, long>();
            for (int i = 0; i < 10; i++)
                expected[i] = i * 100;

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task ConditionalUpdate_OnlyIfGreater()
        {
            var bulkInserter = CreateBulkInserter();

            // Insert initial values
            var keys = new long[] { 1, 2, 3 };
            var values = new long[] { 100, 200, 300 };
            await bulkInserter.ApplyBatch(keys, values, 3, new UpsertMutator(), 3 * 8);

            // Conditionally update: only key=2 should be updated (500 > 200), key=1 should not (50 < 100)
            var keys2 = new long[] { 1, 2 };
            var values2 = new long[] { 50, 500 };
            await bulkInserter.ApplyBatch(keys2, values2, 2, new ConditionalUpsertMutator(), 2 * 8);

            var (found1, val1) = await _tree.GetValue(1);
            Assert.True(found1);
            Assert.Equal(100, val1); // Unchanged

            var (found2, val2) = await _tree.GetValue(2);
            Assert.True(found2);
            Assert.Equal(500, val2); // Updated

            var (found3, val3) = await _tree.GetValue(3);
            Assert.True(found3);
            Assert.Equal(300, val3); // Untouched
        }

        #endregion

        #region Delete Tests

        [Fact]
        public async Task DeleteExistingKeys()
        {
            var bulkInserter = CreateBulkInserter();

            // Insert keys 0-19
            var keys = new long[20];
            var values = new long[20];
            for (int i = 0; i < 20; i++)
            {
                keys[i] = i;
                values[i] = i * 10;
            }
            await bulkInserter.ApplyBatch(keys, values, 20, new UpsertMutator(), 20 * 8);

            // Delete even keys
            var deleteKeys = new long[10];
            var deleteValues = new long[10];
            for (int i = 0; i < 10; i++)
            {
                deleteKeys[i] = i * 2;
                deleteValues[i] = 0;
            }
            await bulkInserter.ApplyBatch(deleteKeys, deleteValues, 10, new DeleteIfExistsMutator(), 10 * 8);

            // Only odd keys should remain
            var expected = new SortedDictionary<long, long>();
            for (int i = 0; i < 20; i++)
            {
                if (i % 2 != 0)
                    expected[i] = i * 10;
            }

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task DeleteAllKeys_TreeBecomesEmpty()
        {
            var bulkInserter = CreateBulkInserter();

            // Insert keys 0-9
            var count = 10;
            var keys = new long[count];
            var values = new long[count];
            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i;
            }
            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            // Delete all keys
            await bulkInserter.ApplyBatch(keys, values, count, new DeleteIfExistsMutator(), count * 8);

            var all = await ReadAllFromTree();
            Assert.Empty(all);
        }

        [Fact]
        public async Task DeleteSingleKey()
        {
            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 1, 2, 3 };
            var values = new long[] { 10, 20, 30 };
            await bulkInserter.ApplyBatch(keys, values, 3, new UpsertMutator(), 3 * 8);

            // Delete just the middle key
            var deleteKeys = new long[] { 2 };
            var deleteValues = new long[] { 0 };
            await bulkInserter.ApplyBatch(deleteKeys, deleteValues, 1, new DeleteIfExistsMutator(), 1 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 3, 30 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task DeleteFirstAndLastKeys()
        {
            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 1, 2, 3, 4, 5 };
            var values = new long[] { 10, 20, 30, 40, 50 };
            await bulkInserter.ApplyBatch(keys, values, 5, new UpsertMutator(), 5 * 8);

            // Delete first and last
            var deleteKeys = new long[] { 1, 5 };
            var deleteValues = new long[] { 0, 0 };
            await bulkInserter.ApplyBatch(deleteKeys, deleteValues, 2, new DeleteIfExistsMutator(), 2 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 2, 20 },
                { 3, 30 },
                { 4, 40 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task DeleteNonExistentKeys_TreeUnchanged()
        {
            var bulkInserter = CreateBulkInserter();

            // Insert keys 0-4
            var keys = new long[5];
            var values = new long[5];
            for (int i = 0; i < 5; i++)
            {
                keys[i] = i;
                values[i] = i * 10;
            }
            await bulkInserter.ApplyBatch(keys, values, 5, new UpsertMutator(), 5 * 8);

            // Try to delete keys that don't exist
            var deleteKeys = new long[] { 100, 200, 300 };
            var deleteValues = new long[] { 0, 0, 0 };
            await bulkInserter.ApplyBatch(deleteKeys, deleteValues, 3, new DeleteIfExistsMutator(), 3 * 8);

            // Original keys should all still be present
            var expected = new SortedDictionary<long, long>();
            for (int i = 0; i < 5; i++)
                expected[i] = i * 10;

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task DeleteMixOfExistentAndNonExistent()
        {
            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 1, 2, 3, 4, 5 };
            var values = new long[] { 10, 20, 30, 40, 50 };
            await bulkInserter.ApplyBatch(keys, values, 5, new UpsertMutator(), 5 * 8);

            // Delete keys 2, 4 (exist) and 7, 9 (don't exist)
            var deleteKeys = new long[] { 2, 4, 7, 9 };
            var deleteValues = new long[] { 0, 0, 0, 0 };
            await bulkInserter.ApplyBatch(deleteKeys, deleteValues, 4, new DeleteIfExistsMutator(), 4 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 3, 30 },
                { 5, 50 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task ToggleMutator_InsertsAndDeletesInSameBatch()
        {
            var bulkInserter = CreateBulkInserter();

            // Pre-populate with keys 1, 3, 5
            var setupKeys = new long[] { 1, 3, 5 };
            var setupValues = new long[] { 10, 30, 50 };
            await bulkInserter.ApplyBatch(setupKeys, setupValues, 3, new UpsertMutator(), 3 * 8);

            // Toggle: keys 1,3,5 exist (will be deleted), keys 2,4 don't exist (will be inserted)
            var keys = new long[] { 1, 2, 3, 4, 5 };
            var values = new long[] { 0, 20, 0, 40, 0 };
            await bulkInserter.ApplyBatch(keys, values, 5, new ToggleMutator(), 5 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 2, 20 },
                { 4, 40 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task AlternatingInsertAndDeleteBatches()
        {
            var bulkInserter = CreateBulkInserter();

            // Insert 0-19
            var keys = new long[20];
            var values = new long[20];
            for (int i = 0; i < 20; i++)
            {
                keys[i] = i;
                values[i] = i;
            }
            await bulkInserter.ApplyBatch(keys, values, 20, new UpsertMutator(), 20 * 8);

            // Delete 0-9
            var delKeys = new long[10];
            var delValues = new long[10];
            for (int i = 0; i < 10; i++)
            {
                delKeys[i] = i;
                delValues[i] = 0;
            }
            await bulkInserter.ApplyBatch(delKeys, delValues, 10, new DeleteIfExistsMutator(), 10 * 8);

            // Insert 20-29
            var keys2 = new long[10];
            var values2 = new long[10];
            for (int i = 0; i < 10; i++)
            {
                keys2[i] = 20 + i;
                values2[i] = 20 + i;
            }
            await bulkInserter.ApplyBatch(keys2, values2, 10, new UpsertMutator(), 10 * 8);

            var expected = new SortedDictionary<long, long>();
            for (int i = 10; i < 30; i++)
                expected[i] = i;

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task StressTest_InsertThenDeleteAll_InRandomBatches()
        {
            var bulkInserter = CreateBulkInserter();
            var count = 200;
            var keys = new long[count];
            var values = new long[count];

            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i;
            }

            // Insert all
            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            // Delete in random order batches
            var rng = new Random(111);
            var remainingKeys = Enumerable.Range(0, count).Select(x => (long)x).ToList();

            while (remainingKeys.Count > 0)
            {
                var batchSize = Math.Min(rng.Next(5, 20), remainingKeys.Count);
                var delKeys = new long[batchSize];
                var delValues = new long[batchSize];

                for (int i = 0; i < batchSize; i++)
                {
                    var idx = rng.Next(0, remainingKeys.Count);
                    delKeys[i] = remainingKeys[idx];
                    delValues[i] = 0;
                    remainingKeys.RemoveAt(idx);
                }

                await bulkInserter.ApplyBatch(delKeys, delValues, batchSize, new DeleteIfExistsMutator(), batchSize * 8);
            }

            var all = await ReadAllFromTree();
            Assert.Empty(all);
        }

        [Fact]
        public async Task DeleteThenReinsert()
        {
            var bulkInserter = CreateBulkInserter();

            // Insert 1,2,3
            var keys = new long[] { 1, 2, 3 };
            var values = new long[] { 10, 20, 30 };
            await bulkInserter.ApplyBatch(keys, values, 3, new UpsertMutator(), 3 * 8);

            // Delete key 2
            var delKeys = new long[] { 2 };
            var delValues = new long[] { 0 };
            await bulkInserter.ApplyBatch(delKeys, delValues, 1, new DeleteIfExistsMutator(), 1 * 8);

            // Verify key 2 is gone
            var (found, _) = await _tree.GetValue(2);
            Assert.False(found);

            // Re-insert key 2 with a different value
            var reinsertKeys = new long[] { 2 };
            var reinsertValues = new long[] { 999 };
            await bulkInserter.ApplyBatch(reinsertKeys, reinsertValues, 1, new UpsertMutator(), 1 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 2, 999 },
                { 3, 30 },
            };

            await AssertTreeContents(expected);
        }

        #endregion

        #region Mixed Operation Tests

        [Fact]
        public async Task MixedInsertAndUpdate_SameBatch()
        {
            var bulkInserter = CreateBulkInserter();

            // Pre-populate with keys 0, 2, 4
            var setupKeys = new long[] { 0, 2, 4 };
            var setupValues = new long[] { 0, 20, 40 };
            await bulkInserter.ApplyBatch(setupKeys, setupValues, 3, new UpsertMutator(), 3 * 8);

            // Batch with mix of existing keys (will update) and new keys (will insert)
            var keys = new long[] { 1, 2, 3, 4, 5 };
            var values = new long[] { 10, 200, 30, 400, 50 };
            await bulkInserter.ApplyBatch(keys, values, 5, new UpsertMutator(), 5 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 0, 0 },     // unchanged from setup
                { 1, 10 },    // new
                { 2, 200 },   // updated
                { 3, 30 },    // new
                { 4, 400 },   // updated
                { 5, 50 },    // new
            };

            await AssertTreeContents(expected);
        }

        #endregion

        #region NoOp Tests

        [Fact]
        public async Task NoOpMutator_TreeUnchanged()
        {
            var bulkInserter = CreateBulkInserter();

            // Pre-populate
            var keys = new long[] { 1, 2, 3 };
            var values = new long[] { 10, 20, 30 };
            await bulkInserter.ApplyBatch(keys, values, 3, new UpsertMutator(), 3 * 8);

            // Apply with no-op mutator
            var keys2 = new long[] { 1, 2, 3, 4, 5 };
            var values2 = new long[] { 100, 200, 300, 400, 500 };
            await bulkInserter.ApplyBatch(keys2, values2, 5, new NoOpMutator(), 5 * 8);

            // Tree should be unchanged
            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 2, 20 },
                { 3, 30 },
            };

            await AssertTreeContents(expected);
        }

        #endregion

        #region Multi-Batch Tests

        [Fact]
        public async Task MultipleSequentialBatches_Accumulate()
        {
            var bulkInserter = CreateBulkInserter();
            var expected = new SortedDictionary<long, long>();

            // Insert 5 batches of 20 unique keys each (non-overlapping)
            for (int batch = 0; batch < 5; batch++)
            {
                var keys = new long[20];
                var values = new long[20];
                for (int i = 0; i < 20; i++)
                {
                    var key = batch * 20 + i;
                    keys[i] = key;
                    values[i] = key * 10;
                    expected[key] = key * 10;
                }
                await bulkInserter.ApplyBatch(keys, values, 20, new UpsertMutator(), 20 * 8);
            }

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task MultipleBatches_WithOverlappingKeys()
        {
            var bulkInserter = CreateBulkInserter();

            // Batch 1: keys 0-9
            var keys1 = new long[10];
            var values1 = new long[10];
            for (int i = 0; i < 10; i++)
            {
                keys1[i] = i;
                values1[i] = i;
            }
            await bulkInserter.ApplyBatch(keys1, values1, 10, new UpsertMutator(), 10 * 8);

            // Batch 2: keys 5-14 (overlaps with 5-9)
            var keys2 = new long[10];
            var values2 = new long[10];
            for (int i = 0; i < 10; i++)
            {
                keys2[i] = i + 5;
                values2[i] = (i + 5) * 100;
            }
            await bulkInserter.ApplyBatch(keys2, values2, 10, new UpsertMutator(), 10 * 8);

            var expected = new SortedDictionary<long, long>();
            for (int i = 0; i < 5; i++)
                expected[i] = i; // From batch 1
            for (int i = 5; i < 15; i++)
                expected[i] = i * 100; // From batch 2 (overwrites 5-9 from batch 1)

            await AssertTreeContents(expected);
        }

        #endregion

        #region Bulkloader Reuse Tests

        [Fact]
        public async Task BulkInserterReuse_ArrayReuseBetweenBatches()
        {
            var bulkInserter = CreateBulkInserter();

            // Use the same arrays for multiple batches with different data
            var keys = new long[50];
            var values = new long[50];
            var expected = new SortedDictionary<long, long>();

            // Batch 1: keys 0-49
            for (int i = 0; i < 50; i++)
            {
                keys[i] = i;
                values[i] = i;
                expected[i] = i;
            }
            await bulkInserter.ApplyBatch(keys, values, 50, new UpsertMutator(), 50 * 8);

            // Batch 2: reuse arrays with different data, keys 100-119 (only first 20)
            for (int i = 0; i < 20; i++)
            {
                keys[i] = 100 + i;
                values[i] = 1000 + i;
                expected[100 + i] = 1000 + i;
            }
            await bulkInserter.ApplyBatch(keys, values, 20, new UpsertMutator(), 20 * 8);

            await AssertTreeContents(expected);
        }

        #endregion

        #region Large / Split-Triggering Tests

        [Fact]
        public async Task LargeBatch_TriggersSplits()
        {
            var bulkInserter = CreateBulkInserter();
            var count = 500;
            var keys = new long[count];
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();

            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i * 10;
                expected[i] = i * 10;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        [Fact]
        public async Task LargeBatch_RandomUniqueKeys()
        {
            var bulkInserter = CreateBulkInserter();
            var rng = new Random(12345);
            var count = 500;
            var keys = GenerateUniqueRandomKeys(rng, count, 50000);
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();

            for (int i = 0; i < count; i++)
            {
                values[i] = keys[i];
                expected[keys[i]] = keys[i];
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task MultipleLargeBatches_UniqueKeysPerBatch()
        {
            var bulkInserter = CreateBulkInserter();
            var rng = new Random(123);
            var expected = new SortedDictionary<long, long>();
            var batchSize = 100;

            for (int batch = 0; batch < 10; batch++)
            {
                var keys = GenerateUniqueRandomKeys(rng, batchSize, 5000);
                var values = new long[batchSize];
                for (int i = 0; i < batchSize; i++)
                {
                    values[i] = keys[i] * 10 + batch;
                    expected[keys[i]] = keys[i] * 10 + batch;
                }
                await bulkInserter.ApplyBatch(keys, values, batchSize, new UpsertMutator(), batchSize * 8);
            }

            await AssertTreeContents(expected);
        }

        #endregion

        #region Edge Case Tests

        [Fact]
        public async Task InsertAfterClear()
        {
            var bulkInserter = CreateBulkInserter();

            // Insert some data
            var keys = new long[] { 1, 2, 3 };
            var values = new long[] { 10, 20, 30 };
            await bulkInserter.ApplyBatch(keys, values, 3, new UpsertMutator(), 3 * 8);

            // Clear the tree
            await _tree.Clear();

            // Insert new data (need a new inserter since tree was cleared)
            var bulkInserter2 = CreateBulkInserter();
            var keys2 = new long[] { 10, 20, 30 };
            var values2 = new long[] { 100, 200, 300 };
            await bulkInserter2.ApplyBatch(keys2, values2, 3, new UpsertMutator(), 3 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 10, 100 },
                { 20, 200 },
                { 30, 300 },
            };

            await AssertTreeContents(expected);

            // Old keys should not be present
            var (found1, _) = await _tree.GetValue(1);
            Assert.False(found1);
        }

        [Fact]
        public async Task NegativeKeys()
        {
            var bulkInserter = CreateBulkInserter();
            var keys = new long[] { -10, -5, 0, 5, 10 };
            var values = new long[] { -100, -50, 0, 50, 100 };

            await bulkInserter.ApplyBatch(keys, values, 5, new UpsertMutator(), 5 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { -10, -100 },
                { -5, -50 },
                { 0, 0 },
                { 5, 50 },
                { 10, 100 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task LargeKeyValues()
        {
            var bulkInserter = CreateBulkInserter();
            var keys = new long[] { long.MinValue, -1, 0, 1, long.MaxValue };
            var values = new long[] { 1, 2, 3, 4, 5 };

            await bulkInserter.ApplyBatch(keys, values, 5, new UpsertMutator(), 5 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { long.MinValue, 1 },
                { -1, 2 },
                { 0, 3 },
                { 1, 4 },
                { long.MaxValue, 5 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task InsertSameKeyTwice_AcrossBatches()
        {
            var bulkInserter = CreateBulkInserter();

            var keys1 = new long[] { 42 };
            var values1 = new long[] { 100 };
            await bulkInserter.ApplyBatch(keys1, values1, 1, new UpsertMutator(), 1 * 8);

            var keys2 = new long[] { 42 };
            var values2 = new long[] { 200 };
            await bulkInserter.ApplyBatch(keys2, values2, 1, new UpsertMutator(), 1 * 8);

            var (found, value) = await _tree.GetValue(42);
            Assert.True(found);
            Assert.Equal(200, value);
        }

        #endregion

        #region Stress / Randomized Tests

        [Fact]
        public async Task StressTest_ManySmallBatches_UniqueKeys()
        {
            var bulkInserter = CreateBulkInserter();
            var rng = new Random(98765);
            var expected = new SortedDictionary<long, long>();
            var batchSize = 30;

            for (int batch = 0; batch < 20; batch++)
            {
                var keys = GenerateUniqueRandomKeys(rng, batchSize, 500);
                var values = new long[batchSize];

                for (int i = 0; i < batchSize; i++)
                {
                    values[i] = rng.Next(0, 10000);
                }

                // Upsert only
                await bulkInserter.ApplyBatch(keys, values, batchSize, new UpsertMutator(), batchSize * 8);
                for (int i = 0; i < batchSize; i++)
                    expected[keys[i]] = values[i];
            }

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task StressTest_CompareWithIndividualRMW()
        {
            // Verifies that bulk insert produces the same result as individual Upsert.
            var rng = new Random(54321);
            var batchCount = 15;
            var batchSize = 30;
            var expected = new SortedDictionary<long, long>();

            var bulkInserter = CreateBulkInserter();

            for (int batch = 0; batch < batchCount; batch++)
            {
                // Use unique keys per batch to avoid duplicate-key-in-batch issues
                var keys = GenerateUniqueRandomKeys(rng, batchSize, 500);
                var values = new long[batchSize];

                for (int i = 0; i < batchSize; i++)
                {
                    values[i] = rng.Next(0, 1000);
                }

                await bulkInserter.ApplyBatch(keys, values, batchSize, new UpsertMutator(), batchSize * 8);

                for (int i = 0; i < batchSize; i++)
                    expected[keys[i]] = values[i];
            }

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        #endregion

        #region Interleaving with Standard Tree Operations

        [Fact]
        public async Task BulkInsertThenIndividualUpsert()
        {
            var bulkInserter = CreateBulkInserter();

            // Bulk insert
            var keys = new long[] { 1, 3, 5 };
            var values = new long[] { 10, 30, 50 };
            await bulkInserter.ApplyBatch(keys, values, 3, new UpsertMutator(), 3 * 8);

            // Individual upserts
            await _tree.Upsert(2, 20);
            await _tree.Upsert(4, 40);

            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 2, 20 },
                { 3, 30 },
                { 4, 40 },
                { 5, 50 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task IndividualUpsertThenBulkInsert()
        {
            // Individual upserts first
            await _tree.Upsert(2, 20);
            await _tree.Upsert(4, 40);

            // Then bulk insert
            var bulkInserter = CreateBulkInserter();
            var keys = new long[] { 1, 3, 5 };
            var values = new long[] { 10, 30, 50 };
            await bulkInserter.ApplyBatch(keys, values, 3, new UpsertMutator(), 3 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 2, 20 },
                { 3, 30 },
                { 4, 40 },
                { 5, 50 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task BulkInsertThenIndividualDelete()
        {
            var bulkInserter = CreateBulkInserter();
            var keys = new long[] { 1, 2, 3, 4, 5 };
            var values = new long[] { 10, 20, 30, 40, 50 };
            await bulkInserter.ApplyBatch(keys, values, 5, new UpsertMutator(), 5 * 8);

            await _tree.Delete(3);

            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 2, 20 },
                { 4, 40 },
                { 5, 50 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task IndividualDeleteThenBulkInsert()
        {
            // Pre-populate
            for (int i = 0; i < 10; i++)
            {
                await _tree.Upsert(i, i * 10);
            }

            // Delete some
            await _tree.Delete(3);
            await _tree.Delete(7);

            // Bulk insert with overlapping and new keys
            var bulkInserter = CreateBulkInserter();
            var keys = new long[] { 3, 7, 10, 11 };
            var values = new long[] { 300, 700, 100, 110 };
            await bulkInserter.ApplyBatch(keys, values, 4, new UpsertMutator(), 4 * 8);

            var expected = new SortedDictionary<long, long>();
            for (int i = 0; i < 10; i++)
                expected[i] = i * 10;
            expected[3] = 300;  // Re-inserted
            expected[7] = 700;  // Re-inserted
            expected[10] = 100; // New
            expected[11] = 110; // New

            await AssertTreeContents(expected);
        }

        #endregion

        #region Sorted Order Verification

        [Fact]
        public async Task TreeMaintainsSortedOrder_AfterMultipleBulkOperations()
        {
            var bulkInserter = CreateBulkInserter();
            var rng = new Random(77777);

            for (int batch = 0; batch < 10; batch++)
            {
                var size = rng.Next(10, 50);
                // unique keys per batch to avoid within-batch duplicates
                var keys = GenerateUniqueRandomKeys(rng, size, 2000);
                var values = new long[size];
                for (int i = 0; i < size; i++)
                {
                    values[i] = rng.Next();
                }
                await bulkInserter.ApplyBatch(keys, values, size, new UpsertMutator(), size * 8);
            }

            // Verify sorted order
            var all = await ReadAllFromTree();
            for (int i = 1; i < all.Count; i++)
            {
                Assert.True(all[i].key > all[i - 1].key,
                    $"Keys not in sorted order: key[{i - 1}]={all[i - 1].key}, key[{i}]={all[i].key}");
            }
        }

        #endregion

        #region Bug Documentation: ApplySplitsAndMerges uses wrong list for merge loop

        [Fact]
        public async Task ApplySplitsAndMerges_MergeLoopBug_Documentation()
        {
            // BPlusTreeBulkInserter.ApplySplitsAndMerges() line 136 reads:
            //   var map = _requireSplitMappings[i];
            // but it is inside the merge loop (iterating _requireMergeMappings).
            // This is a copy-paste bug — it should read:
            //   var map = _requireMergeMappings[i];
            //
            // This test documents the bug. It would fail if _requireMergeMappings.Count
            // ever exceeds _requireSplitMappings.Count during ApplySplitsAndMerges.
            //
            // For now, the split/merge path is mostly exercised via RMWNoResult
            // (GenericWriteOperation.None) which re-walks the tree to trigger
            // the built-in split/merge logic, so the bug is latent but real.

            // This test simply proves that the large-insert + split path works.
            // (Verifying the merge path would require DeleteBatch to be implemented.)
            var bulkInserter = CreateBulkInserter();
            var count = 500;
            var keys = new long[count];
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();

            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i;
                expected[i] = i;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);
            await AssertTreeContents(expected);
        }

        #endregion

        #region Edge Case: Delete-then-reinsert same key in one batch

        [Fact]
        public async Task DeleteThenReinsertSameKey_InOneBatch()
        {
            // EDGE CASE: When a key exists in the leaf and the batch contains the
            // same key twice, with a mutator that deletes on first encounter and
            // re-inserts on second, the deferred delete/insert model breaks:
            //
            // 1. First occurrence: FindIndex finds key → mutator returns Delete
            //    → queued for deletion, prevWasPendingInsert = false
            // 2. Second occurrence: prevWasPendingInsert is false → FindIndex
            //    still finds the key (delete is deferred) → mutator sees exists=true
            //    but recognizes it was already "deleted" → returns Upsert
            //    → UpdateValueAt updates the leaf value in-place (no insert queued)
            // 3. DeleteBatch runs: removes the key
            // 4. InsertFrom runs: nothing to insert for this key
            //
            // Result: key is gone when it should have been re-inserted with value 999.

            var bulkInserter = CreateBulkInserter();

            // Pre-populate key 5 with value 50
            var setupKeys = new long[] { 1, 5, 10 };
            var setupValues = new long[] { 10, 50, 100 };
            await bulkInserter.ApplyBatch(setupKeys, setupValues, 3, new UpsertMutator(), 3 * 8);

            // Verify setup
            var (foundSetup, valSetup) = await _tree.GetValue(5);
            Assert.True(foundSetup);
            Assert.Equal(50, valSetup);

            // Batch with key 5 appearing twice:
            // - First occurrence: mutator sees exists=true, deletes
            // - Second occurrence: mutator should re-insert with value 999
            var keys = new long[] { 5, 5 };
            var values = new long[] { 0, 999 };
            var mutator = new DeleteThenReinsertMutator();
            await bulkInserter.ApplyBatch(keys, values, 2, mutator, 2 * 8);

            // Expected: key 5 should exist with value 999
            // Keys 1 and 10 should be untouched
            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 5, 999 },
                { 10, 100 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task DeleteThenReinsertSameKey_InOneBatch_MultipleKeys()
        {
            // Same edge case but with multiple keys being delete-then-reinserted.

            var bulkInserter = CreateBulkInserter();

            // Pre-populate keys 1-5
            var setupKeys = new long[] { 1, 2, 3, 4, 5 };
            var setupValues = new long[] { 10, 20, 30, 40, 50 };
            await bulkInserter.ApplyBatch(setupKeys, setupValues, 5, new UpsertMutator(), 5 * 8);

            // Delete-then-reinsert keys 2 and 4
            var keys = new long[] { 2, 2, 4, 4 };
            var values = new long[] { 0, 222, 0, 444 };
            var mutator = new DeleteThenReinsertMutator();
            await bulkInserter.ApplyBatch(keys, values, 4, mutator, 4 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 2, 222 },
                { 3, 30 },
                { 4, 444 },
                { 5, 50 },
            };

            await AssertTreeContents(expected);
        }

        #endregion

        #region Edge Case: Insert-then-delete of non-existent key in one batch

        [Fact]
        public async Task InsertThenDeleteNonExistentKey_InOneBatch()
        {
            // Key does NOT pre-exist. Batch inserts then deletes it.
            // ToggleMutator: !exists → Upsert, exists → Delete.
            //
            // i=0: key=5, not found → Upsert → pending insert
            // i=1: key=5, dup, prevWasPendingInsert → Delete → cancel pending insert
            //
            // Expected: key 5 should NOT exist in tree.

            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 5, 5 };
            var values = new long[] { 100, 200 };

            await bulkInserter.ApplyBatch(keys, values, 2, new ToggleMutator(), 2 * 8);

            var (found, _) = await _tree.GetValue(5);
            Assert.False(found, "Key 5 should not exist after insert→delete in same batch");

            var all = await ReadAllFromTree();
            Assert.Empty(all);
        }

        [Fact]
        public async Task InsertThenDeleteNonExistentKey_WithOtherKeysAfter()
        {
            // Same as above but with other keys following the canceled insert-delete.
            // This exposes the insertOffset bug: canceling a pending insert should NOT
            // decrement insertOffset since no element was removed from the leaf.
            //
            // keys=[5, 5, 10], sorted: [5, 5, 10]
            // i=0: key=5, not found → Upsert → pending insert
            // i=1: key=5, dup → Delete → cancel pending insert
            // i=2: key=10, not found → Upsert → insert queued
            //      target position = leafIndex + insertOffset
            //      BUG: if insertOffset was incorrectly -1, position is shifted wrong

            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 5, 5, 10 };
            var values = new long[] { 100, 200, 1000 };

            await bulkInserter.ApplyBatch(keys, values, 3, new ToggleMutator(), 3 * 8);

            // Key 5 should NOT exist (inserted then deleted)
            var (found5, _) = await _tree.GetValue(5);
            Assert.False(found5, "Key 5 should not exist");

            // Key 10 should exist with value 1000
            var (found10, val10) = await _tree.GetValue(10);
            Assert.True(found10, "Key 10 should exist");
            Assert.Equal(1000, val10);

            var all = await ReadAllFromTree();
            Assert.Single(all);
        }

        [Fact]
        public async Task InsertDeleteInsertNonExistentKey_InOneBatch()
        {
            // Key does NOT pre-exist. Batch has key 3 times: insert → delete → insert.
            // ToggleMutator: !exists → Upsert, exists → Delete.
            //
            // i=0: key=5, not found → Upsert → pending insert
            // i=1: key=5, dup, prevWasPendingInsert → Delete → cancel pending insert
            // i=2: key=5, dup, ??? → should see exists=false → Upsert
            //
            // Expected: key 5 should exist with the third value.

            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 5, 5, 5 };
            var values = new long[] { 100, 200, 300 };

            await bulkInserter.ApplyBatch(keys, values, 3, new ToggleMutator(), 3 * 8);

            // Key 5 should exist (insert → delete → insert)
            var (found, val) = await _tree.GetValue(5);
            Assert.True(found, "Key 5 should exist after insert→delete→insert");
            Assert.Equal(300, val);

            var all = await ReadAllFromTree();
            Assert.Single(all);
        }

        [Fact]
        public async Task InsertDeleteInsertNonExistentKey_WithOtherKeys()
        {
            // Mix of: key 3 (unique), key 5 (insert→delete→insert), key 10 (unique).

            var bulkInserter = CreateBulkInserter();

            var keys = new long[] { 3, 5, 5, 5, 10 };
            var values = new long[] { 30, 100, 200, 300, 1000 };

            await bulkInserter.ApplyBatch(keys, values, 5, new ToggleMutator(), 5 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 3, 30 },
                { 5, 300 },  // survived insert→delete→insert
                { 10, 1000 },
            };

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task LongToggleChain_NonExistentKey_OddCount()
        {
            // 9 occurrences of same non-existent key with ToggleMutator.
            // Odd count → final state is "inserted".
            var bulkInserter = CreateBulkInserter();

            var keys = Enumerable.Repeat(5L, 9).ToArray();
            var values = Enumerable.Range(0, 9).Select(i => (long)(i * 100)).ToArray();

            await bulkInserter.ApplyBatch(keys, values, 9, new ToggleMutator(), 9 * 8);

            var (found, val) = await _tree.GetValue(5);
            Assert.True(found, "Odd toggle count should leave key inserted");
            Assert.Equal(800, val); // Last value

            var all = await ReadAllFromTree();
            Assert.Single(all);
        }

        [Fact]
        public async Task LongToggleChain_NonExistentKey_EvenCount()
        {
            // 10 occurrences → even count → final state is "not inserted".
            var bulkInserter = CreateBulkInserter();

            var keys = Enumerable.Repeat(5L, 10).ToArray();
            var values = Enumerable.Range(0, 10).Select(i => (long)(i * 100)).ToArray();

            await bulkInserter.ApplyBatch(keys, values, 10, new ToggleMutator(), 10 * 8);

            var (found, _) = await _tree.GetValue(5);
            Assert.False(found, "Even toggle count should leave key absent");

            var all = await ReadAllFromTree();
            Assert.Empty(all);
        }

        [Fact]
        public async Task LongToggleChain_ExistingKey()
        {
            // Key pre-exists. ToggleMutator on existing key: exists=true → Delete.
            // So the first toggle deletes, the second (exists=false) re-inserts.
            // Each pair is delete→cancel = no-op.
            // 6 toggles = 3 no-op pairs → key SURVIVES.
            var bulkInserter = CreateBulkInserter();

            var setup = new long[] { 5 };
            await bulkInserter.ApplyBatch(setup, new long[] { 50 }, 1, new UpsertMutator(), 1 * 8);

            var keys = Enumerable.Repeat(5L, 6).ToArray();
            var values = Enumerable.Range(0, 6).Select(i => (long)(i * 100)).ToArray();

            await bulkInserter.ApplyBatch(keys, values, 6, new ToggleMutator(), 6 * 8);

            // Even pairs: delete→cancel, delete→cancel, delete→cancel = key survives
            var (found, val) = await _tree.GetValue(5);
            Assert.True(found, "Even toggle pairs on existing key = no-op, key survives");
            Assert.Equal(500, val); // Last cancel used value at index 5
        }

        [Fact]
        public async Task MixedToggleChain_WithSurroundingKeys()
        {
            // Batch with unique keys + toggling keys, all interleaved after sorting.
            var bulkInserter = CreateBulkInserter();

            // Pre-populate key 5
            await bulkInserter.ApplyBatch(new long[] { 5 }, new long[] { 50 }, 1, new UpsertMutator(), 1 * 8);

            // Batch: key 1 (new), key 3 (new x3 = insert→delete→insert),
            //        key 5 (exists x2 = delete→cancel = survives),
            //        key 8 (new x2 = insert→delete = gone), key 10 (new)
            var keys   = new long[] { 1,  3, 3, 3,  5, 5,  8, 8,  10 };
            var values = new long[] { 10, 30, 31, 32, 51, 52, 80, 81, 100 };

            await bulkInserter.ApplyBatch(keys, values, 9, new ToggleMutator(), 9 * 8);

            var expected = new SortedDictionary<long, long>
            {
                { 1, 10 },
                { 3, 32 },   // insert→delete→insert: survives
                { 5, 52 },   // exists: delete→cancel (Upsert with value 52)
                // 8: insert→delete: gone
                { 10, 100 },
            };

            await AssertTreeContents(expected);
        }

        #endregion

        #region Pre-Split Tests

        [Fact]
        public async Task LargeBatchIntoEmptyTree_TriggersPreSplit()
        {
            var bulkInserter = CreateBulkInserter();
            var count = 50;
            var keys = new long[count];
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();

            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i * 10;
                expected[i] = i * 10;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        [Fact]
        public async Task LargeBatchIntoExistingLeaf_InterleavedKeys()
        {
            var bulkInserter = CreateBulkInserter();

            // Pre-populate with 5 entries
            var setupKeys = new long[] { 10, 20, 30, 40, 50 };
            var setupValues = new long[] { 100, 200, 300, 400, 500 };
            await bulkInserter.ApplyBatch(setupKeys, setupValues, 5, new UpsertMutator(), 5 * 8);

            // Insert 30 new keys that interleave with existing
            var count = 30;
            var keys = new long[count];
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();


            for (int i = 0; i < 5; i++)
            {
                expected[setupKeys[i]] = setupValues[i];
            }

            // Add 30 new keys that interleave
            int idx = 0;
            for (int i = 1; i <= 60; i += 2)
            {
                if (idx >= count) break;
                if (!expected.ContainsKey(i))
                {
                    keys[idx] = i;
                    values[idx] = i * 10;
                    expected[i] = i * 10;
                    idx++;
                }
            }
            // Fill remaining with keys beyond 60
            for (int i = 61; idx < count; i++)
            {
                keys[idx] = i;
                values[idx] = i * 10;
                expected[i] = i * 10;
                idx++;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        [Fact]
        public async Task MultipleSequentialLargeBatches_EachTriggersPreSplit()
        {
            var bulkInserter = CreateBulkInserter();
            var expected = new SortedDictionary<long, long>();

            for (int batch = 0; batch < 5; batch++)
            {
                var count = 30;
                var keys = new long[count];
                var values = new long[count];

                for (int i = 0; i < count; i++)
                {
                    var key = batch * 100 + i;
                    keys[i] = key;
                    values[i] = key * 10;
                    expected[key] = key * 10;
                }

                await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);
            }

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        [Fact]
        public async Task LargeBatchSpanningMultipleLeaves_MixedOverflow()
        {
            var bulkInserter = CreateBulkInserter();
            var expected = new SortedDictionary<long, long>();

            // Spread keys across multiple leaves
            var setupCount = 40;
            var setupKeys = new long[setupCount];
            var setupValues = new long[setupCount];
            for (int i = 0; i < setupCount; i++)
            {
                setupKeys[i] = i * 10; // Spread out: 0, 10, 20, ..., 390
                setupValues[i] = i;
                expected[i * 10] = i;
            }
            await bulkInserter.ApplyBatch(setupKeys, setupValues, setupCount, new UpsertMutator(), setupCount * 8);

            // Fill gaps near the beginning and add sparse keys at the end
            var count = 25;
            var keys = new long[count];
            var values = new long[count];
            int k = 0;
            for (int i = 1; i <= 50 && k < 20; i += 2)
            {
                keys[k] = i;
                values[k] = i * 100;
                expected[i] = i * 100;
                k++;
            }

            for (int i = 395; k < count; i++)
            {
                keys[k] = i;
                values[k] = i * 100;
                expected[i] = i * 100;
                k++;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task UpdateOnlyBatch_DoesNotTriggerPreSplit()
        {
            var bulkInserter = CreateBulkInserter();

            var count = 20;
            var keys = new long[count];
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();

            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i * 10;
                expected[i] = i * 10;
            }
            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            // Update all keys with new values
            for (int i = 0; i < count; i++)
            {
                values[i] = i * 100;
                expected[i] = i * 100;
            }
            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        [Fact]
        public async Task PreSplitThenIndividualUpsertAndDelete()
        {
            var bulkInserter = CreateBulkInserter();
            var expected = new SortedDictionary<long, long>();

            // Insert 40 even keys via bulk
            var count = 40;
            var keys = new long[count];
            var values = new long[count];
            for (int i = 0; i < count; i++)
            {
                keys[i] = i * 2;
                values[i] = i;
                expected[i * 2] = i;
            }
            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            // Individual upserts for odd keys
            for (int i = 0; i < 10; i++)
            {
                var key = i * 2 + 1;
                await _tree.Upsert(key, key * 100);
                expected[key] = key * 100;
            }

            // Individual deletes
            for (int i = 0; i < 5; i++)
            {
                var key = i * 4L; // Delete 0, 4, 8, 12, 16
                await _tree.Delete(key);
                expected.Remove(key);
            }

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        [Fact]
        public async Task BulkDeleteAfterPreSplit_ForcesRebalance()
        {
            var bulkInserter = CreateBulkInserter();
            var expected = new SortedDictionary<long, long>();

            // Insert 50 keys
            var count = 50;
            var keys = new long[count];
            var values = new long[count];
            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i * 10;
                expected[i] = i * 10;
            }
            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            // Delete most keys, keeping only every 10th
            var deleteCount = 45;
            var deleteKeys = new long[deleteCount];
            var deleteValues = new long[deleteCount];
            int dk = 0;
            for (int i = 0; i < count && dk < deleteCount; i++)
            {
                if (i % 10 != 0) // Keep 0, 10, 20, 30, 40
                {
                    deleteKeys[dk] = i;
                    deleteValues[dk] = 0;
                    expected.Remove(i);
                    dk++;
                }
            }
            await bulkInserter.ApplyBatch(deleteKeys, deleteValues, deleteCount, new DeleteIfExistsMutator(), deleteCount * 8);

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        [Fact]
        public async Task RandomLargeBatch_WithDuplicates()
        {
            var bulkInserter = CreateBulkInserter();
            var rng = new Random(12345);
            var count = 200;
            var keys = new long[count];
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();

            for (int i = 0; i < count; i++)
            {
                keys[i] = rng.Next(0, 500);
                values[i] = i;
                expected[keys[i]] = i;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            await AssertTreeContents(expected);
        }

        [Fact]
        public async Task VeryLargeBatchIntoEmptyTree_IterationOrder()
        {
            var bulkInserter = CreateBulkInserter();
            var count = 500;
            var keys = new long[count];
            var values = new long[count];
            var expected = new SortedDictionary<long, long>();

            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i;
                expected[i] = i;
            }

            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            await AssertTreeContents(expected);


            var all = await ReadAllFromTree();
            Assert.Equal(count, all.Count);
            for (int i = 0; i < count; i++)
            {
                Assert.Equal(i, all[i].key);
                Assert.Equal(i, all[i].value);
            }
        }

        [Fact]
        public async Task AlternatingLargeInsertAndDeleteBatches()
        {
            var bulkInserter = CreateBulkInserter();
            var expected = new SortedDictionary<long, long>();

            // Insert 100 keys
            var count = 100;
            var keys = new long[count];
            var values = new long[count];
            for (int i = 0; i < count; i++)
            {
                keys[i] = i;
                values[i] = i;
                expected[i] = i;
            }
            await bulkInserter.ApplyBatch(keys, values, count, new UpsertMutator(), count * 8);

            // Delete odd keys (50 deletes)
            var deleteCount = 50;
            var deleteKeys = new long[deleteCount];
            var deleteValues = new long[deleteCount];
            for (int i = 0; i < deleteCount; i++)
            {
                deleteKeys[i] = i * 2 + 1;
                deleteValues[i] = 0;
                expected.Remove(i * 2 + 1);
            }
            await bulkInserter.ApplyBatch(deleteKeys, deleteValues, deleteCount, new DeleteIfExistsMutator(), deleteCount * 8);

            // Insert 80 new keys in gaps
            var insertCount = 80;
            var insertKeys = new long[insertCount];
            var insertValues = new long[insertCount];
            for (int i = 0; i < insertCount; i++)
            {
                insertKeys[i] = 100 + i;
                insertValues[i] = (100 + i) * 10;
                expected[100 + i] = (100 + i) * 10;
            }
            await bulkInserter.ApplyBatch(insertKeys, insertValues, insertCount, new UpsertMutator(), insertCount * 8);

            await AssertTreeContents(expected);
        }

        #endregion

        /// <summary>
        /// Upserts and reports a fixed byte size per row, used to simulate wide rows.
        /// </summary>
        private readonly struct FixedSizeUpsertMutator : IRowMutator<long, long>
        {
            private readonly int _bytesPerRow;

            public FixedSizeUpsertMutator(int bytesPerRow)
            {
                _bytesPerRow = bytesPerRow;
            }

            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = _bytesPerRow * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                return GenericWriteOperation.Upsert;
            }
        }

        [Fact]
        public async Task NWaySplitWithWideTrailingRowsDoesNotPersistEmptyLeaf()
        {
            // Wide rows at the end of a leaf made the N-way split persist an empty last node.
            // Empty pages should never be persisted, readers can treat them as the end of a range.
            var nodeClient = _stateManager.GetOrCreateClient("empty_leaf_node");
            var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await nodeClient
                .GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>("empty_leaf_tree",
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                {
                    PageSizeBytes = 800,
                    UseByteBasedPageSizes = true,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            var bulkInserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);

            // 20 small rows stay on one leaf.
            var smallCount = 20;
            var smallKeys = new long[smallCount];
            var smallValues = new long[smallCount];
            for (int i = 0; i < smallCount; i++)
            {
                smallKeys[i] = i;
                smallValues[i] = i * 10;
            }
            await bulkInserter.ApplyBatch(smallKeys, smallValues, smallCount, new FixedSizeUpsertMutator(8), smallCount * 8);

            // 4 wide rows after all existing rows, the deficit fill consumes every row.
            var wideCount = 4;
            var wideKeys = new long[wideCount];
            var wideValues = new long[wideCount];
            for (int i = 0; i < wideCount; i++)
            {
                wideKeys[i] = 100 + i;
                wideValues[i] = (100 + i) * 10;
            }
            await bulkInserter.ApplyBatch(wideKeys, wideValues, wideCount, new FixedSizeUpsertMutator(400), wideCount * 400);

            // No page may be empty, and all rows must be present in order.
            using var it = tree.CreateIterator();
            await it.SeekFirst();
            int pageCount = 0;
            var rows = new List<(long key, long value)>();
            await foreach (var page in it)
            {
                pageCount++;
                Assert.True(page.Keys.Count > 0, $"Page {pageCount} of the tree is empty");
                foreach (var kv in page)
                {
                    rows.Add((kv.Key, kv.Value));
                }
            }
            Assert.True(pageCount >= 2, "The batch was expected to split the leaf");

            var expected = new List<(long key, long value)>();
            for (int i = 0; i < smallCount; i++)
            {
                expected.Add((i, i * 10));
            }
            for (int i = 0; i < wideCount; i++)
            {
                expected.Add((100 + i, (100 + i) * 10));
            }
            Assert.Equal(expected, rows);
        }

        [Fact]
        public async Task MonotonicFastRouteAndAppendFastPath_MatchesExpectedAcrossMultiLevelTree()
        {
            var bulkInserter = CreateBulkInserter();
            var expected = new SortedDictionary<long, long>();

            // Seed a multi-level tree (depth >= 2) with sparse keys spaced by 100 (also exercises empty-leaf pure append).
            const int seedCount = 2_000;
            var seedKeys = new long[seedCount];
            var seedVals = new long[seedCount];
            for (int i = 0; i < seedCount; i++)
            {
                long k = i * 100L;
                seedKeys[i] = k;
                seedVals[i] = k;
                expected[k] = k;
            }
            await bulkInserter.ApplyBatch(seedKeys, seedVals, seedCount, new UpsertMutator(), seedCount * 8);
            Assert.True(_tree.m_stateClient.Metadata!.Depth >= 2, "Expected multi-level B+Tree");

            // 1. Dense sorted range spanning several leaves with updates, gaps, and duplicates.
            var denseKeys = new List<long>();
            var denseVals = new List<long>();
            for (long k = 50_000; k < 51_500; k += 2)
            {
                denseKeys.Add(k);
                denseVals.Add(k * 7);
                expected[k] = k * 7;
            }
            // Duplicate key inside the dense range.
            denseKeys.Add(50_100);
            denseVals.Add(999_999);
            expected[50_100] = 999_999;
            await bulkInserter.ApplyBatch(denseKeys.ToArray(), denseVals.ToArray(), denseKeys.Count, new UpsertMutator(), denseKeys.Count * 8);

            // 2. Pure append strictly beyond rightmost key with duplicate upsert.
            var appKeys = new List<long>(410);
            var appVals = new List<long>(410);
            for (int i = 0; i < 400; i++)
            {
                long k = 300_000L + i;
                appKeys.Add(k);
                appVals.Add(k * 3);
                expected[k] = k * 3;
            }
            appKeys.Add(300_050L);
            appVals.Add(777_777L);
            expected[300_050L] = 777_777L;
            await bulkInserter.ApplyBatch(appKeys.ToArray(), appVals.ToArray(), appKeys.Count, new UpsertMutator(), appKeys.Count * 8);

            // 2b. Pure append with non-existent deletes (zero mutations).
            var delAppendKeys = new long[16];
            var delAppendVals = new long[16];
            for (int i = 0; i < 16; i++)
            {
                delAppendKeys[i] = 400_000L + i;
                delAppendVals[i] = i;
            }
            await bulkInserter.ApplyBatch(delAppendKeys, delAppendVals, delAppendKeys.Length, new DeleteIfExistsMutator(), delAppendKeys.Length * 8);

            // 2c. Pure append with ToggleMutator: duplicate cancel (2x) and re-insert (3x).
            var toggleAppendKeys = new List<long>();
            var toggleAppendVals = new List<long>();
            for (int i = 0; i < 10; i++)
            {
                long k = 450_000L + i;
                toggleAppendKeys.Add(k);
                toggleAppendVals.Add(k * 2);
                if (i % 3 == 0)
                {
                    toggleAppendKeys.Add(k);
                    toggleAppendVals.Add(0);
                }
                else if (i % 3 == 1)
                {
                    toggleAppendKeys.Add(k);
                    toggleAppendVals.Add(0);
                    toggleAppendKeys.Add(k);
                    toggleAppendVals.Add(k * 9);
                    expected[k] = k * 9;
                }
                else
                {
                    expected[k] = k * 2;
                }
            }
            await bulkInserter.ApplyBatch(toggleAppendKeys.ToArray(), toggleAppendVals.ToArray(), toggleAppendKeys.Count, new ToggleMutator(), toggleAppendKeys.Count * 8);

            // 3. Single-child narrow cluster inside one leaf.
            const int narrowCount = 40;
            var narrowKeys = new long[narrowCount];
            var narrowVals = new long[narrowCount];
            for (int i = 0; i < narrowCount; i++)
            {
                long k = 10_001L + i;
                narrowKeys[i] = k;
                narrowVals[i] = k * 5;
                expected[k] = k * 5;
            }
            await bulkInserter.ApplyBatch(narrowKeys, narrowVals, narrowCount, new UpsertMutator(), narrowCount * 8);

            await AssertTreeContents(expected);
            await AssertGetValueForAll(expected);
        }

        private sealed class CountingComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>
        {
            private readonly PrimitiveListComparer<long> _inner = new();
            private readonly bool _throwOnCompareTo;

            public int FindBoundriesCalls { get; private set; }
            public int FindBoundriesBulkCalls { get; private set; }

            public CountingComparer(bool throwOnCompareTo = false)
            {
                _throwOnCompareTo = throwOnCompareTo;
            }

            public void ResetCounts()
            {
                FindBoundriesCalls = 0;
                FindBoundriesBulkCalls = 0;
            }

            public bool SeekNextPageForValue => _inner.SeekNextPageForValue;

            public int CompareTo(in long x, in long y)
            {
                if (_throwOnCompareTo)
                {
                    throw new NotImplementedException();
                }
                return _inner.CompareTo(in x, in y);
            }

            public int CompareTo(in long key, in PrimitiveListKeyContainer<long> keyContainer, in int index)
                => _inner.CompareTo(in key, in keyContainer, in index);

            public int FindIndex(in long key, in PrimitiveListKeyContainer<long> keyContainer)
                => _inner.FindIndex(in key, in keyContainer);

            public FindBoundriesResult FindBoundries(in long key, in PrimitiveListKeyContainer<long> keyContainer, int startIndex, int endIndex)
            {
                FindBoundriesCalls++;
                return _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
            }

            public void FindBoundriesBulk(
                ReadOnlySpan<long> keys,
                ReadOnlySpan<int> sortedLookup,
                in PrimitiveListKeyContainer<long> keyContainer,
                Span<int> lowerBounds,
                Span<int> upperBounds,
                Span<int> lookupBuffer)
            {
                FindBoundriesBulkCalls++;
                ((IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>)_inner).FindBoundriesBulk(
                    keys, sortedLookup, in keyContainer, lowerBounds, upperBounds, lookupBuffer);
            }
        }

        private sealed class CoarsePrefixComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>
        {
            private readonly long _bucketSize;

            public int FindBoundriesCalls { get; private set; }
            public int FindBoundriesBulkCalls { get; private set; }

            public CoarsePrefixComparer(long bucketSize)
            {
                _bucketSize = bucketSize;
            }

            public void ResetCounts()
            {
                FindBoundriesCalls = 0;
                FindBoundriesBulkCalls = 0;
            }

            public bool SeekNextPageForValue => true;

            public int CompareTo(in long x, in long y) => (x / _bucketSize).CompareTo(y / _bucketSize);

            public int CompareTo(in long key, in PrimitiveListKeyContainer<long> keyContainer, in int index)
                => (key / _bucketSize).CompareTo(keyContainer.Get(index) / _bucketSize);

            public int FindIndex(in long key, in PrimitiveListKeyContainer<long> keyContainer)
                => FindBoundries(in key, in keyContainer, 0, keyContainer.Count - 1).lowerBounds;

            public FindBoundriesResult FindBoundries(in long key, in PrimitiveListKeyContainer<long> keyContainer, int startIndex, int endIndex)
            {
                FindBoundriesCalls++;
                long target = key / _bucketSize;
                int lo = startIndex;
                int hi = endIndex;
                int first = -1;
                while (lo <= hi)
                {
                    int mid = lo + ((hi - lo) >> 1);
                    long v = keyContainer.Get(mid) / _bucketSize;
                    if (v == target)
                    {
                        first = mid;
                        hi = mid - 1;
                    }
                    else if (v < target)
                    {
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid - 1;
                    }
                }
                if (first < 0)
                {
                    return new FindBoundriesResult(~lo, ~lo);
                }
                int last = first;
                lo = first + 1;
                hi = endIndex;
                while (lo <= hi)
                {
                    int mid = lo + ((hi - lo) >> 1);
                    if (keyContainer.Get(mid) / _bucketSize == target)
                    {
                        last = mid;
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid - 1;
                    }
                }
                return new FindBoundriesResult(first, last);
            }

            public void FindBoundriesBulk(
                ReadOnlySpan<long> keys,
                ReadOnlySpan<int> sortedLookup,
                in PrimitiveListKeyContainer<long> keyContainer,
                Span<int> lowerBounds,
                Span<int> upperBounds,
                Span<int> lookupBuffer)
            {
                FindBoundriesBulkCalls++;
                int currentStart = 0;
                int maxEnd = keyContainer.Count - 1;
                for (int i = 0; i < sortedLookup.Length; i++)
                {
                    var bounds = FindBoundries(in keys[sortedLookup[i]], in keyContainer, currentStart, maxEnd);
                    lowerBounds[i] = bounds.lowerBounds;
                    upperBounds[i] = bounds.upperBounds;
                    currentStart = bounds.lowerBounds < 0 ? ~bounds.lowerBounds : bounds.lowerBounds;
                }
            }
        }

        private static (long[] permutedKeys, int[] sortedIndices) PermuteKeys(long[] sortedKeys)
        {
            int n = sortedKeys.Length;
            var permuted = new long[n];
            var sortedIndices = new int[n];
            // Reverse order into storage array so sortedIndices is strictly non-identity.
            for (int i = 0; i < n; i++)
            {
                int slot = n - 1 - i;
                permuted[slot] = sortedKeys[i];
                sortedIndices[i] = slot;
            }
            return (permuted, sortedIndices);
        }

        [Fact]
        public async Task RouteSortedBatchRootAsync_MatchesBaselineMappingsExactly()
        {
            var bulkInserter = CreateBulkInserter();
            const int seedCount = 2_000;
            var seedKeys = new long[seedCount];
            var seedVals = new long[seedCount];
            for (int i = 0; i < seedCount; i++)
            {
                seedKeys[i] = i * 100L;
                seedVals[i] = i;
            }
            await bulkInserter.ApplyBatch(seedKeys, seedVals, seedCount, new UpsertMutator(), seedCount * 8);
            Assert.True(_tree.m_stateClient.Metadata!.Depth >= 2);

            var comparer = new CountingComparer(throwOnCompareTo: true);
            var testBatches = new (long[] keys, bool expectFastNoBulk, bool expectMultiLeaf)[]
            {
                // Dense contiguous across several leaves (separator binary search).
                (Enumerable.Range(0, 1000).Select(i => 40_000L + i * 2).ToArray(), true, true),
                // Two dense clusters separated by empty middle leaves (pos > sep continue path).
                (Enumerable.Range(0, 500).Select(i => 10_000L + i).Concat(Enumerable.Range(0, 500).Select(i => 13_700L + i)).ToArray(), true, true),
                // All-duplicate single key (firstIdx == lastIdx).
                (Enumerable.Repeat(50_000L, 128).ToArray(), true, false),
                // Pure append beyond rightmost separator (firstIdx == nodeKeyCount).
                (Enumerable.Range(0, 128).Select(i => 500_000L + i).ToArray(), true, false),
                // Wide sparse batch across entire tree.
                (Enumerable.Range(0, 250).Select(i => i * 800L).ToArray(), false, true),
                // Dense with duplicates at separator boundaries.
                (Enumerable.Range(0, 800).Select(i => 20_000L + (i / 40) * 100L).ToArray(), true, true),
                // Small boundary batch (length < 16).
                (new long[] { -100, -50, -10, 0, 0, 100, 100, 199_900, 199_900, 200_000 }, false, true)
            };

            foreach (var (sortedKeys, expectFastNoBulk, expectMultiLeaf) in testBatches)
            {
                int n = sortedKeys.Length;
                var permutations = new (long[] keys, int[] sorted)[]
                {
                    (sortedKeys, Enumerable.Range(0, n).ToArray()),
                    PermuteKeys(sortedKeys)
                };

                foreach (var (keys, sorted) in permutations)
                {
                    var baseline = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                    var fast = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                    var lo = new int[n];
                    var hi = new int[n];
                    var lkp = new int[n];

                    comparer.ResetCounts();
                    await _tree.RouteBatchRootAsync(keys, n, sorted, comparer, baseline, lo, hi, lkp);
                    Assert.True(comparer.FindBoundriesBulkCalls > 0);
                    Assert.Equal(0, comparer.FindBoundriesCalls);

                    comparer.ResetCounts();
                    await _tree.RouteSortedBatchRootAsync(keys, n, sorted, comparer, fast, lo, hi, lkp);
                    if (expectFastNoBulk)
                    {
                        Assert.Equal(0, comparer.FindBoundriesBulkCalls);
                        Assert.True(comparer.FindBoundriesCalls > 0);
                    }
                    if (expectMultiLeaf)
                    {
                        Assert.True(fast.Count > 1);
                    }
                    else
                    {
                        Assert.Single(fast);
                    }

                    Assert.Equal(baseline.Count, fast.Count);
                    for (int i = 0; i < baseline.Count; i++)
                    {
                        Assert.Equal(baseline[i].LeafId, fast[i].LeafId);
                        Assert.Equal(baseline[i].Offset, fast[i].Offset);
                        Assert.Equal(baseline[i].Length, fast[i].Length);
                        Assert.Equal(baseline[i].ParentId, fast[i].ParentId);
                    }
                }
            }
        }

        [Fact]
        public async Task RouteSortedBatchRootAsync_DuplicateSeparatorsMatchLeftmostBaseline()
        {
            var bulkInserter = CreateBulkInserter();
            const int seedCount = 2_000;
            var seedKeys = new long[seedCount];
            var seedVals = new long[seedCount];
            for (int i = 0; i < seedCount; i++)
            {
                seedKeys[i] = i * 100L;
                seedVals[i] = i;
            }
            await bulkInserter.ApplyBatch(seedKeys, seedVals, seedCount, new UpsertMutator(), seedCount * 8);
            Assert.True(_tree.m_stateClient.Metadata!.Depth >= 2);

            // Bucket size 2500 collapses adjacent L1 separators into equal coarse buckets within the dense budget.
            var coarse = new CoarsePrefixComparer(2_500);
            var rawKeys = Enumerable.Range(0, 1_000).Select(i => 10_000L + i * 5).ToArray();
            var (keys, sorted) = PermuteKeys(rawKeys);
            int n = keys.Length;
            var baseline = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var fast = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var lo = new int[n];
            var hi = new int[n];
            var lkp = new int[n];

            coarse.ResetCounts();
            await _tree.RouteBatchRootAsync(keys, n, sorted, coarse, baseline, lo, hi, lkp);
            Assert.True(coarse.FindBoundriesBulkCalls > 0);

            coarse.ResetCounts();
            await _tree.RouteSortedBatchRootAsync(keys, n, sorted, coarse, fast, lo, hi, lkp);
            Assert.Equal(0, coarse.FindBoundriesBulkCalls);
            Assert.True(coarse.FindBoundriesCalls > 0);
            Assert.True(fast.Count > 1);

            Assert.Equal(baseline.Count, fast.Count);
            for (int i = 0; i < baseline.Count; i++)
            {
                Assert.Equal(baseline[i].LeafId, fast[i].LeafId);
                Assert.Equal(baseline[i].Offset, fast[i].Offset);
                Assert.Equal(baseline[i].Length, fast[i].Length);
                Assert.Equal(baseline[i].ParentId, fast[i].ParentId);
            }
        }

        [Fact]
        public async Task RouteSortedBatchRootAsync_SparseFallbackAndSmallSliceBoundaries()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("sparse_boundary_test"), "sparse_boundary_test", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var nodeClient = stateManager.GetOrCreateClient("node1");
            var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                await nodeClient.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>("tree",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                    {
                        PageSizeBytes = 4096,
                        UseByteBasedPageSizes = true,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            var inserter = tree.CreateBulkInserter();
            const int seedCount = 20_000;
            var seedKeys = new long[seedCount];
            var seedVals = new long[seedCount];
            for (int i = 0; i < seedCount; i++)
            {
                seedKeys[i] = i * 10L;
                seedVals[i] = i;
            }
            await inserter.ApplyBatch(seedKeys, seedVals, seedCount, new UpsertMutator(), seedCount * 8);
            Assert.Equal(1, tree.m_stateClient.Metadata!.Depth);

            var comparer = new CountingComparer(throwOnCompareTo: true);

            async Task<List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>> RouteAndCompare(long[] sortedKeys)
            {
                var (keys, sorted) = PermuteKeys(sortedKeys);
                int n = keys.Length;
                var baseline = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var fast = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var lo = new int[n];
                var hi = new int[n];
                var lkp = new int[n];

                comparer.ResetCounts();
                await tree.RouteBatchRootAsync(keys, n, sorted, comparer, baseline, lo, hi, lkp);

                comparer.ResetCounts();
                await tree.RouteSortedBatchRootAsync(keys, n, sorted, comparer, fast, lo, hi, lkp);

                Assert.Equal(baseline.Count, fast.Count);
                for (int i = 0; i < baseline.Count; i++)
                {
                    Assert.Equal(baseline[i].LeafId, fast[i].LeafId);
                    Assert.Equal(baseline[i].Offset, fast[i].Offset);
                    Assert.Equal(baseline[i].Length, fast[i].Length);
                    Assert.Equal(baseline[i].ParentId, fast[i].ParentId);
                }
                return fast;
            }

            // Lengths below minimum threshold (1, 2, 15) skip scalar probes entirely.
            foreach (int smallLen in new[] { 1, 2, 15 })
            {
                await RouteAndCompare(Enumerable.Range(0, smallLen).Select(i => 10_000L + i).ToArray());
                Assert.Equal(0, comparer.FindBoundriesCalls);
                Assert.Equal(1, comparer.FindBoundriesBulkCalls);
            }

            // Length 16 landing in a single child uses the single-child short-circuit.
            var single16 = await RouteAndCompare(Enumerable.Range(0, 16).Select(i => 10_000L + i).ToArray());
            Assert.Single(single16);
            Assert.Equal(2, comparer.FindBoundriesCalls);
            Assert.Equal(0, comparer.FindBoundriesBulkCalls);

            // Length 64 spanning many leaves exceeds the density budget and falls back deterministically on the root.
            var sparse64 = await RouteAndCompare(Enumerable.Range(0, 64).Select(i => 1_000L + i * 2_000L).ToArray());
            Assert.True(sparse64.Count > 10);
            Assert.Equal(2, comparer.FindBoundriesCalls);
            Assert.Equal(1, comparer.FindBoundriesBulkCalls);
        }

        [Fact]
        public async Task LeafPureAppendFastPath_SkipsBulkSearchOnlyWhenStrictlyAfterLastKey()
        {
            var comparer = new CountingComparer(throwOnCompareTo: true);
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("pure_append_test"), "pure_append_test", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var nodeClient = stateManager.GetOrCreateClient("node1");
            var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                await nodeClient.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>("tree",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                    {
                        PageSizeBytes = 256,
                        UseByteBasedPageSizes = true,
                        Comparer = comparer,
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            var inserter = (BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)tree.CreateBulkInserter();
            var expected = new SortedDictionary<long, long>();

            async Task ApplyPreSortedPermuted<TMutator>(long[] sortedKeys, long[] sortedVals, TMutator mutator, Action<long, long> applyExpected)
                where TMutator : IRowMutator<long, long>
            {
                int n = sortedKeys.Length;
                var keys = new long[n];
                var vals = new long[n];
                var idx = new int[n];
                var tags = new int[n];
                int g = 0;
                for (int i = 0; i < n; i++)
                {
                    int slot = n - 1 - i;
                    keys[slot] = sortedKeys[i];
                    vals[slot] = sortedVals[i];
                    idx[i] = slot;
                    if (i > 0 && sortedKeys[i] != sortedKeys[i - 1]) g++;
                    tags[i] = g;
                }
                await inserter.ApplyBatch(keys, vals, n, idx, tags, mutator, n * 8);
                for (int i = 0; i < n; i++)
                {
                    applyExpected(sortedKeys[i], sortedVals[i]);
                }
            }

            // 1. Empty leaf (leafCount == 0) with Delete, Toggle, and Upsert skips FindBoundriesBulk.
            comparer.ResetCounts();
            await ApplyPreSortedPermuted(new long[] { 50, 60 }, new long[] { 1, 2 }, new DeleteIfExistsMutator(), (_, _) => { });
            Assert.Equal(0, comparer.FindBoundriesBulkCalls);

            comparer.ResetCounts();
            await ApplyPreSortedPermuted(new long[] { 70, 70 }, new long[] { 1, 2 }, new ToggleMutator(), (_, _) => { });
            Assert.Equal(0, comparer.FindBoundriesBulkCalls);

            comparer.ResetCounts();
            await ApplyPreSortedPermuted(new long[] { 100 }, new long[] { 10 }, new UpsertMutator(), (k, v) => expected[k] = v);
            Assert.Equal(0, comparer.FindBoundriesBulkCalls);
            Assert.Equal(0, tree.m_stateClient.Metadata!.Depth);

            // 2. Non-empty leaf pure append with mapping.Length == 4 uses FindBoundriesBulk.
            comparer.ResetCounts();
            await ApplyPreSortedPermuted(
                new long[] { 110, 120, 130, 140 },
                new long[] { 11, 12, 13, 14 },
                new UpsertMutator(),
                (k, v) => expected[k] = v);
            Assert.Equal(1, comparer.FindBoundriesBulkCalls);

            // 3. Non-empty leaf pure append with mapping.Length == 5 skips FindBoundriesBulk.
            comparer.ResetCounts();
            await ApplyPreSortedPermuted(
                new long[] { 150, 160, 170, 180, 190 },
                new long[] { 15, 16, 17, 18, 19 },
                new UpsertMutator(),
                (k, v) => expected[k] = v);
            Assert.Equal(0, comparer.FindBoundriesBulkCalls);

            // 4. First key strictly less than last leaf key (firstKey < lastLeafKey) uses FindBoundriesBulk.
            comparer.ResetCounts();
            await ApplyPreSortedPermuted(
                new long[] { 155, 165, 175, 185, 195 },
                new long[] { 155, 165, 175, 185, 195 },
                new UpsertMutator(),
                (k, v) => expected[k] = v);
            Assert.Equal(1, comparer.FindBoundriesBulkCalls);

            // 5. Boundary equality (firstKey == lastLeafKey == 195) uses FindBoundriesBulk.
            comparer.ResetCounts();
            await ApplyPreSortedPermuted(
                new long[] { 195, 200, 210, 220, 230, 240 },
                new long[] { 9999, 1, 2, 3, 4, 5 },
                new UpsertMutator(),
                (k, v) => expected[k] = v);
            Assert.Equal(1, comparer.FindBoundriesBulkCalls);

            // 6. Grow to Depth >= 2 and verify multi-level pure append skips FindBoundriesBulk everywhere.
            await ApplyPreSortedPermuted(
                Enumerable.Range(0, 1_500).Select(i => 1_000L + i * 10).ToArray(),
                Enumerable.Range(0, 1_500).Select(i => 1_000L + i).ToArray(),
                new UpsertMutator(),
                (k, v) => expected[k] = v);
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 2);

            comparer.ResetCounts();
            await ApplyPreSortedPermuted(
                Enumerable.Range(0, 100).Select(i => 50_000L + i).ToArray(),
                Enumerable.Range(0, 100).Select(i => 50_000L + i * 3).ToArray(),
                new UpsertMutator(),
                (k, v) => expected[k] = v);
            Assert.Equal(0, comparer.FindBoundriesBulkCalls);

            // Verify full tree contents via iterator.
            var actual = new List<(long, long)>();
            using var it = tree.CreateIterator();
            await it.SeekFirst();
            await foreach (var page in it)
            {
                foreach (var kv in page)
                {
                    actual.Add((kv.Key, kv.Value));
                }
            }
            Assert.Equal(expected.Select(kv => (kv.Key, kv.Value)).ToList(), actual);
        }

        [Fact]
        public async Task RouteBatchRootAsync_SortedFastPath_DenseThresholdDoesNotExceedScalarCallBudget()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("dense_budget_test"), "dense_budget_test", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var nodeClient = stateManager.GetOrCreateClient("node1");
            var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                await nodeClient.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>("tree",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                    {
                        PageSizeBytes = 4096,
                        UseByteBasedPageSizes = true,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            var inserter = tree.CreateBulkInserter();
            const int seedCount = 20_000;
            var seedKeys = new long[seedCount];
            var seedVals = new long[seedCount];
            for (int i = 0; i < seedCount; i++)
            {
                seedKeys[i] = i * 10L;
                seedVals[i] = i;
            }
            await inserter.ApplyBatch(seedKeys, seedVals, seedCount, new UpsertMutator(), seedCount * 8);
            Assert.Equal(1, tree.m_stateClient.Metadata!.Depth);

            // 1024 sorted keys spanning ~29 leaves of the single internal root.
            const int batchLen = 1024;
            var keys = new long[batchLen];
            var sorted = new int[batchLen];
            for (int i = 0; i < batchLen; i++)
            {
                keys[i] = 10_000L + (long)i * 140L;
                sorted[i] = i;
            }

            var comparer = new CountingComparer(throwOnCompareTo: true);
            var baseline = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var mappings = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var lo = new int[batchLen];
            var hi = new int[batchLen];
            var lkp = new int[batchLen];

            await tree.RouteBatchRootAsync(keys, batchLen, sorted, comparer, baseline, lo, hi, lkp);

            comparer.ResetCounts();
            await tree.RouteSortedBatchRootAsync(keys, batchLen, sorted, comparer, mappings, lo, hi, lkp);

            // Scalar probe budget stays well below batchLen / 4 so SIMD FindBoundriesBulk comparers do not regress.
            Assert.True(
                comparer.FindBoundriesCalls < batchLen / 4,
                $"Expected < {batchLen / 4} scalar FindBoundries calls for {batchLen} keys spanning {mappings.Count} leaves, got {comparer.FindBoundriesCalls} (FindBoundriesBulkCalls={comparer.FindBoundriesBulkCalls})");
            Assert.Equal(baseline.Count, mappings.Count);
            for (int i = 0; i < baseline.Count; i++)
            {
                Assert.Equal(baseline[i].LeafId, mappings[i].LeafId);
                Assert.Equal(baseline[i].Offset, mappings[i].Offset);
                Assert.Equal(baseline[i].Length, mappings[i].Length);
                Assert.Equal(baseline[i].ParentId, mappings[i].ParentId);
            }
        }

        private static async Task<(BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> tree, long[] separators)> CreateDepthOneTree(StateManagerSync stateManager, int seedCount)
        {
            var nodeClient = stateManager.GetOrCreateClient("node1");
            var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                await nodeClient.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>("tree",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                    {
                        PageSizeBytes = 4096,
                        UseByteBasedPageSizes = true,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            var seedKeys = new long[seedCount];
            var seedVals = new long[seedCount];
            for (int i = 0; i < seedCount; i++)
            {
                seedKeys[i] = i * 10L;
                seedVals[i] = i;
            }
            await tree.CreateBulkInserter().ApplyBatch(seedKeys, seedVals, seedCount, new UpsertMutator(), seedCount * 8);
            Assert.Equal(1, tree.m_stateClient.Metadata!.Depth);

            var root = (InternalNode<long, long, PrimitiveListKeyContainer<long>>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
            var separators = new long[root.keys.Count];
            for (int i = 0; i < separators.Length; i++)
            {
                separators[i] = root.keys.Get(i);
            }
            root.Return();
            return (tree, separators);
        }

        [Fact]
        public async Task RouteSortedBatchRootAsync_DenseLoopSkipsEmptyMiddleChildren()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("skip_empty_child_test"), "skip_empty_child_test", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var (tree, seps) = await CreateDepthOneTree(stateManager, 20_000);
            Assert.True(seps.Length >= 12);

            var comparer = new CountingComparer(throwOnCompareTo: true);
            // Clusters in children (4, 6) leave child 5 empty; clusters in (6, 10) leave children 7..9 empty.
            foreach (var (leftChild, rightChild) in new[] { (4, 6), (6, 10) })
            {
                var sortedKeys = Enumerable.Range(1, 300).Select(i => seps[leftChild - 1] + i)
                    .Concat(Enumerable.Range(1, 300).Select(i => seps[rightChild - 1] + i))
                    .ToArray();
                var (keys, sorted) = PermuteKeys(sortedKeys);
                int n = keys.Length;
                var baseline = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var fast = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var lo = new int[n];
                var hi = new int[n];
                var lkp = new int[n];

                await tree.RouteBatchRootAsync(keys, n, sorted, comparer, baseline, lo, hi, lkp);
                Assert.Equal(2, baseline.Count);

                comparer.ResetCounts();
                await tree.RouteSortedBatchRootAsync(keys, n, sorted, comparer, fast, lo, hi, lkp);
                Assert.Equal(0, comparer.FindBoundriesBulkCalls);

                Assert.Equal(baseline.Count, fast.Count);
                for (int i = 0; i < baseline.Count; i++)
                {
                    Assert.Equal(baseline[i].LeafId, fast[i].LeafId);
                    Assert.Equal(baseline[i].Offset, fast[i].Offset);
                    Assert.Equal(baseline[i].Length, fast[i].Length);
                    Assert.Equal(baseline[i].ParentId, fast[i].ParentId);
                }
            }
        }

        [Fact]
        public async Task RouteSortedBatchRootAsync_DenseLoopSkipsEqualSeparators()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("skip_equal_sep_test"), "skip_equal_sep_test", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var (tree, seps) = await CreateDepthOneTree(stateManager, 20_000);
            const long bucketSize = 20_000;
            var coarse = new CoarsePrefixComparer(bucketSize);

            // First separator that opens a bucket shared by its right neighbour.
            int first = -1;
            for (int i = 1; i + 1 < seps.Length; i++)
            {
                if (seps[i - 1] / bucketSize < seps[i] / bucketSize && seps[i + 1] / bucketSize == seps[i] / bucketSize)
                {
                    first = i;
                    break;
                }
            }
            Assert.True(first > 0);
            long bucket = seps[first] / bucketSize;
            int next = first;
            while (next < seps.Length && seps[next] / bucketSize == bucket)
            {
                next++;
            }
            Assert.True(next - first >= 2);

            var sortedKeys = Enumerable.Range(0, 300).Select(i => bucket * bucketSize + i)
                .Concat(Enumerable.Range(0, 300).Select(i => (bucket + 1) * bucketSize + i))
                .ToArray();
            var (keys, sorted) = PermuteKeys(sortedKeys);
            int n = keys.Length;
            var baseline = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var fast = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var lo = new int[n];
            var hi = new int[n];
            var lkp = new int[n];

            await tree.RouteBatchRootAsync(keys, n, sorted, coarse, baseline, lo, hi, lkp);
            Assert.Equal(2, baseline.Count);

            coarse.ResetCounts();
            await tree.RouteSortedBatchRootAsync(keys, n, sorted, coarse, fast, lo, hi, lkp);
            Assert.Equal(0, coarse.FindBoundriesBulkCalls);

            Assert.Equal(baseline.Count, fast.Count);
            for (int i = 0; i < baseline.Count; i++)
            {
                Assert.Equal(baseline[i].LeafId, fast[i].LeafId);
                Assert.Equal(baseline[i].Offset, fast[i].Offset);
                Assert.Equal(baseline[i].Length, fast[i].Length);
                Assert.Equal(baseline[i].ParentId, fast[i].ParentId);
            }
        }

        [Fact]
        public async Task RouteSortedBatchRootAsync_DenseLoopRoutesSingleKeySlices()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("single_key_slice_test"), "single_key_slice_test", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var (tree, seps) = await CreateDepthOneTree(stateManager, 20_000);
            Assert.True(seps.Length >= 12);

            var comparer = new CountingComparer(throwOnCompareTo: true);
            var cases = new long[][]
            {
                // One key equal to separator 3 alone in the first child.
                new[] { seps[3] }.Concat(Enumerable.Range(1, 300).Select(i => seps[3] + i)).Concat(Enumerable.Range(1, 300).Select(i => seps[4] + i)).ToArray(),
                // One key alone in a middle child.
                Enumerable.Range(1, 300).Select(i => seps[3] + i).Concat(new[] { seps[4] + 1 }).Concat(Enumerable.Range(1, 300).Select(i => seps[5] + i)).ToArray(),
                // One key equal to separator 6 alone in a middle child after an empty child.
                Enumerable.Range(1, 300).Select(i => seps[3] + i).Concat(new[] { seps[6] }).Concat(Enumerable.Range(1, 300).Select(i => seps[6] + i)).ToArray(),
            };
            foreach (var sortedKeys in cases)
            {
                var (keys, sorted) = PermuteKeys(sortedKeys);
                int n = keys.Length;
                var baseline = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var fast = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var lo = new int[n];
                var hi = new int[n];
                var lkp = new int[n];

                await tree.RouteBatchRootAsync(keys, n, sorted, comparer, baseline, lo, hi, lkp);
                Assert.Equal(3, baseline.Count);
                Assert.Contains(baseline, m => m.Length == 1);

                comparer.ResetCounts();
                await tree.RouteSortedBatchRootAsync(keys, n, sorted, comparer, fast, lo, hi, lkp);
                Assert.Equal(0, comparer.FindBoundriesBulkCalls);

                Assert.Equal(baseline.Count, fast.Count);
                for (int i = 0; i < baseline.Count; i++)
                {
                    Assert.Equal(baseline[i].LeafId, fast[i].LeafId);
                    Assert.Equal(baseline[i].Offset, fast[i].Offset);
                    Assert.Equal(baseline[i].Length, fast[i].Length);
                    Assert.Equal(baseline[i].ParentId, fast[i].ParentId);
                }
            }
        }

        [Fact]
        public async Task RouteSortedBatchRootAsync_DenseLoopPreservesSingletonSlices()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("singleton_slice_test"), "singleton_slice_test", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var (tree, seps) = await CreateDepthOneTree(stateManager, 20_000);
            Assert.True(seps.Length >= 9);
            var comparer = new CountingComparer(throwOnCompareTo: true);

            // Pin singleton groups at the first boundary, an interior boundary, and the final tail.
            foreach (var expectedLengths in new[] { new[] { 1, 599 }, new[] { 300, 1, 299 }, new[] { 599, 1 } })
            {
                var sortedKeys = new List<long>();
                for (int i = 0; i < expectedLengths.Length; i++)
                {
                    int child = 4 + i * 2;
                    long key = seps[child - 1] + 1;
                    Assert.True(key <= seps[child]);
                    sortedKeys.AddRange(Enumerable.Repeat(key, expectedLengths[i]));
                }
                var (keys, sorted) = PermuteKeys(sortedKeys.ToArray());
                int n = keys.Length;
                var baseline = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var fast = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var lo = new int[n];
                var hi = new int[n];
                var lkp = new int[n];

                await tree.RouteBatchRootAsync(keys, n, sorted, comparer, baseline, lo, hi, lkp);
                Assert.Equal(expectedLengths, baseline.Select(mapping => mapping.Length).ToArray());

                comparer.ResetCounts();
                await tree.RouteSortedBatchRootAsync(keys, n, sorted, comparer, fast, lo, hi, lkp);
                Assert.Equal(0, comparer.FindBoundriesBulkCalls);
                Assert.Equal(baseline.Count, fast.Count);
                for (int i = 0; i < baseline.Count; i++)
                {
                    Assert.Equal(baseline[i].LeafId, fast[i].LeafId);
                    Assert.Equal(baseline[i].Offset, fast[i].Offset);
                    Assert.Equal(baseline[i].Length, fast[i].Length);
                    Assert.Equal(baseline[i].ParentId, fast[i].ParentId);
                }
            }
        }

        public void Dispose()
        {
            _stateManager?.Dispose();
        }
    }
}
