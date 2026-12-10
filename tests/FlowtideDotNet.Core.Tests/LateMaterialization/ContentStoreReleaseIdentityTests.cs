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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class ContentStoreReleaseIdentityTests
    {
        private static RowStoreHostLayout Layout() => new(1, [], [], [0])
        {
            DeferredPositions = [0],
            StoredColumnOfPosition = [0]
        };

        private static async Task<ulong?[]> Acquire(RowContentStore store, params string?[] values)
        {
            using var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance)]);
            using var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            foreach (var value in values)
            {
                if (value == null)
                {
                    batch.Columns[0].Add(NullValue.Instance);
                }
                else
                {
                    batch.Columns[0].Add(new StringValue(value));
                }
                weights.Add(1);
            }
            using var references = Column.Create(GlobalMemoryManager.Instance);
            await store.AcquireAsync(batch, weights, references);
            return Enumerable.Range(0, values.Length)
                .Select(i => references.GetTypeAt(i, default) == ArrowTypeId.Null ? (ulong?)null : (ulong)references.GetValueAt(i, default).AsLong)
                .ToArray();
        }

        private static async Task Release(RowContentStore store, params ulong?[] references)
        {
            using var column = Column.Create(GlobalMemoryManager.Instance);
            foreach (var reference in references)
            {
                if (reference.HasValue)
                {
                    column.Add(new RowRefValue(reference.Value));
                }
                else
                {
                    column.Add(NullValue.Instance);
                }
            }
            await store.ReleaseAsync(column, references.Length);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ARetiredReferenceCannotTakeBackANewerEqualCopy(bool collide)
        {
            using var stream = await RowHeapTests.Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            if (collide)
            {
                store.HashHookForTests = _ => 7;
            }
            var old = await Acquire(store, "same", "same", "other");
            Assert.Equal(old[0], old[1]);
            await Release(store, old[0], old[1]);

            var fresh = await Acquire(store, "same");
            Assert.NotEqual(old[0], fresh[0]);
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => Release(store, old[0]));
            Assert.Contains("does not hold", error.Message);

            var beginError = await Assert.ThrowsAsync<InvalidOperationException>(() => store.BeginCheckpointAsync());
            Assert.Contains("failed in an earlier call", beginError.Message);
            var saveError = await Assert.ThrowsAsync<InvalidOperationException>(() => store.CheckpointAsync());
            Assert.Contains("failed in an earlier call", saveError.Message);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ReorderedHeldReferencesAndNullsAreTakenBackTogether(bool collide)
        {
            using var stream = await RowHeapTests.Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            if (collide)
            {
                store.HashHookForTests = _ => 7;
            }
            var held = await Acquire(store, "a", "b", null, "a", "c", null);
            await Release(store, held[4], held[2], held[3], held[1], held[5], held[0]);

            for (int i = 0; i < 2; i++)
            {
                await store.BeginCheckpointAsync();
                await store.CheckpointAsync();
                await stream.Manager.CheckpointAsync();
            }
            Assert.Equal(0, store.Store.RowCount);
            Assert.Equal(0, store.Store.WaitingRows);
        }
    }
}
