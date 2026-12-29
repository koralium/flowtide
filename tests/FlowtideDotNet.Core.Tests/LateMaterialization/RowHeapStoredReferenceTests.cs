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
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapCollectionTests;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class RowHeapStoredReferenceTests
    {
        // Another store's reference, every fifth one null
        private static IDataValue Inner(long row)
        {
            return row % 5 == 0 ? NullValue.Instance : new RowRefValue((ulong)(row * 7919 + 3));
        }

        private static async Task<ulong[]> AppendReferences(RowHeap heap, int rows)
        {
            var key = Column.Create(GlobalMemoryManager.Instance);
            var inner = Column.Create(GlobalMemoryManager.Instance);
            for (int i = 0; i < rows; i++)
            {
                key.Add(new Int64Value(i));
                inner.Add(Inner(i));
            }
            using var batch = new EventBatchData(new IColumn[] { key, inner });
            using var references = Column.Create(GlobalMemoryManager.Instance);
            await heap.AppendAsync(batch, 0, rows, references);
            var result = new ulong[references.Count];
            for (int i = 0; i < result.Length; i++)
            {
                result[i] = (ulong)references.GetValueAt(i, default).AsLong;
            }
            return result;
        }

        private static async Task AssertInner(RowHeap heap, ulong[] references, int[] rows)
        {
            using var reader = heap.CreateReader();
            var fetched = await Gather(reader, rows.Select(x => (ulong?)references[x]).ToArray(), new int[] { 0, 1 });
            for (int i = 0; i < rows.Length; i++)
            {
                Assert.Equal(rows[i], fetched[0].GetValueAt(i, default).AsLong);
                var expected = Inner(rows[i]);
                var actual = fetched[1].GetValueAt(i, default);
                Assert.True(DataValueComparer.Instance.Compare(expected, actual) == 0, $"Row {rows[i]}: expected {expected}, got {actual}.");
            }
            fetched[0].Dispose();
            fetched[1].Dispose();
        }

        // A merged page keeps the references a store kept
        [Fact]
        public async Task StoredReferencesAreTheSameAfterAMergeAndARestart()
        {
            var provider = new MemoryFileProvider();
            ulong[] references;
            int[] kept = Enumerable.Range(0, 2000).Where(x => x % 2 == 1).ToArray();
            using (var stream = await Open(provider))
            {
                using var heap = await stream.Heap(2);
                references = await AppendReferences(heap, 2000);
                await Checkpoint(stream, heap);
                for (int i = 0; i < references.Length; i += 2)
                {
                    heap.Release(references[i]);
                }
                await CompactAll(heap);
                Assert.True(heap.PagesMerged > 0);
                await AssertInner(heap, references, kept);
                await Checkpoint(stream, heap);
                await Checkpoint(stream, heap);
                await AssertInner(heap, references, kept);
            }

            using var restarted = await Open(provider);
            using var again = await restarted.Heap(2);
            await AssertInner(again, references, kept);
        }
    }
}
