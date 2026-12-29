using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.Memory;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class StoredMapCompareAllocationTests
    {
        [Fact]
        public async Task ComparingStoredMapsDoesNotAllocatePerRowOrElement()
        {
            using var stream = await RowHeapTests.Open();
            var layout = new RowStoreHostLayout(1, [], [], [0])
            {
                DeferredPositions = [0],
                StoredColumnOfPosition = [0]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout,
                new RowHeapOptions(), GlobalMemoryManager.Instance);
            using var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance)]);
            var list = new MapValue(Enumerable.Range(0, 10).Select(i => new KeyValuePair<IDataValue, IDataValue>(new Int64Value(i), new Int64Value(i))).ToArray());
            batch.Columns[0].Add(list);
            batch.Columns[0].Add(list);
            var compare = typeof(RowContentStore)
                .GetMethod("SameStoredValues", BindingFlags.Instance | BindingFlags.NonPublic)!
                .CreateDelegate<Func<EventBatchData, int, int, bool>>(store);
            for (int i = 0; i < 100; i++)
            {
                Assert.True(compare(batch, 0, 1));
            }

            bool allEqual = true;
            long allocated = long.MaxValue;
            for (int attempt = 0; attempt < 3; attempt++)
            {
                long before = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < 1_000; i++)
                {
                    allEqual &= compare(batch, 0, 1);
                }
                allocated = Math.Min(allocated, GC.GetAllocatedBytesForCurrentThread() - before);
            }

            Assert.True(allEqual);
            Assert.True(allocated == 0, $"Comparing 1,000 pairs of ten-element maps allocated {allocated} managed bytes.");
        }
    }
}
