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
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class RowHeapStructColumnTests
    {
        [Fact]
        public async Task RowHeapWithEmptyStructAndScalarColumnRestoresColdPage()
        {
            var provider = new MemoryFileProvider();
            ulong reference;

            using (var stream = await RowHeapTests.Open(provider))
            {
                using var heap = await stream.Heap(2);
                var columns = new IColumn[2];
                columns[0] = Column.Create(GlobalMemoryManager.Instance);
                columns[1] = Column.Create(GlobalMemoryManager.Instance);
                columns[0].Add(new StructValue(StructHeader.Create()));
                columns[1].Add(new Int64Value(42));

                using var batch = new EventBatchData(columns);
                using var references = Column.Create(GlobalMemoryManager.Instance);
                await heap.AppendAsync(batch, 0, 1, references);
                reference = (ulong)references.GetValueAt(0, default).AsLong;

                await heap.CheckpointAsync();
                await stream.Manager.CheckpointAsync();
            }

            using (var stream = await RowHeapTests.Open(provider))
            {
                using var heap = await stream.Heap(2);
                using var reader = heap.CreateReader();
                var fetched = await RowHeapTests.Gather(reader, [reference], [0, 1]);
                try
                {
                    Assert.Equal(ArrowTypeId.Struct, fetched[0].GetValueAt(0, default).Type);
                    Assert.Equal(42, fetched[1].GetValueAt(0, default).AsLong);
                }
                finally
                {
                    foreach (var column in fetched)
                    {
                        column.Dispose();
                    }
                }
            }
        }

        [Fact]
        public async Task RowHeapWithNestedStructContainingEmptyStructAndScalarRestoresColdPage()
        {
            var provider = new MemoryFileProvider();
            ulong reference;
            var outerHeader = StructHeader.Create("empty", "number");
            var emptyHeader = StructHeader.Create();

            using (var stream = await RowHeapTests.Open(provider))
            {
                using var heap = await stream.Heap(1);
                var columns = new IColumn[1];
                columns[0] = Column.Create(GlobalMemoryManager.Instance);
                columns[0].Add(new StructValue(outerHeader, new StructValue(emptyHeader), new Int64Value(99)));

                using var batch = new EventBatchData(columns);
                using var references = Column.Create(GlobalMemoryManager.Instance);
                await heap.AppendAsync(batch, 0, 1, references);
                reference = (ulong)references.GetValueAt(0, default).AsLong;

                await heap.CheckpointAsync();
                await stream.Manager.CheckpointAsync();
            }

            using (var stream = await RowHeapTests.Open(provider))
            {
                using var heap = await stream.Heap(1);
                using var reader = heap.CreateReader();
                var fetched = await RowHeapTests.Gather(reader, [reference], [0]);
                try
                {
                    var value = fetched[0].GetValueAt(0, default).AsStruct;
                    Assert.Equal(99, value.GetAt(1).AsLong);
                }
                finally
                {
                    foreach (var column in fetched)
                    {
                        column.Dispose();
                    }
                }
            }
        }

        [Fact]
        public async Task RowHeapWithLongStructFieldNamesSerializesAndRestoresColdPage()
        {
            var provider = new MemoryFileProvider();
            ulong reference;
            var header = StructHeader.Create(
                new string('a', 14000),
                new string('b', 14000),
                new string('c', 14000),
                new string('d', 14000),
                new string('e', 14000));

            using (var stream = await RowHeapTests.Open(provider))
            {
                using var heap = await stream.Heap(1);
                var columns = new IColumn[1];
                columns[0] = Column.Create(GlobalMemoryManager.Instance);
                columns[0].Add(new StructValue(
                    header,
                    new Int64Value(1),
                    new Int64Value(2),
                    new Int64Value(3),
                    new Int64Value(4),
                    new Int64Value(5)));

                using var batch = new EventBatchData(columns);
                using var references = Column.Create(GlobalMemoryManager.Instance);
                await heap.AppendAsync(batch, 0, 1, references);
                reference = (ulong)references.GetValueAt(0, default).AsLong;

                await heap.CheckpointAsync();
                await stream.Manager.CheckpointAsync();
            }

            using (var stream = await RowHeapTests.Open(provider))
            {
                using var heap = await stream.Heap(1);
                using var reader = heap.CreateReader();
                var fetched = await RowHeapTests.Gather(reader, [reference], [0]);
                try
                {
                    var value = fetched[0].GetValueAt(0, default).AsStruct;
                    Assert.Equal(5, value.GetAt(4).AsLong);
                }
                finally
                {
                    foreach (var column in fetched)
                    {
                        column.Dispose();
                    }
                }
            }
        }
    }
}
