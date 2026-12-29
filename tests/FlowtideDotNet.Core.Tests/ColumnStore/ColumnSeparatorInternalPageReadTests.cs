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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnSeparatorInternalPageReadTests
    {
        [Fact]
        public void AnInternalPageIsReadWithoutPaddingWhenAskedTo()
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 0, 1 }, 2);
            var writerSerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance, padForMutation: true);
            writerSerializer.UseSeparators(SeparatorMode.Truncated, comparer);

            using var container = (ColumnSeparatorKeyContainer)writerSerializer.CreateEmptyInternal();
            var cols = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            for (int i = 0; i < 30; i++)
            {
                cols[0].Add(new Int64Value(i));
                cols[1].Add(new Int64Value(i * 10));
            }
            using var batch = new EventBatchData(cols);
            for (int i = 0; i < 30; i++)
            {
                container.InsertShortened(i, new ColumnRowReference { referenceBatch = batch, RowIndex = i }, 1);
            }

            var buffer = new ArrayBufferWriter<byte>();
            writerSerializer.SerializeInternal(buffer, container, 4);
            var payload = buffer.WrittenMemory;

            using var meter = new Meter($"internal_page_read_{Guid.NewGuid():N}");
            using var paddedMemory = new StreamMemoryManager("padded");
            using var plainMemory = new StreamMemoryManager("plain");
            var paddedSerializer = new ColumnSeparatorStoreSerializer(2, new OperatorMemoryManager("padded", "op", meter, paddedMemory), padForMutation: true);
            paddedSerializer.UseSeparators(SeparatorMode.Truncated, comparer);
            var paddedReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            using var paddedResult = paddedSerializer.DeserializeInternal(ref paddedReader, 4);

            var plainSerializer = new ColumnSeparatorStoreSerializer(2, new OperatorMemoryManager("plain", "op", meter, plainMemory), padForMutation: false);
            plainSerializer.UseSeparators(SeparatorMode.Truncated, comparer);
            var plainReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(payload));
            using var plainResult = plainSerializer.DeserializeInternal(ref plainReader, 4);

            // Measured while both pages are alive
            long padded = paddedMemory.GetAllocatedMemory();
            long plain = plainMemory.GetAllocatedMemory();
            Assert.True(plain < padded, $"{plain} bytes without padding, {padded} with");
        }

        [Fact]
        public void AnEmptyRangeOverCutSeparatorsGivesItsStart()
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 0, 1 }, 2);
            using var container = new ColumnSeparatorKeyContainer(2, comparer.SeparatorLayout, GlobalMemoryManager.Instance);

            var cols = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            cols[0].Add(NullValue.Instance);
            cols[1].Add(new Int64Value(10));
            using var batch = new EventBatchData(cols);
            var key = new ColumnRowReference { referenceBatch = batch, RowIndex = 0 };
            container.InsertShortened(0, key, 1);

            ColumnKeyStorageContainer keyContainer = container;
            var result = comparer.FindBoundries(in key, in keyContainer, startIndex: 0, endIndex: -1);
            Assert.Equal(~0, result.lowerBounds);
            Assert.Equal(~0, result.upperBounds);
        }
    }
}
