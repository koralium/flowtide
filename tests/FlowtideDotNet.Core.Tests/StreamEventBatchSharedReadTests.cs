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

using FlowtideDotNet.Core.Flexbuffer;
using FlowtideDotNet.Core.ColumnStore;

namespace FlowtideDotNet.Core.Tests
{
    public class StreamEventBatchSharedReadTests
    {
        [Fact]
        public async Task AReaderCanReturnWhileAnotherReaderConvertsAndUsesTheRows()
        {
            for (int run = 0; run < 500; run++)
            {
                var events = new List<RowEvent>();
                for (int row = 0; row < 64; row++)
                {
                    events.Add(RowEvent.Create(1, 0, b => b.Add(run)));
                }
                var batch = new StreamEventBatch(events, 1);
                batch.Rent(2);
                using var start = new Barrier(2);
                var returned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                var first = Task.Run(() =>
                {
                    start.SignalAndWait();
                    try
                    {
                        _ = batch.Data;
                    }
                    finally
                    {
                        try
                        {
                            batch.Return();
                        }
                        finally
                        {
                            returned.SetResult();
                        }
                    }
                });
                var second = Task.Run(async () =>
                {
                    start.SignalAndWait();
                    try
                    {
                        var data = batch.Data;
                        await returned.Task;
                        Assert.Equal(run, data.EventBatchData.Columns[0].GetValueAt(0, default).AsLong);
                        Assert.Equal(64, data.Count);
                    }
                    finally
                    {
                        batch.Return();
                    }
                });

                await Task.WhenAll(first, second);
            }
        }

        [Fact]
        public async Task TwoReadersOfRowEventsGetTheSameColumnsAndBothReturnThem()
        {
            for (int run = 0; run < 2000; run++)
            {
                var events = new List<RowEvent>()
                {
                    RowEvent.Create(1, 0, b => { b.Add(run); b.Add("a"); }),
                    RowEvent.Create(1, 0, b => { b.Add(run + 1); b.Add("b"); })
                };
                var batch = new StreamEventBatch(events, 2);
                // One rent per reader, taken before either converts the rows
                batch.Rent(2);
                using var start = new Barrier(2);

                EventBatchWeighted Read()
                {
                    start.SignalAndWait();
                    return batch.Data;
                }
                var first = Task.Run(Read);
                var second = Task.Run(Read);
                var data = await Task.WhenAll(first, second);

                Assert.Same(data[0], data[1]);
                Assert.Equal(2, data[0].Count);
                batch.Return();
                // Still held by the second reader
                Assert.Equal(2, data[0].EventBatchData.Columns.Count);
                batch.Return();
            }
        }
    }
}
