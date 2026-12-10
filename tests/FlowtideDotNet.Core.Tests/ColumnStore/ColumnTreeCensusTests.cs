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
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnTreeCensusTests
    {
        private const int Columns = 20;

        // A key and nineteen further columns: numbers and short texts
        private static EventBatchData Rows(int count)
        {
            var columns = new IColumn[Columns];
            for (int c = 0; c < Columns; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            var random = new Random(123);
            for (int i = 0; i < count; i++)
            {
                columns[0].Add(new Int64Value(i));
                for (int c = 1; c < Columns; c++)
                {
                    if (c % 2 == 0)
                    {
                        columns[c].Add(new Int64Value(random.Next()));
                    }
                    else
                    {
                        columns[c].Add(new StringValue($"value-{c}-{random.Next(1000000)}"));
                    }
                }
            }
            return new EventBatchData(columns);
        }

        private static async Task<BPlusTree<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>> Tree(StateManagerSync stateManager, EventBatchData rows)
        {
            var tree = (BPlusTree<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>)await stateManager.GetOrCreateClient("node1")
                .GetOrCreateTree("rows", new BPlusTreeOptions<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>()
                {
                    UseByteBasedPageSizes = true,
                    Comparer = new ColumnComparer(Columns),
                    KeySerializer = new ColumnStoreSerializer(Columns, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            for (int i = 0; i < rows.Count; i++)
            {
                await tree.Upsert(new ColumnRowReference() { referenceBatch = rows, RowIndex = i }, i);
            }
            return tree;
        }

        [Fact]
        public async Task ASeparatorOfARowTreeIsAWholeRowToday()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1_000_000,
                TreeDiagnostics = recorder
            }, NullLoggerFactory.Instance, new Meter("column_census"), "column_census", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            using var rows = Rows(20_000);
            var tree = await Tree(stateManager, rows);

            var first = Assert.Single(await recorder.TakeCensusAsync());
            var second = Assert.Single(await recorder.TakeCensusAsync());

            Assert.Equal("node1_rows", first.Name);
            Assert.True(first.ByteBased);
            Assert.True(first.Balanced);
            Assert.Equal(20_000, first.Rows);
            Assert.True(first.WalkedDepth >= 2);
            Assert.Equal(0, first.Levels.Sum(x => x.PagesOverPageSize));
            // Writing a page to count its bytes changes nothing in it
            Assert.Equal(first.Levels.Select(x => (x.Pages, x.Keys, x.LogicalBytes, x.SerializedBytes)), second.Levels.Select(x => (x.Pages, x.Keys, x.LogicalBytes, x.SerializedBytes)));

            // Every row is still found after the two walks
            using var searcher = tree.CreateBulkSearcher(new ColumnComparer(Columns));
            var probe = new ColumnRowReference[rows.Count];
            for (int i = 0; i < probe.Length; i++)
            {
                probe[i] = new ColumnRowReference() { referenceBatch = rows, RowIndex = i };
            }
            int found = 0;
            await searcher.Start(probe, probe.Length);
            while (await searcher.MoveNextLeaf())
            {
                found += searcher.CurrentResults.Count(x => x.Found);
            }
            Assert.Equal(20_000, found);

            // A separator costs what a row costs in a leaf
            double rowBytes = first.Levels[0].LogicalBytes / (double)first.Levels[0].Keys;
            double separatorBytes = (first.Levels[1].LogicalBytes - 8.0 * first.Levels[1].Children) / first.Levels[1].Keys;
            Assert.InRange(separatorBytes, rowBytes * 0.8, rowBytes * 1.2);
        }
    }
}
