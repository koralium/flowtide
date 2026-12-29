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
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public class TreeCensusSerializerFailureTests
    {
        private sealed class InjectedSerializationException : Exception { }

        private sealed class ThrowingKeySerializer : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
        {
            private readonly KeyListSerializer<long> inner = new(new LongSerializer());
            public int Calls { get; private set; }
            public int ThrowAt { get; set; } = int.MaxValue;
            public ListKeyContainer<long> CreateEmpty() => inner.CreateEmpty();
            public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => inner.Deserialize(ref reader);
            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => inner.InitializeAsync(context);
            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => inner.CheckpointAsync(context);

            public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values)
            {
                if (++Calls == ThrowAt)
                {
                    throw new InjectedSerializationException();
                }
                inner.Serialize(writer, values);
            }
        }

        [Fact]
        public async Task AThrowingSerializerReleasesThePageRentAndMonitor()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1_000_000
            }, NullLoggerFactory.Instance, new Meter("census_throw"), "census_throw", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            var serializer = new ThrowingKeySerializer();
            var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await stateManager.GetOrCreateClient("node1")
                .GetOrCreateTree("tree", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
                {
                    BucketSize = 8,
                    Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                    KeySerializer = serializer,
                    ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            for (int i = 0; i < 40; i++)
            {
                await tree.Upsert(i, $"{i}");
            }

            var pages = new List<(BaseNode<long, ListKeyContainer<long>> node, int rents)>();
            var pending = new Queue<long>();
            pending.Enqueue(tree.m_stateClient.Metadata!.Root);
            while (pending.TryDequeue(out var id))
            {
                var node = (BaseNode<long, ListKeyContainer<long>>)(await tree.m_stateClient.GetValue(id))!;
                if (node is InternalNode<long, string, ListKeyContainer<long>> parent)
                {
                    for (int i = 0; i < parent.children.Count; i++)
                    {
                        pending.Enqueue(parent.children[i]);
                    }
                }
                node.Return();
                pages.Add((node, node.RentCount));
            }

            // First page completes; the following serialization fails.
            serializer.ThrowAt = serializer.Calls + 2;
            await Assert.ThrowsAsync<InjectedSerializationException>(() => tree.TakeCensusAsync("tree", false).AsTask());
            Assert.All(pages, page => Assert.Equal(page.rents, page.node.RentCount));

            bool everyMonitorReleased = await Task.Factory.StartNew(() =>
            {
                foreach (var page in pages)
                {
                    if (!Monitor.TryEnter(page.node, TimeSpan.FromSeconds(1)))
                    {
                        return false;
                    }
                    Monitor.Exit(page.node);
                }
                return true;
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            Assert.True(everyMonitorReleased);

            serializer.ThrowAt = int.MaxValue;
            Assert.Equal(40, (await tree.TakeCensusAsync("tree", false)).Rows);
        }
    }
}
