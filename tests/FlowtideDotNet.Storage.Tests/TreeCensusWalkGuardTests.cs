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
using FlowtideDotNet.Storage.Tree.Diagnostics;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using CensusTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<long, string, FlowtideDotNet.Storage.Tree.ListKeyContainer<long>, FlowtideDotNet.Storage.Tree.ListValueContainer<string>>;

namespace FlowtideDotNet.Storage.Tests
{
    public class TreeCensusWalkGuardTests
    {
        private sealed class CallbackSerializer : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
        {
            private readonly KeyListSerializer<long> inner = new(new LongSerializer());
            public Action? OnSerialize { get; set; }
            public ListKeyContainer<long> CreateEmpty() => inner.CreateEmpty();
            public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => inner.Deserialize(ref reader);
            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => inner.InitializeAsync(context);
            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => inner.CheckpointAsync(context);
            public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values)
            {
                OnSerialize?.Invoke();
                inner.Serialize(writer, values);
            }
        }

        private static async Task<StateManagerSync<object>> Manager(string name)
        {
            var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1_000_000
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            return manager;
        }

        private static async Task<CensusTree> Tree(StateManagerSync<object> manager, int rows = 1, CallbackSerializer? serializer = null)
        {
            var tree = (CensusTree)await manager.GetOrCreateClient("node1").GetOrCreateTree("tree",
                new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
                {
                    BucketSize = 8,
                    Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                    KeySerializer = serializer ?? new CallbackSerializer(),
                    ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            for (int i = 0; i < rows; i++)
            {
                await tree.Upsert(i, i.ToString());
            }
            return tree;
        }

        private static InternalNode<long, string, ListKeyContainer<long>> Internal(CensusTree tree, params long[] children)
        {
            var node = new InternalNode<long, string, ListKeyContainer<long>>(
                tree.m_stateClient.GetNewPageId(), new ListKeyContainer<long>(), GlobalMemoryManager.Instance);
            for (int i = 0; i < children.Length; i++)
            {
                node.children.Add(children[i]);
                if (i > 0)
                {
                    node.keys.Add(i);
                }
            }
            tree.m_stateClient.AddOrUpdate(node.Id, node);
            return node;
        }

        private static async Task<List<(BaseNode<long, ListKeyContainer<long>> node, int rents)>> Rents(CensusTree tree)
        {
            var result = new List<(BaseNode<long, ListKeyContainer<long>> node, int rents)>();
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
                result.Add((node, node.RentCount));
            }
            return result;
        }

        [Fact]
        public async Task AnAcyclicTreeBeyondTheDepthLimitStopsAndReturnsRents()
        {
            using var manager = await Manager("census_depth_limit");
            var tree = await Tree(manager);
            long rootId = tree.m_stateClient.Metadata!.Root;
            for (int i = 0; i < 64; i++)
            {
                rootId = Internal(tree, rootId).Id;
            }
            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata.UpdateRootAndDepth(rootId, 64);
            var pages = await Rents(tree);

            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => tree.TakeCensusAsync("tree", false).AsTask());

            Assert.Contains("deeper than 64", error.Message);
            Assert.All(pages, page => Assert.Equal(page.rents, page.node.RentCount));
        }
    }
}
