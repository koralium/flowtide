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

using System.Buffers;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public class SeparatorPublicationTests
{
    private sealed class CountingKeys : ListKeyContainer<long>, IKeyContainer<long>
    {
        public int Reads;
        public override int GetByteSize() => Count * 32;
        public override int GetByteSize(int start, int end) => (end - start + 1) * 32;
        long IKeyContainer<long>.Get(in int index)
        {
            Reads++;
            return base.Get(index);
        }
    }

    private sealed class CountingSerializer : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
    {
        private readonly KeyListSerializer<long> inner = new(new LongSerializer());
        public readonly List<CountingKeys> Created = new();
        public bool FailCreation;
        public ListKeyContainer<long> CreateEmpty()
        {
            if (FailCreation) throw new InvalidOperationException("key container creation failed");
            var keys = new CountingKeys();
            Created.Add(keys);
            return keys;
        }
        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => inner.InitializeAsync(context);
        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => inner.CheckpointAsync(context);
        public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values) => inner.Serialize(writer, values);
        public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => throw new NotSupportedException();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task FullKeyLeafBorrowReadsItsBoundaryOnce(bool borrowFromRight)
    {
        using var fixture = new TreeCheckFixture();
        var serializer = new CountingSerializer();
        var tree = await fixture.LongTree($"leaf_borrow_reads_{borrowFromRight}", true, 256, keySerializer: serializer);
        for (long i = 0; i < 17; i++) await tree.Upsert(i * 100, "value");
        if (borrowFromRight)
        {
            for (long i = 1; i <= 6; i++) await tree.Upsert(1600 + i, "value");
        }
        else
        {
            for (long i = 1; i <= 7; i++) await tree.Upsert(i, "value");
        }
        foreach (var keys in serializer.Created) keys.Reads = 0;
        if (borrowFromRight)
        {
            for (long i = 0; i < 5; i++) await tree.Delete(i * 100);
        }
        else
        {
            for (long i = 16; i >= 11; i--) await tree.Delete(i * 100);
        }
        Assert.Equal(1, serializer.Created.Sum(x => x.Reads));
    }

    [Fact]
    public async Task FailedFullKeyLeafAllocationDoesNotPublishANewChild()
    {
        using var fixture = new TreeCheckFixture();
        var serializer = new CountingSerializer();
        var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)
            await fixture.LongTree("failed_leaf_allocation", true, 256, keySerializer: serializer);
        for (long i = 0; i < 17; i++) await tree.Upsert(i * 5, "value");
        var parent = Assert.IsType<InternalNode<long, string, ListKeyContainer<long>>>(
            await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root));
        int childrenBefore = parent.children.Count;
        parent.Return();
        serializer.FailCreation = true;
        Assert.Throws<InvalidOperationException>(() =>
        {
            for (long i = 17; i < 40; i++) tree.Upsert(i * 5, "value").GetAwaiter().GetResult();
        });
        var parentAfter = (InternalNode<long, string, ListKeyContainer<long>>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
        Assert.Equal(childrenBefore, parentAfter.children.Count);
        parentAfter.Return();
    }
}
