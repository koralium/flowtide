using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonUpperGuardColdIoReviewTests
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task BEpsilon_CascadingMergeDoesNotHoldUpperWriterAcrossAncestorSiblingIo(bool byteBased)
        {
            using var state = new GatedTreeStateClient();
            var guard = new FlowtideDotNet.Core.Operators.BEpsilonUpperLevelLock();
            int keysPerNode = byteBased ? 5 : 3;
            long nextKey = 0;
            var left = BuildSubtree(state, 2, keysPerNode, ref nextKey);
            var right = BuildSubtree(state, 2, keysPerNode, ref nextKey);
            var rootKeys = new PrimitiveListKeyContainer<long>(GlobalMemoryManager.Instance);
            rootKeys.Add(left.MaxKey);
            var root = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(state.GetNewPageId(), rootKeys, GlobalMemoryManager.Instance);
            root.children.Add(left.Id);
            root.children.Add(right.Id);
            state.AddOrUpdate(root.Id, root);
            int pageSize = byteBased ? 216 : 128;
            state.Metadata = BPlusTreeMetadata.Create(8, root.Id, state.LeftmostLeafId, pageSize, new(), new(), 3);
            state.GatedPageId = right.Id;
            var tree = new BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                state,
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 8,
                    PageSizeBytes = pageSize,
                    UseByteBasedPageSizes = byteBased,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            tree.UpperLevelGuard = guard;

            var deletion = tree.Delete(0).AsTask();
            long acqAtGate;
            try
            {
                await state.GatedReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                acqAtGate = guard.WriteAcquisitions;
                Assert.True(acqAtGate > 0, "The lower internal merge must acquire the upper guard before propagating.");
                Assert.False(guard.WriterHeldForTests, "A cascading ancestor merge started a cold sibling read while retaining the upper writer.");
            }
            finally
            {
                state.ReleaseGatedRead.TrySetResult();
                await deletion.WaitAsync(TimeSpan.FromSeconds(10));
            }
            Assert.True(guard.WriteAcquisitions >= acqAtGate + 2,
                $"Expected ancestor merge and root shrink to reacquire the upper guard after cold sibling I/O (at gate={acqAtGate}, final={guard.WriteAcquisitions}).");
            Assert.False(guard.WriterHeldForTests);
        }

        private static (long Id, long MaxKey) BuildSubtree(GatedTreeStateClient state, int height, int keysPerNode, ref long nextKey)
        {
            var keys = new PrimitiveListKeyContainer<long>(GlobalMemoryManager.Instance);
            long id = state.GetNewPageId();
            if (height == 0)
            {
                var values = new PrimitiveListValueContainer<long>(GlobalMemoryManager.Instance);
                for (int i = 0; i < keysPerNode; i++)
                {
                    keys.Add(nextKey);
                    values.Insert(values.Count, nextKey++);
                }
                var leaf = new LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(id, keys, values);
                state.LinkLeaf(leaf);
                state.AddOrUpdate(id, leaf);
                return (id, nextKey - 1);
            }
            var node = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(id, keys, GlobalMemoryManager.Instance);
            for (int i = 0; i <= keysPerNode; i++)
            {
                var child = BuildSubtree(state, height - 1, keysPerNode, ref nextKey);
                node.children.Add(child.Id);
                if (i < keysPerNode) keys.Add(child.MaxKey);
            }
            state.AddOrUpdate(id, node);
            return (id, nextKey - 1);
        }

        private sealed class GatedTreeStateClient : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>, IDisposable
        {
            private readonly Dictionary<long, IBPlusTreeNode> _pages = new();
            private long _nextId;
            private LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>? _lastLeaf;
            public long LeftmostLeafId { get; private set; }
            public long GatedPageId = -1;
            public TaskCompletionSource GatedReadEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource ReleaseGatedRead { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public BPlusTreeMetadata? Metadata { get; set; }
            public void LinkLeaf(LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> leaf)
            {
                if (_lastLeaf == null) LeftmostLeafId = leaf.Id;
                else _lastLeaf.next = leaf.Id;
                _lastLeaf = leaf;
            }
            public ValueTask<IBPlusTreeNode?> GetValue(in long key)
            {
                if (key == GatedPageId) return GetGatedValue(key);
                return ValueTask.FromResult<IBPlusTreeNode?>(RentPage(key));
            }
            private async ValueTask<IBPlusTreeNode?> GetGatedValue(long key)
            {
                GatedReadEntered.TrySetResult();
                await ReleaseGatedRead.Task;
                return RentPage(key);
            }
            private IBPlusTreeNode RentPage(long key)
            {
                var page = _pages[key];
                if (!page.TryRent()) throw new InvalidOperationException("Test page has no cache rent.");
                return page;
            }
            public long GetNewPageId() => ++_nextId;
            public bool AddOrUpdate(in long key, IBPlusTreeNode value)
            {
                _pages[key] = value;
                return false;
            }
            public void Delete(in long key)
            {
                if (_pages.Remove(key, out var value)) value.Return();
            }
            public Task WaitForNotFullAsync() => Task.CompletedTask;
            public ValueTask Commit() => ValueTask.CompletedTask;
            public ValueTask Reset(bool clearMetadata) => throw new NotSupportedException();
            public ValueTask<bool> PrepareClearAsync() => throw new NotSupportedException();
            public bool IsStored(long pageId) => throw new NotSupportedException();
            public ValueTask ClearAsync(List<long>? storedPages) => throw new NotSupportedException();
            public int BPlusTreePageSize => 8;
            public int BPlusTreePageSizeBytes => Metadata!.PageSizeBytes;
            public long CacheMisses => 0;
            public int MaxHeldPages => int.MaxValue;
            public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value)
            {
                value = null;
                return false;
            }
            public Task InitializeSerializerAsync() => Task.CompletedTask;
            public void Dispose()
            {
                foreach (var page in _pages.Values) page.Return();
                _pages.Clear();
            }
        }
    }
}
