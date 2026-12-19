using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal class BPlusTreeBackwardIterator<K, V, TKeyContainer, TValueContainer> : IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer>
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        internal class Enumerator : IAsyncEnumerator<IBPlusTreePageIterator<K, V, TKeyContainer, TValueContainer>>
        {
            private readonly BPlusTree<K, V, TKeyContainer, TValueContainer> tree;
            internal LeafNode<K, V, TKeyContainer, TValueContainer>? leafNode;
            private int index;
            private bool started;
            private BackwardsBPlusTreePageIterator<K, V, TKeyContainer, TValueContainer> pageIterator;

            public Enumerator(in BPlusTree<K, V, TKeyContainer, TValueContainer> tree)
            {
                this.tree = tree;
                pageIterator = new BackwardsBPlusTreePageIterator<K, V, TKeyContainer, TValueContainer>(tree);
            }

            public void Reset(LeafNode<K, V, TKeyContainer, TValueContainer>? leafNode, int index)
            {
                if (this.leafNode != null)
                {
                    this.leafNode.Return();
                }
                this.leafNode = leafNode;
                this.index = index;
                this.started = false;
                pageIterator.Reset(leafNode, index);
            }

            public IBPlusTreePageIterator<K, V, TKeyContainer, TValueContainer> Current => pageIterator;

            public ValueTask DisposeAsync()
            {
                return ValueTask.CompletedTask;
            }

            public ValueTask<bool> MoveNextAsync()
            {
                if (leafNode == null)
                {
                    pageIterator.Reset(null, index);
                    return ValueTask.FromResult(false);
                }
                if (!started)
                {
                    started = true;
                    pageIterator.Reset(leafNode, index);
                    return ValueTask.FromResult(true);
                }
                if (leafNode.previous == 0)
                {
                    pageIterator.Reset(null, index);
                    return ValueTask.FromResult(false);
                }
                var getNextPageTask = tree.m_stateClient.GetValue(leafNode.previous);

                if (!getNextPageTask.IsCompleted)
                {
                    return MoveNextAsync_Slow(getNextPageTask);
                }
                // Read first: a failed fetch leaves the old leaf held
                var nextPage = (getNextPageTask.Result as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
                leafNode.Return();
                leafNode = nextPage;
                index = leafNode.keys.Count - 1;
                pageIterator.Reset(leafNode, index);
                return ValueTask.FromResult(true);
            }

            private async ValueTask<bool> MoveNextAsync_Slow(ValueTask<IBPlusTreeNode?> getPageTask)
            {
                var page = await getPageTask;
                leafNode!.Return();
                leafNode = (page as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
                index = leafNode.keys.Count - 1;
                pageIterator.Reset(leafNode, index);
                return true;
            }
        }

        private LeafNode<K, V, TKeyContainer, TValueContainer>? leafNode;
        private readonly BPlusTree<K, V, TKeyContainer, TValueContainer> tree;
        private int index;
        private readonly Enumerator enumerator;

        public BPlusTreeBackwardIterator(BPlusTree<K, V, TKeyContainer, TValueContainer> tree)
        {
            this.tree = tree;
            enumerator = new Enumerator(tree);
        }

        public IAsyncEnumerator<IBPlusTreePageIterator<K, V, TKeyContainer, TValueContainer>> GetAsyncEnumerator(CancellationToken cancellationToken = default)
        {
            return enumerator;
        }

        public ValueTask Seek(in K key, in IBplusTreeComparer<K, TKeyContainer>? searchComparer = null)
        {
            if (searchComparer != null && !ReferenceEquals(searchComparer, tree.m_keyComparer))
            {
                // Only the full key is searched backwards
                throw new NotSupportedException("A backward seek uses the tree's own comparer.");
            }
            if (enumerator.leafNode != null)
            {
                // Return previous rented node
                enumerator.leafNode.Return();
                enumerator.leafNode = null;
            }
            leafNode = null;
            var comparer = searchComparer == null ? tree.m_keyComparer : searchComparer;
            var searchTask = tree.SearchRoot(key, comparer);
            if (!searchTask.IsCompleted)
            {
                return Seek_Slow(searchTask, key, comparer);
            }
            leafNode = searchTask.Result;
            return AfterSeekTask(key, comparer);
        }

        private async ValueTask Seek_Slow(ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> task, K key, IBplusTreeComparer<K, TKeyContainer> searchComparer)
        {
            leafNode = await task;
            await AfterSeekTask(key, searchComparer);
        }

        private ValueTask AfterSeekTask(in K key, IBplusTreeComparer<K, TKeyContainer> searchComparer)
        {
            Debug.Assert(leafNode != null);
            int i;
            try
            {
                i = searchComparer.FindIndex(key, leafNode.keys);
            }
            catch
            {
                // Nothing else holds the leaf yet
                leafNode.Return();
                leafNode = null;
                throw;
            }
            if (i < 0)
            {
                // A missing key starts at the row below it
                i = ~i - 1;
            }
            if (i < 0)
            {
                // That row is in an earlier leaf
                return StartInAnEarlierLeaf();
            }
            if (i >= leafNode.keys.Count)
            {
                i = leafNode.keys.Count - 1;
            }
            index = i;
            enumerator.Reset(leafNode, index);
            return ValueTask.CompletedTask;
        }

        // The last row of the nearest earlier leaf with rows
        private ValueTask StartInAnEarlierLeaf()
        {
            Debug.Assert(leafNode != null);
            while (true)
            {
                long previous = leafNode.previous;
                leafNode.Return();
                leafNode = null;
                if (previous == 0)
                {
                    // Nothing is at or below the key
                    index = 0;
                    enumerator.Reset(null, index);
                    return ValueTask.CompletedTask;
                }
                var fetch = tree.m_stateClient.GetValue(previous);
                if (!fetch.IsCompletedSuccessfully)
                {
                    return StartInAnEarlierLeaf_Slow(fetch);
                }
                leafNode = (LeafNode<K, V, TKeyContainer, TValueContainer>)fetch.Result!;
                if (leafNode.keys.Count > 0)
                {
                    index = leafNode.keys.Count - 1;
                    enumerator.Reset(leafNode, index);
                    return ValueTask.CompletedTask;
                }
            }
        }

        private async ValueTask StartInAnEarlierLeaf_Slow(ValueTask<IBPlusTreeNode?> fetch)
        {
            leafNode = (LeafNode<K, V, TKeyContainer, TValueContainer>)(await fetch)!;
            if (leafNode.keys.Count > 0)
            {
                index = leafNode.keys.Count - 1;
                enumerator.Reset(leafNode, index);
                return;
            }
            await StartInAnEarlierLeaf();
        }

        public async ValueTask SeekFirst()
        {
            leafNode = await tree.LeftLeaf();
            index = 0;
            if (leafNode.keys.Count == 0)
            {
                // An empty tree has no first row
                leafNode.Return();
                leafNode = null;
            }
            enumerator.Reset(leafNode, index);
        }

        public void Dispose()
        {
            if (enumerator.leafNode != null)
            {
                enumerator.leafNode.Return();
                enumerator.leafNode = null;
            }
            // A disposed iterator has no seek result to clone
            leafNode = null;
        }

        public void Reset()
        {
            if (enumerator.leafNode != null)
            {
                enumerator.leafNode.Return();
                enumerator.leafNode = null;
            }
            enumerator.Reset(default, 0);
            leafNode = null;
        }

        public void CloneSeekResultTo(IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer> other)
        {
            if (other is BPlusTreeBackwardIterator<K, V, TKeyContainer, TValueContainer> otherIterator)
            {
                // The seek's leaf, held with a rent of the clone's own
                if (this.leafNode != null && !this.leafNode.TryRent())
                {
                    throw new InvalidOperationException("Cannot rent leaf node");
                }
                otherIterator.leafNode = this.leafNode;
                otherIterator.index = this.index;
                otherIterator.enumerator.Reset(this.leafNode, this.index);
                return;
            }
            throw new NotImplementedException();
        }
    }
}
