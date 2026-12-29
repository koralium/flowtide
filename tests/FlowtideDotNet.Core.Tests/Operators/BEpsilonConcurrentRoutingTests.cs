using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Expressions;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public class BEpsilonConcurrentRoutingTests
    {
        private sealed class GatedInputColumn : Column, IColumn
        {
            internal readonly TaskCompletionSource ValueWritten = new(TaskCreationOptions.RunContinuationsAsynchronously);
            internal readonly ManualResetEventSlim Continue = new();
            internal bool Armed;

            internal GatedInputColumn() : base(GlobalMemoryManager.Instance) { }

            void IColumn.GetValueAt(in int index, in DataValueContainer dataValueContainer, in ReferenceSegment? child)
            {
                base.GetValueAt(in index, in dataValueContainer, in child);
                if (Armed)
                {
                    ValueWritten.TrySetResult();
                    Assert.True(Continue.Wait(TimeSpan.FromSeconds(10)));
                }
            }
        }

        private static int Route(
            IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer> comparer,
            EventBatchData input,
            ColumnKeyStorageContainer keys)
        {
            int[] lower = new int[1];
            int[] upper = new int[1];
            int[] scratch = new int[1];
            var rep = new ColumnRowReference { referenceBatch = input, RowIndex = 0 };
            comparer.FindBoundriesForSingleBatch(in rep, new int[] { 0 }, in keys, lower, upper, scratch);
            return lower[0];
        }

        [Fact]
        public async Task BEpsilon_ForegroundAndCascadeRoutingMustNotShareMutableScratch()
        {
            var alloc = GlobalMemoryManager.Instance;
            var treeColumn = new Column(alloc);
            treeColumn.Add(new StringValue("a"));
            treeColumn.Add(new StringValue("z"));
            using var keys = new ColumnKeyStorageContainer(1, new EventBatchData(new IColumn[] { treeColumn }), 2);
            var firstColumn = new GatedInputColumn();
            firstColumn.Add(new StringValue("a"));
            using var firstInput = new EventBatchData(new IColumn[] { firstColumn });
            var secondColumn = new Column(alloc);
            secondColumn.Add(new StringValue("z"));
            using var secondInput = new EventBatchData(new IColumn[] { secondColumn });
            var comparer = (IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer>)new MergeJoinInsertComparer(new List<int> { 0 }, 1);
            Assert.True(comparer.SupportsConcurrentRouting);

            // Initialize the routing search before the two reader paths enter it concurrently.
            Assert.Equal(0, Route(comparer, firstInput, keys));
            firstColumn.Armed = true;
            var upper = new BEpsilonUpperLevelLock();
            var firstRoute = Task.Run(async () =>
            {
                await upper.EnterReadAsync();
                try { return Route(comparer, firstInput, keys); }
                finally { upper.ExitRead(); }
            });
            try
            {
                await firstColumn.ValueWritten.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await upper.EnterReadAsync();
                try { Assert.Equal(1, Route(comparer, secondInput, keys)); }
                finally { upper.ExitRead(); }
            }
            finally
            {
                firstColumn.Continue.Set();
            }
            Assert.Equal(0, await firstRoute.WaitAsync(TimeSpan.FromSeconds(10)));
        }
    }
}
