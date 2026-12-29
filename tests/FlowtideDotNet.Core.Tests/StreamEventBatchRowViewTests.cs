// Licensed under the Apache License, Version 2.0.

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Expressions;

namespace FlowtideDotNet.Core.Tests
{
    public class StreamEventBatchRowViewTests
    {
        [Fact]
        public async Task ConcurrentReadersShareTheConvertedRowView()
        {
            using var firstRead = new ManualResetEventSlim();
            using var secondRead = new ManualResetEventSlim();
            using var releaseFirst = new ManualResetEventSlim();
            using var secondStarted = new ManualResetEventSlim();
            var column = new BlockingColumn(firstRead, secondRead, releaseFirst);
            var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance);
            weights.Add(1);
            iterations.Add(0);
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData([column])));
            batch.Rent(2);

            var first = Task.Factory.StartNew(() => batch.Events,
                CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            Task<IReadOnlyList<RowEvent>>? second = null;
            try
            {
                Assert.True(firstRead.Wait(TimeSpan.FromSeconds(10)));
                second = Task.Factory.StartNew(() =>
                {
                    secondStarted.Set();
                    return batch.Events;
                }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
                Assert.True(secondStarted.Wait(TimeSpan.FromSeconds(10)));
                // A synchronized reader waits for the first conversion.
                secondRead.Wait(TimeSpan.FromSeconds(1));
            }
            finally
            {
                releaseFirst.Set();
                try
                {
                    if (second != null)
                    {
                        await Task.WhenAll(first, second);
                    }
                    else
                    {
                        await first;
                    }
                }
                finally
                {
                    batch.Return();
                    batch.Return();
                }
            }

            Assert.Equal(1, column.ReadCount);
        }

        private sealed class BlockingColumn : Column, IColumn
        {
            private readonly ManualResetEventSlim _firstRead;
            private readonly ManualResetEventSlim _secondRead;
            private readonly ManualResetEventSlim _releaseFirst;
            private int _readCount;

            public BlockingColumn(ManualResetEventSlim firstRead, ManualResetEventSlim secondRead, ManualResetEventSlim releaseFirst)
            {
                _firstRead = firstRead;
                _secondRead = secondRead;
                _releaseFirst = releaseFirst;
            }

            public int ReadCount => Volatile.Read(ref _readCount);

            IDataValue IColumn.GetValueAt(in int index, in ReferenceSegment? child)
            {
                if (Interlocked.Increment(ref _readCount) == 1)
                {
                    _firstRead.Set();
                    if (!_releaseFirst.Wait(TimeSpan.FromSeconds(10)))
                    {
                        throw new TimeoutException("The first conversion was not released.");
                    }
                }
                else
                {
                    _secondRead.Set();
                }
                return new Int64Value(42);
            }

            // This probe owns no column buffers or pooled object.
            void IColumn.Rent(int count) { }
            void IColumn.Return() { }
            protected override void Dispose(bool disposing) { }
        }
    }
}
