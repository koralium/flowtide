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
using FlowtideDotNet.Storage.Tree.Internal;
using System.Diagnostics;

namespace FlowtideDotNet.Core.Tests.Operators
{
    [CollectionDefinition(nameof(BEpsilonConcurrentRoutingRaceCollection), DisableParallelization = true)]
    public class BEpsilonConcurrentRoutingRaceCollection
    {
    }

    [Collection(nameof(BEpsilonConcurrentRoutingRaceCollection))]
    public class BEpsilonConcurrentRoutingRaceTests
    {
        private const int NodeKeyCount = 1000;
        private const int ProbeRows = 64;

        private static EventBatchData StringBatch(IMemoryAllocator alloc, IEnumerable<string> values)
        {
            var col = Column.Create(alloc);
            foreach (var v in values)
            {
                col.Add(new StringValue(v));
            }
            return new EventBatchData(new IColumn[] { col });
        }

        private static void Route(
            IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer> comparer,
            EventBatchData probe,
            int[] sorted,
            ColumnKeyStorageContainer nodeKeys,
            int[] lower,
            int[] upper,
            int[] lookup)
        {
            var rep = new ColumnRowReference { referenceBatch = probe, RowIndex = 0 };
            comparer.FindBoundriesForSingleBatch(in rep, sorted, in nodeKeys, lower, upper, lookup);
        }

        // Foreground root-flush routing and the Stage-2 cascade both hold the upper READ lock at once and
        // route through the same comparer's lazily created routing ColumnBoundarySearch (shared scratch).
        [Fact]
        public void TwoConcurrentRoutersOnOneComparer_ReturnSameBoundariesAsSingleThreaded()
        {
            var alloc = GlobalMemoryManager.Instance;
            var nodeBatch = StringBatch(alloc, Enumerable.Range(0, NodeKeyCount).Select(i => $"k{i:D4}"));
            var nodeKeys = new ColumnKeyStorageContainer(1, nodeBatch, NodeKeyCount);
            var probeA = StringBatch(alloc, Enumerable.Range(0, ProbeRows).Select(i => $"k{i * 3:D4}x"));
            var probeB = StringBatch(alloc, Enumerable.Range(0, ProbeRows).Select(i => $"k{800 + i * 3:D4}x"));
            int[] sorted = Enumerable.Range(0, ProbeRows).ToArray();

            try
            {
                int[] expectedA = new int[ProbeRows];
                int[] expectedB = new int[ProbeRows];
                Route(new MergeJoinInsertComparer(new List<int> { 0 }, 1), probeA, sorted, nodeKeys, expectedA, new int[ProbeRows], new int[ProbeRows]);
                Route(new MergeJoinInsertComparer(new List<int> { 0 }, 1), probeB, sorted, nodeKeys, expectedB, new int[ProbeRows], new int[ProbeRows]);
                Assert.NotEqual(expectedA, expectedB);

                IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer> shared = new MergeJoinInsertComparer(new List<int> { 0 }, 1);
                Assert.True(shared.SupportsConcurrentRouting);

                long mismatches = 0;
                long iterations = 0;
                Exception? routerFault = null;
                using var start = new Barrier(2);
                var stopAt = Stopwatch.GetTimestamp() + Stopwatch.Frequency * 3;

                void RouterLoop(EventBatchData probe, int[] expected)
                {
                    var lower = new int[ProbeRows];
                    var upper = new int[ProbeRows];
                    var lookup = new int[ProbeRows];
                    try
                    {
                        start.SignalAndWait();
                        while (Stopwatch.GetTimestamp() < stopAt && Volatile.Read(ref mismatches) == 0)
                        {
                            Route(shared, probe, sorted, nodeKeys, lower, upper, lookup);
                            Interlocked.Increment(ref iterations);
                            if (!lower.AsSpan().SequenceEqual(expected))
                            {
                                Interlocked.Increment(ref mismatches);
                            }
                        }
                    }
                    catch (Exception ex)
                    {
                        Interlocked.CompareExchange(ref routerFault, ex, null);
                    }
                }

                var foreground = new Thread(() => RouterLoop(probeA, expectedA));
                var cascade = new Thread(() => RouterLoop(probeB, expectedB));
                foreground.Start();
                cascade.Start();
                Assert.True(foreground.Join(TimeSpan.FromSeconds(30)));
                Assert.True(cascade.Join(TimeSpan.FromSeconds(30)));

                Assert.Null(routerFault);
                Assert.True(Volatile.Read(ref iterations) > 0);
                Assert.Equal(0, Volatile.Read(ref mismatches));
            }
            finally
            {
                probeA.Dispose();
                probeB.Dispose();
                nodeKeys.Dispose();
            }
        }
    }
}
