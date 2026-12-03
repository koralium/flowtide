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

using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    // Null references of own stores, plans by hand
    public class UnionOwnStoreNullReferenceTests
    {
        private static void Off(FlowtideBuilder builder)
        {
            // The plan runs as built, nothing is placed
            builder.SetLateMaterialization(LateMaterializationMode.Off);
        }

        private static StoreDataColumnsRelation Own(Relation input, string name, params int[] stored)
        {
            return new StoreDataColumnsRelation() { Input = input, RowStore = new RowStoreDefinition() { Name = name, StoredColumns = stored.ToList() } };
        }

        private static SetRelation Union(Relation first, Relation second)
        {
            return new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [first, second] };
        }

        // b's key and number, nulls for the rest
        private static ProjectRelation Padded(int nulls, params int[] emit)
        {
            var expressions = new List<Expression>();
            for (int i = 0; i < nulls; i++)
            {
                expressions.Add(new NullLiteral());
            }
            return new ProjectRelation() { Input = Read("b", false), Expressions = expressions, Emit = emit.ToList() };
        }

        private static Relation PlainUnion()
        {
            return Union(Read("a", false), Padded(2, 0, 1, 4, 5));
        }

        // s2 behind the union keeps s1's reference
        private static Plan StoreBehindTheUnion(bool stored)
        {
            if (!stored)
            {
                return Write(PlainUnion(), 4);
            }
            var union = Union(Own(Read("a", false), "s1", 2, 3), Padded(1, 0, 1, 4));
            var s2 = Own(union, "s2", 1, 2);
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = s2,
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 1, StoreName = "s2", Columns = [0, 1] },
                    // Null for b's rows
                    new RowStoreFetch() { ReferenceColumn = 3, StoreName = "s1", Columns = [0, 1] }
                ],
                Emit = [0, 2, 4, 5]
            }, 4);
        }

        // s2 over s1, b's rows null for s2
        private static Plan NullOuterReference(bool stored)
        {
            if (!stored)
            {
                return Write(Union(Read("a", false), Padded(3, 0, 4, 5, 6)), 4);
            }
            var s2 = Own(Own(Read("a", false), "s1", 2, 3), "s2", 1, 2);
            var union = Union(s2, Padded(1, 0, 4));
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = union,
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 1, StoreName = "s2", Columns = [0, 1] },
                    new RowStoreFetch() { ReferenceColumn = 3, StoreName = "s1", Columns = [0, 1] }
                ],
                Emit = [0, 2, 4, 5]
            }, 4);
        }

        // s2 keeps only n, b's rows share a null
        private static Plan SharedNullReference(bool stored)
        {
            if (!stored)
            {
                return Write(new ProjectRelation() { Input = PlainUnion(), Expressions = [], Emit = [1, 2, 3] }, 3);
            }
            var union = Union(Own(Read("a", false), "s1", 2, 3), Padded(1, 0, 1, 4));
            var s2 = Own(new ProjectRelation() { Input = union, Expressions = [], Emit = [1, 2] }, "s2", 1);
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = s2,
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 1, StoreName = "s2", Columns = [0] },
                    new RowStoreFetch() { ReferenceColumn = 2, StoreName = "s1", Columns = [0, 1] }
                ],
                Emit = [0, 3, 4]
            }, 3);
        }

        private static DifferentialTable[] Tables()
        {
            return
            [
                Table("a", Row(1, 1, "a1", "an1"), Row(2, 2, "a2", null), Row(3, 0, null, "an3"), Row(4, 1, "a4", "an4")),
                Table("b", Row(101, 1, "b101", "bn101"), Row(102, 1, "b102", null), Row(103, 2, "b103", "bn103"), Row(104, 1, "b104", "bn104"))
            ];
        }

        private static async Task Same(DifferentialPair pair)
        {
            await pair.SettleBoth();
            pair.AssertNoFailures();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.NotEmpty(pair.Hosted.Result());
            if (pair.Plain.Destination == null)
            {
                Assert.Empty(pair.Plain.Negative());
                Assert.Empty(pair.Hosted.Negative());
            }
        }

        // Changes, deletes, a restart, nulls stored again
        private static async Task Run(DifferentialPair pair)
        {
            await pair.StartAsync();
            await Same(pair);

            pair.Change(tables =>
            {
                tables["a"].Upsert(Row(1, 1, "a1b", "x"), Row(5, 2, null, null));
                tables["a"].Delete(3);
                tables["b"].Delete(101);
                tables["b"].Upsert(Row(105, 2, "b105", null), Row(103, 1, "b103", "bn103"));
            });
            await Same(pair);

            await pair.RestartAsync();
            pair.Change(tables =>
            {
                // Every b row of n 1 goes
                tables["b"].Delete(102, 104, 103);
                tables["a"].Upsert(Row(2, 1, "a2b", "y"));
                tables["a"].Delete(4);
                tables["b"].Upsert(Row(106, 0, "b106", "bn106"));
            });
            await Same(pair);

            pair.Change(tables =>
            {
                tables["b"].Upsert(Row(107, 1, null, null));
                tables["a"].Upsert(Row(6, 1, null, null));
            });
            await Same(pair);
        }

        private static DifferentialPair Pair(Func<bool, Plan> plan, bool sinkFetches)
        {
            return sinkFetches
                ? new DifferentialPair(plan, Tables, () => new DifferentialDestination(), Off)
                : new DifferentialPair(plan, Tables, Off);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AStoreBehindTheUnionKeepsNullAndRealReferencesOfAnotherStore(bool sinkFetches)
        {
            await using var pair = Pair(StoreBehindTheUnion, sinkFetches);
            await Run(pair);
            Assert.Equal(2, Count(pair.Hosted, "Store data columns"));
            Assert.Equal(sinkFetches ? 0 : 1, Count(pair.Hosted, "Fetch required columns"));
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ANullOuterReferenceReadsNullThroughTheInnerStore(bool sinkFetches)
        {
            await using var pair = Pair(NullOuterReference, sinkFetches);
            await Run(pair);
            Assert.Equal(2, Count(pair.Hosted, "Store data columns"));
            Assert.Equal(sinkFetches ? 0 : 1, Count(pair.Hosted, "Fetch required columns"));
        }

        [Fact]
        public async Task RowsSharingANullReferenceAreCountedAndFreedTogether()
        {
            await using var pair = Pair(SharedNullReference, false);
            await Run(pair);
            Assert.Equal(2, Count(pair.Hosted, "Store data columns"));
        }

        // A held upload while both stores replace rows
        [Theory]
        [InlineData(ExecutionMode.OnWatermark)]
        [InlineData(ExecutionMode.Hybrid)]
        public async Task AHeldUploadBehindTheUnionStillReadsReplacedRowsOfBothStores(ExecutionMode mode)
        {
            await using var pair = new DifferentialPair(NullOuterReference, Tables, () => new DifferentialDestination() { Mode = mode, Background = true }, Off);
            await pair.StartAsync();
            await Same(pair);

            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int entered = 0;
            foreach (var stream in new[] { pair.Hosted, pair.Plain })
            {
                stream.Destination!.ReadEntered = () => Interlocked.Increment(ref entered);
                stream.Destination.ReadGate = () => release.Task;
            }
            try
            {
                pair.Change(tables => tables["a"].Upsert(Row(1, 1, "a1b", "x")));
                await Until(pair, () => Volatile.Read(ref entered) >= 2);

                // Both stores retire the rows it holds
                pair.Change(tables => tables["a"].Upsert(Row(1, 1, "a1c", null)));
                pair.Change(tables => tables["b"].Delete(101));
                pair.Change(tables => tables["a"].Delete(2));
                await Until(pair, () => Taken(pair.Hosted) && Taken(pair.Plain));
            }
            finally
            {
                foreach (var stream in new[] { pair.Hosted, pair.Plain })
                {
                    stream.Destination!.ReadGate = null;
                }
                release.TrySetResult();
            }
            await Same(pair);
            Assert.Contains(pair.Hosted.Destination!.Operations, x => x.Contains("1|1|a1b|x"));
            Assert.Contains(pair.Plain.Destination!.Operations, x => x.Contains("1|1|a1b|x"));

            await pair.RestartAsync();
            pair.Change(tables => tables["a"].Delete(1));
            pair.Change(tables => tables["b"].Upsert(Row(108, 1, "b108", null)));
            await Same(pair);
        }

        private static bool Taken(DifferentialStream stream)
        {
            return stream.Tables.Values.All(x => Volatile.Read(ref x.Sent) == Volatile.Read(ref x.Enqueued));
        }

        private static async Task Until(DifferentialPair pair, Func<bool> reached)
        {
            var until = DateTime.UtcNow.AddSeconds(30);
            while (!reached())
            {
                Assert.True(DateTime.UtcNow < until, "Not reached in time.");
                await pair.Hosted.TriggerAsync();
                await pair.Plain.TriggerAsync();
                await Task.Delay(10);
            }
        }
    }
}
