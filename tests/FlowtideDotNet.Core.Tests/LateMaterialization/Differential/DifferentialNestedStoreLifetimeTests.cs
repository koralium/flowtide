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

using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    [CollectionDefinition("CheckpointCommitHook", DisableParallelization = true)]
    public class CheckpointCommitHookCollection
    {
    }

    // Uses a process-wide checkpoint hook
    [Collection("CheckpointCommitHook")]
    public class DifferentialNestedStoreLifetimeTests
    {
        // l joined to r, a place by hand behind the join
        private static Plan TwoTablesBehindAPlace()
        {
            var join = new MergeJoinRelation()
            {
                Left = Read("l", false),
                Right = Read("r", false),
                Type = JoinType.Inner,
                LeftKeys = [Field(1)],
                RightKeys = [Field(4)]
            };
            return Write(new StoreDataColumnsRelation() { Input = join }, 8);
        }

        private static DifferentialTable[] Tables()
        {
            return
            [
                Table("l", Row(1, 10, "l1", "a"), Row(2, 10, "l2", "b"), Row(3, 20, "l3", null)),
                Table("r", Row(10, 1, "r10", "x"), Row(20, 2, "r20", "y"))
            ];
        }

        private static DifferentialPair Pair(ExecutionMode mode, bool background)
        {
            return DifferentialPair.Planned(TwoTablesBehindAPlace, Tables, destination: () => new DifferentialDestination() { Mode = mode, Background = background }, mode: LateMaterializationMode.Auto);
        }

        [Theory]
        [InlineData(ExecutionMode.OnWatermark)]
        [InlineData(ExecutionMode.Hybrid)]
        public async Task AnUploadHeldBeforeItReadsStillFindsItsNestedRowsAfterTheyWereReplaced(ExecutionMode mode)
        {
            await using var pair = Pair(mode, true);
            await pair.StartAsync();
            await pair.Expect("1|10|l1|a|10|1|r10|x", "2|10|l2|b|10|1|r10|x", "3|20|l3|null|20|2|r20|y");
            Assert.Equal(1, Count(pair.Hosted, "Store data columns"));
            Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));

            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int entered = 0;
            foreach (var stream in new[] { pair.Hosted, pair.Plain })
            {
                stream.Destination!.ReadEntered = () => Interlocked.Increment(ref entered);
                stream.Destination.ReadGate = () => release.Task;
            }
            try
            {
                // r's new texts are a new inner row
                pair.Change(tables => tables["r"].Upsert(Row(10, 1, "r10b", "x2")));
                await Until(pair, () => Volatile.Read(ref entered) >= 2);

                // Held with nothing read: more inner rows are replaced
                pair.Change(tables => tables["r"].Upsert(Row(10, 1, "r10c", null), Row(20, 2, "r20b", "y")));
                pair.Change(tables => tables["l"].Delete(2));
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
            await pair.Expect("1|10|l1|a|10|1|r10c|null", "3|20|l3|null|20|2|r20b|y");
            // The held upload read the rows it was sent
            Assert.Contains(pair.Hosted.Destination!.Operations, x => x.Contains("1|10|l1|a|10|1|r10b|x2"));
            Assert.Contains(pair.Plain.Destination!.Operations, x => x.Contains("1|10|l1|a|10|1|r10b|x2"));

            await pair.RestartAsync();
            pair.Change(tables => tables["l"].Delete(1));
            pair.Change(tables => tables["l"].Upsert(Row(4, 10, "l4", "d")));
            await pair.Expect("3|20|l3|null|20|2|r20b|y", "4|10|l4|d|10|1|r10c|null");
        }

        // Every change of the stream's tables was handed out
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

        [Fact]
        public async Task ACheckpointThatFailsAfterInnerRowsWereReplacedIsRunAgainWithTheSameRows()
        {
            await using var pair = Pair(ExecutionMode.OnCheckpoint, false);
            await pair.StartAsync();
            await pair.Expect("1|10|l1|a|10|1|r10|x", "2|10|l2|b|10|1|r10|x", "3|20|l3|null|20|2|r20|y");
            Assert.Equal(1, Count(pair.Hosted, "Store data columns"));

            var hosted = pair.Hosted;
            var changed = hosted.Tables["r"];
            int before = Volatile.Read(ref changed.Sent);
            int failed = 0;
            StreamContext.CheckpointCommitHookForTests = (name, version) =>
            {
                // The first save that holds r's change fails
                bool holds = Volatile.Read(ref changed.Sent) > before && Volatile.Read(ref changed.Barriers) > Volatile.Read(ref changed.TakenAt);
                if (name == hosted.Name && holds && Interlocked.Exchange(ref failed, 1) == 0)
                {
                    throw new InvalidOperationException("The save is failed by the test.");
                }
                return Task.CompletedTask;
            };
            // Upserts only: the harness cannot send a delete again
            void Changes()
            {
                pair.Change(tables => tables["r"].Upsert(Row(10, 1, "r10b", "x2")));
                pair.Change(tables => tables["l"].Upsert(Row(2, 20, "l2", "b")));
            }
            try
            {
                Changes();
                await Until(pair, () => !hosted.Failures.IsEmpty);
                Assert.Equal(1, Volatile.Read(ref failed));
                Assert.All(hosted.Failures, x => Assert.Contains("failed by the test", x!.ToString()));
                hosted.Failures.Clear();
                int saved = hosted.Completed;
                // A real source reads its changes again, this cannot
                Changes();
                await Rows(pair, "1|10|l1|a|10|1|r10b|x2", "2|20|l2|b|20|2|r20|y", "3|20|l3|null|20|2|r20|y");
                // A save after the failed one completes
                await Until(pair, () => hosted.Completed > saved);
            }
            finally
            {
                StreamContext.CheckpointCommitHookForTests = null;
            }

            pair.Change(tables => tables["r"].Upsert(Row(20, 2, "r20b", "y2")));
            pair.Change(tables => tables["l"].Upsert(Row(5, 10, "l5", null)));
            pair.Change(tables => tables["l"].Delete(3));
            await Rows(pair, "1|10|l1|a|10|1|r10b|x2", "2|20|l2|b|20|2|r20b|y2", "5|10|l5|null|10|1|r10b|x2");
            Assert.True(hosted.Failures.IsEmpty, string.Join("; ", hosted.Failures));

            // What was saved after the failure is what a restart reads
            int hostedSaves = hosted.Completed;
            int plainSaves = pair.Plain.Completed;
            pair.Change(tables => tables["l"].Upsert(Row(6, 20, "l6", "f")));
            await Rows(pair, "1|10|l1|a|10|1|r10b|x2", "2|20|l2|b|20|2|r20b|y2", "5|10|l5|null|10|1|r10b|x2", "6|20|l6|f|20|2|r20b|y2");
            await Until(pair, () => hosted.Completed > hostedSaves && pair.Plain.Completed > plainSaves);
            await pair.RestartAsync();
            pair.Change(tables => tables["r"].Upsert(Row(10, 1, "r10c", "x3")));
            await Rows(pair, "1|10|l1|a|10|1|r10c|x3", "2|20|l2|b|20|2|r20b|y2", "5|10|l5|null|10|1|r10c|x3", "6|20|l6|f|20|2|r20b|y2");
        }

        // Both sinks hold these rows
        private static async Task Rows(DifferentialPair pair, params string[] rows)
        {
            var expected = rows.Order(StringComparer.Ordinal).ToList();
            var until = DateTime.UtcNow.AddSeconds(60);
            while (true)
            {
                await pair.Hosted.TriggerAsync();
                await pair.Plain.TriggerAsync();
                var hosted = pair.Hosted.Destination!.Rows().Order(StringComparer.Ordinal).ToList();
                var plain = pair.Plain.Destination!.Rows().Order(StringComparer.Ordinal).ToList();
                if (hosted.SequenceEqual(expected) && plain.SequenceEqual(expected))
                {
                    return;
                }
                Assert.True(DateTime.UtcNow < until, $"hosted [{string.Join(", ", hosted)}], plain [{string.Join(", ", plain)}], expected [{string.Join(", ", expected)}]");
                await Task.Delay(20);
            }
        }
    }
}
