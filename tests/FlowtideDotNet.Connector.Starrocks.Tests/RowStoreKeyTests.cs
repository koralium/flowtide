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

using FlowtideDotNet.Connector.StarRocks.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using NSubstitute;

namespace FlowtideDotNet.Connector.StarRocks.Tests
{
    public class RowStoreKeyTests
    {
        private static WriteRelation Write(params string[] columns)
        {
            return new WriteRelation()
            {
                Input = new ReadRelation() { NamedTable = new NamedTable() { Names = ["t"] }, BaseSchema = new NamedStruct() { Names = columns.ToList() } },
                NamedObject = new NamedTable() { Names = ["db", "table"] },
                TableSchema = new NamedStruct() { Names = columns.ToList() }
            };
        }

        private static StarRocksSinkFactory Factory(IStarrocksClient client)
        {
            return new StarRocksSinkFactory(new StarRocksSinkOptions()
            {
                HttpUrl = "http://",
                Credentials = () => new StarRocksUsernamePassword("root", ""),
                ClientFactory = new StarRocksMockClientFactory(client),
                ResiliencePipeline = Polly.ResiliencePipeline.Empty
            });
        }

        [Fact]
        public void TheSinkLooksItsKeysUpOnceAndSaysWhereTheyAre()
        {
            var client = Substitute.For<IStarrocksClient>();
            client.GetTableInfo(default!).ReturnsForAnyArgs(Task.FromResult(new TableInfo() { ColumnNames = ["a", "b", "c"], PrimaryKeys = ["C", "a"] }));
            var factory = Factory(client);

            Assert.Equal([2, 0], factory.GetRowStoreFetchKeyColumns(Write("a", "b", "c")));
            Assert.Equal([2, 0], factory.GetRowStoreFetchKeyColumns(Write("a", "b", "c")));
            client.ReceivedWithAnyArgs(1).GetTableInfo(default!);
        }

        [Fact]
        public void ASinkThatCannotLookItsKeysUpFailsAndAsksAgain()
        {
            var client = Substitute.For<IStarrocksClient>();
            client.GetTableInfo(default!).ReturnsForAnyArgs<Task<TableInfo>>(_ => throw new HttpRequestException("no server"));

            var factory = Factory(client);

            Assert.Throws<RowStoreKeyLookupException>(() => factory.GetRowStoreFetchKeyColumns(Write("a", "b")));
            Assert.Throws<RowStoreKeyLookupException>(() => factory.GetRowStoreFetchKeyColumns(Write("a", "b")));
            client.ReceivedWithAnyArgs(2).GetTableInfo(default!);
        }

        [Fact]
        public void ALookupThatFailsLaterFailsToo()
        {
            var client = Substitute.For<IStarrocksClient>();
            client.GetTableInfo(default!).ReturnsForAnyArgs<Task<TableInfo>>(async _ =>
            {
                await Task.Yield();
                throw new HttpRequestException("no server");
            });

            Assert.Throws<RowStoreKeyLookupException>(() => Factory(client).GetRowStoreFetchKeyColumns(Write("a", "b")));
        }

        [Fact]
        public void TwoQuestionsAtOnceShareOneLookup()
        {
            var gate = new TaskCompletionSource<TableInfo>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var asked = new SemaphoreSlim(0);
            var client = Substitute.For<IStarrocksClient>();
            client.GetTableInfo(default!).ReturnsForAnyArgs(_ =>
            {
                asked.Release();
                return gate.Task;
            });
            var factory = Factory(client);
            var answers = new IReadOnlyList<int>?[2];
            var callers = new[]
            {
                new Thread(() => answers[0] = factory.GetRowStoreFetchKeyColumns(Write("a", "b"))),
                new Thread(() => answers[1] = factory.GetRowStoreFetchKeyColumns(Write("a", "b")))
            };
            try
            {
                callers[0].Start();
                Assert.True(asked.Wait(TimeSpan.FromSeconds(10)));
                callers[1].Start();
                Assert.True(SpinWait.SpinUntil(() => callers[1].ThreadState.HasFlag(ThreadState.WaitSleepJoin), TimeSpan.FromSeconds(10)));
                Assert.Equal(0, asked.CurrentCount);
            }
            finally
            {
                gate.TrySetResult(new TableInfo() { ColumnNames = ["a", "b"], PrimaryKeys = ["b"] });
                foreach (var caller in callers)
                {
                    if (caller.IsAlive)
                    {
                        caller.Join(TimeSpan.FromSeconds(10));
                    }
                }
            }

            Assert.Equal([1], answers[0]);
            Assert.Equal([1], answers[1]);
            client.ReceivedWithAnyArgs(1).GetTableInfo(default!);
        }

        [Fact]
        public void AKeyThatIsNotWrittenDeclaresNone()
        {
            var client = Substitute.For<IStarrocksClient>();
            client.GetTableInfo(default!).ReturnsForAnyArgs(Task.FromResult(new TableInfo() { ColumnNames = ["a", "b"], PrimaryKeys = ["id"] }));

            Assert.Null(Factory(client).GetRowStoreFetchKeyColumns(Write("a", "b")));
        }
    }
}
