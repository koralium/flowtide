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

using System.Collections.Concurrent;
using FlowtideDotNet.Connector.StarRocks.Internal;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using NSubstitute;

namespace FlowtideDotNet.Connector.StarRocks.Tests;

public class StarrocksRowStoreKeyLookupContextTests
{
    private sealed class QueuedContext : SynchronizationContext
    {
        private readonly ConcurrentQueue<(SendOrPostCallback callback, object? state)> _callbacks = new();

        public TaskCompletionSource Posted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override void Post(SendOrPostCallback d, object? state)
        {
            _callbacks.Enqueue((d, state));
            Posted.TrySetResult();
        }

        public void Drain()
        {
            while (_callbacks.TryDequeue(out var work))
            {
                work.callback(work.state);
            }
        }
    }

    private static async Task<TableInfo> GetMetadataAsync()
    {
        await Task.Yield();
        return new TableInfo { ColumnNames = ["id", "payload"], PrimaryKeys = ["id"] };
    }

    [Fact]
    public async Task RowStoreLookupCompletesWithoutPumpingCallerContext()
    {
        var client = Substitute.For<IStarrocksClient>();
        client.GetTableInfo(default!).ReturnsForAnyArgs(_ => GetMetadataAsync());
        var factory = new StarRocksSinkFactory(new StarRocksSinkOptions
        {
            HttpUrl = "http://localhost",
            Credentials = () => new StarRocksUsernamePassword("root", ""),
            ClientFactory = new StarRocksMockClientFactory(client)
        });
        var read = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["source"] },
            BaseSchema = new NamedStruct { Names = ["id", "payload"] }
        };
        var write = new WriteRelation
        {
            Input = read,
            NamedObject = new NamedTable { Names = ["db", "table"] },
            TableSchema = new NamedStruct { Names = ["id", "payload"] }
        };
        var context = new QueuedContext();
        var complete = new TaskCompletionSource<IReadOnlyList<int>?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var caller = new Thread(() =>
        {
            SynchronizationContext.SetSynchronizationContext(context);
            try
            {
                complete.SetResult(factory.GetRowStoreFetchKeyColumns(write));
            }
            catch (Exception error)
            {
                complete.SetException(error);
            }
            finally
            {
                SynchronizationContext.SetSynchronizationContext(null);
            }
        }) { IsBackground = true };

        caller.Start();
        var first = await Task.WhenAny(complete.Task, context.Posted.Task).WaitAsync(TimeSpan.FromSeconds(10));
        context.Drain();
        var keys = await complete.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.True(caller.Join(TimeSpan.FromSeconds(10)));
        Assert.Equal([0], keys);
        Assert.Same(complete.Task, first);
    }
}
