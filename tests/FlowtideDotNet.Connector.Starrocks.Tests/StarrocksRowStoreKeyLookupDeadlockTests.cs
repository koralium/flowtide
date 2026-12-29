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

using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Connector.StarRocks.Internal;
using FlowtideDotNet.Connector.StarRocks.Internal.HttpApi;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Sources.Generic;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using NSubstitute;
using Polly;
using Polly.Retry;
using System.Collections.Concurrent;
using System.Reflection;

namespace FlowtideDotNet.Connector.StarRocks.Tests
{
    public class StarrocksRowStoreKeyLookupDeadlockTests
    {
        private sealed class SingleThreadSyncContext : SynchronizationContext, IDisposable
        {
            private readonly BlockingCollection<(SendOrPostCallback Callback, object? State)> _queue = new();
            private readonly Thread _thread;

            public SingleThreadSyncContext()
            {
                _thread = new Thread(RunPump) { IsBackground = true };
                _thread.Start();
            }

            public override void Post(SendOrPostCallback d, object? state)
            {
                if (!_queue.IsAddingCompleted)
                {
                    _queue.Add((d, state));
                }
            }

            public Task<T> InvokeAsync<T>(Func<T> func)
            {
                var tcs = new TaskCompletionSource<T>(TaskCreationOptions.RunContinuationsAsynchronously);
                Post(_ =>
                {
                    try
                    {
                        tcs.TrySetResult(func());
                    }
                    catch (Exception ex)
                    {
                        tcs.TrySetException(ex);
                    }
                }, null);
                return tcs.Task;
            }

            private void RunPump()
            {
                SetSynchronizationContext(this);
                foreach (var (callback, state) in _queue.GetConsumingEnumerable())
                {
                    callback(state);
                }
            }

            public void Dispose()
            {
                _queue.CompleteAdding();
                _thread.Join(TimeSpan.FromSeconds(2));
                _queue.Dispose();
            }
        }

        public sealed class SimpleSourceRow
        {
            public long Id { get; set; }
            public string Payload { get; set; } = "";
        }

        private sealed class StaticRowSource : GenericDataSource<SimpleSourceRow>
        {
            public override TimeSpan? DeltaLoadInterval => null;

            protected override IEnumerable<FlowtideGenericObject<SimpleSourceRow>> DeltaLoad(long lastWatermark) => [];

            protected override IEnumerable<FlowtideGenericObject<SimpleSourceRow>> FullLoad()
            {
                yield return new FlowtideGenericObject<SimpleSourceRow>("1", new SimpleSourceRow { Id = 1, Payload = "alpha" }, 1, false);
            }
        }

        private sealed class CheckpointFlag : ICheckpointListener
        {
            public int Count;

            public void OnCheckpointComplete(StreamCheckpointNotification notification)
            {
                Interlocked.Increment(ref Count);
            }
        }

        private static StarRocksSinkFactory CreateFactoryWithPreseededTableCache(IStarrocksClient client)
        {
            var resilience = new ResiliencePipelineBuilder()
                .AddRetry(new RetryStrategyOptions
                {
                    MaxRetryAttempts = 3,
                    Delay = TimeSpan.FromMilliseconds(1)
                })
                .Build();
            var factory = new StarRocksSinkFactory(new StarRocksSinkOptions
            {
                HttpUrl = "http://localhost",
                Credentials = () => new StarRocksUsernamePassword("root", ""),
                ClientFactory = new StarRocksMockClientFactory(client),
                ExecutionMode = ExecutionMode.OnCheckpoint,
                ResiliencePipeline = resilience
            });
            var cache = new Dictionary<StarRocksTableKey, TableMetadata>
            {
                [new StarRocksTableKey("db", "tbl")] = new TableMetadata("db.tbl", new NamedStruct
                {
                    Names = ["Id", "Payload"],
                    Struct = new Struct { Types = [new Int64Type(), new StringType()] }
                })
            };
            typeof(StarRocksSinkFactory)
                .GetField("_tablesCache", BindingFlags.Instance | BindingFlags.NonPublic)!
                .SetValue(factory, cache);
            return factory;
        }

        private static WriteRelation CreateWrite(params string[] columns)
        {
            return new WriteRelation
            {
                Input = new ReadRelation
                {
                    NamedTable = new NamedTable { Names = ["src"] },
                    BaseSchema = new NamedStruct
                    {
                        Names = columns.ToList(),
                        Struct = new Struct { Types = [new Int64Type(), new StringType()] }
                    }
                },
                NamedObject = new NamedTable { Names = ["db", "tbl"] },
                TableSchema = new NamedStruct
                {
                    Names = columns.ToList(),
                    Struct = new Struct { Types = [new Int64Type(), new StringType()] }
                }
            };
        }

        [Fact]
        public async Task GetRowStoreFetchKeyColumnsDoesNotDeadlockSingleThreadedSynchronizationContext()
        {
            var client = Substitute.For<IStarrocksClient>();
            client.GetTableInfo(default!).ReturnsForAnyArgs(async _ =>
            {
                await Task.Yield();
                return new TableInfo
                {
                    ColumnNames = ["Id", "Payload"],
                    PrimaryKeys = ["Id"]
                };
            });
            var factory = CreateFactoryWithPreseededTableCache(client);
            var write = CreateWrite("Id", "Payload");

            using var syncContext = new SingleThreadSyncContext();
            var keys = await syncContext.InvokeAsync(() => factory.GetRowStoreFetchKeyColumns(write))
                .WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal([0], keys);
        }

        [Fact]
        public async Task TheSinkUploadsTheColumnsItFetchedFromTheRowStore()
        {
            var uploads = new ConcurrentQueue<string>();
            var client = Substitute.For<IStarrocksClient>();
            client.GetTableInfo(default!).ReturnsForAnyArgs(Task.FromResult(new TableInfo { ColumnNames = ["Id", "Payload"], PrimaryKeys = ["Id"] }));
            client.CreateTransaction(default!).ReturnsForAnyArgs(Task.FromResult(new TransactionInfo { Status = StarRocksStatus.Ok, Message = "ok" }));
            client.TransactionLoad(default!).ReturnsForAnyArgs(call =>
            {
                uploads.Enqueue(System.Text.Encoding.UTF8.GetString(call.Arg<StarRocksTransactionLoadInfo>().data.Span));
                return Task.CompletedTask;
            });
            client.TransactionPrepare(default!).ReturnsForAnyArgs(Task.FromResult(new TransactionInfo { Status = StarRocksStatus.Ok, Message = "ok" }));
            client.TransactionCommit(default!).ReturnsForAnyArgs(Task.FromResult(new StreamLoadInfo { Status = StarRocksStatus.Ok, Message = "ok" }));
            var read = new ReadRelation
            {
                NamedTable = new NamedTable { Names = ["src"] },
                BaseSchema = new NamedStruct { Names = ["Id", "Payload"], Struct = new Struct { Types = [new Int64Type(), new StringType()] } }
            };
            var write = CreateWrite("Id", "Payload");
            write.Input = read;
            var connectors = new ConnectorManager();
            connectors.AddCustomSource("src", _ => new StaticRowSource());
            connectors.AddSink(CreateFactoryWithPreseededTableCache(client));
            var checkpoints = new CheckpointFlag();
            var failures = new ConcurrentQueue<Exception?>();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });

            await using var stream = new FlowtideBuilder("starrocks-fetch-" + Guid.NewGuid().ToString("N"))
                .AddPlan(new Plan { Relations = [write] }, false, new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.ForceOn })
                .AddConnectorManager(connectors)
                .WithCheckpointListener(checkpoints)
                .WithFailureListener(e => failures.Enqueue(e))
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();
            await stream.StartAsync();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            while (Volatile.Read(ref checkpoints.Count) == 0 && failures.IsEmpty)
            {
                await ((DefaultStreamScheduler)stream.Scheduler).Tick();
                await Task.Delay(10, timeout.Token);
            }

            Assert.Empty(failures);
            Assert.NotNull(read.RowStore);
            Assert.True(stream.GetDiagnosticsGraph().Nodes.Values
                .Where(x => x.DisplayName == "Starrocks")
                .SelectMany(x => x.Gauges).Where(x => x.Name.EndsWith("fetched_rows"))
                .SelectMany(x => x.Dimensions.Values).Select(x => x.Value)
                .DefaultIfEmpty(0).Max() > 0);
            Assert.Contains(uploads, x => x.Contains("alpha") && x.Contains('1'));
        }

        [Fact]
        public async Task TransientKeyLookupFailureDoesNotPoisonFactoryOrBreakCheckpointRecovery()
        {
            var failNext = false;
            var client = Substitute.For<IStarrocksClient>();
            client.GetTableInfo(default!).ReturnsForAnyArgs(_ =>
            {
                if (failNext)
                {
                    failNext = false;
                    throw new HttpRequestException("transient FE timeout");
                }
                return Task.FromResult(new TableInfo
                {
                    ColumnNames = ["Id", "Payload"],
                    PrimaryKeys = ["Id"]
                });
            });
            client.CreateTransaction(default!).ReturnsForAnyArgs(Task.FromResult(new TransactionInfo { Status = StarRocksStatus.Ok, Message = "ok" }));
            client.TransactionLoad(default!).ReturnsForAnyArgs(Task.CompletedTask);
            client.TransactionPrepare(default!).ReturnsForAnyArgs(Task.FromResult(new TransactionInfo { Status = StarRocksStatus.Ok, Message = "ok" }));
            client.TransactionCommit(default!).ReturnsForAnyArgs(Task.FromResult(new StreamLoadInfo { Status = StarRocksStatus.Ok, Message = "ok" }));

            Plan MakePlan()
            {
                var read = new ReadRelation
                {
                    NamedTable = new NamedTable { Names = ["src"] },
                    BaseSchema = new NamedStruct
                    {
                        Names = ["Id", "Payload"],
                        Struct = new Struct { Types = [new Int64Type(), new StringType()] }
                    }
                };
                return new Plan
                {
                    Relations =
                    [
                        new WriteRelation
                        {
                            Input = read,
                            NamedObject = new NamedTable { Names = ["db", "tbl"] },
                            TableSchema = new NamedStruct
                            {
                                Names = ["Id", "Payload"],
                                Struct = new Struct { Types = [new Int64Type(), new StringType()] }
                            }
                        }
                    ]
                };
            }

            var streamName = "starrocks-restart-" + Guid.NewGuid().ToString("N");
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });

            var factory1 = CreateFactoryWithPreseededTableCache(client);
            var connectors1 = new ConnectorManager();
            connectors1.AddCustomSource("src", _ => new StaticRowSource());
            connectors1.AddSink(factory1);
            var checkpoints = new CheckpointFlag();
            var failures1 = new ConcurrentQueue<Exception?>();

            await using (var run1 = new FlowtideBuilder(streamName)
                .AddPlan(MakePlan(), false, new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.ForceOn })
                .AddConnectorManager(connectors1)
                .SetVersion("v1")
                .WithCheckpointListener(checkpoints)
                .WithFailureListener(e => failures1.Enqueue(e))
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build())
            {
                await run1.StartAsync();
                using var cts1 = new CancellationTokenSource(TimeSpan.FromSeconds(15));
                while (Volatile.Read(ref checkpoints.Count) == 0 && failures1.IsEmpty)
                {
                    await ((DefaultStreamScheduler)run1.Scheduler).Tick();
                    await Task.Delay(10, cts1.Token);
                }
                if (failures1.TryDequeue(out var err1) && err1 != null)
                {
                    throw err1;
                }
                await run1.StopAsync();
            }

            var sharedFactory = CreateFactoryWithPreseededTableCache(client);
            failNext = true;
            var connectors2 = new ConnectorManager();
            connectors2.AddCustomSource("src", _ => new StaticRowSource());
            connectors2.AddSink(sharedFactory);
            var failures2 = new ConcurrentQueue<Exception?>();

            await using var run2 = new FlowtideBuilder(streamName)
                .AddPlan(MakePlan(), false, new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.ForceOn })
                .AddConnectorManager(connectors2)
                .SetVersion("v1")
                .WithFailureListener(e => failures2.Enqueue(e))
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();

            Assert.Equal([0], sharedFactory.GetRowStoreFetchKeyColumns(CreateWrite("Id", "Payload")));
            await run2.StartAsync();
            using var cts2 = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            while (run2.State != StreamStateValue.Running && failures2.IsEmpty)
            {
                await Task.Delay(10, cts2.Token);
            }
            if (failures2.TryDequeue(out var err2) && err2 != null)
            {
                throw err2;
            }
            Assert.Equal(StreamStateValue.Running, run2.State);
        }

        [Fact]
        public async Task BuildWithLateMaterializationOffDoesNotQuerySinkKeysOverNetwork()
        {
            var client = Substitute.For<IStarrocksClient>();
            client.GetTableInfo(default!).ReturnsForAnyArgs(Task.FromResult(new TableInfo
            {
                ColumnNames = ["Id", "Payload"],
                PrimaryKeys = ["Id"]
            }));
            var factory = CreateFactoryWithPreseededTableCache(client);
            var connectors = new ConnectorManager();
            connectors.AddCustomSource("src", _ => new StaticRowSource());
            connectors.AddSink(factory);

            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            await using var stream = new FlowtideBuilder("starrocks-off-" + Guid.NewGuid().ToString("N"))
                .AddPlan(new Plan { Relations = [CreateWrite("Id", "Payload")] }, false, new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off })
                .AddConnectorManager(connectors)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();

            await client.DidNotReceiveWithAnyArgs().GetTableInfo(default!);
        }
    }
}
