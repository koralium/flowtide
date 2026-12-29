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
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Sources.Generic;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Collections.Concurrent;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private sealed class SharepointLikeIdSourceFactory : RegexConnectorSourceFactory
    {
        public SharepointLikeIdSourceFactory() : base("*")
        {
        }

        public override Relation ModifyPlan(ReadRelation readRelation)
        {
            var idIndex = readRelation.BaseSchema.Names.FindIndex(x => x.Equals("Id", StringComparison.OrdinalIgnoreCase));
            if (idIndex < 0)
            {
                readRelation.BaseSchema.Names.Add("Id");
                readRelation.BaseSchema.Struct!.Types.Add(new AnyType { Nullable = false });
            }
            return readRelation;
        }

        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation)
            => [readRelation.BaseSchema.Names[readRelation.BaseSchema.Names.FindIndex(x => x.Equals("Id", StringComparison.OrdinalIgnoreCase))]];

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => throw new NotSupportedException();

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("sharepoint", readRelation.NamedTable.DotSeperated, default);
    }

    public sealed class UpperKeyEntity
    {
        public string __KEY { get; set; } = "";
        public string C1 { get; set; } = "";
    }

    private sealed class UpperKeyAsyncLookupSource : GenericDataSourceAsync<UpperKeyEntity>
    {
        private readonly List<FlowtideGenericObject<UpperKeyEntity>> _changes = new();
        private int _index;

        public UpperKeyEntity? LookedUp { get; private set; }

        public override TimeSpan? DeltaLoadInterval => null;

        public void Add(FlowtideGenericObject<UpperKeyEntity> item) => _changes.Add(item);

        public override IAsyncEnumerable<FlowtideGenericObject<UpperKeyEntity>> FullLoadAsync() => _changes.ToAsyncEnumerable();

        public override async IAsyncEnumerable<FlowtideGenericObject<UpperKeyEntity>> DeltaLoadAsync(long lastWatermark)
        {
            for (; _index < _changes.Count; _index++)
            {
                if (_changes[_index].Watermark > lastWatermark)
                {
                    LookedUp = await LookupRow(_changes[_index].Key);
                    yield return _changes[_index];
                }
            }
        }
    }

    private sealed class FlakyCanHandleSinkFactory : RegexConnectorSinkFactory
    {
        public int FailOnCall { get; set; } = -1;
        private int _calls;

        public FlakyCanHandleSinkFactory() : base("*")
        {
        }

        public override bool CanHandle(WriteRelation writeRelation)
        {
            int call = Interlocked.Increment(ref _calls);
            if (call == FailOnCall)
            {
                throw new InvalidOperationException("Transient SQL error in CanHandle.");
            }
            return base.CanHandle(writeRelation);
        }

        public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation) => [0];

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSink();

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            => new("test", writeRelation.NamedObject.DotSeperated, default);
    }

    [Fact]
    public void CaseInsensitiveIdSourceKeyIsNotDeferredWhenExactSpellingAppearsAfterEarlierMatch()
    {
        var read = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["list"] },
            BaseSchema = new NamedStruct
            {
                Names = ["ID", "Id", "Title"],
                Struct = new Struct { Types = [new StringType(), new StringType(), new StringType()] }
            }
        };
        var plan = new Plan { Relations = [read] };
        var connectors = new ConnectorManager();
        connectors.AddSource(new SharepointLikeIdSourceFactory());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        new ConnectorPlanModifyVisitor(connectors).VisitPlan(plan);
        int runtimeKey = read.BaseSchema.Names.FindIndex(name => name.Equals("Id", StringComparison.OrdinalIgnoreCase));
        List<int> emit = read.Emit ?? [0, 1, 2];

        Assert.Equal(0, runtimeKey);
        LateMaterializationPass.Run(plan, connectors, functions, 1);

        if (read.RowStore != null)
        {
            Assert.DoesNotContain(runtimeKey, read.RowStore.StoredColumns.Select(position => emit[position]));
            Assert.NotNull(RowStoreHost.ReadLayout(read.RowStore, 3, [runtimeKey], emit));
        }
    }

    [Fact]
    public void ExactSourceKeyDeclarationDoesNotMatchUppercaseColumnWithoutModifyPlan()
    {
        var read = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["items"] },
            BaseSchema = new NamedStruct
            {
                Names = ["__KEY", "C1"],
                Struct = new Struct { Types = [new StringType(), new StringType()] }
            }
        };
        var plan = new Plan { Relations = [read] };
        var connectors = new ConnectorManager();
        connectors.AddCustomSource("items", _ => new UpperKeyAsyncLookupSource());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);

        LateMaterializationPass.Run(plan, connectors, functions, 1);

        Assert.Null(read.RowStore);
    }

    [Fact]
    public async Task UnoptimizedGenericSourceWithUppercaseKeyPropertyPreservesLookupRowInOffMode()
    {
        var source = new UpperKeyAsyncLookupSource();
        source.Add(new FlowtideGenericObject<UpperKeyEntity>("pk-1", new UpperKeyEntity
        {
            __KEY = "upper-1",
            C1 = "first-value"
        }, 1, false));

        var sink = new DifferentialSink();
        var connectors = new ConnectorManager();
        connectors.AddCustomSource("users", _ => source);
        connectors.AddSink(new DelegateSinkFactory(sink));
        int checkpoints = 0;

        var read = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["users"] },
            BaseSchema = new NamedStruct
            {
                Names = ["__KEY", "C1"],
                Struct = new Struct { Types = [new StringType(), new StringType()] }
            }
        };
        var write = new WriteRelation
        {
            Input = read,
            NamedObject = new NamedTable { Names = ["out"] },
            TableSchema = new NamedStruct
            {
                Names = ["__KEY", "C1"],
                Struct = new Struct { Types = [new StringType(), new StringType()] }
            }
        };
        var plan = new Plan { Relations = [write] };

        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var failures = new ConcurrentQueue<Exception?>();
        await using var stream = new FlowtideBuilder("unopt-lookup-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(LateMaterializationMode.Off)
            .WithFailureListener(e => failures.Enqueue(e))
            .WithCheckpointListener(new ActionCheckpointListener(() => Interlocked.Increment(ref checkpoints)))
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        await stream.StartAsync();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        while (Volatile.Read(ref checkpoints) == 0 && failures.IsEmpty)
        {
            await ((DefaultStreamScheduler)stream.Scheduler).Tick();
            await Task.Delay(10, cts.Token);
        }
        if (failures.TryDequeue(out var err1) && err1 != null)
        {
            throw err1;
        }

        source.Add(new FlowtideGenericObject<UpperKeyEntity>("pk-1", new UpperKeyEntity
        {
            __KEY = "upper-2",
            C1 = "second-value"
        }, 2, false));
        await stream.CallTrigger("delta_load", null);
        while (source.LookedUp == null && failures.IsEmpty)
        {
            await ((DefaultStreamScheduler)stream.Scheduler).Tick();
            await Task.Delay(10, cts.Token);
        }
        if (failures.TryDequeue(out var err2) && err2 != null)
        {
            throw err2;
        }

        Assert.NotNull(source.LookedUp);
        Assert.Equal("upper-1", source.LookedUp!.__KEY);
        Assert.Equal("first-value", source.LookedUp.C1);
    }

    [Fact]
    public async Task TransientConnectorCanHandleFailureDuringAutoAnalysisFailsBuildInsteadOfChangingPlanHash()
    {
        var streamName = "canhandle-transient-" + Guid.NewGuid().ToString("N");
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });

        var sinkFactory1 = new FlakyCanHandleSinkFactory();
        var connectors1 = new ConnectorManager();
        connectors1.AddSource(new RunnableSources());
        connectors1.AddSink(sinkFactory1);
        int checkpoints = 0;
        var failures1 = new ConcurrentQueue<Exception?>();

        await using (var run1 = new FlowtideBuilder(streamName)
            .AddPlan(Write(FourJoins(Wide("fact", 8)), 13), false)
            .AddConnectorManager(connectors1)
            .SetVersion("v1")
            .SetLateMaterialization(LateMaterializationMode.Auto)
            .WithFailureListener(e => failures1.Enqueue(e))
            .WithCheckpointListener(new ActionCheckpointListener(() => Interlocked.Increment(ref checkpoints)))
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build())
        {
            await run1.StartAsync();
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            while (Volatile.Read(ref checkpoints) == 0 && failures1.IsEmpty)
            {
                await ((DefaultStreamScheduler)run1.Scheduler).Tick();
                await Task.Delay(10, cts.Token);
            }
            if (failures1.TryDequeue(out var err1) && err1 != null)
            {
                throw err1;
            }
            await run1.StopAsync();
        }

        var sinkFactory2 = new FlakyCanHandleSinkFactory { FailOnCall = 3 };
        var connectors2 = new ConnectorManager();
        connectors2.AddSource(new RunnableSources());
        connectors2.AddSink(sinkFactory2);
        var builder2 = new FlowtideBuilder(streamName)
            .AddPlan(Write(FourJoins(Wide("fact", 8)), 13), false)
            .AddConnectorManager(connectors2)
            .SetVersion("v1")
            .SetLateMaterialization(LateMaterializationMode.Auto)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage });

        var error = Assert.Throws<RowStoreKeyLookupException>(() => builder2.Build());
        Assert.IsType<InvalidOperationException>(error.InnerException);
    }

    [Fact]
    public async Task RowStoreRolesDescribeDoesNotQuerySinkKeysWhenWriteHasEmit()
    {
        var sinks = new SinksThatCountKeyQuestions { Fails = true };
        var connectors = new ConnectorManager();
        connectors.AddSource(new RunnableSources());
        connectors.AddSink(sinks);
        var plan = Write(Wide("fact", 8), 9);
        var write = (WriteRelation)plan.Relations[0];
        write.Emit = [0, 1];
        write.TableSchema = new NamedStruct
        {
            Names = ["c0", "c1"],
            Struct = new Struct { Types = [new Int64Type(), new Int64Type()] }
        };

        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("roles-write-emit-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(LateMaterializationMode.ForceOn)
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage });

        await using var stream = builder.Build();

        Assert.Equal(0, sinks.Asked);
    }

    [Fact]
    public void WriteRelationShallowCopyPreservesHintAndSchemaNullability()
    {
        var write = new WriteRelation
        {
            Input = Read("t", false),
            NamedObject = new NamedTable { Names = ["cat", "dest"] },
            TableSchema = new NamedStruct
            {
                Names = ["id", "payload"],
                Nullable = false,
                Struct = new Struct { Types = [new Int64Type(), new StringType()] }
            },
            Emit = [1, 0]
        };
        write.Hint.Alias = "sink_alias";
        write.Hint.Optimizations.Properties["custom_prop"] = "enabled";

        var copy = write.ShallowCopy();

        Assert.Equal(write.TableSchema.Nullable, copy.TableSchema.Nullable);
        Assert.Equal(write.Hint, copy.Hint);
        Assert.Equal(write, copy);
    }

    private sealed class DelegateSinkFactory : RegexConnectorSinkFactory
    {
        private readonly IStreamEgressVertex _sink;

        public DelegateSinkFactory(IStreamEgressVertex sink) : base("*")
        {
            _sink = sink;
        }

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            => _sink;

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            => new("test", writeRelation.NamedObject.DotSeperated, default);
    }

    private sealed class ActionCheckpointListener : ICheckpointListener
    {
        private readonly Action _action;

        public ActionCheckpointListener(Action action)
        {
            _action = action;
        }

        public void OnCheckpointComplete(StreamCheckpointNotification notification) => _action();
    }
}
