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
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Sources.Generic;
using FlowtideDotNet.Core.Tests.GenericDataTests;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using System.Collections.Concurrent;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class GenericSourceUppercaseKeyTests
{
    public sealed class UpperKeyRow
    {
        public string __KEY { get; set; } = "";
        public long JoinId { get; set; }
        public string C1 { get; set; } = "";
        public string C2 { get; set; } = "";
        public string C3 { get; set; } = "";
        public string C4 { get; set; } = "";
        public string C5 { get; set; } = "";
        public string C6 { get; set; } = "";
        public string C7 { get; set; } = "";
        public string C8 { get; set; } = "";
    }

    private sealed class UpperKeyGenericSource : GenericDataSource<UpperKeyRow>
    {
        private readonly List<FlowtideGenericObject<UpperKeyRow>> _rows;

        public UpperKeyGenericSource(List<FlowtideGenericObject<UpperKeyRow>> rows)
        {
            _rows = rows;
        }

        public override TimeSpan? DeltaLoadInterval => null;

        protected override IEnumerable<FlowtideGenericObject<UpperKeyRow>> DeltaLoad(long lastWatermark) => [];

        protected override IEnumerable<FlowtideGenericObject<UpperKeyRow>> FullLoad() => _rows;
    }

    private sealed class UpperKeyLookupSource : GenericDataSourceAsync<UpperKeyRow>
    {
        private readonly List<FlowtideGenericObject<UpperKeyRow>> _changes = new();
        private int _index;

        public UpperKeyRow? LookedUp { get; private set; }

        public override TimeSpan? DeltaLoadInterval => null;

        public void Add(FlowtideGenericObject<UpperKeyRow> item) => _changes.Add(item);

        public override IAsyncEnumerable<FlowtideGenericObject<UpperKeyRow>> FullLoadAsync() => _changes.ToAsyncEnumerable();

        public override async IAsyncEnumerable<FlowtideGenericObject<UpperKeyRow>> DeltaLoadAsync(long lastWatermark)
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

    private sealed class DimSources : RegexConnectorSourceFactory
    {
        private readonly Dictionary<string, DifferentialTable> _tables;

        public DimSources(Dictionary<string, DifferentialTable> tables) : base("^d[0-9]+$")
        {
            _tables = tables;
        }

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSource(readRelation, _tables[readRelation.NamedTable.DotSeperated], functionsRegister);

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);

        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation) => ["k"];
    }

    private sealed class PlainSinkFactory : RegexConnectorSinkFactory
    {
        public DifferentialSink Sink { get; } = new();

        public PlainSinkFactory() : base("*")
        {
        }

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            => Sink;

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            => new("test", writeRelation.NamedObject.DotSeperated, default);
    }

    private sealed class SchemaKeyGroupedSinkFactory : RegexConnectorSinkFactory
    {
        private readonly DifferentialDestination _destination;

        public SchemaKeyGroupedSinkFactory(DifferentialDestination destination) : base("*")
        {
            _destination = destination;
        }

        public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation)
        {
            int index = writeRelation.TableSchema.Names.FindIndex(x => x.Equals("id", StringComparison.OrdinalIgnoreCase));
            return index < 0 ? null : [index];
        }

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            => new SchemaKeyGroupedSink(writeRelation, _destination);

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            => new("test", writeRelation.NamedObject.DotSeperated, default);
    }

    private sealed class SchemaKeyGroupedSink : FlowtideDotNet.Core.Operators.Write.Column.ColumnGroupedWriteOperator
    {
        private readonly WriteRelation _relation;
        private readonly DifferentialDestination _destination;

        public SchemaKeyGroupedSink(WriteRelation relation, DifferentialDestination destination)
            : base(ExecutionMode.OnCheckpoint, relation, new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 })
        {
            _relation = relation;
            _destination = destination;
        }

        public override string DisplayName => "schema key grouped sink";

        protected override void Checkpoint(long checkpointTime)
        {
        }

        protected override ValueTask<IReadOnlyList<int>> GetPrimaryKeyColumns()
        {
            int index = _relation.TableSchema.Names.FindIndex(x => x.Equals("id", StringComparison.OrdinalIgnoreCase));
            return ValueTask.FromResult<IReadOnlyList<int>>([index]);
        }

        protected override async Task UploadChanges(IAsyncEnumerable<FlowtideDotNet.Core.Operators.Write.Column.ColumnWriteOperation> rows, FlowtideDotNet.Base.Watermark watermark, bool isInitialData, CancellationToken cancellationToken)
        {
            await foreach (var row in rows)
            {
                var key = DifferentialSink.Text(row.EventBatchData.Columns[0].GetValueAt(row.Index, default));
                if (row.IsDeleted)
                {
                    _destination.Apply(key, null);
                }
                else
                {
                    var parts = Enumerable.Range(0, row.EventBatchData.Columns.Count)
                        .Select(c => DifferentialSink.Text(row.EventBatchData.Columns[c].GetValueAt(row.Index, default)));
                    _destination.Apply(key, string.Join("|", parts));
                }
            }
        }
    }

    private static async Task StartAndAwaitRunningOrFailure(FlowtideDotNet.Base.Engine.DataflowStream stream, ConcurrentQueue<Exception?> failures)
    {
        await stream.StartAsync();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        while (stream.State != StreamStateValue.Running && failures.IsEmpty)
        {
            await Task.Delay(10, cts.Token);
        }
        if (failures.TryDequeue(out var failure) && failure != null)
        {
            throw failure;
        }
    }

    [Fact]
    public async Task AutoDoesNotCrashWhenGenericSourceHasUppercaseKeyProperty()
    {
        var genericSource = new UpperKeyGenericSource(
        [
            new FlowtideGenericObject<UpperKeyRow>("pk-1", new UpperKeyRow
            {
                __KEY = "upper-val",
                JoinId = 1,
                C1 = "a",
                C2 = "b",
                C3 = "c",
                C4 = "d",
                C5 = "e",
                C6 = "f",
                C7 = "g",
                C8 = "h"
            }, 1, false)
        ]);
        var dims = new Dictionary<string, DifferentialTable>();
        foreach (var name in new[] { "d1", "d2", "d3", "d4" })
        {
            var table = new DifferentialTable(name, 1);
            table.Load([1L]);
            dims[name] = table;
        }

        var connectors = new ConnectorManager();
        connectors.AddCustomSource("items", _ => genericSource);
        connectors.AddSource(new DimSources(dims));
        var sinkFactory = new PlainSinkFactory();
        connectors.AddSink(sinkFactory);

        Relation joined = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["items"] },
            BaseSchema = new NamedStruct
            {
                Names = ["__KEY", "JoinId", "C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "__key"],
                Struct = new Struct
                {
                    Types =
                    [
                        new StringType(),
                        new Int64Type(),
                        new StringType(),
                        new StringType(),
                        new StringType(),
                        new StringType(),
                        new StringType(),
                        new StringType(),
                        new StringType(),
                        new StringType(),
                        new StringType()
                    ]
                }
            },
            Emit = [0, 1, 10, 2, 3, 4, 5, 6, 7, 8, 9]
        };
        foreach (var dim in new[] { "d1", "d2", "d3", "d4" })
        {
            var right = new ReadRelation
            {
                NamedTable = new NamedTable { Names = [dim] },
                BaseSchema = new NamedStruct
                {
                    Names = ["k"],
                    Struct = new Struct { Types = [new Int64Type()] }
                }
            };
            joined = new MergeJoinRelation
            {
                Left = joined,
                Right = right,
                Type = JoinType.Inner,
                LeftKeys = [Field(1)],
                RightKeys = [Field(joined.OutputLength)]
            };
        }
        var plan = Write(joined, joined.OutputLength);

        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var failures = new ConcurrentQueue<Exception?>();
        var builder = new FlowtideBuilder("upper-key-auto-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(LateMaterializationMode.Auto)
            .WithFailureListener(e => failures.Enqueue(e))
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage });

        await using var stream = builder.Build();
        await StartAndAwaitRunningOrFailure(stream, failures);
        Assert.Equal(StreamStateValue.Running, stream.State);
        Assert.True(builder.LateMaterializationReport!.Admitted > 0);
    }

    [Fact]
    public async Task GenericLookupPreservesColumnsWhenEntityHasUppercaseKeyProperty()
    {
        var source = new UpperKeyLookupSource();
        source.Add(new FlowtideGenericObject<UpperKeyRow>("pk-1", new UpperKeyRow
        {
            __KEY = "upper-1",
            JoinId = 7,
            C1 = "first-value"
        }, 1, false));

        await using var stream = new GenericDataTestStream<UpperKeyRow>(source, "UpperKeyLookup")
        {
            LateMaterialization = LateMaterializationMode.Off
        };
        stream.RegisterTableProviders(b => b.AddGenericDataTable<UpperKeyRow>("users"));
        await stream.StartStream("INSERT INTO output SELECT __KEY, C1 FROM users");
        await stream.WaitForUpdate();

        source.Add(new FlowtideGenericObject<UpperKeyRow>("pk-1", new UpperKeyRow
        {
            __KEY = "upper-2",
            JoinId = 7,
            C1 = "second-value"
        }, 2, false));
        await stream.Trigger("delta_load");
        await stream.WaitForUpdate();

        Assert.NotNull(source.LookedUp);
        Assert.Equal("upper-1", source.LookedUp!.__KEY);
        Assert.Equal("first-value", source.LookedUp.C1);
    }

    [Fact]
    public async Task CatalogSinkPreservesWriteEmitAndDoesNotDeferRealKeyBehindRowReference()
    {
        var factTable = new DifferentialTable("fact", 2);
        factTable.Load([1L, "wide-payload"]);
        var tables = new Dictionary<string, DifferentialTable> { ["fact"] = factTable };
        var destination = new DifferentialDestination();

        var connectors = new ConnectorManager();
        connectors.AddSource(new DifferentialTableSourceFactory(tables));
        connectors.AddCatalog("cat", catalog =>
        {
            catalog.AddSink(new SchemaKeyGroupedSinkFactory(destination));
        });

        var read = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["fact"] },
            BaseSchema = new NamedStruct
            {
                Names = ["id", "payload"],
                Struct = new Struct { Types = [new Int64Type(), new StringType()] }
            },
            Emit = [1, 0]
        };
        var write = new WriteRelation
        {
            Input = read,
            NamedObject = new NamedTable { Names = ["cat", "dest"] },
            TableSchema = new NamedStruct
            {
                Names = ["id", "payload"],
                Struct = new Struct { Types = [new Int64Type(), new StringType()] }
            },
            Emit = [1, 0]
        };
        var plan = new Plan { Relations = [write] };

        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        var failures = new ConcurrentQueue<Exception?>();
        var builder = new FlowtideBuilder("catalog-sink-emit-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(LateMaterializationMode.ForceOn)
            .WithFailureListener(e => failures.Enqueue(e))
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage });

        await using var stream = builder.Build();
        var rewrittenWrite = Assert.IsType<WriteRelation>(plan.Relations[0]);
        Assert.Equal([1, 0], rewrittenWrite.Emit);
        await StartAndAwaitRunningOrFailure(stream, failures);
    }

    private sealed class DifferentialTableSourceFactory : RegexConnectorSourceFactory
    {
        private readonly Dictionary<string, DifferentialTable> _tables;

        public DifferentialTableSourceFactory(Dictionary<string, DifferentialTable> tables) : base("*")
        {
            _tables = tables;
        }

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSource(readRelation, _tables[readRelation.NamedTable.DotSeperated], functionsRegister);

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);

        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation) => ["id"];
    }

    [Fact]
    public async Task RebuildingUnoptimizedPlanInOffModeKeepsPlanHashAndRestoresState()
    {
        var table = Table("t", Row(1, 10, "a", "x"));
        var tables = new Dictionary<string, DifferentialTable> { ["t"] = table };
        var plan = Write(Read("t", false), 4);
        var streamName = "rebuild-unopt-" + Guid.NewGuid().ToString("N");
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });

        ConnectorManager CreateConnectors()
        {
            var manager = new ConnectorManager();
            manager.AddSource(new UnkeyedTableSourceFactory(tables));
            manager.AddSink(new PlainSinkFactory());
            return manager;
        }

        var checkpoints = 0;
        var failures1 = new ConcurrentQueue<Exception?>();
        await using (var run1 = new FlowtideBuilder(streamName)
            .AddPlan(plan, false)
            .AddConnectorManager(CreateConnectors())
            .SetVersion("v1")
            .SetLateMaterialization(LateMaterializationMode.Off)
            .WithFailureListener(e => failures1.Enqueue(e))
            .WithCheckpointListener(new DelegateCheckpointListener(() => Interlocked.Increment(ref checkpoints)))
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build())
        {
            await StartAndAwaitRunningOrFailure(run1, failures1);
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            while (Volatile.Read(ref checkpoints) == 0)
            {
                await ((DefaultStreamScheduler)run1.Scheduler).Tick();
                await Task.Delay(10, cts.Token);
            }
            await run1.StopAsync();
        }

        var failures2 = new ConcurrentQueue<Exception?>();
        await using var run2 = new FlowtideBuilder(streamName)
            .AddPlan(plan, false)
            .AddConnectorManager(CreateConnectors())
            .SetVersion("v1")
            .SetLateMaterialization(LateMaterializationMode.Off)
            .WithFailureListener(e => failures2.Enqueue(e))
            .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
            .Build();

        await StartAndAwaitRunningOrFailure(run2, failures2);
        Assert.Equal(StreamStateValue.Running, run2.State);
    }

    private sealed class UnkeyedTableSourceFactory : RegexConnectorSourceFactory
    {
        private readonly Dictionary<string, DifferentialTable> _tables;

        public UnkeyedTableSourceFactory(Dictionary<string, DifferentialTable> tables) : base("*")
        {
            _tables = tables;
        }

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSource(readRelation, _tables[readRelation.NamedTable.DotSeperated], functionsRegister);

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);
    }

    private sealed class DelegateCheckpointListener : ICheckpointListener
    {
        private readonly Action _onComplete;

        public DelegateCheckpointListener(Action onComplete)
        {
            _onComplete = onComplete;
        }

        public void OnCheckpointComplete(StreamCheckpointNotification notification) => _onComplete();
    }
}
