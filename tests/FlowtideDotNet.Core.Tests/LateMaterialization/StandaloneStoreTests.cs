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
using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    [Collection(nameof(RowStoreHostRaceCollection))]
    public class StandaloneStoreTests
    {
        private static readonly TimeSpan GateTimeout = TimeSpan.FromSeconds(10);

        private sealed record Item(long Key, long Kept, string Text, long Number, int Weight = 1);

        private sealed class GatedStream : IDisposable
        {
            public required ReservoirPersistentStorage Storage { get; init; }

            public required Meter Meter { get; init; }

            public required StateManagerSync<StreamState> Manager { get; init; }

            public required IStateManagerClient Client { get; init; }

            public void Dispose()
            {
                Manager.Dispose();
                Meter.Dispose();
                Storage.Dispose();
            }
        }

        private sealed class GatedStorageProvider : IReservoirStorageProvider
        {
            private readonly MemoryFileProvider _inner = new MemoryFileProvider();

            public Func<Task>? OnDataReadAsync { get; set; }

            public bool SupportsFileListing => _inner.SupportsFileListing;

            public Task DeleteCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken cancellationToken = default) =>
                _inner.DeleteCheckpointFileAsync(checkpointVersion, cancellationToken);

            public Task DeleteDataFileAsync(ulong fileId, CancellationToken cancellationToken = default) =>
                _inner.DeleteDataFileAsync(fileId, cancellationToken);

            public bool DataFileExists(ulong fileId, CancellationToken cancellationToken = default) =>
                _inner.DataFileExists(fileId, cancellationToken);

            public async ValueTask<ReadOnlyMemory<byte>> GetMemoryAsync(ulong fileId, int offset, int length, uint crc32, CancellationToken cancellationToken = default)
            {
                if (OnDataReadAsync != null)
                {
                    await OnDataReadAsync();
                }
                return await _inner.GetMemoryAsync(fileId, offset, length, crc32, cancellationToken);
            }

            public async ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken cancellationToken = default)
                where T : ICacheObject
            {
                if (OnDataReadAsync != null)
                {
                    await OnDataReadAsync();
                }
                return await _inner.ReadAsync(fileId, offset, length, crc32, stateSerializer, cancellationToken);
            }

            public Task<PipeReader> ReadCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken cancellationToken = default) =>
                _inner.ReadCheckpointFileAsync(checkpointVersion, cancellationToken);

            public Task<PipeReader?> ReadCheckpointRegistryFileAsync(CancellationToken cancellationToken = default) =>
                _inner.ReadCheckpointRegistryFileAsync(cancellationToken);

            public async Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken cancellationToken = default)
            {
                if (OnDataReadAsync != null)
                {
                    await OnDataReadAsync();
                }
                return await _inner.ReadDataFileAsync(fileId, fileSize, cancellationToken);
            }

            public Task WriteCheckpointFileAsync(CheckpointId checkpointVersion, PipeReader data, CancellationToken cancellationToken = default) =>
                _inner.WriteCheckpointFileAsync(checkpointVersion, data, cancellationToken);

            public Task WriteCheckpointRegistryFile(PipeReader data, CancellationToken cancellationToken = default) =>
                _inner.WriteCheckpointRegistryFile(data, cancellationToken);

            public Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundle, PipeReader data, CancellationToken cancellationToken = default) =>
                _inner.WriteDataFileAsync(fileId, crc64, size, isBundle, data, cancellationToken);

            public Task<IEnumerable<ulong>> GetStoredDataFileIdsAsync(CancellationToken cancellationToken = default) =>
                _inner.GetStoredDataFileIdsAsync(cancellationToken);

            public Task<IEnumerable<ulong>> ListDataFilesAboveVersionAsync(ulong minVersion, CancellationToken cancellationToken = default) =>
                _inner.ListDataFilesAboveVersionAsync(minVersion, cancellationToken);

            public Task InitializeAsync(StorageProviderContext providerContext, CancellationToken cancellationToken = default) =>
                _inner.InitializeAsync(providerContext, cancellationToken);

            public Task<PipeReader?> ReadStreamsMetadataFileAsync(string streamName, CancellationToken cancellationToken = default) =>
                _inner.ReadStreamsMetadataFileAsync(streamName, cancellationToken);

            public Task WriteStreamsMetadataFileAsync(string streamName, PipeReader data, CancellationToken cancellationToken = default) =>
                _inner.WriteStreamsMetadataFileAsync(streamName, data, cancellationToken);

            public Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken cancellationToken = default) =>
                _inner.DeleteStreamVersionAsync(streamName, streamVersion, cancellationToken);

            public Task<IEnumerable<CheckpointId>> ListCheckpointFilesAsync(CancellationToken cancellationToken = default) =>
                _inner.ListCheckpointFilesAsync(cancellationToken);

            public void Dispose()
            {
            }
        }

        private sealed class HostableSourceFactory : RegexConnectorSourceFactory
        {
            public HostableSourceFactory() : base("*")
            {
            }

            public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
                => throw new NotSupportedException();

            public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
                => new("test", readRelation.NamedTable.DotSeperated, default);

            public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation)
                => readRelation.NamedTable.DotSeperated.StartsWith("plain") ? null : ["k"];
        }

        private sealed class DummySinkFactory : RegexConnectorSinkFactory
        {
            public DummySinkFactory() : base("*")
            {
            }

            public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation) => [0];

            public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
                => throw new NotSupportedException();

            public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
                => new("test", writeRelation.NamedObject.DotSeperated, default);
        }

        private static ConnectorManager CreateConnectors()
        {
            var connectors = new ConnectorManager();
            connectors.AddSource(new HostableSourceFactory());
            connectors.AddSink(new DummySinkFactory());
            return connectors;
        }

        private static async Task<GatedStream> OpenGated(GatedStorageProvider provider)
        {
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = provider });
            var meter = new Meter("standalone-store-tests");
            var manager = new StateManagerSync<StreamState>(
                new StateManagerOptions() { PersistentStorage = storage },
                NullLoggerFactory.Instance,
                meter,
                "standalone-store-tests",
                GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            return new GatedStream()
            {
                Storage = storage,
                Meter = meter,
                Manager = manager,
                Client = manager.GetOrCreateClient("node")
            };
        }

        private static RowStoreHostLayout ContentLayout(bool byContent = true)
        {
            return new RowStoreHostLayout(4, byContent ? [0, 1] : [0], [0, 1], [2, 3])
            {
                DeferredPositions = [2, 3],
                StoredColumnOfPosition = [0, 1]
            };
        }

        private static Task<RowContentStore> OpenContentStore(IStateManagerClient client, bool byContent = true, RowHeapOptions? heapOptions = null)
        {
            return RowContentStore.CreateAsync(client, "identities", "rows", ContentLayout(byContent), heapOptions ?? new RowHeapOptions(), GlobalMemoryManager.Instance);
        }

        private static async Task<List<ulong>> ApplyItems(RowContentStore store, params Item[] rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var row in rows)
            {
                batch.Columns[0].Add(new Int64Value(row.Key));
                batch.Columns[1].Add(new Int64Value(row.Kept));
                batch.Columns[2].Add(new StringValue(row.Text));
                batch.Columns[3].Add(new Int64Value(row.Number));
                weights.Add(row.Weight);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            var result = new List<ulong>(rows.Length);
            for (int i = 0; i < rows.Length; i++)
            {
                result.Add((ulong)references.GetValueAt(i, default).AsLong);
            }
            return result;
        }

        private static async Task<string> ReadText(RowContentStore store, ulong reference)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var reader = store.Store.CreateReader();
            using var refs = Column.Create(allocator);
            refs.Add(new RowRefValue(reference));
            using var text = Column.Create(allocator);
            await reader.GatherAsync(refs, 1, [0], [text], [0]);
            return text.GetValueAt(0, default).AsString.ToString();
        }

        private static async Task SaveCheckpoint<T>(StateManagerSync<T> manager, RowContentStore store)
        {
            await store.BeginCheckpointAsync();
            await store.CheckpointAsync();
            await manager.CheckpointAsync();
        }

        private static ReadRelation WideTable(string name, int payload, SubstraitBaseType? type = null)
        {
            var names = new List<string>() { "k" };
            var types = new List<SubstraitBaseType>() { new Int64Type() };
            for (int i = 0; i < payload; i++)
            {
                names.Add("c" + i);
                types.Add(type ?? new AnyType());
            }
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = [name] },
                BaseSchema = new NamedStruct() { Names = names, Struct = new Struct() { Types = types } }
            };
        }

        private static Relation InnerJoinOnZero(Relation left, string dim)
        {
            return new MergeJoinRelation()
            {
                Left = left,
                Right = WideTable(dim, 0),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(left.OutputLength)]
            };
        }

        [Fact]
        public async Task CheckpointDuringInFlightMultiRoundApplySerializesInsteadOfCommittingTornBatch()
        {
            var provider = new GatedStorageProvider();
            using (var initial = await OpenGated(provider))
            using (var seed = await OpenContentStore(initial.Client))
            {
                seed.HashHookForTests = _ => 7;
                await ApplyItems(seed, new Item(1, 10, "a", 100, 1), new Item(1, 10, "b", 200, 1));
                await SaveCheckpoint(initial.Manager, seed);
            }

            using var inRound2 = new SemaphoreSlim(0, 1);
            using var releaseRound2 = new SemaphoreSlim(0, 1);
            int verifyReads = 0;
            using var reopened = await OpenGated(provider);
            using var store = await OpenContentStore(reopened.Client);
            store.HashHookForTests = _ => 7;
            provider.OnDataReadAsync = async () =>
            {
                if (Interlocked.Increment(ref verifyReads) == 2)
                {
                    inRound2.Release();
                    Assert.True(await releaseRound2.WaitAsync(GateTimeout));
                }
            };

            var applyTask = Task.Run(() => ApplyItems(store, new Item(2, 20, "d", 400, 1), new Item(1, 10, "c", 300, 1)));
            Assert.True(await inRound2.WaitAsync(GateTimeout));

            var checkpointTask = SaveCheckpoint(reopened.Manager, store);
            for (int i = 0; i < 50 && !checkpointTask.IsCompleted; i++)
            {
                await Task.Yield();
            }
            bool completedMidApply = checkpointTask.IsCompleted;
            provider.OnDataReadAsync = null;
            releaseRound2.Release();
            await Task.WhenAll(applyTask, checkpointTask).WaitAsync(GateTimeout);

            Assert.False(completedMidApply);
        }

        [Fact]
        public async Task FailedMultiRoundApplyPreventsSubsequentCheckpointFromCommittingPartialBatch()
        {
            var provider = new GatedStorageProvider();
            using (var initial = await OpenGated(provider))
            using (var seed = await OpenContentStore(initial.Client))
            {
                seed.HashHookForTests = _ => 7;
                await ApplyItems(seed, new Item(1, 10, "a", 100, 1), new Item(1, 10, "b", 200, 1));
                await SaveCheckpoint(initial.Manager, seed);
            }

            int verifyReads = 0;
            using var reopened = await OpenGated(provider);
            using var store = await OpenContentStore(reopened.Client);
            store.HashHookForTests = _ => 7;
            provider.OnDataReadAsync = () =>
            {
                if (Interlocked.Increment(ref verifyReads) == 2)
                {
                    throw new IOException("simulated storage read failure in round 2");
                }
                return Task.CompletedTask;
            };

            await Assert.ThrowsAsync<IOException>(() => ApplyItems(store, new Item(2, 20, "d", 400, 1), new Item(1, 10, "c", 300, 1)));
            provider.OnDataReadAsync = null;

            await Assert.ThrowsAsync<InvalidOperationException>(() => store.BeginCheckpointAsync());
        }

        [Fact]
        public void OwnStoresOnlyForTestsSelectsStandaloneStoresWhenHostWouldBeAdmitted()
        {
            var plan = Write(InnerJoinOnZero(InnerJoinOnZero(InnerJoinOnZero(InnerJoinOnZero(WideTable("fact", 8), "d1"), "d2"), "d3"), "d4"), 13);
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);
            var connectors = CreateConnectors();
            bool previous = LateMaterializationPass.OwnStoresOnlyForTests;
            LateMaterializationPass.OwnStoresOnlyForTests = true;
            try
            {
                var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);
                var selection = report.OwnStores();
                Assert.NotEmpty(selection);
            }
            finally
            {
                LateMaterializationPass.OwnStoresOnlyForTests = previous;
            }
        }

        [Fact]
        public async Task ZeroNetRowWithCollisionInSameBatchRetiresItsHeapSlot()
        {
            using var stream = await Open();
            using var store = await OpenContentStore(stream.Client);
            store.HashHookForTests = _ => 7;

            var first = await ApplyItems(
                store,
                new Item(1, 10, "a", 100, 1),
                new Item(1, 10, "a", 100, -1),
                new Item(1, 10, "b", 200, 1));
            await ApplyItems(store, new Item(1, 10, "b", 200, -1));
            await SaveCheckpoint(stream.Manager, store);
            await SaveCheckpoint(stream.Manager, store);

            Assert.False(store.Store.Heap.IsLive(first[0]));
            Assert.Equal(0, store.Store.RowCount);
        }

        [Fact]
        public async Task ChurnOfTwoCollidingRowsDoesNotGrowTheIndex()
        {
            using var stream = await Open();
            using var store = await OpenContentStore(stream.Client);
            store.HashHookForTests = _ => 7;

            for (int cycle = 0; cycle < 100; cycle++)
            {
                await ApplyItems(store, new Item(1, 10, "a", 100, 1), new Item(1, 10, "b", 200, 1));
                await ApplyItems(store, new Item(1, 10, "a", 100, -1), new Item(1, 10, "b", 200, -1));
            }

            long before = store.Collisions;
            await ApplyItems(store, new Item(1, 10, "a", 100, 1));
            long probeCollisions = store.Collisions - before;

            Assert.True(probeCollisions <= 2, $"Expected at most 2 probe collisions after 100 churn cycles of 2 rows, got {probeCollisions}.");
        }

        [Fact]
        public async Task ApplyAsyncSupportsAlwaysNullColumnInputs()
        {
            using var stream = await Open();
            var layout = new RowStoreHostLayout(3, [0, 1], [0, 1], [2])
            {
                DeferredPositions = [2],
                StoredColumnOfPosition = [0]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);

            using var keys = Column.Create(GlobalMemoryManager.Instance);
            keys.Add(new Int64Value(1));
            keys.Add(new Int64Value(2));
            var batch = new EventBatchData([keys, AlwaysNullColumn.Instance, AlwaysNullColumn.Instance]);
            using var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance) { 1, 1 };
            using var references = Column.Create(GlobalMemoryManager.Instance);

            await store.ApplyAsync(batch, weights, references);

            Assert.Equal(2, references.Count);
        }

        [Fact]
        public void ForceOnWithReferencedRootRelationSerializesRewrittenPlan()
        {
            var sharedRoot = new RootRelation()
            {
                Input = WideTable("plain_fact", 8),
                Names = ["k", "c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"]
            };
            var sink = Write(
                InnerJoinOnZero(
                    InnerJoinOnZero(
                        new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 9 },
                        "plain_d1"),
                    "plain_d2"),
                11).Relations[0];
            var plan = new Plan() { Relations = [sharedRoot, sink] };
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);

            var selection = LateMaterializationPass.Analyze(plan, null, functions, 1, everyPlace: true).OwnStores();
            Assert.DoesNotContain(sharedRoot, selection.Keys);
            LateMaterializationPass.Run(plan, null, functions, 1, own: selection);
            Assert.Same(sharedRoot, plan.Relations[0]);
            var json = SubstraitSerializer.SerializeToJson(plan);

            Assert.NotEmpty(json);
        }

        [Fact]
        public void MidPlanProjectCostChargesEveryStoredColumnKeepKeyAndFetch()
        {
            var expressions = new List<Expression>();
            for (int i = 1; i <= 8; i++)
            {
                expressions.Add(new ScalarFunction()
                {
                    ExtensionUrn = FunctionsString.Urn,
                    ExtensionName = FunctionsString.Concat,
                    Arguments = [Field(i), new StringLiteral() { Value = "!" }]
                });
            }
            var project = new ProjectRelation()
            {
                Input = WideTable("plain", 8),
                Expressions = expressions,
                Emit = [0, 9, 10, 11, 12, 13, 14, 15, 16]
            };
            var plan = Write(InnerJoinOnZero(InnerJoinOnZero(project, "plain_d1"), "plain_d2"), 11);
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);

            var report = LateMaterializationPass.Analyze(plan, null, functions, 1);

            var place = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, project));
            Assert.True(place.Cost >= 8 * 16 + 2 * 8 + 16 + 40, $"Expected cost >= 200 (heap 128 + refs 16 + fetch 16 + index 40), got {place.Cost}.");
            Assert.False(place.Admitted);
        }

        [Fact]
        public void OutputPositionsMapsUnionAllEmitToPostEmitColumns()
        {
            var left = WideTable("plain_a", 9);
            var right = WideTable("plain_b", 9);
            var union = new SetRelation()
            {
                Operation = SetOperation.UnionAll,
                Inputs = [left, right],
                Emit = [0, 2, 3, 4, 5, 6, 7, 8, 9, 1]
            };
            var filter = new FilterRelation()
            {
                Input = union,
                Condition = Compare(FunctionsComparison.GreaterThan, Field(9), new NumericLiteral() { Value = 1 })
            };
            var plan = Write(InnerJoinOnZero(InnerJoinOnZero(InnerJoinOnZero(InnerJoinOnZero(filter, "plain_d1"), "plain_d2"), "plain_d3"), "plain_d4"), 14);
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);

            var report = LateMaterializationPass.Analyze(plan, null, functions, 1);

            var place = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, union));
            Assert.Equal([1, 2, 3, 4, 5, 6, 7, 8], place.Positions);
        }

    }
}
