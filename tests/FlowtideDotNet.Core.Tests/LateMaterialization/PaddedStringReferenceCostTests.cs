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
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class PaddedStringReferenceCostTests(Xunit.Abstractions.ITestOutputHelper output)
{
    private sealed class AuditSources : RegexConnectorSourceFactory
    {
        public AuditSources() : base("*") { }

        public override FlowtideDotNet.Base.Vertices.IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSource(readRelation, new DifferentialTable(readRelation.NamedTable.DotSeperated, readRelation.BaseSchema.Names.Count), functionsRegister);

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);

        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation)
            => readRelation.NamedTable.DotSeperated.StartsWith("plain") ? null : ["k"];
    }

    private sealed class AuditSinks : RegexConnectorSinkFactory
    {
        public AuditSinks() : base("*") { }

        public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation) => null;

        public override FlowtideDotNet.Base.Vertices.IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSink();

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            => new("test", writeRelation.NamedObject.DotSeperated, default);
    }

    private static ReadRelation Table(string name, int payload, SubstraitBaseType type)
    {
        var names = new List<string>() { "k" };
        var types = new List<SubstraitBaseType>() { new Int64Type() };
        for (int i = 0; i < payload; i++)
        {
            names.Add("c" + i);
            types.Add(type);
        }
        return new ReadRelation()
        {
            NamedTable = new NamedTable() { Names = [name] },
            BaseSchema = new NamedStruct() { Names = names, Struct = new Struct() { Types = types } }
        };
    }

    private static Relation Join(Relation left, string rightName)
    {
        return new MergeJoinRelation()
        {
            Left = left,
            Right = Table(rightName, 0, new Int64Type()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(left.OutputLength)]
        };
    }

    private static (ConnectorManager connectors, FunctionsRegister functions) Context()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new AuditSources());
        connectors.AddSink(new AuditSinks());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        return (connectors, functions);
    }

    private static int NullReferenceOverhead()
    {
        using var values = Column.Create(GlobalMemoryManager.Instance);
        using var references = Column.Create(GlobalMemoryManager.Instance);
        values.Add(new StringValue(new string('x', 28)));
        references.Add(new RowRefValue(1));
        values.Add(NullValue.Instance);
        references.Add(NullValue.Instance);
        Assert.True(values.GetValueAt(1, default).IsNull);
        Assert.True(references.GetValueAt(1, default).IsNull);
        return references.GetByteSize(1, 1) - values.GetByteSize(1, 1);
    }

    [Fact]
    public void ANullReferenceTakesFourMoreBytesThanANullString()
    {
        Assert.Equal(4, NullReferenceOverhead());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStoreBeforePaddedStringUnionAccountsForLargerNullReferences(bool buildStream)
    {
        var (connectors, functions) = Context();
        var source = Table("plain_src", 1, new StringType());
        // Four joins admit the store before crossing its union
        Relation pre = source;
        for (int i = 0; i < 4; i++)
        {
            pre = Join(pre, "p" + i);
        }
        var exchange = new ExchangeRelation()
        {
            Input = pre,
            PartitionCount = 10,
            ExchangeKind = new ScatterExchangeKind() { Fields = [Field(0)] },
            Targets = [new StandardOutputExchangeTarget() { PartitionIds = [0] }]
        };
        var scattered = new StandardOutputExchangeReferenceRelation()
        {
            RelationId = 0,
            TargetId = 0,
            ReferenceOutputLength = pre.OutputLength
        };

        var nullSource = Table("n1", 0, new Int64Type());
        var exprs = new List<Expression>();
        var emit = new List<int>() { 0 };
        for (int i = 0; i < 5; i++)
        {
            exprs.Add(new NullLiteral());
            emit.Add(1 + i);
        }
        var nullBranch = new ProjectRelation()
        {
            Input = nullSource,
            Expressions = exprs,
            Emit = emit
        };

        var union = new SetRelation()
        {
            Operation = SetOperation.UnionAll,
            Inputs = [scattered, nullBranch]
        };

        Relation cur = union;
        for (int i = 0; i < 60; i++)
        {
            cur = Join(cur, "d" + i);
        }
        var plan = new Plan()
        {
            Relations =
            [
                exchange,
                new WriteRelation()
                {
                    Input = cur,
                    NamedObject = new NamedTable() { Names = ["out"] },
                    TableSchema = new NamedStruct() { Names = Enumerable.Range(0, cur.OutputLength).Select(i => "c" + i).ToList() }
                }
            ]
        };

        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        LateMaterializationReport report;
        if (buildStream)
        {
            var builder = new FlowtideBuilder("padded-reference-cost-" + Guid.NewGuid().ToString("N"))
                .AddPlan(plan, false)
                .AddConnectorManager(connectors)
                .SetLateMaterializationMinimumSaving(1)
                .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 160, MinCachePageCount = 160 });
            // No tries: the source's store alone is what is measured
            var settings = builder.OptimizerSettings;
            settings.LateMaterializationTrialBudget = 0;
            builder.SetOptimizerSettings(settings);
            await using var stream = builder.Build();
            report = builder.LateMaterializationReport!;
        }
        else
        {
            report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: 1);
        }
        var mid = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, source));
        output.WriteLine($"Source found: {mid != null}; admitted: {mid?.Admitted}; net: {mid?.Net}");
        if (mid?.Admitted == true)
        {
            Assert.Empty(report.Skipped);
            if (!buildStream)
            {
                LateMaterializationPass.Place(plan, report);
                LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
                RowStorePlaces.Remove(plan.Relations);
            }
            Assert.True(RowStoreHostCollector.UsesRowStores(plan.Relations));
            RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        }
        // Null strings have offsets; null references have eight bytes
        var afterUnionCopies = Math.Max(0, (mid?.Saving ?? 0) - 128) / 32.0;
        var nullOverhead = afterUnionCopies * 9 * NullReferenceOverhead();
        Assert.False(mid?.Admitted == true && mid.Net < nullOverhead,
            $"Saving {mid?.Saving}, cost {mid?.Cost}, net {mid?.Net} omits at least {nullOverhead} bytes of null-reference overhead. " +
            "The old estimate gives net 152; accounting for nulls lowers it to -64.");
    }

}
