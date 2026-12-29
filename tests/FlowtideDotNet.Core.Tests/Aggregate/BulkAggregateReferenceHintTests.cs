using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests.Aggregate;

public class BulkAggregateReferenceHintTests
{
    private static DirectFieldReference Field(int field) => new()
    {
        ReferenceSegment = new StructReferenceSegment() { Field = field }
    };

    private static Plan PhysicalPlan(bool includeHints, bool checkHere = true)
    {
        var source = new ReadRelation()
        {
            NamedTable = new NamedTable() { Names = ["t"] },
            BaseSchema = new NamedStruct()
            {
                Names = ["k", "amount", "text"],
                Struct = new Struct() { Types = [new Int64Type(), new Int64Type(), new StringType()] }
            }
        };
        var store = new StoreDataColumnsRelation()
        {
            Input = source,
            RowStore = new RowStoreDefinition() { Name = "own", StoredColumns = [2] }
        };
        var aggregate = new AggregateRelation()
        {
            Input = store,
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(2)] }],
            Measures =
            [
                new AggregateMeasure()
                {
                    Measure = new AggregateFunction()
                    {
                        ExtensionUrn = FunctionsArithmetic.Urn,
                        ExtensionName = FunctionsArithmetic.Sum,
                        Arguments = [Field(1)]
                    }
                }
            ]
        };
        var fetch = new FetchRequiredColumnsRelation()
        {
            Input = aggregate,
            Fetches = [new RowStoreFetch() { StoreName = "own", ReferenceColumn = 0, Columns = [0] }],
            Emit = [2, 1]
        };
        var plan = new Plan()
        {
            Relations =
            [
                new WriteRelation()
                {
                    Input = fetch,
                    NamedObject = new NamedTable() { Names = ["output"] },
                    TableSchema = new NamedStruct() { Names = ["text", "sum"] }
                }
            ]
        };
        var copy = new SubstraitDeserializer().Deserialize(SubstraitSerializer.Serialize(plan, includeHints));
        var copiedAggregate = (AggregateRelation)((FetchRequiredColumnsRelation)((WriteRelation)copy.Relations[0]).Input).Input;
        if (!checkHere)
        {
            // Unmarked: only the build can mark it
            Assert.False(copiedAggregate.Hint.Optimizations.Properties.ContainsKey("GROUPS_ON_REFERENCE"));
            return copy;
        }
        RowReferencePlanValidator.Validate(copy.Relations);
        // The check at build marks it, whatever the plan carried
        Assert.True(copiedAggregate.Hint.Optimizations.Properties.ContainsKey("GROUPS_ON_REFERENCE"));
        return copy;
    }

    [Fact]
    public async Task TheBuildMarksAnUnmarkedPlanThatGroupsOnAReference()
    {
        var table = new DifferentialTable("t", 3);
        table.Load(new object?[] { 1L, 10L, "a" });
        await using var stream = new DifferentialStream(
            () => PhysicalPlan(false, checkHere: false),
            builder => builder.SetOptimizerSettings(new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off }),
            table);
        await stream.StartAsync();
        await WaitUntil(() => stream.Result().SequenceEqual(new[] { "a|10" }) && stream.Saved > 0);

        table.SuppressDeltaWatermarks = true;
        table.Upsert(new object?[] { 1L, 20L, "a" });
        await TriggerAndWaitSent(stream, table);
        int saved = stream.Saved;
        await stream.Stream.TriggerCheckpoint();
        await WaitUntil(() => stream.Saved > saved && stream.Covered);

        Assert.Empty(stream.Failures);
        Assert.Equal(new[] { "a|20" }, stream.Result());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReferenceGroupingEmitsAtCheckpointsAfterPlanSerialization(bool includeHints)
    {
        var table = new DifferentialTable("t", 3);
        table.Load(new object?[] { 1L, 10L, "a" });
        await using var stream = new DifferentialStream(
            () => PhysicalPlan(includeHints),
            builder => builder.SetOptimizerSettings(new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off }),
            table);
        await stream.StartAsync();
        await WaitUntil(() => stream.Result().SequenceEqual(new[] { "a|10" }) && stream.Saved > 0);

        table.SuppressDeltaWatermarks = true;
        table.Upsert(new object?[] { 1L, 20L, "a" });
        await TriggerAndWaitSent(stream, table);
        int saved = stream.Saved;
        await stream.Stream.TriggerCheckpoint();
        await WaitUntil(() => stream.Saved > saved && stream.Covered);

        Assert.Empty(stream.Failures);
        Assert.Equal(new[] { "a|20" }, stream.Result());
    }

    [Fact]
    public async Task ChangedAndDeletedGroupsCheckpointWithoutWatermarksAndRecover()
    {
        var table = new DifferentialTable("t", 3);
        table.Load(new object?[] { 1L, 10L, "a" }, new object?[] { 2L, 15L, "a" });
        await using var stream = new DifferentialStream(
            () => PhysicalPlan(false),
            builder => builder.SetOptimizerSettings(new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off }),
            table);
        await stream.StartAsync();
        await WaitUntil(() => stream.Result().SequenceEqual(new[] { "a|25" }) && stream.Saved > 0);
        table.SuppressDeltaWatermarks = true;

        async Task Checkpoint(params string[] expected)
        {
            await TriggerAndWaitSent(stream, table);
            int saved = stream.Saved;
            await stream.Stream.TriggerCheckpoint();
            await WaitUntil(() => stream.Saved > saved && stream.Covered);
            Assert.Empty(stream.Failures);
            Assert.Empty(stream.Negative());
            Assert.Equal(expected, stream.Result());
        }

        // One row leaves a shared reference alive
        table.Upsert(new object?[] { 1L, 20L, "b" });
        await Checkpoint("a|15", "b|20");
        // The last old row retires its reference
        table.Delete(2);
        await Checkpoint("b|20");
        table.Delete(1);
        await Checkpoint();
        await stream.RestartAsync();
        Assert.Empty(stream.Result());
        table.Upsert(new object?[] { 3L, 30L, "c" });
        await Checkpoint("c|30");
    }

    private static async Task TriggerAndWaitSent(DifferentialStream stream, DifferentialTable table)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        while (Volatile.Read(ref table.Sent) != Volatile.Read(ref table.Enqueued))
        {
            await stream.TriggerAsync();
            if (Volatile.Read(ref table.Sent) == Volatile.Read(ref table.Enqueued))
            {
                break;
            }
            await Task.Delay(10, timeout.Token);
        }
    }

    private static async Task WaitUntil(Func<bool> done)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        while (!done())
        {
            await Task.Delay(10, timeout.Token);
        }
    }
}
