using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.ReadMerge;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests.OptimizerTests;

public class ReadMergeScalarFilterTests
{
    [Theory]
    [InlineData("Topic", "topic")]
    public void CaseSensitiveSourceNamesStaySeparate(string first, string second)
    {
        AssertSourcesStaySeparate([first], [second]);
    }

    [Fact]
    public void DifferentQualifiedSourceNamesStaySeparate()
    {
        AssertSourcesStaySeparate(["dbo", "a.b"], ["dbo.a", "b"]);
    }

    private static void AssertSourcesStaySeparate(List<string> first, List<string> second)
    {
        ReadRelation Read(List<string> name) => new()
        {
            NamedTable = new NamedTable { Names = name },
            BaseSchema = new NamedStruct { Names = ["value"], Struct = new Struct { Types = [new AnyType()] } }
        };
        var left = Read(first);
        var right = Read(second);
        Assert.NotEqual(left.NamedTable, right.NamedTable);
        var union = new SetRelation { Operation = SetOperation.UnionAll, Inputs = [left, right] };
        var plan = new Plan { Relations = [union] };

        ReadMergeOptimizer.Optimize(plan);

        Assert.Single(plan.Relations);
        Assert.Same(left, union.Inputs[0]);
        Assert.Same(right, union.Inputs[1]);
    }

    [Fact]
    public void PositiveIntegerFiltersStillAcceptRowsAfterMerging()
    {
        const string sql = """
            CREATE TABLE t (value any);
            INSERT INTO output
            SELECT value FROM t WHERE 1
            UNION ALL
            SELECT value FROM t WHERE 2;
            """;

        Plan Build(bool merge)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(sql);
            return ReadMergePlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings { OneReadPerTable = merge });
        }

        List<ReadRelation> Reads(Plan plan)
        {
            var collector = new ReadCollector();
            collector.VisitPlan(plan);
            return collector.Reads;
        }

        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        using var batch = new EventBatchData(Array.Empty<IColumn>());
        var separate = Reads(Build(false));
        Assert.Equal(2, separate.Count);
        Assert.All(separate, read => Assert.True(ColumnBooleanCompiler.Compile(read.Filter!, functions)(batch, 0)));

        // Not shared: OR would not take what these filters pass
        var kept = Reads(Build(true));
        Assert.Equal(2, kept.Count);
        Assert.All(kept, read => Assert.True(ColumnBooleanCompiler.Compile(read.Filter!, functions)(batch, 0)));
    }

    private sealed class ReadCollector : OptimizerBaseVisitor
    {
        public List<ReadRelation> Reads { get; } = [];

        public override Relation VisitReadRelation(ReadRelation readRelation, object state)
        {
            Reads.Add(readRelation);
            return readRelation;
        }
    }
}
