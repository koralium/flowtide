using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class KeyedStoreRuleFilterTests
{
    private static FetchRequiredColumnsRelation Fetched()
    {
        return new FetchRequiredColumnsRelation()
        {
            Input = Read("t", true),
            Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0] }]
        };
    }

    private static ScalarFunction Text(int field)
    {
        return new ScalarFunction()
        {
            ExtensionUrn = FunctionsString.Urn,
            ExtensionName = FunctionsString.Concat,
            Arguments = [Field(field), new StringLiteral() { Value = "!" }]
        };
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void MultiplePermutedFiltersRequireTheFetchedValuesReferenceToRemain(bool keepReference)
    {
        var fetch = Fetched();
        fetch.Emit = [3, 2, 0];
        var first = new FilterRelation()
        {
            Input = fetch,
            Condition = new BoolLiteral() { Value = true },
            Emit = [1, 0, 2, 1]
        };
        var second = new FilterRelation()
        {
            Input = first,
            Condition = new BoolLiteral() { Value = true },
            Emit = [3, 2, 1]
        };
        var project = new ProjectRelation()
        {
            Input = second,
            Expressions = [Text(2)],
            Emit = keepReference ? [0, 1, 3] : [1, 3]
        };

        Assert.Equal(keepReference, KeyedStoreRule.Holds(project, [keepReference ? 2 : 1]));
    }

    [Theory]
    [InlineData(false, -1)]
    [InlineData(false, 99)]
    [InlineData(true, -1)]
    [InlineData(true, 99)]
    public void InvalidFetchOrFilterEmitFailsClosedWithoutAnIndexingException(bool onFetch, int invalid)
    {
        var fetch = Fetched();
        Relation input;
        if (onFetch)
        {
            fetch.Emit = [invalid, 3];
            input = fetch;
        }
        else
        {
            input = new FilterRelation()
            {
                Input = fetch,
                Condition = new BoolLiteral() { Value = true },
                Emit = [invalid, 3]
            };
        }
        var project = new ProjectRelation()
        {
            Input = input,
            Expressions = [Text(1)],
            Emit = [0, 2]
        };
        var store = new StoreDataColumnsRelation()
        {
            Input = project,
            RowStore = new RowStoreDefinition() { Name = "s", StoredColumns = [1] },
            Keyed = true
        };
        var plan = Write(new FetchRequiredColumnsRelation()
        {
            Input = store,
            Fetches = [new RowStoreFetch() { ReferenceColumn = 1, StoreName = "s", Columns = [0] }],
            Emit = [0, 2]
        }, 2);
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);

        Assert.False(KeyedStoreRule.Holds(project, [1]));
        Assert.Throws<InvalidOperationException>(() => RowReferencePlanValidator.Validate(plan.Relations, functions, 1));
    }
}
