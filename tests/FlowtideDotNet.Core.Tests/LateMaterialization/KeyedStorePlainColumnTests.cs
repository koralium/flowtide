using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Hash;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.IfThen;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class KeyedStorePlainColumnTests
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task NaturalPayloadHashCollisionInAValidKeyedProjectionPreservesBothRows(bool keyed)
        {
            const long alternateSecond = -7683720539166127268L;
            var input = Read("t", false);
            input.BaseSchema.Struct!.Types[0] = new DecimalType();
            var condition = Compare(FunctionsComparison.Equal,
                new CastExpression() { Expression = Field(0), Type = new StringType() },
                new StringLiteral() { Value = 1.0m.ToString() });
            Expression Choose(long alternate) => new IfThenExpression()
            {
                Ifs = [new IfClause() { If = condition, Then = new NumericLiteral() { Value = 0 } }],
                Else = new NumericLiteral() { Value = alternate }
            };
            var project = new ProjectRelation()
            {
                Input = input,
                Expressions = [Choose(1), Choose(alternateSecond)],
                Emit = [0, 4, 5]
            };
            Assert.False(KeyedStoreRule.Holds(project, [1, 2]));
            var relation = new StoreDataColumnsRelation()
            {
                Input = project,
                RowStore = new RowStoreDefinition() { Name = "s", StoredColumns = [1, 2] },
                Keyed = keyed
            };
            var plan = Write(new FetchRequiredColumnsRelation()
            {
                Input = relation,
                Fetches = [new RowStoreFetch() { ReferenceColumn = 1, StoreName = "s", Columns = [0, 1] }],
                Emit = [0, 2, 3]
            }, 3);
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);
            if (keyed)
            {
                Assert.Throws<InvalidOperationException>(() => RowReferencePlanValidator.Validate(plan.Relations, functions, 1));
                return;
            }
            RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
            var allocator = GlobalMemoryManager.Instance;
            using var source = new EventBatchData([Column.Create(allocator)]);
            source.Columns[0].Add(new DecimalValue(1.0m));
            source.Columns[0].Add(new DecimalValue(1.00m));
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            var firstExpression = ColumnProjectCompiler.Compile(project.Expressions[0], functions);
            var secondExpression = ColumnProjectCompiler.Compile(project.Expressions[1], functions);
            for (int row = 0; row < 2; row++)
            {
                batch.Columns[0].Add(source.Columns[0].GetValueAt(row, default));
                firstExpression(source, row, (Column)batch.Columns[1]);
                secondExpression(source, row, (Column)batch.Columns[2]);
            }
            Assert.Equal(0, batch.Columns[1].GetValueAt(0, default).AsLong);
            Assert.Equal(0, batch.Columns[2].GetValueAt(0, default).AsLong);
            Assert.Equal(1, batch.Columns[1].GetValueAt(1, default).AsLong);
            Assert.Equal(alternateSecond, batch.Columns[2].GetValueAt(1, default).AsLong);
            Assert.Equal(RowIdentityHash.HashRow(batch.Columns, [1, 2], 0), RowIdentityHash.HashRow(batch.Columns, [1, 2], 1));
            using var stream = await Open();
            var layout = new RowStoreHostLayout(3, [0], [0], [1, 2])
            {
                DeferredPositions = [1, 2],
                StoredColumnOfPosition = [0, 1]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout,
                new RowHeapOptions(), allocator, keyed);
            using var weights = new PrimitiveList<int>(allocator);
            weights.Add(1);
            weights.Add(1);
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            using var requested = Column.Create(allocator);
            requested.Add(references.GetValueAt(1, default));
            using var output = Column.Create(allocator);
            using var reader = store.Store.CreateReader();
            await reader.GatherAsync(requested, 1, [1], [output], new int[1]);

            Assert.Equal(alternateSecond, output.GetValueAt(0, default).AsLong);
            Assert.NotEqual(references.GetValueAt(0, default).AsLong, references.GetValueAt(1, default).AsLong);
        }

        [Fact]
        public void KeptReferenceDependencySurvivesAnIntermediateFilter()
        {
            var fetch = new FetchRequiredColumnsRelation()
            {
                Input = Read("t", true),
                Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "t", Columns = [0] }]
            };
            var project = new ProjectRelation()
            {
                Input = fetch,
                Expressions = [new ScalarFunction()
                {
                    ExtensionUrn = FunctionsString.Urn,
                    ExtensionName = FunctionsString.Concat,
                    Arguments = [Field(3), new StringLiteral() { Value = "!" }]
                }],
                Emit = [0, 2, 4]
            };
            Assert.True(KeyedStoreRule.Holds(project, [2]));
            project.Input = new FilterRelation() { Input = fetch, Condition = new BoolLiteral() { Value = true } };
            Assert.True(KeyedStoreRule.Holds(project, [2]), "The filter preserves the kept reference and its fetched column.");
        }

        private static async Task<ulong[]> Apply(RowContentStore store, params decimal[] values)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            var result = new DataValueContainer();
            var cast = new ColumnCastImplementations.CastToStringContainer();
            foreach (var value in values)
            {
                var input = new DecimalValue(value);
                batch.Columns[0].Add(input);
                batch.Columns[1].Add(ColumnCastImplementations.CastToString(input, result, cast));
                weights.Add(1);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            return Enumerable.Range(0, values.Length).Select(i => (ulong)references.GetValueAt(i, default).AsLong).ToArray();
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(false, true)]
        public async Task ComparerEqualKeptDecimalsCannotAliasDifferentComputedStrings(bool keyed, bool sameBatch)
        {
            var project = new ProjectRelation()
            {
                Input = Read("t", false),
                Expressions = [new CastExpression() { Expression = Field(0), Type = new StringType() }],
                Emit = [0, 4]
            };
            Assert.False(KeyedStoreRule.Holds(project, [1]));
            Assert.Equal(0, DataValueComparer.Instance.Compare(new DecimalValue(1.0m), new DecimalValue(1.00m)));
            using var stream = await Open();
            var layout = new RowStoreHostLayout(2, [0], [0], [1])
            {
                DeferredPositions = [1],
                StoredColumnOfPosition = [0]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout,
                new RowHeapOptions(), GlobalMemoryManager.Instance, keyed);
            store.HashHookForTests = _ => 7;
            ulong first;
            ulong second;
            if (sameBatch)
            {
                var references = await Apply(store, 1.0m, 1.00m);
                first = references[0];
                second = references[1];
            }
            else
            {
                first = (await Apply(store, 1.0m))[0];
                second = (await Apply(store, 1.00m))[0];
            }

            using var reader = store.Store.CreateReader();
            using var requested = Column.Create(GlobalMemoryManager.Instance);
            requested.Add(new RowRefValue(second));
            using var output = Column.Create(GlobalMemoryManager.Instance);
            await reader.GatherAsync(requested, 1, [0], [output], new int[1]);

            Assert.Equal(1.00m.ToString(), output.GetValueAt(0, default).AsString.ToString());
            Assert.NotEqual(first, second);
        }
    }
}
