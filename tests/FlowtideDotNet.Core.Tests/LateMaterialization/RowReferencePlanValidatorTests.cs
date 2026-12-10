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

using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class RowReferencePlanValidatorTests
    {
        private static ReadRelation Read(string table, string? store, params int[] stored)
        {
            return new ReadRelation()
            {
                BaseSchema = new NamedStruct() { Names = ["a", "b", "c"] },
                NamedTable = new NamedTable() { Names = [table] },
                RowStore = store == null ? null : new RowStoreDefinition() { Name = store, StoredColumns = stored.ToList() }
            };
        }

        private static FetchRequiredColumnsRelation Fetch(Relation input, int reference, string store, int[] columns, List<int>? emit = null)
        {
            return new FetchRequiredColumnsRelation()
            {
                Input = input,
                Fetches = [new RowStoreFetch() { ReferenceColumn = reference, StoreName = store, Columns = columns.ToList() }],
                Emit = emit
            };
        }

        private static WriteRelation Write(Relation input)
        {
            var names = new List<string>();
            for (int i = 0; i < input.OutputLength; i++)
            {
                names.Add("c" + i);
            }
            return new WriteRelation()
            {
                Input = input,
                NamedObject = new NamedTable() { Names = ["output"] },
                TableSchema = new NamedStruct() { Names = names }
            };
        }

        private static string Refused(params Relation[] relations)
        {
            return Assert.Throws<InvalidOperationException>(() => RowReferencePlanValidator.Validate(relations)).Message;
        }

        private static StoreDataColumnsRelation Own(Relation input, string name, int[] stored)
        {
            return new StoreDataColumnsRelation()
            {
                Input = input,
                RowStore = new RowStoreDefinition() { Name = name, StoredColumns = stored.ToList() }
            };
        }

        private static AggregateRelation GroupedBy(Relation input, int field)
        {
            var grouping = new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = field } };
            return new AggregateRelation() { Input = input, Groupings = [new AggregateGrouping() { GroupingExpressions = [grouping] }] };
        }

        private static ReadRelation Contented(string? rowStore, int[] rowStored, string contentStore, params int[] contentStored)
        {
            var read = Read("t", rowStore, rowStored);
            read.ContentStore = new RowStoreDefinition() { Name = contentStore, StoredColumns = contentStored.ToList() };
            return read;
        }

        [Fact]
        public void AReadsContentStoreIsFetchedAndGroupedOn()
        {
            // a, then the content reference: fetched before the sink
            RowReferencePlanValidator.Validate([Write(Fetch(Contented(null, [], "texts", 1, 2), 1, "texts", [0, 1], [0, 2, 3]))]);

            // Both stores: the content reference stands before the row reference
            var both = new FetchRequiredColumnsRelation()
            {
                Input = Contented("rows", [2], "texts", 1),
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 1, StoreName = "texts", Columns = [0] },
                    new RowStoreFetch() { ReferenceColumn = 2, StoreName = "rows", Columns = [0] }
                ],
                Emit = [0, 3, 4]
            };
            RowReferencePlanValidator.Validate([Write(both)]);

            // Equal values, one reference: an aggregate may group on it
            RowReferencePlanValidator.Validate([Write(Fetch(GroupedBy(Contented(null, [], "texts", 1, 2), 1), 0, "texts", [0, 1], [1, 2]))]);
            // The row store's reference beside it is still one a row
            var message = Refused(Write(Fetch(GroupedBy(Contented("rows", [2], "texts", 1), 2), 0, "rows", [0], [1])));
            Assert.Contains("which a source holds by its key", message);
        }

        [Theory]
        [InlineData(0, "names its row store and its content store")]
        [InlineData(1, "is in row store")]
        [InlineData(2, "stores no column")]
        [InlineData(3, "the relation has 3")]
        [InlineData(4, "twice")]
        [InlineData(5, "gets row references of row store 'texts'")]
        public void AContentStoreThatCannotWorkIsRefused(int shape, string reason)
        {
            Relation relation = shape switch
            {
                0 => Fetch(Contented("rows", [2], "rows", 1), 1, "rows", [0], [0, 3]),
                1 => Fetch(Contented("rows", [1], "texts", 1), 1, "texts", [0], [0, 3]),
                2 => Contented(null, [], "texts"),
                3 => Contented(null, [], "texts", 3),
                4 => Contented(null, [], "texts", 1, 1),
                // The reference of the content store reaches the sink unfetched
                _ => Contented(null, [], "texts", 1, 2)
            };
            Assert.Contains(reason, Refused(Write(relation)));
        }

        [Fact]
        public void AnAggregateMayNotGroupOnAKeyedStoresReference()
        {
            // An own store: equal values, one reference, one group
            RowReferencePlanValidator.Validate([Write(Fetch(GroupedBy(Own(Read("t", null), "own", [1, 2]), 1), 0, "own", [0, 1], [1, 2]))]);

            // A source's store: a reference per row
            var message = Refused(Write(Fetch(GroupedBy(Read("t", "rows", 1, 2), 1), 0, "rows", [0, 1], [1, 2])));
            Assert.Contains("which a source holds by its key", message);
        }

        [Fact]
        public void AnAggregateMayNotGroupOnAnOwnStoreHoldingAKeyedReference()
        {
            var own = Own(Read("t", "rows", 1, 2), "own", [1]);
            var aggregate = GroupedBy(own, 1);
            var chained = new FetchRequiredColumnsRelation()
            {
                Input = aggregate,
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 0, StoreName = "own", Columns = [0] },
                    new RowStoreFetch() { ReferenceColumn = 1, StoreName = "rows", Columns = [0, 1] }
                ],
                Emit = [2, 3]
            };

            // The outer content reference still distinguishes source keys
            Assert.Throws<InvalidOperationException>(() => RowReferencePlanValidator.Validate([Write(chained)]));
        }

        [Theory]
        [InlineData("measure", "measures")]
        [InlineData("filter", "measures")]
        [InlineData("computed", "groupings")]
        [InlineData("parallel", "parallelism")]
        [InlineData("sets", "gets row references")]
        public void AggregateReferenceReadsAreRejected(string shape, string reason)
        {
            DirectFieldReference Reference() => new() { ReferenceSegment = new StructReferenceSegment() { Field = 1 } };
            var aggregate = GroupedBy(Own(Read("t", null), "own", [1, 2]), 1);
            var measure = new AggregateMeasure()
            {
                Measure = new AggregateFunction()
                {
                    ExtensionUrn = FunctionsAggregateGeneric.Urn,
                    ExtensionName = FunctionsAggregateGeneric.Count,
                    Arguments = []
                }
            };
            aggregate.Measures = [measure];
            switch (shape)
            {
                case "measure":
                    measure.Measure.Arguments.Add(Reference());
                    break;
                case "filter":
                    measure.Filter = Reference();
                    break;
                case "computed":
                    aggregate.Groupings![0].GroupingExpressions = [new ScalarFunction()
                    {
                        ExtensionUrn = FunctionsString.Urn,
                        ExtensionName = FunctionsString.Concat,
                        Arguments = [Reference(), new StringLiteral() { Value = "!" }]
                    }];
                    break;
                case "sets":
                    aggregate.Groupings!.Add(new AggregateGrouping() { GroupingExpressions = [] });
                    break;
            }
            var error = Assert.Throws<InvalidOperationException>(() =>
                RowReferencePlanValidator.Validate([aggregate], parallelism: shape == "parallel" ? 2 : 1));
            Assert.Contains(reason, error.Message);
        }

        [Fact]
        public void AStoreOfItsOwnThatIsFetchedBeforeTheSinkPasses()
        {
            RowReferencePlanValidator.Validate([Write(Fetch(Own(Read("t", null), "own", [1, 2]), 1, "own", [0, 1], [0, 2, 3]))]);
        }

        [Fact]
        public void AStoreOfItsOwnPassesAnotherStoresReferenceOnAndBothAreFetched()
        {
            var hosted = Read("t", "rows", 2);
            var own = Own(hosted, "own", [1]);
            var first = Fetch(own, 1, "rows", [0]);
            RowReferencePlanValidator.Validate([Write(Fetch(first, 2, "own", [0], [0, 3, 4]))]);
        }

        [Fact]
        public void AStoreOfItsOwnMayStoreAnotherStoresReferenceAndAFetchFollowsIt()
        {
            // t gives key and reference, the store keeps the reference
            var own = Own(Read("t", "rows", 1, 2), "own", [1]);
            var chained = new FetchRequiredColumnsRelation()
            {
                Input = own,
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 1, StoreName = "own", Columns = [0] },
                    new RowStoreFetch() { ReferenceColumn = 2, StoreName = "rows", Columns = [0, 1] }
                ],
                Emit = [0, 3, 4]
            };
            RowReferencePlanValidator.Validate([Write(chained)]);

            // Read back alone, the stored column is a reference again
            var message = Refused(Write(Fetch(Own(Read("t", "rows", 1, 2), "own", [1]), 1, "own", [0], [0, 2])));
            Assert.Contains("gets row references of row store 'rows'", message);

            // A fetch may only follow a reference of its own store
            chained.Fetches[1] = new RowStoreFetch() { ReferenceColumn = 2, StoreName = "own", Columns = [0] };
            Assert.Contains("that column holds references of row store 'rows'", Refused(Write(chained)));
        }

        [Fact]
        public void AReferenceOfAStoreOfItsOwnMustBeFetchedBeforeTheSink()
        {
            Assert.Contains("own", Refused(Write(Own(Read("t", null), "own", [1, 2]))));
        }

        [Fact]
        public void APlanWithoutRowStoresPasses()
        {
            RowReferencePlanValidator.Validate([Write(new FilterRelation() { Condition = new BoolLiteral() { Value = true }, Input = Read("t", null) })]);
        }

        [Fact]
        public void AReferenceThatIsFetchedBeforeTheSinkPasses()
        {
            RowReferencePlanValidator.Validate([Write(Fetch(Read("t", "rows", 1, 2), 1, "rows", [0, 1], [0, 2, 3]))]);
        }

        [Fact]
        public void AReferenceThatReachesASinkIsRefused()
        {
            Assert.Equal(
                "A Write relation gets row references of row store 'rows' in column 1 of an input, it cannot take them. Read the stored columns with a fetch before it.",
                Refused(Write(Read("t", "rows", 1, 2))));
        }

        [Fact]
        public void AFetchThatKeepsTheReferenceDoesNotMakeItAValue()
        {
            Assert.Equal(
                "A Write relation gets row references of row store 'rows' in column 1 of an input, it cannot take them. Read the stored columns with a fetch before it.",
                Refused(Write(Fetch(Read("t", "rows", 1, 2), 1, "rows", [0, 1]))));
        }

        [Fact]
        public void AReferenceInTheRightInputOfAJoinIsRefused()
        {
            var join = new JoinRelation()
            {
                Left = Read("left", null),
                Right = Read("right", "rows", 2),
                Type = JoinType.Inner,
                Expression = new BoolLiteral() { Value = true }
            };
            Assert.StartsWith("A Join relation gets row references of row store 'rows' in column 2 of an input", Refused(join));
        }

        [Fact]
        public void ANormalizationOverAReferenceIsRefused()
        {
            var normalization = new NormalizationRelation() { KeyIndex = [0], Input = Read("t", "rows", 2) };
            Assert.StartsWith("A Normalization relation gets row references of row store 'rows' in column 2 of an input", Refused(normalization));
        }

        [Fact]
        public void ANormalizationCanHostAStore()
        {
            var normalization = new NormalizationRelation()
            {
                KeyIndex = [0],
                Input = Read("t", null),
                RowStore = new RowStoreDefinition() { Name = "normalized", StoredColumns = [1, 2] }
            };
            RowReferencePlanValidator.Validate([Write(Fetch(normalization, 1, "normalized", [1, 0], [0, 2, 3]))]);
        }

        [Fact]
        public void AFetchThroughAReferenceToAnotherRelationPasses()
        {
            var shared = Read("t", "rows", 1, 2);
            var reference = new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = 2 };
            RowReferencePlanValidator.Validate([Write(Fetch(reference, 1, "rows", [0, 1], [0, 2, 3])), shared]);
        }

        [Fact]
        public void ASinkOverAReferenceToAStoreRelationIsRefused()
        {
            var reference = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 2 };
            Assert.Equal(
                "A Write relation gets row references of row store 'rows' in column 1 of an input, it cannot take them. Read the stored columns with a fetch before it.",
                Refused(Read("t", "rows", 1, 2), Write(reference)));
        }

        [Fact]
        public void AnEmitOnAReferenceToAStoreRelationIsRefused()
        {
            var reference = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 2, Emit = [0] };
            Assert.Equal(
                "A reference to relation 0 has an emit and that relation gives row references, the emit is not applied when the stream runs.",
                Refused(Read("t", "rows", 1, 2), Write(reference)));
        }

        [Fact]
        public void AReferenceWithAnotherWidthThanItsStoreRelationIsRefused()
        {
            var reference = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 };
            Assert.Equal(
                "A reference to relation 0 says it has 3 columns, that relation gives 2 with its row references.",
                Refused(Read("t", "rows", 1, 2), Write(reference)));
        }

        [Fact]
        public void AnEmitOnAReferenceToARelationWithoutStoresPasses()
        {
            var reference = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3, Emit = [2, 0] };
            RowReferencePlanValidator.Validate([Read("t", null), Write(reference)]);
        }

        [Fact]
        public void RelationsThatReferenceEachOtherAreWalkedOnce()
        {
            var first = new FilterRelation() { Condition = new BoolLiteral() { Value = true }, Input = new ReferenceRelation() { RelationId = 1, ReferenceOutputLength = 3 } };
            var second = new FilterRelation() { Condition = new BoolLiteral() { Value = true }, Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 } };
            RowReferencePlanValidator.Validate([first, second, Write(Fetch(Read("t", "rows", 1, 2), 1, "rows", [0, 1], [0, 2, 3]))]);
        }

        [Fact]
        public void TwoFetchesThroughOneReferenceColumnAreRefused()
        {
            var fetch = new FetchRequiredColumnsRelation()
            {
                Input = Read("t", "rows", 1, 2),
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 1, StoreName = "rows", Columns = [0] },
                    new RowStoreFetch() { ReferenceColumn = 1, StoreName = "rows", Columns = [1] }
                ]
            };
            Assert.Equal("Two fetches read through reference column 1, name every column of a store in one fetch.", Refused(fetch));
        }

        [Fact]
        public void AReferenceInASetOperationOrALoopIsRefused()
        {
            var set = new SetRelation() { Inputs = [Read("t", "rows", 2), Read("u", "other", 2)], Operation = SetOperation.MinusPrimary };
            Assert.StartsWith("A Set relation gets row references of row store 'rows' in column 2 of an input", Refused(set));

            var iteration = new IterationRelation()
            {
                IterationName = "loop",
                Input = Read("t", "rows", 2),
                LoopPlan = new IterationReferenceReadRelation() { IterationName = "loop", ReferenceOutputLength = 3 }
            };
            Assert.StartsWith("A Iteration relation gets row references of row store 'rows' in column 2 of an input", Refused(iteration));
        }

        [Theory]
        [InlineData(5, "rows", 0, "A fetch from row store 'rows' reads its references from column 5, the input has 2.")]
        [InlineData(0, "rows", 0, "A fetch from row store 'rows' reads its references from column 0, that column holds no row references.")]
        [InlineData(1, "other", 0, "A fetch reads from row store 'other', no relation of the plan hosts it.")]
        [InlineData(1, "rows", 2, "A fetch asks for stored column 2 of row store 'rows', it stores 2.")]
        [InlineData(1, "rows", -1, "A fetch asks for stored column -1 of row store 'rows', it stores 2.")]
        public void AWrongFetchIsRefused(int reference, string store, int column, string message)
        {
            Assert.Equal(message, Refused(Write(Fetch(Read("t", "rows", 1, 2), reference, store, [column], [0, 2]))));
        }

        [Fact]
        public void AFetchWithTheReferencesOfAnotherStoreIsRefused()
        {
            var join = new FetchRequiredColumnsRelation()
            {
                Input = Read("t", "rows", 1, 2),
                Fetches = [new RowStoreFetch() { ReferenceColumn = 1, StoreName = "second", Columns = [0] }]
            };
            Assert.Equal(
                "A fetch from row store 'second' reads its references from column 1, that column holds references of row store 'rows'.",
                Refused(Write(join), Read("u", "second", 2)));
        }

        [Fact]
        public void AFetchWithoutColumnsIsRefused()
        {
            Assert.Equal("A fetch from row store 'rows' reads no column.", Refused(Fetch(Read("t", "rows", 1, 2), 1, "rows", [])));
        }

        [Theory]
        [InlineData(new int[] { 3 }, "Row store 'rows' stores output column 3, the relation has 3.")]
        [InlineData(new int[] { -1 }, "Row store 'rows' stores output column -1, the relation has 3.")]
        [InlineData(new int[] { 1, 1 }, "Row store 'rows' names output column 1 twice.")]
        [InlineData(new int[] { }, "Row store 'rows' stores no column.")]
        public void AWrongRowStoreIsRefused(int[] stored, string message)
        {
            Assert.Equal(message, Refused(Read("t", "rows", stored)));
        }

        [Fact]
        public void ARowStoreWithoutANameIsRefused()
        {
            Assert.Equal("A Read relation has a row store without a name.", Refused(Read("t", "", 1)));
        }

        [Fact]
        public void TwoRelationsWithOneStoreNameAreRefused()
        {
            Assert.Equal("Row store 'rows' is hosted by more than one relation.", Refused(Read("t", "rows", 1), Read("u", "rows", 2)));
        }
    }
}
