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

using FlowtideDotNet.Connector.SqlServer.SqlServer;
using FlowtideDotNet.SqlServer.SqlServer;
using FlowtideDotNet.Substrait.Tests.SqlServer;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;

namespace FlowtideDotNet.SqlServer.Tests
{
    public class PushDownTests
    {
        [Fact]
        public void TestInExpressionPushdown()
        {
            var expr = new SingularOrListExpression()
            {
                Value = new DirectFieldReference()
                {
                    ReferenceSegment = new StructReferenceSegment()
                    {
                        Field = 0
                    }
                },
                Options = new List<Expression>()
                {
                    new StringLiteral() { Value = "a" },
                    new NumericLiteral() { Value = 17 }
                }
            };
            var visitor = new SqlServerFilterVisitor(new Substrait.Relations.ReadRelation()
            {
                NamedTable = new Substrait.Type.NamedTable()
                {
                    Names = new List<string>() { "table1" }
                },
                BaseSchema = new Substrait.Type.NamedStruct()
                {
                    Names = new List<string>() { "c1" }
                }
            });

            var result = visitor.Visit(expr, default!)!;
            Assert.Equal("[c1] IN ('a', 17)", result.Content);
        }

        [Fact]
        public void TestCastDateTimePushdown()
        {
            var expr = new ScalarFunction()
            {
                Arguments = new List<Expression>()
                {
                    new DirectFieldReference()
                    {
                        ReferenceSegment = new StructReferenceSegment()
                        {
                            Field = 0
                        }
                    },
                    new CastExpression()
                    {
                        Expression = new StringLiteral()
                        {
                            Value = "2024-02-03"
                        },
                        Type = new Substrait.Type.TimestampType()
                    }
                },
                ExtensionUrn = FunctionsComparison.Urn,
                ExtensionName = FunctionsComparison.GreaterThan
            };
            var visitor = new SqlServerFilterVisitor(new Substrait.Relations.ReadRelation()
            {
                NamedTable = new Substrait.Type.NamedTable()
                {
                    Names = new List<string>() { "table1" }
                },
                BaseSchema = new Substrait.Type.NamedStruct()
                {
                    Names = new List<string>() { "c1" }
                }
            });

            var result = visitor.Visit(expr, default!)!;
            Assert.Equal("[c1] > CAST('2024-02-03' AS DATETIME)", result.Content);
        }

        [Theory]
        [InlineData(null, "(([a] > @pk0) OR (([b] > @pk1) AND ([a] = @pk0)) OR (([c] > @pk2) AND ([b] = @pk1) AND ([a] = @pk0)))")]
        [InlineData("a", "(([a] IS NOT NULL) OR (([b] > @pk1) AND ([a] IS NULL)) OR (([c] > @pk2) AND ([b] = @pk1) AND ([a] IS NULL)))")]
        [InlineData("b", "(([a] > @pk0) OR (([b] IS NOT NULL) AND ([a] = @pk0)) OR (([c] > @pk2) AND ([b] IS NULL) AND ([a] = @pk0)))")]
        [InlineData("c", "(([a] > @pk0) OR (([b] > @pk1) AND ([a] = @pk0)) OR (([c] IS NOT NULL) AND ([b] = @pk1) AND ([a] = @pk0)))")]
        public void InitialSelectContinuesAfterNullInAKeyColumn(string? nullColumn, string expectedFilter)
        {
            List<string> keys = ["a", "b", "c"];
            var lastRow = keys.ToDictionary(key => key, key => key == nullColumn ? DBNull.Value : (object)1);
            var read = new Substrait.Relations.ReadRelation()
            {
                NamedTable = new Substrait.Type.NamedTable() { Names = ["dbo", "orders"] },
                BaseSchema = new Substrait.Type.NamedStruct() { Names = keys }
            };
            var meta = new PartitionMetadata("ps", "pf", "part_col", "orders", "dbo", 1);

            var sql = SqlServerUtils.CreateInitialSelectStatement(read, "db.dbo.orders", keys, 10000, includePkParameters: true, filter: null, lastRow);
            var partitionedSql = SqlServerUtils.CreateInitialPartitionedSelectStatement(read, "db.dbo.orders", meta, keys, 10000, includePkParameters: true, filter: null, lastRow);

            Assert.Contains($"WHERE {expectedFilter}{Environment.NewLine}", sql);
            Assert.Contains($"= @PartitionId AND {expectedFilter}{Environment.NewLine}", partitionedSql);
            Assert.All([sql, partitionedSql], x => Assert.Contains("OFFSET 0 ROWS FETCH NEXT 10000 ROWS ONLY", x));
        }

        [Fact]
        public void InitialSelectWithTiesReadsAllRowsEqualToTheLast()
        {
            List<string> keys = ["a", "b"];
            var read = new Substrait.Relations.ReadRelation()
            {
                NamedTable = new Substrait.Type.NamedTable() { Names = ["dbo", "orders"] },
                BaseSchema = new Substrait.Type.NamedStruct() { Names = keys }
            };
            var meta = new PartitionMetadata("ps", "pf", "part_col", "orders", "dbo", 1);

            string[] statements =
            [
                SqlServerUtils.CreateInitialSelectStatement(read, "db.dbo.orders", keys, 10000, includePkParameters: false, filter: null, withTies: true),
                SqlServerUtils.CreateInitialPartitionedSelectStatement(read, "db.dbo.orders", meta, keys, 10000, includePkParameters: false, filter: null, withTies: true)
            ];

            Assert.All(statements, sql =>
            {
                Assert.StartsWith("SELECT TOP (10000) WITH TIES [a], [b]", sql);
                Assert.Contains("ORDER BY ", sql);
                // Not allowed together with TOP
                Assert.DoesNotContain("OFFSET", sql);
            });
        }

        [Fact]
        public void ChangesSelectPutsKeyNamesInBrackets()
        {
            var read = new Substrait.Relations.ReadRelation()
            {
                NamedTable = new Substrait.Type.NamedTable() { Names = ["db", "dbo", "orders"] },
                BaseSchema = new Substrait.Type.NamedStruct()
                {
                    Names = ["order-id", "line no", "order", "name"],
                    Struct = new Substrait.Type.Struct() { Types = [new Substrait.Type.Int64Type(), new Substrait.Type.Int64Type(), new Substrait.Type.Int64Type(), new Substrait.Type.StringType()] }
                }
            };
            var sql = SqlServerUtils.CreateChangesSelectStatement(read, "db.dbo.orders", ["order-id", "line no", "order"]);

            Assert.Contains("CASE WHEN t.[order-id] IS NULL THEN 'D'", sql);
            Assert.Contains("ON c.[order-id] = t.[order-id] AND c.[line no] = t.[line no] AND c.[order] = t.[order]", sql);
        }

        [Fact]
        public void PartitionedInitialSelectWrapsOrFilterInParentheses()
        {
            var read = new Substrait.Relations.ReadRelation()
            {
                NamedTable = new Substrait.Type.NamedTable() { Names = ["dbo", "orders"] },
                BaseSchema = new Substrait.Type.NamedStruct() { Names = ["id", "status"] }
            };
            var orFilter = new ScalarFunction()
            {
                ExtensionUrn = FunctionsBoolean.Urn,
                ExtensionName = FunctionsBoolean.Or,
                Arguments =
                [
                    new ScalarFunction()
                    {
                        ExtensionUrn = FunctionsComparison.Urn,
                        ExtensionName = FunctionsComparison.Equal,
                        Arguments =
                        [
                            new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = 1 } },
                            new NumericLiteral() { Value = 1 }
                        ]
                    },
                    new ScalarFunction()
                    {
                        ExtensionUrn = FunctionsComparison.Urn,
                        ExtensionName = FunctionsComparison.Equal,
                        Arguments =
                        [
                            new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = 1 } },
                            new NumericLiteral() { Value = 2 }
                        ]
                    }
                ]
            };

            var filterSql = new SqlServerFilterVisitor(read).Visit(orFilter, default!)!.Content;
            var meta = new PartitionMetadata("ps", "pf", "part_col", "orders", "dbo", 1);
            var sql = SqlServerUtils.CreateInitialPartitionedSelectStatement(read, "db.dbo.orders", meta, ["id"], 10000, includePkParameters: false, filterSql);

            // In brackets, or AND binds to its first side only
            Assert.Contains("WHERE [db].$PARTITION.[pf]([part_col]) = @PartitionId AND (", sql);
        }

        [Fact]
        public void PartitionedInitialSelectPutsNamesInBrackets()
        {
            var read = new Substrait.Relations.ReadRelation()
            {
                NamedTable = new Substrait.Type.NamedTable() { Names = ["dbo", "orders"] },
                BaseSchema = new Substrait.Type.NamedStruct() { Names = ["order-id", "line no"] }
            };
            var meta = new PartitionMetadata("ps", "order-function", "line no", "orders", "dbo", 1);
            var sql = SqlServerUtils.CreateInitialPartitionedSelectStatement(read, "db.dbo.orders", meta, ["order-id", "line no"], 10000, includePkParameters: true, filter: null);

            Assert.Contains("$PARTITION.[order-function]([line no]) = @PartitionId AND (([order-id] > @pk0) OR (([line no] > @pk1) AND ([order-id] = @pk0)))", sql);
            Assert.Contains("ORDER BY [order-id], [line no]", sql);
        }
    }
}
