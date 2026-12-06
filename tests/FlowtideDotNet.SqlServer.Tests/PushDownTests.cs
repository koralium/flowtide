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
            var sql = SqlServerUtils.CreateInitialPartitionedSelectStatement(read, meta, ["id"], 10000, includePkParameters: false, filterSql);

            // In brackets, or AND binds to its first side only
            Assert.Contains("WHERE $PARTITION.pf(part_col) = @PartitionId AND (", sql);
        }
    }
}
