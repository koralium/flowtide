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

using FlowtideDotNet.Substrait.Exceptions;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Substrait.Tests
{
    public class CommonTypeTests
    {
        private static readonly string[] _columnNames =
        [
            "id", "name", "name_n", "price", "price_n", "rate", "amount",
            "tags", "tags_n", "tags_e", "numbers", "props", "props_n", "address", "address_n", "address2",
            "whole", "wide", "precise", "finest", "dynamic", "dynamic_r", "nested_n"
        ];

        private static NamedStruct Struct(bool nullable, params (string Name, SubstraitBaseType Type)[] fields)
        {
            return new NamedStruct()
            {
                Names = fields.Select(x => x.Name).ToList(),
                Struct = new Struct() { Types = fields.Select(x => x.Type).ToList() },
                Nullable = nullable
            };
        }

        // Columns that end with _n are nullable
        private static List<SubstraitBaseType> CreateColumns()
        {
            return
            [
                new Int64Type(),
                new StringType(),
                new StringType() { Nullable = true },
                new DecimalType() { Precision = 10, Scale = 2 },
                new DecimalType() { Precision = 10, Scale = 2, Nullable = true },
                new DecimalType() { Precision = 9, Scale = 4 },
                new DecimalType(),
                new ListType(new StringType()),
                new ListType(new StringType()) { Nullable = true },
                new ListType(new StringType() { Nullable = true }),
                new ListType(new Int64Type()),
                new MapType(new StringType(), new Int64Type()),
                new MapType(new StringType(), new Int64Type()) { Nullable = true },
                Struct(false, ("street", new StringType()), ("number", new Int64Type())),
                Struct(true, ("street", new StringType()), ("number", new Int64Type())),
                Struct(false, ("number", new Int64Type()), ("street", new StringType())),
                new DecimalType() { Precision = 38, Scale = 0 },
                new DecimalType() { Precision = 40, Scale = 0 },
                new DecimalType() { Precision = 20, Scale = 15 },
                new DecimalType() { Precision = 38, Scale = 30 },
                new AnyType(),
                new AnyType() { Nullable = false },
                Struct(true, ("x", Struct(false, ("a", new Int64Type()), ("b", new Int64Type()))))
            ];
        }

        private static Plan Build(string query, List<SubstraitBaseType>? columns = null)
        {
            var builder = new SqlPlanBuilder();
            builder.AddTableDefinition("t", new NamedStruct()
            {
                Names = _columnNames.ToList(),
                Struct = new Struct() { Types = columns ?? CreateColumns() }
            });
            builder.Sql($"INSERT INTO output {query}");
            return builder.GetPlan();
        }

        private static SubstraitBaseType OutputType(Plan plan)
        {
            return Assert.Single(Assert.Single(plan.Relations.OfType<WriteRelation>()).TableSchema.Struct!.Types);
        }

        private static SubstraitBaseType TypeOf(string expression, List<SubstraitBaseType>? columns = null)
        {
            return OutputType(Build($"SELECT {expression} AS value FROM t", columns));
        }

        // The type after the plan is stored and read back, that is what a substream gets
        private static string DescribeStored(string expression)
        {
            var plan = Build($"SELECT {expression} AS value FROM t");
            var stored = SubstraitDeserializer.DeserializeFromJson(SubstraitSerializer.SerializeToJson(plan));
            Assert.Equal(Describe(OutputType(plan)), Describe(OutputType(stored)));
            return Describe(OutputType(plan));
        }

        // Every part of the type, Equals leaves out sizes and inner types
        private static string Describe(SubstraitBaseType type)
        {
            var text = type switch
            {
                DecimalType { Precision: not null } d => $"Decimal({d.Precision},{d.Scale})",
                ListType l => $"List<{Describe(l.ValueType)}>",
                MapType m => $"Map<{Describe(m.KeyType)},{Describe(m.ValueType)}>",
                NamedStruct s => $"Struct<{string.Join(",", s.Names.Zip(s.Struct!.Types, (name, field) => $"{name}:{Describe(field)}"))}>",
                _ => type.Type.ToString()
            };
            return type.Nullable ? text + "?" : text;
        }

        [Theory]
        // Same type, different nullability
        [InlineData("CASE WHEN UPPER(name) IN ('M', 'F') THEN UPPER(name) ELSE 'U' END", "String?")]
        [InlineData("CASE WHEN id = 1 THEN 'U' ELSE UPPER(name) END", "String?")]
        [InlineData("CASE WHEN id = 1 THEN 'a' WHEN id = 2 THEN name_n ELSE 'c' END", "String?")]
        [InlineData("CASE WHEN id = 1 THEN 'a' WHEN id = 2 THEN 'b' ELSE name END", "String")]
        [InlineData("CASE WHEN id = 1 THEN id ELSE id % 2 END", "Int64?")]
        // A null branch
        [InlineData("CASE WHEN id = 1 THEN NULL ELSE 'a' END", "String?")]
        [InlineData("CASE WHEN id = 1 THEN 'a' ELSE NULL END", "String?")]
        [InlineData("CASE WHEN id = 1 THEN NULL WHEN id = 2 THEN 'a' ELSE 'b' END", "String?")]
        [InlineData("CASE WHEN id = 1 THEN 'a' WHEN id = 2 THEN NULL ELSE 'b' END", "String?")]
        [InlineData("CASE WHEN id = 1 THEN NULL WHEN id = 2 THEN 'a' END", "String?")]
        // Null has no values, so it stays as a plain NULL is
        [InlineData("CASE WHEN id = 1 THEN NULL ELSE NULL END", "Null")]
        [InlineData("CASE WHEN id = 1 THEN NULL END", "Null")]
        // No else
        [InlineData("CASE WHEN id = 1 THEN 'a' END", "String?")]
        [InlineData("CASE WHEN id = 1 THEN id WHEN id = 2 THEN 5 END", "Int64?")]
        // Different types
        [InlineData("CASE WHEN id = 1 THEN 'a' ELSE 1 END", "Any?")]
        [InlineData("CASE WHEN id = 1 THEN 'a' WHEN id = 2 THEN 1 ELSE 'b' END", "Any?")]
        [InlineData("CASE WHEN id = 1 THEN name_n WHEN id = 2 THEN 1 END", "Any?")]
        [InlineData("CASE WHEN id = 1 THEN NULL WHEN id = 2 THEN 'a' ELSE 1 END", "Any?")]
        [InlineData("CASE WHEN id = 1 THEN 1 ELSE 1.5 END", "Any?")]
        [InlineData("CASE WHEN id = 1 THEN dynamic ELSE 'a' END", "Any?")]
        [InlineData("CASE WHEN id = 1 THEN 'a' ELSE dynamic_r END", "Any?")]
        [InlineData("CASE WHEN id = 1 THEN dynamic_r ELSE dynamic_r END", "Any")]
        [InlineData("CASE WHEN id = 1 THEN dynamic_r ELSE NULL END", "Any?")]
        [InlineData("CASE WHEN id = 1 THEN NULL ELSE dynamic_r END", "Any?")]
        public void CaseType(string expression, string expected)
        {
            Assert.Equal(expected, DescribeStored(expression));
        }

        [Theory]
        [InlineData("price", "price_n", "Decimal(10,2)?")]
        [InlineData("price", "NULL", "Decimal(10,2)?")]
        [InlineData("NULL", "price", "Decimal(10,2)?")]
        // Room for eight digits before the point and four after
        [InlineData("price", "rate", "Decimal(12,4)")]
        [InlineData("rate", "price_n", "Decimal(12,4)?")]
        // At most 38 digits, the whole digits are cut to the 29 a value can have
        [InlineData("price", "whole", "Decimal(38,2)")]
        [InlineData("whole", "price", "Decimal(38,2)")]
        [InlineData("wide", "price", "Decimal(38,2)")]
        // No size holds both, so the first is kept
        [InlineData("whole", "precise", "Decimal(38,0)")]
        [InlineData("precise", "whole", "Decimal(20,15)")]
        // No value has more than 28 decimals
        [InlineData("price", "finest", "Decimal(10,2)")]
        // Without a size on both there is nothing to add
        [InlineData("price", "amount", "Decimal(10,2)")]
        [InlineData("amount", "price", "Decimal")]
        [InlineData("tags", "tags_n", "List<String>?")]
        [InlineData("tags", "NULL", "List<String>?")]
        [InlineData("NULL", "tags", "List<String>?")]
        [InlineData("tags", "tags_e", "List<String?>")]
        [InlineData("tags", "numbers", "List<Any?>")]
        [InlineData("tags_n", "numbers", "List<Any?>?")]
        [InlineData("tags", "list(1, 'a')", "List<Any?>")]
        [InlineData("list(1, 'a')", "tags", "List<Any?>")]
        [InlineData("list(tags)", "list(tags_e)", "List<List<String?>>")]
        [InlineData("props", "props_n", "Map<String,Int64>?")]
        [InlineData("props", "NULL", "Map<String,Int64>?")]
        // The types inside map() are not known
        [InlineData("props", "map('a', 1)", "Map<String,Int64>")]
        [InlineData("map('a', 1)", "props", "Map<Any?,Any?>")]
        [InlineData("address", "address_n", "Struct<street:String,number:Int64>?")]
        [InlineData("address", "NULL", "Struct<street:String,number:Int64>?")]
        [InlineData("NULL", "address", "Struct<street:String,number:Int64>?")]
        [InlineData("address", "named_struct('street', UPPER(name), 'number', NULL)", "Struct<street:String?,number:Int64?>")]
        [InlineData("address", "named_struct('street', name, 'number', dynamic)", "Struct<street:String,number:Any?>")]
        // A field is read by its position, so the names must match
        [InlineData("address", "address2", "Any?")]
        [InlineData("address", "named_struct('street', name)", "Any?")]
        [InlineData("address", "tags", "Any?")]
        public void CaseKeepsTheDetailsOfAType(string then, string otherwise, string expected)
        {
            Assert.Equal(expected, DescribeStored($"CASE WHEN id = 1 THEN {then} ELSE {otherwise} END"));
        }

        [Theory]
        // Null only when every argument is null
        [InlineData("COALESCE(name_n, 'a')", "String")]
        [InlineData("COALESCE(name, name_n)", "String")]
        [InlineData("COALESCE(name_n, UPPER(name))", "String?")]
        [InlineData("COALESCE(NULL, name)", "String")]
        [InlineData("COALESCE(name_n, NULL)", "String?")]
        [InlineData("COALESCE(price_n, price)", "Decimal(10,2)")]
        [InlineData("COALESCE(CASE WHEN id = 1 THEN 'a' END, 'b')", "String")]
        [InlineData("COALESCE(tags_n, tags)", "List<String>")]
        [InlineData("COALESCE(address_n, address)", "Struct<street:String,number:Int64>")]
        [InlineData("COALESCE(NULL)", "Null")]
        [InlineData("COALESCE(dynamic, 'a')", "Any?")]
        [InlineData("COALESCE(name, 1)", "Any?")]
        // Null when one argument is null
        [InlineData("GREATEST(name_n, 'a')", "String?")]
        [InlineData("GREATEST('a', name_n)", "String?")]
        [InlineData("GREATEST(NULL, 'a')", "String?")]
        [InlineData("GREATEST('a', NULL)", "String?")]
        [InlineData("GREATEST('a', 'b')", "String")]
        [InlineData("GREATEST('a', 1)", "Any?")]
        [InlineData("CONCAT(name_n, 'a')", "String?")]
        [InlineData("CONCAT('a', NULL)", "String?")]
        [InlineData("CONCAT('a', 'b')", "String")]
        [InlineData("list(name_n, 'a')", "List<String?>")]
        [InlineData("list(1, NULL)", "List<Int64?>")]
        [InlineData("list(1, 'a')", "List<Any?>")]
        [InlineData("list(NULL)", "List<Null>")]
        [InlineData("list(NULL, NULL)", "List<Null>")]
        [InlineData("LEAD(name_n, 1, 'a') OVER (ORDER BY id)", "String?")]
        [InlineData("LEAD(name, 1, NULL) OVER (ORDER BY id)", "String?")]
        [InlineData("LEAD(name, 1, 5) OVER (ORDER BY id)", "Any?")]
        [InlineData("LAG(name_n, 1, 'a') OVER (ORDER BY id)", "String?")]
        [InlineData("LAG(name, 1, NULL) OVER (ORDER BY id)", "String?")]
        [InlineData("LAG(name, 1, 5) OVER (ORDER BY id)", "Any?")]
        public void FunctionType(string expression, string expected)
        {
            Assert.Equal(expected, DescribeStored(expression));
        }

        // The left side was String or Any before the types were corrected
        [Theory]
        [InlineData("CASE WHEN id = 1 THEN name END", "name")]
        [InlineData("CASE WHEN id = 1 THEN name ELSE NULL END", "name")]
        [InlineData("COALESCE(name_n, 'a')", "name_n")]
        [InlineData("CASE WHEN id = 1 THEN name_n ELSE 'a' END", "name")]
        [InlineData("GREATEST(name, NULL)", "name")]
        [InlineData("name", "UPPER(name)")]
        public void ACteUnionPlansWhenOnlyNullabilityDiffers(string left, string right)
        {
            var plan = Build($@"
                WITH c AS (SELECT {left} AS v FROM t UNION ALL SELECT {right} AS v FROM t)
                SELECT v FROM c");
            Assert.Equal(SubstraitType.String, OutputType(plan).Type);
        }

        // The last three were Any before the types were corrected, and were not checked
        [Theory]
        [InlineData("name", "id")]
        [InlineData("CASE WHEN id = 1 THEN NULL ELSE 1 END", "name")]
        [InlineData("COALESCE(name_n, 'a')", "id")]
        [InlineData("CASE WHEN id = 1 THEN name_n ELSE 'a' END", "id")]
        public void ACteUnionOfDifferentTypesIsRefused(string left, string right)
        {
            Assert.Throws<InvalidOperationException>(() => Build($"WITH c AS (SELECT {left} AS v FROM t UNION ALL SELECT {right} AS v FROM t) SELECT v FROM c"));
        }

        [Theory]
        [InlineData("address", "address2", "Any?")]
        [InlineData("address", "dynamic", "Any?")]
        [InlineData("list(address)", "list(address2)", "List<Any?>")]
        [InlineData("list(address)", "dynamic", "List<Any?>")]
        [InlineData("named_struct('x', address, 'y', name)", "named_struct('x', address2, 'y', id)", "Struct<x:Any?,y:String>")]
        // Without other struct fields the left side is taken
        [InlineData("address", "address_n", "Struct<street:String,number:Int64>")]
        [InlineData("address", "NULL", "Struct<street:String,number:Int64>")]
        [InlineData("tags", "tags_e", "List<String>")]
        [InlineData("tags", "dynamic", "List<String>")]
        [InlineData("props", "props_n", "Map<String,Int64>")]
        [InlineData("name", "name_n", "String")]
        [InlineData("price", "rate", "Decimal(10,2)")]
        public void UnionType(string left, string right, string expected)
        {
            Assert.Equal(expected, Describe(OutputType(Build($"SELECT {left} AS v FROM t UNION ALL SELECT {right} AS v FROM t"))));
        }

        // CREATE TABLE never makes a column nullable, so the second argument can still give the value
        [Fact]
        public void ACoalesceHasRoomForBothDeclaredDecimals()
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(@"
                CREATE TABLE prices (price DECIMAL(10, 2) NULL, rate DECIMAL(9, 4) NULL);
                INSERT INTO output SELECT COALESCE(price, rate) AS value FROM prices;
            ");
            Assert.Equal("Decimal(12,4)", Describe(OutputType(builder.GetPlan())));
        }

        // The rows come from the left side, so its type is right
        [Theory]
        [InlineData("EXCEPT DISTINCT", "address", "address2", "Struct<street:String,number:Int64>")]
        [InlineData("EXCEPT DISTINCT", "tags", "tags_e", "List<String>")]
        [InlineData("INTERSECT ALL", "address", "address2", "Struct<street:String,number:Int64>")]
        [InlineData("INTERSECT DISTINCT", "tags", "tags_e", "List<String>")]
        public void ExceptAndIntersectTakeTheLeftType(string operation, string left, string right, string expected)
        {
            var query = $"SELECT {left} AS v FROM t {operation} SELECT {right} AS v FROM t";
            Assert.Equal(expected, Describe(OutputType(Build(query))));
            Assert.Equal(expected, Describe(OutputType(Build($"WITH c AS ({query}) SELECT v FROM c"))));
        }

        // The type of what the recursive part reads from the CTE is not known, the first part is taken for that
        [Theory]
        [InlineData("tags", "r.v", "List<String>")]
        [InlineData("address", "r.v", "Struct<street:String,number:Int64>")]
        [InlineData("address", "named_struct('street', r.v.street, 'number', u.id)", "Struct<street:String,number:Int64>")]
        [InlineData("address", "CASE WHEN u.id = 1 THEN r.v ELSE NULL END", "Struct<street:String,number:Int64>")]
        [InlineData("list(address)", "list(r.w)", "List<Struct<street:String,number:Int64>>")]
        [InlineData("named_struct('x', address)", "named_struct('x', r.v.x)", "Struct<x:Struct<street:String,number:Int64>>")]
        // Known to have the fields in another order
        [InlineData("address", "named_struct('number', u.id, 'street', r.v.street)", "Any?")]
        [InlineData("address", "u.address2", "Any?")]
        public void RecursiveCteType(string first, string recursive, string expected)
        {
            var plan = Build($@"
                WITH c AS (
                    SELECT id, {first} AS v, address2 AS w FROM t WHERE id = 0
                    UNION ALL
                    SELECT u.id, {recursive} AS v, r.w FROM t u INNER JOIN c r ON r.id = u.id
                )
                SELECT v FROM c");
            Assert.Equal(expected, Describe(OutputType(plan)));
        }

        [Theory]
        [InlineData("{0} UNION ALL {1}")]
        [InlineData("({0} UNION ALL {1})")]
        [InlineData("(({0} UNION ALL {1}))")]
        [InlineData("({0}) UNION ALL ({1})")]
        [InlineData("({0} UNION ALL {1}) UNION ALL {1}")]
        [InlineData("{0} UNION ALL ({1} UNION ALL {1})")]
        [InlineData("{0} UNION DISTINCT {1}")]
        [InlineData("WITH d AS (SELECT 1 AS one FROM t) {0} UNION ALL {1}")]
        [InlineData("{0} UNION ALL (WITH d AS ({1}) SELECT x.id, x.v FROM d x)")]
        public void ARecursiveCteKeepsTheFirstTypeInEveryForm(string body)
        {
            var query = string.Format(body, "SELECT id, address AS v FROM t", "SELECT r.id, r.v FROM c r WHERE r.id < 3");
            var type = Describe(OutputType(Build($"WITH c AS ({query}) SELECT v FROM c")));
            Assert.Equal("Struct<street:String,number:Int64>", type);
        }

        [Theory]
        [InlineData("address", "Struct<street:String,number:Int64>")]
        [InlineData("dynamic", "Any?")]
        public void OnlyARecursivePartTakesTheFirstType(string second, string expected)
        {
            var plan = Build($@"
                WITH c AS (
                    SELECT id, address AS v FROM t
                    UNION ALL
                    SELECT id, {second} AS v FROM t
                    UNION ALL
                    SELECT r.id, r.v FROM c r
                )
                SELECT v FROM c");
            Assert.Equal(expected, Describe(OutputType(plan)));
        }

        // The type of r.v is not known, and address2 is not the first part of c
        [Fact]
        public void AUnionInsideTheRecursivePartIsReadByName()
        {
            var plan = Build(@"
                WITH c AS (
                    SELECT address AS v FROM t
                    UNION ALL
                    (WITH d AS (SELECT address2 AS v FROM t UNION ALL SELECT r.v FROM c r)
                     SELECT x.v.street AS v FROM d x)
                )
                SELECT v FROM c");
            var union = Assert.IsType<SetRelation>(Assert.Single(plan.Relations.OfType<IterationRelation>()).LoopPlan);
            AssertReadByName("street", Assert.IsType<ProjectRelation>(union.Inputs[1]));
        }

        // An Any was never checked, now it is a decimal like the columns
        [Fact]
        public void AnEqualityChecksTheCorrectedType()
        {
            Assert.Throws<SubstraitParseException>(() => Build("SELECT id FROM t WHERE price = 0"));
            Assert.Throws<SubstraitParseException>(() => Build("SELECT id FROM t WHERE COALESCE(price_n, price) = 0"));
        }

        // The unknown struct can have its fields in another order
        [Fact]
        public void AFieldOfAnUnknownStructIsReadByName()
        {
            var plan = Build(@"
                SELECT chosen.x.a FROM (
                    SELECT CASE WHEN id = 1 THEN nested_n ELSE named_struct('x', dynamic) END AS chosen FROM t
                ) d");
            AssertReadByName("a", Assert.IsType<ProjectRelation>(Assert.Single(plan.Relations.OfType<WriteRelation>()).Input));
        }

        private static void AssertReadByName(string field, ProjectRelation project)
        {
            var reference = Assert.IsType<DirectFieldReference>(Assert.Single(project.Expressions));
            var segment = reference.ReferenceSegment;
            while (segment.Child != null)
            {
                segment = segment.Child;
            }
            Assert.Equal(field, Assert.IsType<MapKeyReferenceSegment>(segment).Key);
        }

        [Fact]
        public void AStructWithoutFieldTypesGivesAny()
        {
            var columns = CreateColumns();
            columns[Array.IndexOf(_columnNames, "address2")] = new NamedStruct() { Names = ["street", "number"] };
            Assert.Equal("Any?", Describe(TypeOf("CASE WHEN id = 1 THEN address ELSE address2 END", columns)));
            Assert.Equal("Any?", Describe(TypeOf("CASE WHEN id = 1 THEN address2 ELSE address END", columns)));
        }

        [Fact]
        public void TheColumnTypesAreNotChanged()
        {
            foreach (var name in _columnNames)
            {
                var columns = CreateColumns();
                foreach (var other in new[] { "NULL", name, name + "_n", name + "_e" }.Where(x => x == "NULL" || _columnNames.Contains(x)))
                {
                    TypeOf($"CASE WHEN id = 1 THEN {name} WHEN id = 2 THEN {other} END", columns);
                    TypeOf($"CASE WHEN id = 1 THEN {other} ELSE {name} END", columns);
                    TypeOf($"COALESCE({other}, {name})", columns);
                    TypeOf($"GREATEST({name}, {other})", columns);
                    TypeOf($"CONCAT({name}, {other})", columns);
                    TypeOf($"list({name}, {other})", columns);
                    TypeOf($"LEAD({name}, 1, {other}) OVER (ORDER BY id)", columns);
                    TypeOf($"LAG({name}, 1, {other}) OVER (ORDER BY id)", columns);
                }
                TypeOf("COALESCE(NULL, NULL)", columns);
                TypeOf("CASE WHEN id = 1 THEN NULL END", columns);
                Assert.Equal(CreateColumns().Select(Describe), columns.Select(Describe));
            }
            Assert.False(NullType.Instance.Nullable);
            Assert.True(AnyType.Instance.Nullable);
        }
    }
}
