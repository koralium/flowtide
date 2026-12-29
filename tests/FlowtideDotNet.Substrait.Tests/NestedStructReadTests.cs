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

using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Protobuf = global::Substrait.Protobuf;

namespace FlowtideDotNet.Substrait.Tests
{
    public class NestedStructReadTests
    {
        private static Plan ReadWithColumns(NamedStruct schema)
        {
            return new Plan()
            {
                Relations = [new ReadRelation() { BaseSchema = schema, NamedTable = new NamedTable() { Names = ["t"] } }]
            };
        }

        private static NamedStruct Point(bool nullable = false)
        {
            return new NamedStruct() { Nullable = nullable, Names = ["x", "y"], Struct = new Struct() { Types = [new Int64Type(), new StringType()] } };
        }

        private static (string json, Plan back) RoundTrip(Plan plan)
        {
            var json = SubstraitSerializer.SerializeToJson(plan);
            var back = SubstraitDeserializer.DeserializeFromJson(json);
            Assert.Equal(json, SubstraitSerializer.SerializeToJson(back));
            return (json, back);
        }

        private static NamedStruct ReadSchema(Plan plan) => ((ReadRelation)plan.Relations[0]).BaseSchema;

        [Fact]
        public void AListOfStructsKeepsItsFieldNames()
        {
            var (_, back) = RoundTrip(ReadWithColumns(new NamedStruct()
            {
                Names = ["id", "points", "tail"],
                Struct = new Struct() { Types = [new Int64Type(), new ListType(Point()), new StringType()] }
            }));

            var schema = ReadSchema(back);
            Assert.Equal(["id", "points", "tail"], schema.Names);
            var list = Assert.IsType<ListType>(schema.Struct!.Types[1]);
            Assert.Equal(["x", "y"], Assert.IsType<NamedStruct>(list.ValueType).Names);
        }

        [Fact]
        public void AMapWithStructKeyAndValueKeepsKeyNamesFirst()
        {
            var key = new NamedStruct() { Names = ["k1"], Struct = new Struct() { Types = [new StringType()] } };
            var (_, back) = RoundTrip(ReadWithColumns(new NamedStruct()
            {
                Names = ["m", "tail"],
                Struct = new Struct() { Types = [new MapType(key, Point()), new Int64Type()] }
            }));

            var schema = ReadSchema(back);
            Assert.Equal(["m", "tail"], schema.Names);
            var map = Assert.IsType<MapType>(schema.Struct!.Types[0]);
            Assert.Equal(["k1"], Assert.IsType<NamedStruct>(map.KeyType).Names);
            Assert.Equal(["x", "y"], Assert.IsType<NamedStruct>(map.ValueType).Names);
        }

        [Fact]
        public void AStructInAListInAStructKeepsEveryName()
        {
            var outer = new NamedStruct()
            {
                Names = ["label", "points"],
                Struct = new Struct() { Types = [new StringType(), new ListType(Point())] }
            };
            var (_, back) = RoundTrip(ReadWithColumns(new NamedStruct()
            {
                Names = ["o", "z"],
                Struct = new Struct() { Types = [outer, new Int64Type()] }
            }));

            var o = Assert.IsType<NamedStruct>(ReadSchema(back).Struct!.Types[0]);
            Assert.Equal(["label", "points"], o.Names);
            var list = Assert.IsType<ListType>(o.Struct!.Types[1]);
            Assert.Equal(["x", "y"], Assert.IsType<NamedStruct>(list.ValueType).Names);
            Assert.Equal(["o", "z"], ReadSchema(back).Names);
        }

        [Fact]
        public void AnEmptyStructColumnReadsBack()
        {
            var (_, back) = RoundTrip(ReadWithColumns(new NamedStruct()
            {
                Names = ["e", "z"],
                Struct = new Struct() { Types = [new NamedStruct() { Names = [], Struct = new Struct() { Types = [] } }, new Int64Type()] }
            }));

            Assert.Equal(["e", "z"], ReadSchema(back).Names);
            Assert.Empty(Assert.IsType<NamedStruct>(ReadSchema(back).Struct!.Types[0]).Names);
        }

        [Fact]
        public void AVirtualTableWithAStructColumnReadsBack()
        {
            var plan = new Plan()
            {
                Relations =
                [
                    new VirtualTableReadRelation()
                    {
                        BaseSchema = new NamedStruct()
                        {
                            Names = ["id", "p"],
                            Struct = new Struct() { Types = [new Int64Type(), Point()] }
                        },
                        Values = new VirtualTable()
                        {
                            Expressions =
                            [
                                new StructExpression()
                                {
                                    Fields =
                                    [
                                        new NumericLiteral() { Value = 1 },
                                        new NumericLiteral() { Value = 2 }
                                    ]
                                }
                            ]
                        }
                    }
                ]
            };

            var (_, back) = RoundTrip(plan);

            var schema = ((VirtualTableReadRelation)back.Relations[0]).BaseSchema;
            Assert.Equal(["id", "p"], schema.Names);
            Assert.Equal(2, back.Relations[0].OutputLength);
        }

        private static Protobuf.Plan ForeignRead(IEnumerable<string> names, params Protobuf.Type[] types)
        {
            var schema = new Protobuf.NamedStruct() { Struct = new Protobuf.Type.Types.Struct() };
            schema.Names.AddRange(names);
            schema.Struct.Types_.AddRange(types);
            var read = new Protobuf.ReadRel() { BaseSchema = schema, NamedTable = new Protobuf.ReadRel.Types.NamedTable() };
            read.NamedTable.Names.Add("t");
            var plan = new Protobuf.Plan();
            plan.Relations.Add(new Protobuf.PlanRel() { Rel = new Protobuf.Rel() { Read = read } });
            return plan;
        }

        private static Protobuf.Type I64() => new Protobuf.Type() { I64 = new Protobuf.Type.Types.I64() { Nullability = Protobuf.Type.Types.Nullability.Nullable } };

        [Fact]
        public void TooFewNamesFailWithTheirOwnMessage()
        {
            var e = Assert.ThrowsAny<Exception>(() => new SubstraitDeserializer().Deserialize(ForeignRead(["a"], I64(), I64())));

            Assert.IsType<InvalidOperationException>(e);
        }

        [Fact]
        public void TooManyNamesFailInsteadOfBeingDropped()
        {
            Assert.ThrowsAny<Exception>(() => new SubstraitDeserializer().Deserialize(ForeignRead(["a", "b", "c"], I64(), I64())));
        }
    }
}
