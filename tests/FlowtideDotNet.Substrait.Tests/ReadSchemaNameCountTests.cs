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

using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using Protobuf = global::Substrait.Protobuf;

namespace FlowtideDotNet.Substrait.Tests
{
    public class ReadSchemaNameCountTests
    {
        private static Protobuf.Plan ReadProtoPlan(IEnumerable<string> names, Protobuf.Type.Types.Struct? structType)
        {
            var baseSchema = new Protobuf.NamedStruct();
            baseSchema.Names.AddRange(names);
            baseSchema.Struct = structType;

            var readRel = new Protobuf.ReadRel()
            {
                BaseSchema = baseSchema,
                NamedTable = new Protobuf.ReadRel.Types.NamedTable()
            };
            readRel.NamedTable.Names.Add("t");

            var plan = new Protobuf.Plan();
            plan.Relations.Add(new Protobuf.PlanRel()
            {
                Rel = new Protobuf.Rel()
                {
                    Read = readRel
                }
            });
            return plan;
        }

        [Fact]
        public void ReadWithEmptyStructMessageAndColumnNamesDoesNotDropNames()
        {
            var proto = ReadProtoPlan(["a", "b"], new Protobuf.Type.Types.Struct());
            var plan = new SubstraitDeserializer().Deserialize(proto);
            var read = (ReadRelation)plan.Relations[0];
            Assert.Equal(["a", "b"], read.BaseSchema.Names);
            Assert.Equal(2, read.OutputLength);
        }

        [Fact]
        public void ReadWithExtraUnconsumedColumnNamesIsRejected()
        {
            var structType = new Protobuf.Type.Types.Struct();
            structType.Types_.Add(new Protobuf.Type()
            {
                I64 = new Protobuf.Type.Types.I64() { Nullability = Protobuf.Type.Types.Nullability.Required }
            });
            var proto = ReadProtoPlan(["id", "extra"], structType);
            Assert.Throws<InvalidOperationException>(() => new SubstraitDeserializer().Deserialize(proto));
        }

        [Fact]
        public void ReadWithTooFewColumnNamesThrowsInvalidOperationException()
        {
            var innerStruct = new Protobuf.Type.Types.Struct();
            innerStruct.Types_.Add(new Protobuf.Type()
            {
                String = new Protobuf.Type.Types.String() { Nullability = Protobuf.Type.Types.Nullability.Required }
            });
            var structType = new Protobuf.Type.Types.Struct();
            structType.Types_.Add(new Protobuf.Type()
            {
                I64 = new Protobuf.Type.Types.I64() { Nullability = Protobuf.Type.Types.Nullability.Required }
            });
            structType.Types_.Add(new Protobuf.Type()
            {
                Struct = innerStruct
            });
            structType.Types_.Add(new Protobuf.Type()
            {
                String = new Protobuf.Type.Types.String() { Nullability = Protobuf.Type.Types.Nullability.Required }
            });

            var proto = ReadProtoPlan(["id", "addr", "street"], structType);
            Assert.Throws<InvalidOperationException>(() => new SubstraitDeserializer().Deserialize(proto));
        }

        [Fact]
        public void ReadWithNullableStructColumnPreservesNullabilityOnRoundTrip()
        {
            var plan = new Plan()
            {
                Relations =
                [
                    new ReadRelation()
                    {
                        NamedTable = new NamedTable() { Names = ["t"] },
                        BaseSchema = new NamedStruct()
                        {
                            Names = ["id", "address"],
                            Struct = new Struct()
                            {
                                Types =
                                [
                                    new Int64Type() { Nullable = false },
                                    new NamedStruct()
                                    {
                                        Nullable = true,
                                        Names = ["street"],
                                        Struct = new Struct() { Types = [new StringType() { Nullable = true }] }
                                    }
                                ]
                            }
                        }
                    }
                ]
            };

            var json = SubstraitSerializer.SerializeToJson(plan);
            var roundTripped = SubstraitDeserializer.DeserializeFromJson(json);
            var read = (ReadRelation)roundTripped.Relations[0];
            Assert.True(read.BaseSchema.Struct!.Types[1].Nullable);
            Assert.Equal(plan, roundTripped);
        }

        [Fact]
        public void SqlNullifOnStructColumnRoundTripsPlanEquality()
        {
            var sql = new SqlPlanBuilder();
            sql.Sql(@"
                create table t (id bigint, s struct<a bigint>);
                insert into out
                select id, nullif(s, s) as s2 from t;
            ");
            var plan = sql.GetPlan();
            var roundTripped = SubstraitDeserializer.DeserializeFromJson(SubstraitSerializer.SerializeToJson(plan));
            Assert.Equal(plan, roundTripped);
        }

    }
}
