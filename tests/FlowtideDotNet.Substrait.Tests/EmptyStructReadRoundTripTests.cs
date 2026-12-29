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
using Protobuf = global::Substrait.Protobuf;

namespace FlowtideDotNet.Substrait.Tests;

public class EmptyStructReadRoundTripTests
{
    [Fact]
    public void ReadWithEmptyStructMessageAndColumnNamesSerializesBackToJson()
    {
        var baseSchema = new Protobuf.NamedStruct()
        {
            Struct = new Protobuf.Type.Types.Struct()
        };
        baseSchema.Names.AddRange(["a", "b"]);

        var readRel = new Protobuf.ReadRel()
        {
            BaseSchema = baseSchema,
            NamedTable = new Protobuf.ReadRel.Types.NamedTable()
        };
        readRel.NamedTable.Names.Add("t");

        var protoPlan = new Protobuf.Plan();
        protoPlan.Relations.Add(new Protobuf.PlanRel()
        {
            Rel = new Protobuf.Rel() { Read = readRel }
        });

        var plan = new SubstraitDeserializer().Deserialize(protoPlan);
        var json = SubstraitSerializer.SerializeToJson(plan);
        var roundTripped = SubstraitDeserializer.DeserializeFromJson(json);

        Assert.Equal(["a", "b"], ((ReadRelation)roundTripped.Relations[0]).BaseSchema.Names);
    }
}
