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
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class RowStorePlaceExchangeEmitTests
{
    [Fact]
    public void APlaceOverAnExchangeOutputKeepsItsColumnSelection()
    {
        var plan = new Plan
        {
            Relations =
            [
                new ExchangeRelation
                {
                    Input = new ReadRelation
                    {
                        NamedTable = new NamedTable { Names = ["input"] },
                        BaseSchema = new NamedStruct
                        {
                            Names = ["key", "payload"],
                            Struct = new Struct { Types = [new Int64Type(), new StringType()] }
                        }
                    },
                    ExchangeKind = new BroadcastExchangeKind(),
                    Targets = [new StandardOutputExchangeTarget { PartitionIds = [0] }],
                    PartitionCount = 1
                },
                new WriteRelation
                {
                    Input = new StoreDataColumnsRelation
                    {
                        Input = new StandardOutputExchangeReferenceRelation
                        {
                            RelationId = 0,
                            TargetId = 0,
                            ReferenceOutputLength = 2
                        },
                        Emit = [1]
                    },
                    NamedObject = new NamedTable { Names = ["output"] },
                    TableSchema = new NamedStruct
                    {
                        Names = ["payload"],
                        Struct = new Struct { Types = [new StringType()] }
                    }
                }
            ]
        };
        plan = SubstraitDeserializer.DeserializeFromJson(SubstraitSerializer.SerializeToJson(plan));
        Assert.Equal(1, plan.Relations[1].OutputLength);

        PlanOptimizer.Optimize(plan);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations);

        var write = Assert.IsType<WriteRelation>(plan.Relations[1]);
        Assert.Equal(1, write.Input.OutputLength);
        var project = Assert.IsType<ProjectRelation>(write.Input);
        Assert.Equal([1], project.Emit);
        Assert.IsType<StandardOutputExchangeReferenceRelation>(project.Input);
    }
}
