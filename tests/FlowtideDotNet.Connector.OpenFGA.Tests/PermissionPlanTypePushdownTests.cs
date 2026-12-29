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

using FlowtideDotNet.Connector.OpenFGA.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using OpenFga.Sdk.Model;
using System.Text.Json;

namespace FlowtideDotNet.Connector.OpenFGA.Tests
{
    public class PermissionPlanTypePushdownTests
    {
        // doc#can_read: [group#member] reads doc and group tuples
        private const string Model = @"
            {
              ""schema_version"": ""1.1"",
              ""type_definitions"": [
                {
                  ""type"": ""user"",
                  ""relations"": {},
                  ""metadata"": null
                },
                {
                  ""type"": ""group"",
                  ""relations"": {
                    ""member"": {
                      ""this"": {}
                    }
                  },
                  ""metadata"": {
                    ""relations"": {
                      ""member"": {
                        ""directly_related_user_types"": [
                          {
                            ""type"": ""user""
                          }
                        ]
                      }
                    }
                  }
                },
                {
                  ""type"": ""doc"",
                  ""relations"": {
                    ""can_read"": {
                      ""this"": {}
                    }
                  },
                  ""metadata"": {
                    ""relations"": {
                      ""can_read"": {
                        ""directly_related_user_types"": [
                          {
                            ""type"": ""group"",
                            ""relation"": ""member""
                          }
                        ]
                      }
                    }
                  }
                }
              ]
            }";

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public void EveryTupleReadOfAPermissionAsksForItsTypes(bool oneReadPerTable)
        {
            var parsedModel = JsonSerializer.Deserialize<AuthorizationModel>(Model)!;
            var builder = new SqlPlanBuilder();
            builder.AddPlanAsView("authdata", OpenFgaToFlowtide.Convert(parsedModel, "doc", "can_read", "openfga"));
            builder.Sql(@"
                INSERT INTO output
                SELECT user_type, user_id, relation, object_type, object_id
                FROM authdata");
            var plan = SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });

            var reads = new List<ReadRelation>();
            void Walk(Relation relation)
            {
                switch (relation)
                {
                    case ReadRelation r: reads.Add(r); break;
                    case FilterRelation r: Walk(r.Input); break;
                    case ProjectRelation r: Walk(r.Input); break;
                    case AggregateRelation r: Walk(r.Input); break;
                    case JoinRelation r: Walk(r.Left); Walk(r.Right); break;
                    case MergeJoinRelation r: Walk(r.Left); Walk(r.Right); break;
                    case SetRelation r: r.Inputs.ForEach(Walk); break;
                    case WriteRelation r: Walk(r.Input); break;
                    case RootRelation r: Walk(r.Input); break;
                }
            }
            plan.Relations.ForEach(Walk);
            Assert.NotEmpty(reads);
            foreach (var read in reads)
            {
                // No type: the source reads every type's changes
                Assert.NotNull(read.Filter);
                Assert.NotNull(new OpenFgaFilterVisitor(read).Visit(read.Filter!, null));
            }
        }
    }
}
