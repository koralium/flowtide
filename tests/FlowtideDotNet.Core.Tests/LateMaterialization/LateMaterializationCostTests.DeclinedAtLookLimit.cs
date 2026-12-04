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

using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(63)]
    [InlineData(64)]
    public void ADeclinedStoreLeavesNoUnionColumnAtTheLookLimit(int stages)
    {
        Relation input = Wide("plain_payload", 2, new StringType());
        Relation lastProducer = input;
        SetRelation lastUnion = null!;
        for (int stage = 0; stage < stages; stage++)
        {
            if (stage > 0)
            {
                input = new FilterRelation()
                {
                    Input = input,
                    Condition = new ScalarFunction()
                    {
                        ExtensionUrn = FunctionsBoolean.Urn,
                        ExtensionName = FunctionsBoolean.And,
                        Arguments =
                        [
                            Compare(FunctionsComparison.Equal, Field(1), Field(1)),
                            Compare(FunctionsComparison.Equal, Field(2), Field(2))
                        ]
                    }
                };
            }
            lastProducer = input;
            for (int join = 0; join < 3; join++)
            {
                input = new MergeJoinRelation()
                {
                    Left = input,
                    Right = Wide($"dim_{stage}_{join}", join == 2 ? 1 : 0, new StringType()),
                    Type = JoinType.Inner,
                    LeftKeys = [Field(0)],
                    RightKeys = [Field(input.OutputLength)]
                };
            }
            lastUnion = Union(input, Padding($"helper_{stage}", input.OutputLength - 1));
            lastUnion.Emit = [0, 1, 2];
            input = lastUnion;
        }
        var plan = new Plan()
        {
            Relations =
            [
                input,
                Write(new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 }, 3).Relations[0],
                Write(new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 3 }, 3).Relations[0]
            ]
        };
        var connectors = new ConnectorManager();
        connectors.AddSource(new Sources());
        connectors.AddSink(new Sinks(null));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: 40);
        var last = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, lastProducer));
        Assert.Equal(192, last.Saving);
        Assert.False(last.Admitted, report.ToString());
        Assert.True(!report.Unions.TryGetValue(lastUnion, out var columns) || columns is null || (!columns.Contains(1) && !columns.Contains(2)),
            $"Declined last producer leaves union columns [{string.Join(",", columns ?? [])}]; net={last.Net}; stages={stages}");
    }
}
