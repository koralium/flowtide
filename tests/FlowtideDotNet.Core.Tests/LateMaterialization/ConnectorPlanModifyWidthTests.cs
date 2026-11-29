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

using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class ConnectorPlanModifyWidthTests
{
    private sealed class SourcesThatAddAKey : RegexConnectorSourceFactory
    {
        private readonly bool _add;

        public SourcesThatAddAKey(bool add = true) : base("*")
        {
            _add = add;
        }

        public override Relation ModifyPlan(ReadRelation readRelation)
        {
            if (_add)
            {
                readRelation.BaseSchema.Names.Add("__key");
                readRelation.BaseSchema.Struct!.Types.Add(new StringType());
            }
            return readRelation;
        }

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => throw new NotSupportedException();

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);
    }

    private static Plan Modified(Plan plan)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new SourcesThatAddAKey());
        new ConnectorPlanModifyVisitor(connectors).VisitPlan(plan);
        return plan;
    }

    [Fact]
    public void AReadKeepsItsWidthWhenItsConnectorAddsAColumn()
    {
        var left = Read("l", false);
        var join = new MergeJoinRelation()
        {
            Left = left,
            Right = Read("r", false),
            Type = JoinType.Inner,
            LeftKeys = [Field(1)],
            RightKeys = [Field(4)]
        };
        Modified(new Plan() { Relations = [join] });

        Assert.Equal(5, left.BaseSchema.Names.Count);
        Assert.Equal(4, left.OutputLength);
        Assert.Equal(8, join.OutputLength);
    }

    [Fact]
    public void AReferenceStillNamesTheWidthOfTheReadItPointsAt()
    {
        var reference = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 };
        var plan = Modified(new Plan() { Relations = [Read("t", false), reference] });

        Assert.Equal(reference.ReferenceOutputLength, plan.Relations[0].OutputLength);
    }

    [Fact]
    public void AReadNoConnectorWidensGetsNoEmit()
    {
        var read = Read("t", false);
        var connectors = new ConnectorManager();
        connectors.AddSource(new SourcesThatAddAKey(false));
        new ConnectorPlanModifyVisitor(connectors).VisitPlan(new Plan() { Relations = [read] });

        Assert.False(read.EmitSet);
    }

    [Fact]
    public void AReadThatSelectsItsColumnsKeepsItsSelection()
    {
        var read = Read("t", false);
        read.Emit = [2, 0];
        Modified(new Plan() { Relations = [read] });

        Assert.Equal([2, 0], read.Emit);
    }
}
