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

using Azure.Core;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Connector.Sharepoint;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class SharepointKeyCaseTests
{
    private sealed class UnusedCredential : TokenCredential
    {
        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken)
            => throw new NotSupportedException();
    }

    private sealed class SharepointKeySource(IConnectorSourceFactory inner) : RegexConnectorSourceFactory("*")
    {
        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation)
            => inner.GetRowStoreKeyColumns(readRelation);

        public override Relation ModifyPlan(ReadRelation readRelation) => inner.ModifyPlan(readRelation);

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => throw new NotSupportedException();

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);
    }

    [Fact]
    public void SharepointFirstCaseInsensitiveKeyStaysInline()
    {
        var read = new ReadRelation()
        {
            NamedTable = new NamedTable() { Names = ["list"] },
            BaseSchema = new NamedStruct()
            {
                Names = ["id", "Id", "payload"],
                Struct = new Struct() { Types = [new StringType(), new StringType(), new StringType()] }
            }
        };
        var plan = new Plan() { Relations = [read] };
        var options = new SharepointSourceOptions()
        {
            SharepointUrl = "unit.sharepoint.com",
            Site = "unit",
            TokenCredential = new UnusedCredential()
        };
        var factoryType = typeof(SharepointSourceOptions).Assembly.GetType("FlowtideDotNet.Connector.Sharepoint.Internal.SharepointSourceFactory", throwOnError: true)!;
        var factory = (IConnectorSourceFactory)Activator.CreateInstance(factoryType, options, "")!;
        var connectors = new ConnectorManager();
        connectors.AddSource(new SharepointKeySource(factory));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        new ConnectorPlanModifyVisitor(connectors).VisitPlan(plan);
        int runtimeKey = read.BaseSchema.Names.FindIndex(name => name.Equals("Id", StringComparison.OrdinalIgnoreCase));
        List<int> emit = read.Emit ?? [0, 1, 2];

        Assert.Equal(0, runtimeKey);
        LateMaterializationPass.Run(plan, connectors, functions, 1);

        var failure = Record.Exception(() => RowStoreHost.ReadLayout(read.RowStore, 3, [runtimeKey], emit));
        Assert.Null(failure);
    }
}
