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

public class SourceKeyCaseTests
{
    private sealed class ExactKeySource(string key) : RegexConnectorSourceFactory("*")
    {
        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation) => [key];

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => throw new NotSupportedException();

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);
    }

    [Theory]
    [InlineData("_ID", "_id")]
    [InlineData("__KEY", "__key")]
    public void ExactSourceKeyIsNotDeferredWhenEarlierColumnDiffersOnlyByCase(string otherColumn, string key)
    {
        var read = new ReadRelation()
        {
            NamedTable = new NamedTable() { Names = ["t"] },
            BaseSchema = new NamedStruct()
            {
                Names = [otherColumn, key, "payload"],
                Struct = new Struct() { Types = [new StringType(), new StringType(), new StringType()] }
            }
        };
        var plan = new Plan() { Relations = [read] };
        var connectors = new ConnectorManager();
        connectors.AddSource(new ExactKeySource(key));
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        new ConnectorPlanModifyVisitor(connectors).VisitPlan(plan);
        int runtimeKey = read.BaseSchema.Names.IndexOf(key);
        List<int> emit = read.Emit ?? [0, 1, 2];

        Assert.Equal(1, runtimeKey);
        Assert.Null(RowStoreHost.ReadLayout(read.RowStore, 3, [runtimeKey], emit));
        Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1));

        Assert.NotNull(read.RowStore);
        Assert.DoesNotContain(runtimeKey, read.RowStore.StoredColumns.Select(position => emit[position]));
        Assert.NotNull(RowStoreHost.ReadLayout(read.RowStore, 3, [runtimeKey], emit));
    }
}
