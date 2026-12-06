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
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Connectors
{
    public abstract class AbstractConnectorSourceFactory : IConnectorSourceFactory
    {
        public abstract bool CanHandle(ReadRelation readRelation);

        public virtual bool TryHandleTableFunction(string functionName, SqlTableFunctionArgument sqlTableFunction, [NotNullWhen(true)] out Relation? relation)
        {
            relation = null;
            return false;
        }

        public abstract IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions);

        public virtual Relation ModifyPlan(ReadRelation readRelation)
        {
            return readRelation;
        }

        public abstract TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema);

        /// <inheritdoc cref="IConnectorSourceFactory.CanShareRead"/>
        public virtual bool CanShareRead(ReadRelation shared, IReadOnlyList<ReadRelation> places)
        {
            return true;
        }

        /// <summary>
        /// <inheritdoc cref="IConnectorSourceFactory.GetRowStoreKeyColumns"/>
        /// </summary>
        public virtual IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation)
        {
            return null;
        }
    }
}
