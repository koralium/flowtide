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
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Substrait.Relations;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.MongoDB.Internal
{
    internal class MongoDBSinkFactory : RegexConnectorSinkFactory
    {
        private readonly FlowtideMongoDBSinkOptions options;

        public MongoDBSinkFactory(string regexPattern, FlowtideMongoDBSinkOptions options) : base(regexPattern)
        {
            this.options = options;
        }

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
        {
            if (writeRelation.Overwrite)
            {
                throw new NotSupportedException("MongoDB sink does not support overwrite.");
            }
            return new MongoDBSink(options, options.ExecutionMode, writeRelation, dataflowBlockOptions);
        }

        public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation)
        {
            if (options.PrimaryKeys == null || options.PrimaryKeys.Count == 0)
            {
                return null;
            }
            var keys = new List<int>();
            foreach (var primaryKey in options.PrimaryKeys)
            {
                int index = writeRelation.TableSchema.Names.FindIndex(x => x.Equals(primaryKey, StringComparison.OrdinalIgnoreCase));
                if (index < 0)
                {
                    return null;
                }
                keys.Add(index);
            }
            return keys;
        }

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
        {
            return new TableLineageMetadata("mongodb", writeRelation.NamedObject.DotSeperated, default);
        }
    }
}
