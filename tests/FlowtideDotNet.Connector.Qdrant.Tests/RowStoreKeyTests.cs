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

using FlowtideDotNet.Connector.Qdrant.Extensions;
using FlowtideDotNet.Core;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Connector.Qdrant.Tests
{
    public class RowStoreKeyTests
    {
        [Fact]
        public void TheSinkSaysWhereItsIdColumnIs()
        {
            var connectors = new ConnectorManager();
            connectors.AddQdrantSink("*", new QdrantSinkOptions()
            {
                QdrantChannelFunc = () => throw new NotSupportedException(),
                CollectionName = "c",
                IdColumnName = "doc_id"
            }, new FakeEmbeddingsGenerator());
            List<string> columns = ["vector_string", "title", "DOC_ID"];
            var write = new WriteRelation()
            {
                Input = new ReadRelation() { NamedTable = new NamedTable() { Names = ["t"] }, BaseSchema = new NamedStruct() { Names = columns } },
                NamedObject = new NamedTable() { Names = ["c"] },
                TableSchema = new NamedStruct() { Names = columns }
            };

            Assert.Equal([2], connectors.GetSinkFactory(write).GetRowStoreFetchKeyColumns(write));
        }
    }
}
