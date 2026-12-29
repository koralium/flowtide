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

using Confluent.Kafka;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Connector.Kafka.Tests
{
    public class RowStoreKeyTests
    {
        private static IReadOnlyList<int>? Keys(params string[] columns)
        {
            var connectors = new ConnectorManager();
            connectors.AddKafkaSink("*", new FlowtideKafkaSinkOptions()
            {
                ProducerConfig = new ProducerConfig(),
                KeySerializer = new FlowtideKafkaStringKeySerializer(),
                ValueSerializer = new FlowtideKafkaUpsertJsonSerializer()
            }, ExecutionMode.OnCheckpoint);
            var write = new WriteRelation()
            {
                Input = new ReadRelation() { NamedTable = new NamedTable() { Names = ["t"] }, BaseSchema = new NamedStruct() { Names = columns.ToList() } },
                NamedObject = new NamedTable() { Names = ["topic"] },
                TableSchema = new NamedStruct() { Names = columns.ToList() }
            };
            return connectors.GetSinkFactory(write).GetRowStoreFetchKeyColumns(write);
        }

        [Fact]
        public void TheSinkSaysWhereItsKeyColumnIs()
        {
            Assert.Equal([1], Keys("value", "_KEY", "other"));
            Assert.Null(Keys("value", "other"));
        }
    }
}
