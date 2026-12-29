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

using System.Buffers;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class StructSchemaHeaderSizeTests
{
    [Fact]
    public void SerializeSchemaHeaderWithLongStructFieldNameFitsEstimatedBuffer()
    {
        using var column = Column.Create(GlobalMemoryManager.Instance);
        var header = StructHeader.Create(new string('a', 500));
        column.Add(new StructValue(header, new Int64Value(1)));

        using var batch = new EventBatchData([column]);
        var serializer = new EventBatchSerializer();
        var estimation = serializer.GetSerializationEstimation(batch);
        var writer = new ArrayBufferWriter<byte>();

        serializer.SerializeSchemaHeader(writer, batch, estimation);

        Assert.True(writer.WrittenCount > 500);
    }
}
