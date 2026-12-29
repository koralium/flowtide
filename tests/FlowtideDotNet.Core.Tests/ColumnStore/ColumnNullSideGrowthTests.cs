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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;
using Xunit.Abstractions;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

// A column of nulls meets a typed column: the estimate against what is stored
public class ColumnNullSideGrowthTests
{
    private readonly ITestOutputHelper _output;

    public ColumnNullSideGrowthTests(ITestOutputHelper output)
    {
        _output = output;
    }

    private static IDataValue Value(string type, int i) => type switch
    {
        "int8" => new Int64Value(i % 100),
        "int64" => new Int64Value((1L << 40) + i),
        "string" => new StringValue("text " + i),
        "binary" => new BinaryValue(new byte[] { 1, 2, (byte)i }),
        "double" => new DoubleValue(i + 0.5),
        "decimal" => new DecimalValue(i + 0.5m),
        "timestamp" => new TimestampTzValue(i * 1000L, 0),
        "rowref" => new RowRefValue((ulong)i + 1),
        "bool" => new BoolValue(i % 2 == 0),
        _ => throw new ArgumentException(type)
    };

    private static EventBatchData Batch(int rows, string? type, int from)
    {
        var key = new Column(GlobalMemoryManager.Instance);
        var other = new Column(GlobalMemoryManager.Instance);
        for (int i = 0; i < rows; i++)
        {
            key.Add(new Int64Value(from + i));
            other.Add(type == null ? NullValue.Instance : Value(type, i));
        }
        return new EventBatchData(new IColumn[] { key, other });
    }

    [Theory]
    [InlineData("int8", true)]
    [InlineData("int64", true)]
    [InlineData("string", true)]
    [InlineData("binary", true)]
    [InlineData("double", true)]
    [InlineData("decimal", true)]
    [InlineData("timestamp", true)]
    [InlineData("rowref", true)]
    [InlineData("bool", true)]
    [InlineData("int8", false)]
    [InlineData("int64", false)]
    [InlineData("string", false)]
    [InlineData("binary", false)]
    [InlineData("double", false)]
    [InlineData("decimal", false)]
    [InlineData("timestamp", false)]
    [InlineData("rowref", false)]
    [InlineData("bool", false)]
    public void TheEstimateMatchesTheMergedLeaf(string type, bool storedTyped)
    {
        const int storedRows = 200;
        const int addedRows = 200;
        using var storedBatch = Batch(storedRows, storedTyped ? type : null, 0);
        using var addedBatch = Batch(addedRows, storedTyped ? null : type, storedRows);
        using var leaf = new ColumnKeyStorageContainer(2, GlobalMemoryManager.Instance);
        var storedKeys = Enumerable.Range(0, storedRows).Select(i => new ColumnRowReference { referenceBatch = storedBatch, RowIndex = i }).ToArray();
        var sorted = Enumerable.Range(0, storedRows).ToArray();
        var positions = new int[storedRows];
        leaf.InsertFrom(storedKeys, sorted, positions, new int[storedRows]);

        Assert.True(ColumnPageGrowth.TryGet(leaf._data.Columns, addedBatch.Columns, 2, out int storedGrowth, out int addedGrowth));

        int storedBefore = leaf.GetByteSize(0, storedRows - 1);
        // The batch's own rows, as a mutator prices them
        var indices = Enumerable.Range(0, addedRows).ToArray();
        var sizes = new int[addedRows];
        for (int c = 0; c < 2; c++)
        {
            addedBatch.Columns[c].GetPrefixSumByteSizes(indices, sizes);
        }
        int addedBefore = sizes[addedRows - 1];

        var addedKeys = Enumerable.Range(0, addedRows).Select(i => new ColumnRowReference { referenceBatch = addedBatch, RowIndex = i }).ToArray();
        var addSorted = Enumerable.Range(0, addedRows).ToArray();
        var addPositions = Enumerable.Repeat(storedRows, addedRows).ToArray();
        leaf.InsertFrom(addedKeys, addSorted, addPositions, new int[addedRows]);
        int after = leaf.GetByteSize(0, storedRows + addedRows - 1);

        // Growth is in bits a row
        int estimate = storedBefore + addedBefore + (storedRows * storedGrowth + addedRows * addedGrowth + 7) / 8;
        _output.WriteLine($"{type} storedTyped={storedTyped}: stored {storedBefore} added {addedBefore} growth ({storedGrowth},{addedGrowth}) estimate {estimate} actual {after} short {after - estimate}");
        // The bits are counted too: off only by rounding to words
        Assert.InRange(after - estimate, -8, 8);
    }
}
