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
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Every column type passes the strict cell count check
    public class ColumnSeparatorPageColumnTypeTests
    {
        private static IDataValue Value(string kind, int i)
        {
            var header = StructHeader.Create("a", "b");
            return kind switch
            {
                "int" => new Int64Value(i),
                "string" => new StringValue($"s{i}"),
                "emptystring" => new StringValue(""),
                "bool" => new BoolValue(i % 2 == 0),
                "double" => new DoubleValue(i + 0.5),
                "decimal" => new DecimalValue(i + 0.25m),
                "binary" => new BinaryValue(new byte[] { (byte)i, 1 }),
                "emptybinary" => new BinaryValue(Array.Empty<byte>()),
                "timestamp" => new TimestampTzValue(1000 + i, 0),
                "list" => new ListValue(new Int64Value(i), new StringValue("x")),
                "emptylist" => new ListValue(new List<IDataValue>()),
                "map" => new MapValue(new KeyValuePair<IDataValue, IDataValue>(new StringValue("k"), new Int64Value(i))),
                "emptymap" => new MapValue(new List<KeyValuePair<IDataValue, IDataValue>>()),
                "struct" => new StructValue(header, new Int64Value(i), new StringValue("y")),
                "union" => i % 2 == 0 ? new Int64Value(i) : new StringValue($"u{i}"),
                "nullonly" => NullValue.Instance,
                "somenull" => i % 2 == 0 ? NullValue.Instance : new Int64Value(i),
                "unionnull" => i % 3 == 0 ? NullValue.Instance : (i % 3 == 1 ? new Int64Value(i) : new StringValue("z")),
                "liststruct" => new ListValue(new StructValue(header, new Int64Value(i), NullValue.Instance)),
                _ => throw new ArgumentException(kind)
            };
        }

        public static IEnumerable<object[]> Cases()
        {
            var kinds = new[] { "int", "string", "emptystring", "bool", "double", "decimal", "binary", "emptybinary", "timestamp", "list", "emptylist", "map", "emptymap", "struct", "union", "nullonly", "somenull", "unionnull", "liststruct" };
            foreach (var kind in kinds)
            {
                // Full keys, and shortened ones that keep columns 1 and 0
                yield return new object[] { kind, new int[] { 3, 3, 3, 3, 3 } };
                yield return new object[] { kind, new int[] { 2, 3, 1, 2, 3 } };
                yield return new object[] { kind, new int[] { 1, 1, 1 } };
            }
        }

        // Compared in the order 1, 0, 2
        [Theory]
        [MemberData(nameof(Cases))]
        public void APageOfAnyColumnTypeIsReadBack(string kind, int[] lengths)
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 3);
            var serializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, comparer);
            using var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            for (int i = 0; i < lengths.Length; i++)
            {
                var columns = new IColumn[3];
                for (int c = 0; c < 3; c++)
                {
                    columns[c] = new Column(GlobalMemoryManager.Instance);
                }
                columns[0].Add(Value(kind, i));
                columns[1].Add(new Int64Value(i));
                columns[2].Add(Value(kind, i + 7));
                using var row = new EventBatchData(columns);
                keys.InsertShortened(i, new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, lengths[i]);
            }

            var writer = new ArrayBufferWriter<byte>();
            serializer.SerializeInternal(writer, keys, 4);
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
            using var read = (ColumnSeparatorKeyContainer)serializer.DeserializeInternal(ref reader, 4);
            Assert.Equal(0, reader.Remaining);
            Assert.Equal(keys.Count, read.Count);
            for (int i = 0; i < keys.Count; i++)
            {
                for (int c = 0; c < 3; c++)
                {
                    Assert.Equal(keys.IsOmitted(c, i), read.IsOmitted(c, i));
                    if (!keys.IsOmitted(c, i))
                    {
                        var a = keys._data.Columns[c].GetValueAt(i, default);
                        var b = read._data.Columns[c].GetValueAt(i, default);
                        Assert.Equal(0, FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(a, b));
                    }
                }
            }

            // A page of the older type, read with the layout
            if (lengths.All(l => l == 3))
            {
                var plainWriter = new ArrayBufferWriter<byte>();
                serializer.SerializeInternal(plainWriter, keys, 3);
                var plainReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(plainWriter.WrittenMemory));
                using var plain = serializer.DeserializeInternal(ref plainReader, 3);
                Assert.Equal(keys.Count, plain.Count);
            }
        }
    }
}
