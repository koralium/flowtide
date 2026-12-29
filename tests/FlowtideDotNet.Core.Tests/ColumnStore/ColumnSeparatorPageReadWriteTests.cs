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
    // A page read back takes the writes a new page takes
    public class ColumnSeparatorPageReadWriteTests
    {
        private static IDataValue Value(string kind, int i)
        {
            var header = StructHeader.Create("a", "b");
            return kind switch
            {
                "int" => new Int64Value(i),
                "string" => new StringValue($"s{i}"),
                "bool" => new BoolValue(i % 2 == 0),
                "double" => new DoubleValue(i + 0.5),
                "decimal" => new DecimalValue(i + 0.25m),
                "binary" => new BinaryValue(new byte[] { (byte)i, 1 }),
                "timestamp" => new TimestampTzValue(1000 + i, 0),
                "list" => new ListValue(new Int64Value(i), new StringValue("x")),
                "emptylist" => new ListValue(new List<IDataValue>()),
                "map" => new MapValue(new KeyValuePair<IDataValue, IDataValue>(new StringValue("k"), new Int64Value(i))),
                "struct" => new StructValue(header, new Int64Value(i), new StringValue("y")),
                "union" => i % 2 == 0 ? new Int64Value(i) : new StringValue($"u{i}"),
                "somenull" => i % 2 == 0 ? NullValue.Instance : new Int64Value(i),
                "liststruct" => new ListValue(new StructValue(header, new Int64Value(i), NullValue.Instance)),
                _ => throw new ArgumentException(kind)
            };
        }

        public static IEnumerable<object[]> Cases()
        {
            var kinds = new[] { "int", "string", "bool", "double", "decimal", "binary", "timestamp", "list", "emptylist", "map", "struct", "union", "somenull", "liststruct" };
            foreach (var kind in kinds)
            {
                // All stored, some stored, only column 1 stored
                yield return new object[] { kind, new int[] { 3, 3, 3 } };
                yield return new object[] { kind, new int[] { 2, 3, 1 } };
                yield return new object[] { kind, new int[] { 1, 1, 1 } };
            }
        }

        private static void Insert(ColumnSeparatorKeyContainer keys, string kind, int index, int value, int positions)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            columns[0].Add(Value(kind, value));
            columns[1].Add(new Int64Value(value));
            columns[2].Add(Value(kind, value + 7));
            using var row = new EventBatchData(columns);
            keys.InsertShortened(index, new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, positions);
        }

        private static void Update(ColumnSeparatorKeyContainer keys, string kind, int index, int value, int positions)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            columns[0].Add(Value(kind, value));
            columns[1].Add(new Int64Value(value));
            columns[2].Add(Value(kind, value + 7));
            using var row = new EventBatchData(columns);
            keys.UpdateShortened(index, new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, positions);
        }

        private static ColumnSeparatorKeyContainer RoundTrip(ColumnSeparatorStoreSerializer serializer, ColumnSeparatorKeyContainer keys)
        {
            var writer = new ArrayBufferWriter<byte>();
            serializer.SerializeInternal(writer, keys, 4);
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
            var read = (ColumnSeparatorKeyContainer)serializer.DeserializeInternal(ref reader, 4);
            Assert.Equal(0, reader.Remaining);
            return read;
        }

        private static void AssertSame(ColumnSeparatorKeyContainer expected, ColumnSeparatorKeyContainer actual)
        {
            Assert.Equal(expected.Count, actual.Count);
            for (int i = 0; i < expected.Count; i++)
            {
                for (int c = 0; c < 3; c++)
                {
                    Assert.Equal(expected.IsOmitted(c, i), actual.IsOmitted(c, i));
                    if (!expected.IsOmitted(c, i))
                    {
                        var a = expected._data.Columns[c].GetValueAt(i, default);
                        var b = actual._data.Columns[c].GetValueAt(i, default);
                        Assert.Equal(0, FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(a, b));
                    }
                }
            }
        }

        // Compared in the order 1, 0, 2
        [Theory]
        [MemberData(nameof(Cases))]
        public void APageReadBackTakesFullAndShortenedWritesOfAnyColumnType(string kind, int[] lengths)
        {
            var serializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, new MergeJoinInsertComparer(new List<int> { 1 }, 3));
            using var expected = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            for (int i = 0; i < lengths.Length; i++)
            {
                Insert(expected, kind, i, i * 10, lengths[i]);
            }
            using var read = RoundTrip(serializer, expected);
            AssertSame(expected, read);

            // The same writes on both: a full key activates omitted columns
            foreach (var target in new[] { expected, read })
            {
                Insert(target, kind, 1, 5, 3);
                Insert(target, kind, target.Count, 100, 1);
                Update(target, kind, 0, 1, 2);
                Insert(target, kind, 2, 7, 2);
                target.RemoveAt(3);
            }
            AssertSame(expected, read);

            using var again = RoundTrip(serializer, read);
            AssertSame(expected, again);
        }
    }
}
