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
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // A shortened separator: its first positions, placeholders in the rest
    public class ColumnSeparatorPlaceholderTests
    {
        // Three columns compared in order
        private static readonly ColumnSeparatorLayout Layout = new ColumnSeparatorLayout("test", new[] { 0, 1, 2 }, 3);

        private static ColumnSeparatorKeyContainer Container()
        {
            return new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance);
        }

        private static EventBatchData Row(IDataValue first, IDataValue second, IDataValue third)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            columns[0].Add(first);
            columns[1].Add(second);
            columns[2].Add(third);
            return new EventBatchData(columns);
        }

        private static EventBatchData Row(long first, long second, long third)
        {
            return Row(new Int64Value(first), new Int64Value(second), new Int64Value(third));
        }

        private static ColumnRowReference Key(EventBatchData row) => new ColumnRowReference() { referenceBatch = row, RowIndex = 0 };

        private static IDataValue Cell(ColumnSeparatorKeyContainer keys, int column, int index)
        {
            return keys._data.Columns[column].GetValueAt(index, default);
        }

        private static long[] Longs(ColumnSeparatorKeyContainer keys, int column)
        {
            return Enumerable.Range(0, keys.Count).Select(i => Cell(keys, column, i).AsLong).ToArray();
        }

        private static byte[] Raws(ColumnSeparatorKeyContainer keys)
        {
            var lengths = keys.SeparatorLengths!;
            Assert.Equal(keys.Count, lengths.Count);
            for (int c = 0; c < 3; c++)
            {
                Assert.Equal(keys.Count, keys._data.Columns[c].Count);
            }
            return Enumerable.Range(0, lengths.Count).Select(lengths.GetRaw).ToArray();
        }

        private static int Nulls(ColumnSeparatorKeyContainer keys, int column) => ((Column)keys._data.Columns[column]).NullCounter;

        [Fact]
        public void AShortenedSeparatorHoldsItsPrefixAndZeroesAfter()
        {
            if (ColumnSeparatorPlaceholders.Poisoned)
            {
                // It asserts the default placeholders
                return;
            }
            using var keys = Container();
            using var full = Row(1, 2, 3);
            using var other = Row(7, 8, 9);
            keys.Add(Key(full));
            keys.InsertShortened(1, Key(other), 1);
            keys.InsertShortened(0, Key(other), 2);

            Assert.Equal(new byte[] { 2, 0, 1 }, Raws(keys));
            Assert.Equal(new long[] { 7, 1, 7 }, Longs(keys, 0));
            Assert.Equal(new long[] { 8, 2, 0 }, Longs(keys, 1));
            Assert.Equal(new long[] { 0, 3, 0 }, Longs(keys, 2));
            Assert.False(keys.IsOmitted(0, 2));
            Assert.True(keys.IsOmitted(1, 2));
            Assert.True(keys.IsOmitted(2, 0));
            Assert.False(keys.IsOmitted(2, 1));
            // The columns stay plain integers without nulls
            for (int c = 0; c < 3; c++)
            {
                Assert.Equal(ArrowTypeId.Int64, keys._data.Columns[c].Type);
                Assert.Equal(0, Nulls(keys, c));
            }
            Assert.Equal(3, keys.SeparatorLengths!.MaxLength);
        }

        public static IEnumerable<object[]> ScalarKinds()
        {
            yield return new object[] { new Int64Value(5), new Int64Value(0) };
            yield return new object[] { BoolValue.True, BoolValue.False };
            yield return new object[] { new StringValue("some text"), new StringValue("") };
            yield return new object[] { new BinaryValue(new byte[] { 1, 2, 3 }), new BinaryValue(Array.Empty<byte>()) };
            yield return new object[] { new DoubleValue(1.5), new DoubleValue(0) };
            yield return new object[] { new DecimalValue(12.5m), new DecimalValue(0m) };
            yield return new object[] { new TimestampTzValue(1000, 60), new TimestampTzValue(0, 0) };
        }

        [Theory]
        [MemberData(nameof(ScalarKinds))]
        public void AnOmittedCellHoldsTheZeroOfItsColumnsType(IDataValue real, IDataValue zero)
        {
            if (ColumnSeparatorPlaceholders.Poisoned)
            {
                // It asserts the default placeholders
                return;
            }
            using var keys = Container();
            using var full = Row(new Int64Value(1), real, new Int64Value(3));
            using var other = Row(new Int64Value(7), real, new Int64Value(9));
            keys.Add(Key(full));
            var type = keys._data.Columns[1].Type;
            keys.InsertShortened(1, Key(other), 1);
            keys.InsertShortened(0, Key(other), 1);

            Assert.Equal(type, keys._data.Columns[1].Type);
            Assert.Equal(0, Nulls(keys, 1));
            Assert.Equal(0, FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(Cell(keys, 1, 0), zero));
            Assert.Equal(0, FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(Cell(keys, 1, 1), real));
            Assert.Equal(0, FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(Cell(keys, 1, 2), zero));
        }

        // An empty list, not the key's list
        [Fact]
        public void AnOmittedListCellIsAnEmptyList()
        {
            using var keys = Container();
            var list = new ListValue(new Int64Value(1), new Int64Value(2));
            using var full = Row(new Int64Value(1), list, new Int64Value(3));
            using var other = Row(new Int64Value(7), new ListValue(new Int64Value(9)), new Int64Value(9));
            keys.Add(Key(full));
            keys.InsertShortened(1, Key(other), 1);
            Assert.Equal(ArrowTypeId.List, keys._data.Columns[1].Type);
            Assert.Equal(0, Cell(keys, 1, 1).AsList.Count);
            Assert.Equal(0, Nulls(keys, 1));
            Assert.Equal(new byte[] { 0, 1 }, Raws(keys));
        }

        [Fact]
        public void AColumnWithOnlyOmittedCellsStaysUntypedUntilARealValue()
        {
            if (ColumnSeparatorPlaceholders.Poisoned)
            {
                // It asserts the default placeholders
                return;
            }
            using var keys = Container();
            using var first = Row(7, 8, 9);
            using var second = Row(5, 6, 4);
            keys.InsertShortened(0, Key(first), 1);
            keys.InsertShortened(0, Key(second), 1);
            Assert.Equal(ArrowTypeId.Int64, keys._data.Columns[0].Type);
            Assert.Equal(ArrowTypeId.Null, keys._data.Columns[1].Type);
            Assert.Equal(ArrowTypeId.Null, keys._data.Columns[2].Type);
            Assert.Equal(new byte[] { 1, 1 }, Raws(keys));

            // The first real value types the column; the placeholders follow
            keys.InsertShortened(2, Key(first), 2);
            Assert.Equal(ArrowTypeId.Int64, keys._data.Columns[1].Type);
            Assert.Equal(new long[] { 0, 0, 8 }, Longs(keys, 1));
            Assert.Equal(0, Nulls(keys, 1));
            Assert.Equal(ArrowTypeId.Null, keys._data.Columns[2].Type);

            keys.Add(Key(second));
            Assert.Equal(new long[] { 0, 0, 0, 4 }, Longs(keys, 2));
            Assert.Equal(0, Nulls(keys, 2));
            Assert.Equal(new byte[] { 1, 1, 2, 0 }, Raws(keys));
        }

        [Fact]
        public void ARealNullStaysNullWhenItsColumnGetsAType()
        {
            if (ColumnSeparatorPlaceholders.Poisoned)
            {
                // It asserts the default placeholders
                return;
            }
            using var keys = Container();
            using var withNull = Row(new Int64Value(1), NullValue.Instance, new Int64Value(3));
            using var plain = Row(5, 6, 7);
            // Held up to the second column, which is a real null
            keys.InsertShortened(0, Key(withNull), 2);
            keys.InsertShortened(1, Key(plain), 1);
            Assert.Equal(ArrowTypeId.Null, keys._data.Columns[1].Type);

            keys.InsertShortened(2, Key(plain), 2);
            Assert.Equal(ArrowTypeId.Int64, keys._data.Columns[1].Type);
            Assert.True(Cell(keys, 1, 0).IsNull);
            Assert.Equal(0, Cell(keys, 1, 1).AsLong);
            Assert.Equal(6, Cell(keys, 1, 2).AsLong);
            Assert.Equal(1, Nulls(keys, 1));
            Assert.False(keys.IsOmitted(1, 0));
        }

        [Theory]
        [InlineData(3)]
        [InlineData(4)]
        [InlineData(300)]
        public void APrefixOfTheWholeKeyIsAFullKey(int positions)
        {
            using var keys = Container();
            using var row = Row(7, 8, 9);
            keys.InsertShortened(0, Key(row), positions);
            Assert.Equal(new byte[] { 0 }, Raws(keys));
            Assert.Equal(9, Cell(keys, 2, 0).AsLong);
        }

        [Fact]
        public void ASeparatorIsReplacedByAPrefixOrAKey()
        {
            if (ColumnSeparatorPlaceholders.Poisoned)
            {
                // It asserts the default placeholders
                return;
            }
            using var keys = Container();
            using var a = Row(1, 2, 3);
            using var b = Row(7, 8, 9);
            keys.Add(Key(a));
            keys.Add(Key(a));
            keys.UpdateShortened(0, Key(b), 1);
            Assert.Equal(new byte[] { 1, 0 }, Raws(keys));
            Assert.Equal(new long[] { 7, 1 }, Longs(keys, 0));
            Assert.Equal(new long[] { 0, 2 }, Longs(keys, 1));
            // A key written over it is whole again
            keys.Update(0, Key(b));
            Assert.Equal(new byte[] { 0, 0 }, Raws(keys));
            Assert.Equal(new long[] { 8, 2 }, Longs(keys, 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.UpdateShortened(2, Key(b), 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.InsertShortened(3, Key(b), 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => keys.InsertShortened(0, Key(b), 0));
            Assert.Equal(new byte[] { 0, 0 }, Raws(keys));
        }

        [Fact]
        public void AMovedSeparatorKeepsItsLengthAndTakesTheDestinationsPlaceholders()
        {
            if (ColumnSeparatorPlaceholders.Poisoned)
            {
                // It asserts the default placeholders
                return;
            }
            using var source = Container();
            using var a = Row(1, 2, 3);
            using var b = Row(7, 8, 9);
            source.Add(Key(a));
            source.InsertShortened(1, Key(b), 1);
            source.InsertShortened(2, Key(b), 2);
            Assert.Equal(new byte[] { 0, 1, 2 }, Raws(source));

            // A destination whose later columns hold nothing real yet
            using var destination = Container();
            var mover = (ISeparatorKeyContainer<ColumnRowReference>)destination;
            mover.AddSeparatorFrom(source, 1);
            Assert.Equal(ArrowTypeId.Null, destination._data.Columns[1].Type);
            Assert.Equal(new byte[] { 1 }, Raws(destination));

            mover.AddSeparatorRangeFrom(source, 0, 3);
            Assert.Equal(new byte[] { 1, 0, 1, 2 }, Raws(destination));
            Assert.Equal(new long[] { 7, 1, 7, 7 }, Longs(destination, 0));
            Assert.Equal(new long[] { 0, 2, 0, 8 }, Longs(destination, 1));
            Assert.Equal(new long[] { 0, 3, 0, 0 }, Longs(destination, 2));
            Assert.Equal(0, Nulls(destination, 1));
            Assert.Equal(0, Nulls(destination, 2));

            mover.InsertSeparatorFrom(0, source, 2);
            mover.UpdateSeparatorFrom(1, source, 0);
            Assert.Equal(new byte[] { 2, 0, 0, 1, 2 }, Raws(destination));
            Assert.Equal(new long[] { 7, 1, 1, 7, 7 }, Longs(destination, 0));
        }

        // Each row: its key values and how many positions are held
        [Fact]
        public void ARandomHistoryKeepsEveryHeldValueAndLength()
        {
            using var keys = Container();
            var model = new List<(long[] Values, int Length)>();
            var random = new Random(23);
            for (int op = 0; op < 3000; op++)
            {
                long a = random.Next(1000), b = random.Next(1000), c = random.Next(1000);
                using var row = Row(a, b, c);
                int length = random.Next(1, 4);
                int kind = model.Count == 0 ? 0 : random.Next(4);
                if (kind == 0)
                {
                    int at = random.Next(model.Count + 1);
                    keys.InsertShortened(at, Key(row), length);
                    model.Insert(at, (new[] { a, b, c }, length));
                }
                else if (kind == 1)
                {
                    int at = random.Next(model.Count);
                    keys.UpdateShortened(at, Key(row), length);
                    model[at] = (new[] { a, b, c }, length);
                }
                else if (kind == 2)
                {
                    int at = random.Next(model.Count);
                    keys.RemoveAt(at);
                    model.RemoveAt(at);
                }
                else
                {
                    int at = random.Next(model.Count);
                    keys.Update(at, Key(row));
                    model[at] = (new[] { a, b, c }, 3);
                }
                if (op % 53 == 0 || op == 2999)
                {
                    Assert.Equal(model.Select(x => (byte)(x.Length == 3 ? 0 : x.Length)), Raws(keys));
                    for (int i = 0; i < model.Count; i++)
                    {
                        for (int column = 0; column < 3; column++)
                        {
                            bool held = column < model[i].Length;
                            Assert.Equal(!held, keys.IsOmitted(column, i));
                            if (held)
                            {
                                Assert.Equal(model[i].Values[column], Cell(keys, column, i).AsLong);
                            }
                        }
                    }
                }
            }
        }

        [Fact]
        public void ActivatingAListColumnRewritesOmittedPlaceholdersWithoutAddingNulls()
        {
            using var keys = Container();
            var list = new ListValue(new Int64Value(1), new Int64Value(2));
            using var row = Row(new Int64Value(7), list, new Int64Value(9));
            keys.InsertShortened(0, Key(row), 1);
            Assert.Equal(ArrowTypeId.Null, keys._data.Columns[1].Type);

            keys.InsertShortened(1, Key(row), 2);
            Assert.Equal(ArrowTypeId.List, keys._data.Columns[1].Type);
            Assert.Equal(0, Nulls(keys, 1));
            Assert.False(Cell(keys, 1, 0).IsNull);
        }

        [Fact]
        public void ShortenedPlaceholderDoesNotAlterStructOrUnionColumnRepresentation()
        {
            var headerA = StructHeader.Create("a");
            var headerB = StructHeader.Create("b");
            using var keys = Container();
            using var rowA = Row(new Int64Value(1), new StructValue(headerA, new Int64Value(10)), new Int64Value(3));
            using var rowB = Row(new Int64Value(2), new StructValue(headerB, new Int64Value(20)), new Int64Value(4));

            keys.Add(Key(rowA));
            Assert.Equal(ArrowTypeId.Struct, keys._data.Columns[1].Type);

            // An omitted struct of another header adds no member
            keys.InsertShortened(1, Key(rowB), 1);
            Assert.Equal(ArrowTypeId.Struct, keys._data.Columns[1].Type);
            Assert.Equal(0, Nulls(keys, 1));

            // A move from an untyped page adds no null
            using var listDest = Container();
            using var listRow = Row(new Int64Value(1), new ListValue(new Int64Value(5)), new Int64Value(3));
            listDest.Add(Key(listRow));
            using var untypedSource = Container();
            untypedSource.InsertShortened(0, Key(rowA), 1);
            ((ISeparatorKeyContainer<ColumnRowReference>)listDest).AddSeparatorFrom(untypedSource, 0);
            Assert.Equal(ArrowTypeId.List, listDest._data.Columns[1].Type);
            Assert.Equal(0, Nulls(listDest, 1));
        }

        [Fact]
        public void UncomparedColumnInFullKeyIsNotClobberedOnActivation()
        {
            // Column 1 is uncompared (FirstPosition[1] == NoPosition)
            var layout = new ColumnSeparatorLayout("test", new[] { 0, 2 }, 3);
            using var keys = new ColumnSeparatorKeyContainer(3, layout, GlobalMemoryManager.Instance);
            using var first = Row(1, 10, 3);
            using var second = Row(2, 77, 4);

            keys.InsertShortened(0, Key(first), 1);
            keys.Add(Key(second));

            Assert.False(keys.IsOmitted(1, 1));
            Assert.Equal(77, Cell(keys, 1, 1).AsLong);
        }

        [Fact]
        public void RefusedInsertWithOutOfRangeIndexLeavesCountsAndColumnsInStep()
        {
            using var keys = Container();
            using var nulls = Row(NullValue.Instance, NullValue.Instance, NullValue.Instance);

            Assert.Throws<ArgumentOutOfRangeException>(() => keys.InsertShortened(5, Key(nulls), 3));
            Assert.Equal(0, keys.Count);
            Assert.Equal(0, keys.SeparatorLengths!.Count);
            for (int c = 0; c < 3; c++)
            {
                Assert.Equal(0, keys._data.Columns[c].Count);
            }
        }
    }
}
