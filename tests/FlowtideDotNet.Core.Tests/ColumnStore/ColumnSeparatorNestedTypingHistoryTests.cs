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
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataColumns;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Nested structs with null fields, typed at any depth
    public class ColumnSeparatorNestedTypingHistoryTests
    {
        private static readonly ColumnSeparatorLayout[] Layouts =
        {
            new ColumnSeparatorLayout("test", new[] { 2, 0, 1 }, 3),
            new ColumnSeparatorLayout("test", new[] { 2, 0, 2, 1 }, 3),
        };
        private static readonly StructHeader Outer = StructHeader.Create("a", "s");
        private static readonly StructHeader Inner = StructHeader.Create("x", "y");
        private static readonly StructHeader Leaf = StructHeader.Create("p");
        private static readonly StructHeader Other = StructHeader.Create("b");
        private static readonly StructHeader Poison = StructHeader.Create("poison");

        private sealed class Row
        {
            public IDataValue[] Values = new IDataValue[3];
            public int Length;
        }

        private static bool Held(Row row, int column, ColumnSeparatorLayout layout) => row.Length == layout.PositionCount || layout.FirstPosition[column] < row.Length;

        private static IDataValue Maybe(Random random, Func<IDataValue> value) => random.Next(2) == 0 ? NullValue.Instance : value();

        private static IDataValue LeafValue(Random random, int r) => new StructValue(Leaf, Maybe(random, () => new StringValue("p" + r)));

        private static IDataValue InnerValue(Random random, int r)
        {
            // y is null, a leaf struct, or sometimes an integer
            IDataValue y = random.Next(3) switch
            {
                0 => NullValue.Instance,
                1 => LeafValue(random, r),
                _ => random.Next(4) == 0 ? new Int64Value(r) : NullValue.Instance,
            };
            return new StructValue(Inner, Maybe(random, () => new Int64Value(r)), y);
        }

        private static IDataValue Value(Random random)
        {
            int r = random.Next(1000);
            switch (random.Next(12))
            {
                case 0:
                case 1:
                case 2:
                    return NullValue.Instance;
                case 3:
                    return new Int64Value(r);
                case 4:
                    return new StringValue("s" + r);
                case 5:
                    return new ListValue(new Int64Value(r));
                case 6:
                    return new StructValue(Other, Maybe(random, () => new StringValue("b" + r)));
                default:
                    {
                        // a is mostly an integer, sometimes a string
                        IDataValue a = random.Next(3) == 0 ? NullValue.Instance : (random.Next(8) == 0 ? new StringValue("a" + r) : new Int64Value(r));
                        IDataValue s = random.Next(2) == 0 ? NullValue.Instance : InnerValue(random, r);
                        return new StructValue(Outer, a, s);
                    }
            }
        }

        private static IDataValue PoisonValue(Random random)
        {
            return random.Next(2) == 0 ? BoolValue.True : new StructValue(Poison, new Int64Value(1));
        }

        private static EventBatchData Batch(IDataValue[] values)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
                columns[c].Add(values[c]);
            }
            return new EventBatchData(columns);
        }

        private static ColumnRowReference Key(EventBatchData batch) => new ColumnRowReference() { referenceBatch = batch, RowIndex = 0 };

        // No null in an omitted cell of a typed part
        private static void CheckOmitted(IDataValue value, IColumn node, string path)
        {
            if (node.Type == ArrowTypeId.Null)
            {
                return;
            }
            // A union with no nonnull member yet may keep nulls
            if (value.IsNull && node.Type == ArrowTypeId.Union && ((UnionColumn)node.DataColumn).ValueColumns.All(m => m.Type == ArrowTypeId.Null))
            {
                return;
            }
            Assert.False(value.IsNull, $"{path}: null in a {node.Type}");
            CheckOmittedData(value, node.Type, node.DataColumn, path);
        }

        private static void CheckOmittedData(IDataValue value, ArrowTypeId type, IDataColumn data, string path)
        {
            Assert.NotEqual(ArrowTypeId.Boolean, value.Type);
            if (type == ArrowTypeId.Struct)
            {
                var structure = (StructColumn)data;
                Assert.False(structure._header.Equals(Poison), path);
                var fields = value.AsStruct;
                for (int i = 0; i < structure._columns.Length; i++)
                {
                    CheckOmitted(fields.GetAt(i), structure._columns[i], $"{path}.{i}");
                }
            }
            else if (type == ArrowTypeId.Union && value.Type == ArrowTypeId.Struct)
            {
                var header = value.AsStruct.Header;
                var member = ((UnionColumn)data).ValueColumns.Single(m => m.Type == ArrowTypeId.Struct && m.StructHeader.Equals(header));
                CheckOmittedData(value, ArrowTypeId.Struct, member, $"{path}|struct");
            }
        }

        private static void Check(ColumnSeparatorKeyContainer keys, List<Row> model, ColumnSeparatorLayout layout, string step)
        {
            Assert.Equal(model.Count, keys.Count);
            Assert.Equal(model.Count, keys.SeparatorLengths!.Count);
            for (int c = 0; c < 3; c++)
            {
                var column = keys._data.Columns[c];
                Assert.Equal(model.Count, column.Count);
                for (int i = 0; i < model.Count; i++)
                {
                    bool held = Held(model[i], c, layout);
                    Assert.True(held != keys.IsOmitted(c, i), $"{step}: column {c}, row {i}");
                    var cell = column.GetValueAt(i, default);
                    if (held)
                    {
                        Assert.Equal(model[i].Values[c].IsNull, cell.IsNull);
                        if (!cell.IsNull)
                        {
                            Assert.Equal(0, DataValueComparer.CompareTo(cell, model[i].Values[c]));
                        }
                    }
                    else
                    {
                        CheckOmitted(cell, column, $"{step}: column {c}, row {i} of {model.Count}, length {model[i].Length}");
                    }
                }
            }
        }

        [Theory]
        [InlineData(1, 0)]
        [InlineData(2, 0)]
        [InlineData(3, 0)]
        [InlineData(4, 0)]
        [InlineData(5, 0)]
        [InlineData(6, 0)]
        [InlineData(7, 0)]
        [InlineData(8, 0)]
        [InlineData(9, 1)]
        [InlineData(10, 1)]
        [InlineData(11, 1)]
        [InlineData(12, 1)]
        [InlineData(13, 1)]
        [InlineData(14, 1)]
        [InlineData(15, 1)]
        [InlineData(16, 1)]
        public void NestedTypingKeepsNoNullInOmittedTypedCells(int seed, int layoutIndex)
        {
            var layout = Layouts[layoutIndex];
            int full = layout.PositionCount;
            var pages = new[] { new ColumnSeparatorKeyContainer(3, layout, GlobalMemoryManager.Instance), new ColumnSeparatorKeyContainer(3, layout, GlobalMemoryManager.Instance) };
            var models = new[] { new List<Row>(), new List<Row>() };
            var random = new Random(seed);
            try
            {
                for (int op = 0; op < 3000; op++)
                {
                    int p = random.Next(2);
                    if (op % 300 == 299)
                    {
                        // A fresh page: columns untyped again
                        pages[p].Dispose();
                        pages[p] = new ColumnSeparatorKeyContainer(3, layout, GlobalMemoryManager.Instance);
                        models[p].Clear();
                    }
                    var keys = pages[p];
                    var model = models[p];
                    var other = pages[1 - p];
                    var otherModel = models[1 - p];
                    var mover = (ISeparatorKeyContainer<ColumnRowReference>)keys;
                    int length = random.Next(10) < 6 ? 1 : random.Next(1, full + 1);
                    var row = new Row { Length = length };
                    var written = new IDataValue[3];
                    for (int c = 0; c < 3; c++)
                    {
                        row.Values[c] = Value(random);
                        written[c] = Held(row, c, layout) ? row.Values[c] : PoisonValue(random);
                    }
                    var fullRow = new Row { Length = full, Values = row.Values };
                    using var shortBatch = Batch(written);
                    using var fullBatch = Batch(row.Values);
                    int kind = random.Next(15);
                    if (model.Count > 30 && kind < 4)
                    {
                        kind = 8;
                    }
                    switch (kind)
                    {
                        case 0:
                        case 1:
                            {
                                int at = random.Next(model.Count + 1);
                                keys.InsertShortened(at, Key(shortBatch), length);
                                model.Insert(at, row);
                                break;
                            }
                        case 2:
                            {
                                if (model.Count == 0) break;
                                int at = random.Next(model.Count);
                                keys.UpdateShortened(at, Key(shortBatch), length);
                                model[at] = row;
                                break;
                            }
                        case 3:
                            {
                                switch (random.Next(4))
                                {
                                    case 0:
                                        keys.Add(Key(fullBatch));
                                        model.Add(fullRow);
                                        break;
                                    case 1:
                                        {
                                            int at = random.Next(model.Count + 1);
                                            keys.Insert(at, Key(fullBatch));
                                            model.Insert(at, fullRow);
                                            break;
                                        }
                                    case 2:
                                        {
                                            int at = random.Next(model.Count + 1);
                                            keys.Insert_Internal(at, Key(fullBatch));
                                            model.Insert(at, fullRow);
                                            break;
                                        }
                                    default:
                                        {
                                            if (model.Count == 0) break;
                                            int at = random.Next(model.Count);
                                            keys.Update(at, Key(fullBatch));
                                            model[at] = fullRow;
                                            break;
                                        }
                                }
                                break;
                            }
                        case 4:
                            {
                                if (model.Count == 0) break;
                                int at = random.Next(model.Count);
                                keys.RemoveAt(at);
                                model.RemoveAt(at);
                                break;
                            }
                        case 5:
                            {
                                if (model.Count == 0) break;
                                int start = random.Next(model.Count);
                                int count = random.Next(Math.Min(4, model.Count - start) + 1);
                                keys.RemoveRange(start, count);
                                model.RemoveRange(start, count);
                                break;
                            }
                        case 6:
                            {
                                if (model.Count < 2) break;
                                var positions = Enumerable.Range(0, model.Count).Where(_ => random.Next(4) == 0).ToArray();
                                keys.DeleteBatch(positions);
                                for (int i = positions.Length - 1; i >= 0; i--)
                                {
                                    model.RemoveAt(positions[i]);
                                }
                                break;
                            }
                        case 7:
                            {
                                if (otherModel.Count == 0) break;
                                int from = random.Next(otherModel.Count);
                                int at = random.Next(model.Count + 1);
                                mover.InsertSeparatorFrom(at, other, from);
                                model.Insert(at, otherModel[from]);
                                break;
                            }
                        case 8:
                            {
                                if (otherModel.Count == 0 || model.Count == 0) break;
                                int from = random.Next(otherModel.Count);
                                int at = random.Next(model.Count);
                                mover.UpdateSeparatorFrom(at, other, from);
                                model[at] = otherModel[from];
                                break;
                            }
                        case 9:
                            {
                                if (otherModel.Count == 0) break;
                                int from = random.Next(otherModel.Count);
                                mover.AddSeparatorFrom(other, from);
                                model.Add(otherModel[from]);
                                break;
                            }
                        case 10:
                        case 11:
                        case 12:
                            {
                                if (otherModel.Count == 0) break;
                                int start = random.Next(otherModel.Count);
                                int count = random.Next(Math.Min(8, otherModel.Count - start) + 1);
                                mover.AddSeparatorRangeFrom(other, start, count);
                                model.AddRange(otherModel.GetRange(start, count));
                                break;
                            }
                        default:
                            {
                                if (otherModel.Count == 0) break;
                                int start = random.Next(otherModel.Count);
                                int count = random.Next(Math.Min(4, otherModel.Count - start) + 1);
                                var range = otherModel.GetRange(start, count);
                                if (range.Any(r => r.Length != full))
                                {
                                    Assert.Throws<InvalidOperationException>(() => keys.AddRangeFrom(other, start, count));
                                }
                                else
                                {
                                    keys.AddRangeFrom(other, start, count);
                                    model.AddRange(range);
                                }
                                break;
                            }
                    }
                    var step = $"op {op} kind {kind} page {p}";
                    Check(pages[0], models[0], layout, step);
                    Check(pages[1], models[1], layout, step);
                }
            }
            finally
            {
                pages[0].Dispose();
                pages[1].Dispose();
            }
        }
    }
}
