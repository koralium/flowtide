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
    // Two pages trading separators, checked against a model
    public class ColumnSeparatorMoveHistoryTests
    {
        private static readonly ColumnSeparatorLayout Layout = new ColumnSeparatorLayout("test", new[] { 0, 1, 2 }, 3);

        private static EventBatchData Row(long a, long b, long c)
        {
            var columns = new IColumn[3];
            for (int i = 0; i < 3; i++)
            {
                columns[i] = new Column(GlobalMemoryManager.Instance);
            }
            columns[0].Add(new Int64Value(a));
            columns[1].Add(new Int64Value(b));
            columns[2].Add(new Int64Value(c));
            return new EventBatchData(columns);
        }

        private static ColumnRowReference Key(EventBatchData row) => new ColumnRowReference() { referenceBatch = row, RowIndex = 0 };

        private static void Check(ColumnSeparatorKeyContainer keys, List<(long[] Values, int Length)> model)
        {
            Assert.Equal(model.Count, keys.Count);
            Assert.Equal(model.Count, keys.SeparatorLengths!.Count);
            for (int c = 0; c < 3; c++)
            {
                var column = (Column)keys._data.Columns[c];
                Assert.Equal(model.Count, column.Count);
                // No real null in this history: a typed column has none
                if (column.Type != ArrowTypeId.Null)
                {
                    Assert.Equal(ArrowTypeId.Int64, column.Type);
                    Assert.Equal(0, column.NullCounter);
                }
            }
            for (int i = 0; i < model.Count; i++)
            {
                Assert.Equal(model[i].Length == 3 ? 0 : model[i].Length, keys.SeparatorLengths!.GetRaw(i));
                for (int c = 0; c < 3; c++)
                {
                    bool held = c < model[i].Length;
                    Assert.Equal(!held, keys.IsOmitted(c, i));
                    if (held)
                    {
                        Assert.Equal(model[i].Values[c], keys._data.Columns[c].GetValueAt(i, default).AsLong);
                    }
                }
            }
        }

        // A refused move leaves every column and length as it was
        [Fact]
        public void AShortenedMoveToABadIndexChangesNothing()
        {
            using var nullFirst = new EventBatchData(new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) });
            nullFirst.Columns[0].Add(NullValue.Instance);
            nullFirst.Columns[1].Add(new Int64Value(5));
            nullFirst.Columns[2].Add(new Int64Value(6));
            using var source = new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance);
            source.InsertShortened(0, Key(nullFirst), 1);
            using var destination = new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance);
            destination.Add(Key(nullFirst));
            Assert.Equal(ArrowTypeId.Null, destination._data.Columns[0].Type);

            var mover = (ISeparatorKeyContainer<ColumnRowReference>)destination;
            Assert.ThrowsAny<Exception>(() => mover.InsertSeparatorFrom(5, source, 0));
            Assert.Equal(1, destination.Count);
            Assert.Equal(1, destination.SeparatorLengths!.Count);
            for (int c = 0; c < 3; c++)
            {
                Assert.Equal(1, destination._data.Columns[c].Count);
            }
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(3)]
        [InlineData(4)]
        public void TwoPagesTradingSeparatorsKeepValuesLengthsAndTypes(int seed)
        {
            var pages = new[] { new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance), new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance) };
            var models = new[] { new List<(long[] Values, int Length)>(), new List<(long[] Values, int Length)>() };
            var random = new Random(seed);
            try
            {
                for (int op = 0; op < 4000; op++)
                {
                    int p = random.Next(2);
                    var keys = pages[p];
                    var model = models[p];
                    var other = pages[1 - p];
                    var otherModel = models[1 - p];
                    var mover = (ISeparatorKeyContainer<ColumnRowReference>)keys;
                    long a = random.Next(1000), b = random.Next(1000), c = random.Next(1000);
                    using var row = Row(a, b, c);
                    // Mostly short: columns stay untyped for a while
                    int length = random.Next(10) < 7 ? 1 : random.Next(1, 4);
                    int kind = random.Next(12);
                    if (model.Count > 40 && kind < 3)
                    {
                        kind = 6;
                    }
                    switch (kind)
                    {
                        case 0:
                        case 1:
                            {
                                int at = random.Next(model.Count + 1);
                                keys.InsertShortened(at, Key(row), length);
                                model.Insert(at, (new[] { a, b, c }, length));
                                break;
                            }
                        case 2:
                            {
                                if (model.Count == 0) break;
                                int at = random.Next(model.Count);
                                keys.UpdateShortened(at, Key(row), length);
                                model[at] = (new[] { a, b, c }, length);
                                break;
                            }
                        case 3:
                            {
                                // A full key, rarely: a column's first real value
                                if (random.Next(4) != 0) break;
                                keys.Add(Key(row));
                                model.Add((new[] { a, b, c }, 3));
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
                                int count = random.Next(model.Count - start + 1);
                                keys.RemoveRange(start, count);
                                model.RemoveRange(start, count);
                                break;
                            }
                        case 6:
                            {
                                if (model.Count < 2) break;
                                var positions = Enumerable.Range(0, model.Count).Where(_ => random.Next(3) == 0).ToArray();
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
                            {
                                if (otherModel.Count == 0) break;
                                int start = random.Next(otherModel.Count);
                                int count = random.Next(Math.Min(8, otherModel.Count - start) + 1);
                                mover.AddSeparatorRangeFrom(other, start, count);
                                model.AddRange(otherModel.GetRange(start, count));
                                break;
                            }
                    }
                    if (op % 7 == 0)
                    {
                        Check(pages[0], models[0]);
                        Check(pages[1], models[1]);
                    }
                }
                Check(pages[0], models[0]);
                Check(pages[1], models[1]);
            }
            finally
            {
                pages[0].Dispose();
                pages[1].Dispose();
            }
        }
    }
}
