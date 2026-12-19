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

using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // The length kept per separator, its maximum and its mask
    public class ColumnSeparatorLengthsTests
    {
        private static ColumnSeparatorLengths Lengths(int positions, params byte[] raws)
        {
            var lengths = new ColumnSeparatorLengths(positions, GlobalMemoryManager.Instance);
            foreach (var raw in raws)
            {
                lengths.Add(raw);
            }
            return lengths;
        }

        private static byte[] Raws(ColumnSeparatorLengths lengths)
        {
            return Enumerable.Range(0, lengths.Count).Select(lengths.GetRaw).ToArray();
        }

        // Checked against a recount of what is stored
        private static void AssertSummary(ColumnSeparatorLengths lengths)
        {
            var raws = Raws(lengths);
            int max = raws.Length == 0 ? 0 : raws.Max(r => r == 0 ? lengths.PositionCount : r);
            Assert.Equal(max, lengths.MaxLength);
            ulong mask = 0;
            foreach (var raw in raws)
            {
                if (raw > 0 && raw < 64)
                {
                    mask |= 1UL << raw;
                }
            }
            Assert.Equal(mask, lengths.LengthMask);
            Assert.Equal(raws.Count(r => r != 0), lengths.ShortenedCount);
            for (int p = 0; p <= Math.Min(lengths.PositionCount, 255) + 1; p++)
            {
                Assert.Equal(p > 0 && raws.Contains((byte)p) && p <= 255, lengths.EndsAt(p));
            }
            Assert.Equal(raws.Length, lengths.GetByteSize());
        }

        [Fact]
        public void AFullKeyIsRawZeroAndCountsEveryPosition()
        {
            using var lengths = Lengths(20, 0, 3, 0);
            Assert.Equal(20, lengths.GetLength(0));
            Assert.Equal(3, lengths.GetLength(1));
            Assert.Equal(20, lengths.MaxLength);
            AssertSummary(lengths);
        }

        [Theory]
        [InlineData(20, 1, 1)]
        [InlineData(20, 19, 19)]
        [InlineData(20, 20, 0)]
        [InlineData(20, 25, 0)]
        [InlineData(300, 255, 255)]
        [InlineData(300, 256, 0)]
        [InlineData(300, 299, 0)]
        public void APrefixThatIsTheWholeKeyOrPastAByteIsStoredFull(int positions, int prefix, int raw)
        {
            using var lengths = Lengths(positions);
            Assert.Equal((byte)raw, lengths.RawLength(prefix));
        }

        [Fact]
        public void TheMaximumDropsWhenItsLastSeparatorGoes()
        {
            using var lengths = Lengths(20, 2, 7, 7, 5);
            Assert.Equal(7, lengths.MaxLength);
            lengths.RemoveAt(1);
            Assert.Equal(7, lengths.MaxLength);
            lengths.RemoveAt(1);
            Assert.Equal(5, lengths.MaxLength);
            AssertSummary(lengths);
            lengths.Update(0, 0);
            Assert.Equal(20, lengths.MaxLength);
            lengths.Update(0, 1);
            Assert.Equal(5, lengths.MaxLength);
            AssertSummary(lengths);
            lengths.RemoveRange(0, 2);
            Assert.Equal(0, lengths.MaxLength);
            Assert.Equal(0UL, lengths.LengthMask);
        }

        [Fact]
        public void LengthsPast63AreFoundWithoutTheMask()
        {
            using var lengths = Lengths(300, 63, 64, 200, 255);
            Assert.Equal(1UL << 63, lengths.LengthMask);
            Assert.True(lengths.EndsAt(63));
            Assert.True(lengths.EndsAt(64));
            Assert.True(lengths.EndsAt(200));
            Assert.True(lengths.EndsAt(255));
            Assert.False(lengths.EndsAt(65));
            Assert.False(lengths.EndsAt(256));
            Assert.Equal(255, lengths.MaxLength);
            AssertSummary(lengths);
        }

        [Fact]
        public void RangesMoveWithTheirLengths()
        {
            using var source = Lengths(20, 4, 0, 9, 2, 0);
            using var destination = Lengths(20, 1, 1);
            destination.InsertRangeFrom(1, source, 1, 3);
            Assert.Equal(new byte[] { 1, 0, 9, 2, 1 }, Raws(destination));
            AssertSummary(destination);
            // Keys that come without lengths are full
            destination.InsertRangeFrom(5, null, 0, 2);
            Assert.Equal(new byte[] { 1, 0, 9, 2, 1, 0, 0 }, Raws(destination));
            AssertSummary(destination);
            destination.DeleteBatch(new[] { 1, 2, 5 });
            Assert.Equal(new byte[] { 1, 2, 1, 0 }, Raws(destination));
            AssertSummary(destination);
            destination.InsertAt(0, 6);
            Assert.Equal(new byte[] { 6, 1, 2, 1, 0 }, Raws(destination));
            AssertSummary(destination);
        }

        [Fact]
        public void LengthsOfAnotherKeyAreRefused()
        {
            using var source = Lengths(21, 4);
            using var destination = Lengths(20);
            Assert.Throws<InvalidOperationException>(() => destination.InsertRangeFrom(0, source, 0, 1));
            // Nor a page's lengths onto the page itself
            Assert.Throws<InvalidOperationException>(() => source.InsertRangeFrom(0, source, 0, 1));
            Assert.Equal(1, source.Count);
            Assert.Throws<ArgumentOutOfRangeException>(() => new ColumnSeparatorLengths(0, GlobalMemoryManager.Instance));
        }

        [Fact]
        public void ARandomHistoryKeepsTheSummaryExact()
        {
            using var lengths = Lengths(70);
            var model = new List<byte>();
            var random = new Random(11);
            for (int op = 0; op < 4000; op++)
            {
                byte raw = (byte)(random.Next(4) == 0 ? 0 : random.Next(1, 70));
                int kind = model.Count == 0 ? 0 : random.Next(5);
                if (kind == 0)
                {
                    int at = random.Next(model.Count + 1);
                    lengths.InsertAt(at, raw);
                    model.Insert(at, raw);
                }
                else if (kind == 1)
                {
                    int at = random.Next(model.Count);
                    lengths.Update(at, raw);
                    model[at] = raw;
                }
                else if (kind == 2)
                {
                    int at = random.Next(model.Count);
                    lengths.RemoveAt(at);
                    model.RemoveAt(at);
                }
                else if (kind == 3)
                {
                    int at = random.Next(model.Count);
                    int count = random.Next(1, Math.Min(4, model.Count - at) + 1);
                    lengths.RemoveRange(at, count);
                    model.RemoveRange(at, count);
                }
                else
                {
                    lengths.Add(raw);
                    model.Add(raw);
                }
                if (op % 97 == 0)
                {
                    Assert.Equal(model, Raws(lengths));
                    AssertSummary(lengths);
                }
            }
            Assert.Equal(model, Raws(lengths));
            AssertSummary(lengths);
        }

        // Ranges from other pages and batch deletes, against a recount
        [Theory]
        [InlineData(40)]
        [InlineData(300)]
        public void ARandomHistoryOfRangesAndBatchesKeepsTheSummaryExact(int positions)
        {
            using var lengths = Lengths(positions);
            var model = new List<byte>();
            var random = new Random(positions);
            int top = Math.Min(positions, 256);
            for (int op = 0; op < 3000; op++)
            {
                int kind = model.Count == 0 ? 0 : random.Next(20);
                if (kind < 10)
                {
                    int count = random.Next(0, 6);
                    var raws = Enumerable.Range(0, count + 2).Select(_ => (byte)(random.Next(3) == 0 ? 0 : random.Next(1, top))).ToArray();
                    using var source = Lengths(positions, raws);
                    int at = random.Next(model.Count + 1);
                    int start = random.Next(raws.Length - count + 1);
                    if (random.Next(4) == 0)
                    {
                        lengths.InsertRangeFrom(at, null, 0, count);
                        model.InsertRange(at, Enumerable.Repeat((byte)0, count));
                    }
                    else
                    {
                        lengths.InsertRangeFrom(at, source, start, count);
                        model.InsertRange(at, raws.Skip(start).Take(count));
                    }
                }
                else if (kind < 13)
                {
                    var batch = Enumerable.Range(0, model.Count).Where(_ => random.Next(8) == 0).ToArray();
                    lengths.DeleteBatch(batch);
                    for (int i = batch.Length - 1; i >= 0; i--)
                    {
                        model.RemoveAt(batch[i]);
                    }
                }
                else
                {
                    int at = random.Next(model.Count);
                    byte raw = (byte)(random.Next(3) == 0 ? 0 : random.Next(1, top));
                    lengths.Update(at, raw);
                    model[at] = raw;
                }
                if (op % 37 == 0)
                {
                    Assert.Equal(model, Raws(lengths));
                    AssertSummary(lengths);
                }
            }
            Assert.Equal(model, Raws(lengths));
            AssertSummary(lengths);
        }

        // The whole key as a prefix is raw zero
        [Fact]
        public void ARawLengthOfTheWholeKeyOrMoreIsRefusedBeforeAnythingChanges()
        {
            using var lengths = Lengths(20, 3, 0);
            Assert.Throws<ArgumentOutOfRangeException>(() => lengths.Add(20));
            Assert.Throws<ArgumentOutOfRangeException>(() => lengths.InsertAt(0, 21));
            Assert.Throws<ArgumentOutOfRangeException>(() => lengths.Update(0, 255));
            Assert.Throws<ArgumentOutOfRangeException>(() => lengths.RemoveRange(1, 2));
            Assert.Throws<ArgumentOutOfRangeException>(() => lengths.InsertRangeFrom(0, null, 0, -1));
            Assert.Throws<ArgumentOutOfRangeException>(() => lengths.DeleteBatch(new[] { 1, 1 }));
            Assert.Throws<ArgumentOutOfRangeException>(() => lengths.DeleteBatch(new[] { 2 }));
            Assert.Equal(new byte[] { 3, 0 }, Raws(lengths));
            AssertSummary(lengths);
            lengths.Add(19);
            AssertSummary(lengths);
        }
    }
}
