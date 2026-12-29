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

using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    public class DifferentialNestedStoreTests
    {
        // A store of its own keeps n and t's reference
        private static Plan ReferenceInsideAStore(bool stored)
        {
            if (!stored)
            {
                return Write(Read("t", false), 4);
            }
            var outer = new StoreDataColumnsRelation()
            {
                Input = Read("t", true),
                RowStore = new RowStoreDefinition() { Name = "outer", StoredColumns = [1, 2] }
            };
            // The first fetch reads the reference, the second follows it
            return Write(new FetchRequiredColumnsRelation()
            {
                Input = outer,
                Fetches =
                [
                    new RowStoreFetch() { ReferenceColumn = 1, StoreName = "outer", Columns = [0, 1] },
                    new RowStoreFetch() { ReferenceColumn = 3, StoreName = "t", Columns = [0, 1] }
                ],
                Emit = [0, 2, 4, 5]
            }, 4);
        }

        private static DifferentialTable[] Rows()
        {
            return [Table("t", Row(1, 5, "a", "x"), Row(2, 20, "b", null), Row(3, 30, null, "z"))];
        }

        private static async Task ChangesGiveThePlainRows(DifferentialPair pair)
        {
            await pair.StartAsync();
            await pair.Expect("1|5|a|x", "2|20|b|null", "3|30|null|z");

            // A new text is a new inner row
            pair.Change(tables => tables["t"].Upsert(Row(1, 5, "a2", "x"), Row(2, 21, "b", null)));
            await pair.Expect("1|5|a2|x", "2|21|b|null", "3|30|null|z");

            pair.Change(tables => tables["t"].Delete(3));
            pair.Change(tables => tables["t"].Upsert(Row(4, 40, "d", "w")));
            await pair.Expect("1|5|a2|x", "2|21|b|null", "4|40|d|w");

            await pair.RestartAsync();
            pair.Change(tables => tables["t"].Upsert(Row(1, 6, "a3", "y"), Row(5, 50, null, null)));
            pair.Change(tables => tables["t"].Delete(2));
            await pair.Expect("1|6|a3|y", "4|40|d|w", "5|50|null|null");
        }

        [Fact]
        public async Task AFetchFollowsAReferenceThatAStoreKept()
        {
            await using var pair = new DifferentialPair(ReferenceInsideAStore, Rows);
            await ChangesGiveThePlainRows(pair);
            Assert.Equal(1, Count(pair.Hosted, "Fetch required columns"));
            Assert.Equal(1, Count(pair.Hosted, "Store data columns"));
        }

        [Fact]
        public async Task ASinkFollowsAReferenceThatAStoreKept()
        {
            await using var pair = new DifferentialPair(ReferenceInsideAStore, Rows, () => new DifferentialDestination());
            await ChangesGiveThePlainRows(pair);
            // The sink holds the outer reference and reads both stores itself
            Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));
            // Changes of different keys may be sent in another order
            Assert.Equal(pair.Plain.Destination!.Operations.Order(), pair.Hosted.Destination!.Operations.Order());
        }

        // Uploads at watermarks or off the operator outlive no inner row
        [Theory]
        [InlineData(ExecutionMode.OnWatermark, false)]
        [InlineData(ExecutionMode.Hybrid, false)]
        [InlineData(ExecutionMode.OnCheckpoint, true)]
        [InlineData(ExecutionMode.OnWatermark, true)]
        public async Task ASinkInEveryModeFollowsAReferenceThatAStoreKept(ExecutionMode mode, bool background)
        {
            await using var pair = new DifferentialPair(ReferenceInsideAStore, Rows, () => new DifferentialDestination() { Mode = mode, Background = background });
            await ChangesGiveThePlainRows(pair);
            Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));
            Assert.Equal(pair.Plain.Destination!.Rows().Order(), pair.Hosted.Destination!.Rows().Order());
        }

        // l joined to r, a place by hand behind the join
        private static Plan TwoTablesBehindAPlace()
        {
            var join = new MergeJoinRelation()
            {
                Left = Read("l", false),
                Right = Read("r", false),
                Type = JoinType.Inner,
                LeftKeys = [Field(1)],
                RightKeys = [Field(4)]
            };
            return Write(new StoreDataColumnsRelation() { Input = join }, 8);
        }

        [Fact]
        public async Task APlaceBehindAJoinKeepsBothReferencesForTheSink()
        {
            await using var pair = DifferentialPair.Planned(
                TwoTablesBehindAPlace,
                () =>
                [
                    Table("l", Row(1, 10, "l1", "a"), Row(2, 20, "l2", null), Row(3, 10, "l3", "c")),
                    Table("r", Row(10, 1, "r10", "x"), Row(20, 2, "r20", "y"))
                ],
                destination: () => new DifferentialDestination(),
                mode: FlowtideDotNet.Core.Engine.LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.Expect("1|10|l1|a|10|1|r10|x", "2|20|l2|null|20|2|r20|y", "3|10|l3|c|10|1|r10|x");
            // One store keeps both tables' references, the sink reads through it
            Assert.Equal(1, Count(pair.Hosted, "Store data columns"));
            Assert.Equal(0, Count(pair.Hosted, "Fetch required columns"));

            pair.Change(tables => tables["r"].Upsert(Row(10, 1, "r10b", "x2")));
            pair.Change(tables => tables["l"].Upsert(Row(2, 10, "l2b", "b")));
            await pair.Expect("1|10|l1|a|10|1|r10b|x2", "2|10|l2b|b|10|1|r10b|x2", "3|10|l3|c|10|1|r10b|x2");

            await pair.RestartAsync();
            pair.Change(tables => tables["l"].Delete(1));
            pair.Change(tables => tables["r"].Upsert(Row(20, 2, "r20b", null)));
            pair.Change(tables => tables["l"].Upsert(Row(4, 20, "l4", "d")));
            await pair.Expect("2|10|l2b|b|10|1|r10b|x2", "3|10|l3|c|10|1|r10b|x2", "4|20|l4|d|20|2|r20b|null");
            Assert.Equal(pair.Plain.Destination!.Rows().Order(), pair.Hosted.Destination!.Rows().Order());
        }
    }
}
