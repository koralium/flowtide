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

using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Substrait.Tests
{
    public class RowStoreViewOptionTests
    {
        private static Plan PlanOf(string options)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql($@"
                CREATE TABLE lookup (k any, name any);
                CREATE TABLE facts (id any, k any);
                CREATE VIEW names {options} AS SELECT k, name FROM lookup;
                INSERT INTO output SELECT f.id, n.name FROM facts f LEFT JOIN names n ON n.k = f.k;");
            return builder.GetPlan();
        }

        private static List<StoreDataColumnsRelation> Places(Plan plan)
        {
            var found = new List<StoreDataColumnsRelation>();
            void Find(Relation relation)
            {
                switch (relation)
                {
                    case StoreDataColumnsRelation store:
                        found.Add(store);
                        Find(store.Input);
                        break;
                    case WriteRelation write:
                        Find(write.Input);
                        break;
                    case ProjectRelation project:
                        Find(project.Input);
                        break;
                    case FilterRelation filter:
                        Find(filter.Input);
                        break;
                    case JoinRelation join:
                        Find(join.Left);
                        Find(join.Right);
                        break;
                    case BufferRelation buffer:
                        Find(buffer.Input);
                        break;
                }
            }
            plan.Relations.ForEach(Find);
            return found;
        }

        [Fact]
        public void TheOptionPutsAPlaceForAStoreBehindTheView()
        {
            var place = Assert.Single(Places(PlanOf("WITH (ROW_STORE = true)")));
            Assert.Null(place.RowStore);
            Assert.False(place.Keyed);
            Assert.Equal(2, place.OutputLength);
        }

        [Fact]
        public void WithoutTheOptionOrWithFalseThereIsNoPlace()
        {
            Assert.Empty(Places(PlanOf("")));
            Assert.Empty(Places(PlanOf("WITH (ROW_STORE = false)")));
        }

        [Fact]
        public void ABufferedViewHasItsPlaceBehindTheBuffer()
        {
            var plan = PlanOf("WITH (ROW_STORE = true, BUFFERED = true)");
            var place = Assert.Single(Places(plan));
            Assert.Null(place.RowStore);
            Assert.IsType<BufferRelation>(place.Input);
        }

        [Fact]
        public void ADistributedViewCannotBeMarked()
        {
            var ex = Assert.ThrowsAny<Exception>(() => PlanOf("WITH (ROW_STORE = true, DISTRIBUTED = true)"));
            Assert.Contains("ROW_STORE cannot be combined with DISTRIBUTED", ex.Message);
        }

        private static StoreDataColumnsRelation Place(List<int>? emit)
        {
            return new StoreDataColumnsRelation()
            {
                Input = new ReadRelation()
                {
                    BaseSchema = new NamedStruct() { Names = ["key", "payload"] },
                    NamedTable = new NamedTable() { Names = ["input"] }
                },
                Emit = emit!
            };
        }

        [Fact]
        public void APlaceIsWrittenAndReadBackWithItsEmit()
        {
            foreach (var emit in new List<int>?[] { null, [1], [1, 0] })
            {
                var plan = new Plan() { Relations = [Place(emit)] };
                var json = SubstraitSerializer.SerializeToJson(plan);
                var back = SubstraitDeserializer.DeserializeFromJson(json);
                Assert.Equal(plan, back);
                Assert.Equal(json, SubstraitSerializer.SerializeToJson(back));
                var place = Assert.IsType<StoreDataColumnsRelation>(back.Relations[0]);
                Assert.Null(place.RowStore);
                Assert.Equal(emit?.Count ?? 2, place.OutputLength);
            }
        }

        [Fact]
        public void APlaceCannotBeKeyed()
        {
            var place = Place(null);
            place.Keyed = true;
            var plan = new Plan() { Relations = [place] };
            // Refused when written, nothing is read back here
            var exception = Assert.Throws<InvalidOperationException>(() => SubstraitSerializer.SerializeToJson(plan));
            Assert.Contains("cannot be keyed", exception.Message);
        }

        [Fact]
        public void AKeyedPlaceIsRefusedWhenRead()
        {
            // The message as another writer could send it
            var message = SubstraitSerializer.Serialize(new Plan() { Relations = [Place(null)] });
            var place = message.Relations[0].Rel.ExtensionSingle;
            place.Detail = Google.Protobuf.WellKnownTypes.Any.Pack(new CustomProtobuf.StoreDataColumnsRelation() { Keyed = true });
            var exception = Assert.Throws<InvalidOperationException>(() => new SubstraitDeserializer().Deserialize(message));
            Assert.Contains("cannot be keyed", exception.Message);
        }
    }
}
