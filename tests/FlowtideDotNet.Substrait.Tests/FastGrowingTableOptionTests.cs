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

namespace FlowtideDotNet.Substrait.Tests
{
    public class FastGrowingTableOptionTests
    {
        private static Plan PlanOf(string option)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql($@"
                CREATE TABLE lookup (k any, name any);
                CREATE TABLE facts (id any, k any);
                INSERT INTO output SELECT f.id, n.name FROM facts f {option} LEFT JOIN lookup n ON n.k = f.k;");
            return builder.GetPlan();
        }

        private static List<ReadRelation> Reads(Plan plan)
        {
            var found = new List<ReadRelation>();
            void Find(Relation relation)
            {
                switch (relation)
                {
                    case ReadRelation read:
                        found.Add(read);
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
                }
            }
            plan.Relations.ForEach(Find);
            return found;
        }

        [Fact]
        public void TheOptionIsCarriedOnTheTablesRead()
        {
            var reads = Reads(PlanOf("WITH (FAST_GROWING = true)"));
            var facts = Assert.Single(reads, x => x.NamedTable.DotSeperated == "facts");
            Assert.Equal("true", facts.Hint.Optimizations.Properties["fast_growing"], ignoreCase: true);
            var lookup = Assert.Single(reads, x => x.NamedTable.DotSeperated == "lookup");
            Assert.Empty(lookup.Hint.Optimizations.Properties);
        }

        [Fact]
        public void TheOptionIsNotPartOfThePlansVersion()
        {
            // A placed store changes the version, a mark does not
            var marked = SubstraitSerializer.SerializeToJson(PlanOf("WITH (FAST_GROWING = true)"), includeHints: false);
            var plain = SubstraitSerializer.SerializeToJson(PlanOf(""), includeHints: false);
            Assert.Equal(plain, marked);
            Assert.Contains("FAST_GROWING", SubstraitSerializer.SerializeToJson(PlanOf("WITH (FAST_GROWING = true)")), StringComparison.OrdinalIgnoreCase);
        }
    }
}
