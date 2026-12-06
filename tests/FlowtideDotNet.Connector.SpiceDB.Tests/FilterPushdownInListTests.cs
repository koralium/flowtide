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

using FlowtideDotNet.Connector.SpiceDB.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;

namespace FlowtideDotNet.Connector.SpiceDB.Tests
{
    // A comparison inside an IN list does not filter the rows
    public class FilterPushdownInListTests
    {
        private static ReadRelation Read(string where)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(@"
                CREATE TABLE spicedb (subject_type any, subject_id any, relation any, resource_type any, resource_id any);
                INSERT INTO o SELECT resource_id FROM spicedb WHERE " + where + ";");
            var plan = PlanOptimizer.Optimize(builder.GetPlan(), new PlanOptimizerSettings() { OneReadPerTable = false });
            ReadRelation? found = null;
            void Walk(Relation relation)
            {
                switch (relation)
                {
                    case ReadRelation r: found = r; break;
                    case FilterRelation r: Walk(r.Input); break;
                    case ProjectRelation r: Walk(r.Input); break;
                    case WriteRelation r: Walk(r.Input); break;
                    case RootRelation r: Walk(r.Input); break;
                }
            }
            plan.Relations.ForEach(Walk);
            Assert.NotNull(found);
            Assert.NotNull(found!.Filter);
            return found;
        }

        [Theory]
        // Every type but document
        [InlineData("subject_type = 'user' AND (resource_type = 'document') IN (false)")]
        // The comparison as an option of the list
        [InlineData("subject_type = 'user' AND false IN (resource_type = 'document')")]
        public void AComparisonInsideAnInListIsNotPushedToTheSource(string where)
        {
            var read = Read(where);
            var visitor = new SpiceDbFilterVisitor(read);
            bool pushed = visitor.Visit(read.Filter!, default);

            // Document rows fail the filter, so document may not be pushed
            Assert.True(!pushed || visitor.ResourceTypes == null, $"Pushed types: {string.Join(",", visitor.ResourceTypes ?? [])}");
        }
    }
}
