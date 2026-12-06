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
using Grpc.Net.Client;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.SpiceDB.Tests
{
    // The one read asks SpiceDB no more than the places did
    public class SharedReadRequestTests
    {
        private const string Table = @"
            CREATE TABLE spicedb (subject_type any, subject_id any, subject_relation any, relation any, resource_type any, resource_id any);";

        private static List<ReadRelation> Reads(Substrait.Plan plan)
        {
            var reads = new List<ReadRelation>();
            void Walk(Relation relation)
            {
                switch (relation)
                {
                    case ReadRelation r: reads.Add(r); break;
                    case FilterRelation r: Walk(r.Input); break;
                    case ProjectRelation r: Walk(r.Input); break;
                    case SetRelation r: r.Inputs.ForEach(Walk); break;
                    case WriteRelation r: Walk(r.Input); break;
                    case RootRelation r: Walk(r.Input); break;
                }
            }
            plan.Relations.ForEach(Walk);
            return reads;
        }

        // What a source would ask: type, relation, subject type
        private static HashSet<string> Requests(Substrait.Plan plan, IReadOnlyList<string> schemaTypes)
        {
            var options = new SpiceDbSourceOptions() { Channel = GrpcChannel.ForAddress("http://localhost:1") };
            var flags = BindingFlags.NonPublic | BindingFlags.Instance;
            var requests = new HashSet<string>();
            foreach (var read in Reads(plan))
            {
                var source = new ColumnSpiceDbSource(options, read, new DataflowBlockOptions());
                var readTypes = (List<string>)typeof(ColumnSpiceDbSource).GetField("readTypes", flags)!.GetValue(source)!;
                var readAll = (bool)typeof(ColumnSpiceDbSource).GetField("readAllTypes", flags)!.GetValue(source)!;
                var relation = (string?)typeof(ColumnSpiceDbSource).GetField("_relationFilter", flags)!.GetValue(source) ?? "*";
                var subject = (string?)typeof(ColumnSpiceDbSource).GetField("_subjectTypeFilter", flags)!.GetValue(source) ?? "*";
                foreach (var type in readAll ? schemaTypes : readTypes)
                {
                    requests.Add($"{type}#{relation}@{subject}");
                }
            }
            return requests;
        }

        private static Substrait.Plan Plan(string sql, bool oneReadPerTable)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(Table + sql);
            return SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });
        }

        [Theory]
        // One place has a relation, the other another type
        [InlineData(@"
            INSERT INTO o SELECT resource_id FROM spicedb WHERE resource_type = 'document' AND relation = 'reader'
            UNION ALL SELECT resource_id FROM spicedb WHERE resource_type = 'folder';")]
        // The same with the subject type
        [InlineData(@"
            INSERT INTO o SELECT resource_id FROM spicedb WHERE resource_type = 'document' AND relation = 'reader' AND subject_type = 'user'
            UNION ALL SELECT resource_id FROM spicedb WHERE resource_type = 'folder' AND relation = 'reader';")]
        // A relation in one place, a type in the other
        [InlineData(@"
            INSERT INTO o SELECT resource_id FROM spicedb WHERE relation = 'reader'
            UNION ALL SELECT resource_id FROM spicedb WHERE resource_type = 'folder';")]
        public void TheSharedReadAsksForNoMoreThanThePlacesDid(string sql)
        {
            var types = new[] { "document", "folder", "user" };
            var separate = Requests(Plan(sql, false), types);
            var shared = Requests(Plan(sql, true), types);

            Assert.Subset(separate, shared);
        }
    }
}
