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

using Authzed.Api.V1;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using Grpc.Core;
using System.Diagnostics;

namespace FlowtideDotNet.Connector.SpiceDB.Tests
{
    public class SharedReadInitialLoadTests : IAsyncLifetime
    {
        private readonly SpiceDbFixture spiceDbFixture = new SpiceDbFixture();

        public Task DisposeAsync() => spiceDbFixture.DisposeAsync();

        public Task InitializeAsync() => spiceDbFixture.InitializeAsync();

        // Filters the source cannot read, so the places share
        private const string Sql = @"
                CREATE TABLE spicedb (
                    subject_id,
                    subject_type,
                    relation,
                    resource_id,
                    resource_type
                );

                INSERT INTO outdata
                SELECT subject_type, subject_id, relation, resource_type, resource_id
                FROM spicedb
                WHERE resource_type <> 'folder'
                UNION ALL
                SELECT subject_type, subject_id, relation, resource_type, resource_id
                FROM spicedb
                WHERE resource_type <> 'document'
            ";

        private static int CountReads(bool oneReadPerTable)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(Sql);
            var plan = SharedReadPlans.Optimize(builder.GetPlan(), new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });
            int count = 0;
            void Walk(Relation relation)
            {
                switch (relation)
                {
                    case ReadRelation: count++; break;
                    case FilterRelation r: Walk(r.Input); break;
                    case ProjectRelation r: Walk(r.Input); break;
                    case SetRelation r: r.Inputs.ForEach(Walk); break;
                    case WriteRelation r: Walk(r.Input); break;
                    case RootRelation r: Walk(r.Input); break;
                }
            }
            plan.Relations.ForEach(Walk);
            return count;
        }

        // More than a page of each type, in one load
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ASharedReadOfTwoTypesLoadsEveryRelationship(bool oneReadPerTable)
        {
            // One source reads every type when shared
            Assert.Equal(oneReadPerTable ? 1 : 2, CountReads(oneReadPerTable));

            var testName = $"SharedReadTwoTypes{oneReadPerTable}";
            var metadata = new Metadata { { "Authorization", $"Bearer {testName}" } };
            var schemaClient = new SchemaService.SchemaServiceClient(spiceDbFixture.GetChannel());
            await schemaClient.WriteSchemaAsync(new WriteSchemaRequest()
            {
                Schema = @"
definition user {}
definition document {
    relation reader: user
}
definition folder {
    relation reader: user
}"
            }, metadata);

            var permissionClient = new PermissionsService.PermissionsServiceClient(spiceDbFixture.GetChannel());
            var write = new WriteRelationshipsRequest();
            foreach (var type in new[] { "document", "folder" })
            {
                for (int i = 0; i < 150; i++)
                {
                    write.Updates.Add(new RelationshipUpdate()
                    {
                        Operation = RelationshipUpdate.Types.Operation.Touch,
                        Relationship = new Relationship()
                        {
                            Subject = new SubjectReference() { Object = new ObjectReference() { ObjectType = "user", ObjectId = $"u{i}" } },
                            Relation = "reader",
                            Resource = new ObjectReference() { ObjectType = type, ObjectId = $"{type}{i}" }
                        }
                    });
                }
            }
            await permissionClient.WriteRelationshipsAsync(write, metadata);

            var stream = new SpiceDbTestStream(testName, spiceDbFixture.GetChannel(), false, true);
            await stream.StartStream(Sql, planOptimizerSettings: new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });

            var stopwatch = Stopwatch.StartNew();
            int count = 0;
            Exception? last = null;
            while (stopwatch.ElapsedMilliseconds < 30000)
            {
                try
                {
                    await stream.SchedulerTick();
                    count = stream.GetActualRowsAsVectors().Count;
                }
                catch (Exception e)
                {
                    last = e;
                }
                if (count == 300)
                {
                    break;
                }
                await Task.Delay(50);
            }
            Assert.True(count == 300, $"Loaded {count} of 300 relationships; last error: {last?.GetType().Name}: {last?.Message}");
        }
    }
}
