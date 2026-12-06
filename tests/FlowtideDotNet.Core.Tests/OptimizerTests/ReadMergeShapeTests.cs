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

using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.DistributedMode;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using System.Collections;
using System.Text;
using Xunit.Abstractions;

namespace FlowtideDotNet.Core.Tests.OptimizerTests
{
    public class ReadMergeShapeTests
    {
        private readonly ITestOutputHelper _output;

        public ReadMergeShapeTests(ITestOutputHelper output)
        {
            _output = output;
        }

        private const string Tables = @"
            CREATE TABLE users (userkey any, firstname any, lastname any, company any, active any);
            CREATE TABLE orders (orderkey any, userkey any, amount any);";

        private static Plan Build(string sql)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(Tables + sql);
            return builder.GetPlan();
        }

        private static string Print(Plan plan)
        {
            var sb = new StringBuilder();
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                sb.AppendLine($"[{i}]");
                Print(plan.Relations[i], sb, 1);
            }
            return sb.ToString();
        }

        private static void Print(Relation relation, StringBuilder sb, int depth)
        {
            var pad = new string(' ', depth * 2);
            var emit = relation.EmitSet ? $" emit=[{string.Join(",", relation.Emit)}]" : "";
            var hint = relation.Hint.Optimizations.Properties.Count > 0 ? " hint={" + string.Join(",", relation.Hint.Optimizations.Properties.Select(x => x.Key + "=" + x.Value)) + "}" : "";
            string extra = relation switch
            {
                ReadRelation r => $" {r.NamedTable.DotSeperated} cols=[{string.Join(",", r.BaseSchema.Names)}] filter={r.Filter}",
                ReferenceRelation r => $" id={r.RelationId} len={r.ReferenceOutputLength}",
                FilterRelation r => $" cond={r.Condition}",
                _ => ""
            };
            sb.AppendLine($"{pad}{relation.GetType().Name}{extra}{emit}{hint} out={SafeLength(relation)}");
            foreach (var prop in relation.GetType().GetProperties())
            {
                if (prop.GetIndexParameters().Length > 0)
                {
                    continue;
                }
                if (typeof(Relation).IsAssignableFrom(prop.PropertyType))
                {
                    if (prop.GetValue(relation) is Relation child)
                    {
                        Print(child, sb, depth + 1);
                    }
                }
                else if (typeof(IEnumerable<Relation>).IsAssignableFrom(prop.PropertyType))
                {
                    if (prop.GetValue(relation) is IEnumerable<Relation> children)
                    {
                        foreach (var child in children)
                        {
                            Print(child, sb, depth + 1);
                        }
                    }
                }
            }
        }

        private static string SafeLength(Relation relation)
        {
            try
            {
                return relation.OutputLength.ToString();
            }
            catch (Exception e)
            {
                return "ERR:" + e.GetType().Name;
            }
        }

        public static IEnumerable<object[]> Shapes()
        {
            yield return new object[] { "exists", "INSERT INTO output SELECT u.firstname FROM users u WHERE EXISTS (SELECT 1 FROM users u2 WHERE u2.company = u.userkey AND u2.active = true);" };
            yield return new object[] { "in", "INSERT INTO output SELECT u.firstname FROM users u WHERE u.userkey IN (SELECT company FROM users WHERE active = true);" };
            yield return new object[] { "twosinks", "INSERT INTO out1 SELECT firstname FROM users WHERE active = true; INSERT INTO out2 SELECT lastname FROM users WHERE company = 1;" };
            yield return new object[] { "viewtwice", "CREATE VIEW v AS SELECT userkey, firstname FROM users WHERE active = true; INSERT INTO output SELECT a.firstname, b.firstname FROM v a JOIN v b ON a.userkey = b.userkey;" };
            yield return new object[] { "viewplustable", "CREATE VIEW v AS SELECT userkey, firstname FROM users WHERE active = true; INSERT INTO output SELECT a.firstname, b.lastname FROM v a JOIN users b ON a.userkey = b.userkey;" };
            yield return new object[] { "selfjoin", "INSERT INTO output SELECT a.firstname, b.lastname FROM users a JOIN users b ON a.userkey = b.company WHERE a.active = true;" };
            yield return new object[] { "threeway", "INSERT INTO output SELECT a.firstname, b.lastname, c.company FROM users a JOIN users b ON a.userkey = b.company JOIN users c ON b.userkey = c.company WHERE a.active = true AND c.firstname = 'x';" };
            yield return new object[] { "union", "INSERT INTO output SELECT userkey FROM users WHERE active = true UNION ALL SELECT userkey FROM users WHERE company = 1 UNION ALL SELECT userkey FROM users;" };
            yield return new object[] { "window", "INSERT INTO output SELECT a.userkey, row_number() OVER (PARTITION BY a.company ORDER BY a.userkey) FROM users a JOIN users b ON a.userkey = b.company;" };
            yield return new object[] { "groupby", "INSERT INTO output SELECT a.company, count(*) FROM users a JOIN users b ON a.userkey = b.company GROUP BY a.company;" };
            yield return new object[] { "joinorders", "INSERT INTO output SELECT o.orderkey, u.firstname, m.lastname FROM orders o JOIN users u ON o.userkey = u.userkey JOIN users m ON u.company = m.userkey;" };
            yield return new object[] { "gettimestamp", "INSERT INTO output SELECT a.firstname FROM users a JOIN users b ON a.userkey = b.company WHERE a.company < gettimestamp();" };
            yield return new object[] { "countstar", "INSERT INTO output SELECT count(*) FROM users UNION ALL SELECT count(*) FROM users WHERE active = true;" };
        }

        public static IEnumerable<object[]> ShapesWithSettings()
        {
            foreach (var shape in Shapes())
            {
                foreach (var setting in new[] { "default", "parallel", "distributed", "nomultijoin" })
                {
                    yield return new object[] { shape[0], shape[1], setting };
                }
            }
        }

        private static PlanOptimizerSettings Settings(string setting)
        {
            return setting switch
            {
                "parallel" => new PlanOptimizerSettings() { Parallelization = 4 },
                "distributed" => new PlanOptimizerSettings() { DistributedPlanOptions = new DistributedPlanOptions() { SubstreamCount = 2 } },
                "nomultijoin" => new PlanOptimizerSettings() { MultiJoin = false },
                _ => new PlanOptimizerSettings()
            };
        }

        // Top level relations a substream builds, through its references
        private static HashSet<int> Reached(Plan plan, string substream)
        {
            var reached = new HashSet<int>();
            void Walk(Relation relation)
            {
                if (relation is ReferenceRelation reference)
                {
                    if (reached.Add(reference.RelationId))
                    {
                        Walk(plan.Relations[reference.RelationId]);
                    }
                    return;
                }
                if (relation is StandardOutputExchangeReferenceRelation exchange)
                {
                    if (reached.Add(exchange.RelationId))
                    {
                        Walk(plan.Relations[exchange.RelationId]);
                    }
                    return;
                }
                foreach (var prop in relation.GetType().GetProperties())
                {
                    if (prop.GetIndexParameters().Length == 0 && prop.GetValue(relation) is Relation child && typeof(Relation).IsAssignableFrom(prop.PropertyType))
                    {
                        Walk(child);
                    }
                    else if (prop.GetIndexParameters().Length == 0 && typeof(IEnumerable<Relation>).IsAssignableFrom(prop.PropertyType) && prop.GetValue(relation) is IEnumerable<Relation> children)
                    {
                        foreach (var c in children)
                        {
                            Walk(c);
                        }
                    }
                }
            }
            for (int i = 0; i < plan.Relations.Count; i++)
            {
                if (plan.Relations[i] is SubStreamRootRelation root && root.Name == substream)
                {
                    reached.Add(i);
                    Walk(root.Input);
                }
            }
            return reached;
        }

        // A relation outside a substream root is built in every substream
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public void ADistributedPlanBuildsAReadOnlyWhereItIsRead(bool oneReadPerTable)
        {
            var plan = ReadMergePlans.Optimize(Build(@"
                CREATE TABLE items (itemkey any, userkey any, price any);
                INSERT INTO o1 SELECT t.firstname, u.amount FROM users t JOIN orders u ON t.userkey = u.userkey;
                INSERT INTO o2 SELECT t.lastname, v.price FROM users t JOIN items v ON t.company = v.userkey;"),
                new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable, DistributedPlanOptions = new DistributedPlanOptions() { SubstreamCount = 2 } });
            _output.WriteLine(Print(plan));

            var substreams = plan.Relations.OfType<SubStreamRootRelation>().Select(x => x.Name).Distinct().ToList();
            Assert.Equal(2, substreams.Count);
            foreach (var substream in substreams)
            {
                var reached = Reached(plan, substream);
                for (int i = 0; i < plan.Relations.Count; i++)
                {
                    if (plan.Relations[i] is not SubStreamRootRelation)
                    {
                        Assert.True(reached.Contains(i), $"{substream} builds relation {i} that nothing in it reads");
                    }
                }
            }
        }

        // The builder's optimize: false path distributes a plan the caller optimized
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public void APlanOptimizedBeforeItIsDistributedBuildsAReadOnlyWhereItIsRead(bool oneReadPerTable)
        {
            // What DistributedStreamBuilder.CreatePlan does with optimize: false and DistributeAutomatically
            var optimized = PlanOptimizer.Optimize(Build(@"
                CREATE TABLE items (itemkey any, userkey any, price any);
                INSERT INTO o1 SELECT t.firstname, u.amount FROM users t JOIN orders u ON t.userkey = u.userkey;
                INSERT INTO o2 SELECT t.lastname, v.price FROM users t JOIN items v ON t.company = v.userkey;"),
                new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable });
            var plan = FlowtideDotNet.Core.Optimizer.DistributedMode.DistributedPlanModifier.ToDistributedPlan(optimized, new DistributedPlanOptions() { SubstreamCount = 2 });
            _output.WriteLine(Print(plan));

            var substreams = plan.Relations.OfType<SubStreamRootRelation>().Select(x => x.Name).Distinct().ToList();
            Assert.Equal(2, substreams.Count);
            foreach (var substream in substreams)
            {
                var reached = Reached(plan, substream);
                for (int i = 0; i < plan.Relations.Count; i++)
                {
                    if (plan.Relations[i] is not SubStreamRootRelation)
                    {
                        Assert.True(reached.Contains(i), $"{substream} builds relation {i} that nothing in it reads");
                    }
                }
            }
        }

        [Theory]
        [MemberData(nameof(ShapesWithSettings))]
        public void AShapeOptimizesAndSerializes(string name, string sql, string setting)
        {
            var plan = ReadMergePlans.Optimize(Build(sql), Settings(setting));
            _output.WriteLine(name + " " + setting);
            _output.WriteLine(Print(plan));
            var json = SubstraitSerializer.SerializeToJson(plan);
            var back = SubstraitDeserializer.DeserializeFromJson(json);
            Assert.Equal(plan.Relations.Count, back.Relations.Count);
        }
    }
}
