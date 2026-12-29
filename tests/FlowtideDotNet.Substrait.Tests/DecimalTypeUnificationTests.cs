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
    public class DecimalTypeUnificationTests
    {
        [Theory]
        [InlineData("amount * 2")]
        [InlineData("CAST(amount AS DECIMAL)")]
        [InlineData("amount2")]
        public void ACteUnionOfDecimalsStillPlans(string right)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql($@"
                CREATE TABLE orders (id INT, amount DECIMAL(18, 2));
                CREATE TABLE refunds (id INT, amount DECIMAL(18, 2), amount2 DECIMAL(10, 2));

                INSERT INTO output
                WITH c AS (SELECT id, amount FROM orders UNION ALL SELECT id, {right} FROM refunds)
                SELECT id, amount FROM c;
            ");
            var plan = builder.GetPlan();
            Assert.Single(plan.Relations.OfType<WriteRelation>());
        }

        [Fact]
        public void ACoalesceOfDecimalsKeepsADecimalType()
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(@"
                CREATE TABLE orders (id INT, amount DECIMAL(18, 2));

                INSERT INTO output
                SELECT id, COALESCE(amount, amount * 2) AS a FROM orders;
            ");
            var plan = builder.GetPlan();
            var write = Assert.Single(plan.Relations.OfType<WriteRelation>());
            Assert.IsType<DecimalType>(write.TableSchema.Struct!.Types[1]);
        }

        [Fact]
        public void Sum0OfACoalesceOfDecimalsKeepsADecimalOutputType()
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(@"
                CREATE TABLE orders (id INT, amount DECIMAL(18, 2));

                INSERT INTO output
                SELECT id, sum0(COALESCE(amount, CAST(0 AS DECIMAL))) AS total FROM orders GROUP BY id;
            ");
            var plan = builder.GetPlan();
            var aggregate = Assert.Single(plan.Relations.OfType<WriteRelation>().Select(x => x.Input).OfType<ProjectRelation>().Select(x => x.Input).OfType<AggregateRelation>());
            Assert.IsType<DecimalType>(Assert.Single(aggregate.Measures!).Measure.OutputType);
        }
    }
}
