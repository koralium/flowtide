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

using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void TheRoleTextFollowsTheKeyOrderTheSinkStoresItsTreeIn()
    {
        var input = new FetchRequiredColumnsRelation
        {
            Input = Wide("fact", 2),
            Fetches = [new RowStoreFetch { ReferenceColumn = 2, StoreName = "payload", Columns = [0] }],
            Emit = [0, 1, 3]
        };
        var plan = Write(input, 3);
        var first = new ConnectorManager();
        first.AddSink(new Sinks([1, 0]));
        var second = new ConnectorManager();
        second.AddSink(new Sinks([0, 1]));

        var firstRoles = RowStoreRoles.Describe(plan, first);
        var secondRoles = RowStoreRoles.Describe(plan, second);

        Assert.Contains("fetches with keys 1,0;", firstRoles);
        Assert.Contains("fetches with keys 0,1;", secondRoles);
    }

    [Fact]
    public void RoleDescriptionDoesNotAskSinkWithoutFetch()
    {
        var sink = new SinksThatCountKeyQuestions { Fails = true };
        var connectors = new ConnectorManager();
        connectors.AddSink(sink);

        var roles = RowStoreRoles.Describe(Write(Wide("fact", 2), 3), connectors);

        Assert.Empty(roles);
        Assert.Equal(0, sink.Asked);
    }
}
