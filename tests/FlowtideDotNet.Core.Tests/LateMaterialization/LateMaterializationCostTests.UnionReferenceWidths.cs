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
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AReferenceWidthMismatchUnderAUnionIsReported()
    {
        var plan = Write(Union(Wide("other", 4, new StringType()),
            new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 }), 5);
        plan.Relations.Insert(0, Wide("fact", 4, new StringType()));

        var report = Analyze(plan, sinkKeys: [0]).report;

        Assert.Contains("says it has 4 columns, the relation has 5", report.Skipped);
        Assert.Equal(0, report.Admitted);
        Assert.Empty(report.Selection());
    }
}
