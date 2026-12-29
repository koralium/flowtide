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

using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AFastGrowingNullUnionArmDoesNotRepeatTheOtherArmsValues()
    {
        Plan Make(bool marked)
        {
            var nulls = Padding("facts", 1);
            if (marked)
            {
                Marked((ReadRelation)nulls.Input);
            }
            return Write(Union(Wide("lookup", 1, new StringType()), nulls), 2);
        }

        var plain = Of(Analyze(Make(false), sinkKeys: [0]).report, "lookup");
        var marked = Of(Analyze(Make(true), sinkKeys: [0]).report, "lookup");

        Assert.False(plain.Admitted);
        Assert.Equal(1, plain.Copies);
        Assert.Equal(plain.Copies, marked.Copies);
        Assert.Equal(plain.Saving, marked.Saving);
        Assert.False(marked.Admitted, marked.Reason);
    }
}
