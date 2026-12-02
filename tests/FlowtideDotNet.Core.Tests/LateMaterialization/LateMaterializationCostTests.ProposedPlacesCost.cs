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

using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Fact rows with four lookups' texts in one multi join
    private static Plan FactWithFourLookupTexts()
    {
        Relation joined = Marked(Wide("fact", 1, new Int64Type()));
        var texts = new List<int>() { 0 };
        for (int i = 0; i < 4; i++)
        {
            var right = Wide("lookup" + i, 2, new StringType());
            int at = joined.OutputLength;
            joined = new MergeJoinRelation() { Left = joined, Right = right, Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(at)], MultiJoinGroup = 0 };
            texts.Add(at + 1);
            texts.Add(at + 2);
        }
        var project = new ProjectRelation() { Input = joined, Expressions = new List<Expression>(), Emit = texts };
        return Write(project, texts.Count);
    }

    [Fact]
    public void AStoreOfReferencesWhoseRowsGrowWithTheFactIsNotProposed()
    {
        // Its index entry per fact row costs more than three references
        var (report, _, _) = Decide(FactWithFourLookupTexts(), sinkKeys: [0]);
        Assert.True(report.Proposed.Count == 0, report.ToString() + " | " + string.Join(" | ", report.MidPlan.Select(x => $"{x.Producer} refs {x.References} saving {x.Saving} cost {x.Cost} admitted {x.Admitted}")));
    }

    [Fact]
    public async Task AutoKeepsTheStoreItPlacedBeforeOnACacheThatHoldsOneStore()
    {
        // 100 pages hold one store and its reader, not two
        var small = await Built(LateMaterializationMode.Auto, storage => new FlowtideDotNet.Storage.StateManager.StateManagerOptions() { PersistentStorage = storage, CachePageCount = 100, MinCachePageCount = 100 });

        Assert.True(small.report!.Skipped.Length == 0, small.report.Skipped);
        Assert.True(small.fetches > 0);
    }
}
