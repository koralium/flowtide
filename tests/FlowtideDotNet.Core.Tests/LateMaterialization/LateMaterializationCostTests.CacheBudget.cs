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
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Storage.StateManager;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public async Task AutoKeepsTheOriginalStoreWhenTheProposedStoreExceedsTheCache()
    {
        var baseline = Chain();
        var (report, connectors, functions) = Analyze(baseline);
        Assert.Equal(1, report.Admitted);
        LateMaterializationPass.Run(baseline, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions);
        RowStoreHostCollector.Count(baseline.Relations, out int stores, out int readers);
        Assert.Equal(1, stores);
        Assert.True(FlowtideBuilder.RowStoreWriteQueuePages(100, stores, readers) >= 1);

        var actual = await Built(LateMaterializationMode.Auto, storage => new StateManagerOptions()
        {
            PersistentStorage = storage,
            CachePageCount = 100,
            MinCachePageCount = 100
        });

        Assert.True(actual.report!.Skipped.Length == 0, actual.report.Skipped);
        Assert.True(actual.report.Admitted >= 1);
        Assert.True(actual.fetches >= 1);
    }
}
