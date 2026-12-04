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
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Storage.StateManager;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // The chain decided at one bar and cache size
    private static async Task<LateMaterializationReport> ChainDecidedAt(int bar, int cachePages = 0, LateMaterializationMode mode = LateMaterializationMode.Auto)
    {
        FlowtideBuilder? planned = null;
        await using var stream = new DifferentialStream(Chain, builder =>
        {
            builder.SetLateMaterialization(mode).SetLateMaterializationMinimumSaving(bar);
            planned ??= builder;
        }, ChainTables())
        {
            StateOptions = cachePages == 0 ? null : storage => new StateManagerOptions() { PersistentStorage = storage, CachePageCount = cachePages, MinCachePageCount = cachePages }
        };
        await stream.StartAsync();
        return planned!.LateMaterializationReport!;
    }

    [Fact]
    public async Task AHighBarIsWhatTheStreamDecidesWithNotAFallback()
    {
        var report = await ChainDecidedAt(100_000);
        // Declined by the bar, not skipped after a default decision
        Assert.Empty(report.Skipped);
        Assert.Equal(0, report.Admitted);
        Assert.Contains("under 100000", Of(report, "a").Reason);
    }

    [Fact]
    public async Task ALowBarIsWhatTheStreamDecidesWithIncludingItsPlaces()
    {
        var report = await ChainDecidedAt(1);
        Assert.Empty(report.Skipped);
        // Declined at the default, saves 32 bytes a row
        Assert.True(Of(report, "d").Admitted, report.ToString());
        // A place is only proposed by the stream's own Decide
        Assert.NotEmpty(report.Proposed);
    }

    [Fact]
    public async Task ALowerBarOnASmallCacheKeepsTheStoreTheDefaultPlaces()
    {
        var atDefault = await ChainDecidedAt(LateMaterializationPass.DefaultMinimumSaving, 140);
        Assert.True(Of(atDefault, "a").Admitted, atDefault.ToString());

        var lower = await ChainDecidedAt(1, 140);
        // A lower bar keeps the store the default places
        Assert.True(Of(lower, "a").Admitted, lower.ToString());
    }

    [Theory]
    [InlineData(160)]
    [InlineData(240)]
    [InlineData(360)]
    public async Task ALowerBarOnAMidSizeCacheKeepsThePlaceTheDefaultProposes(int cachePages)
    {
        var atDefault = await ChainDecidedAt(LateMaterializationPass.DefaultMinimumSaving, cachePages);
        Assert.Single(atDefault.Proposed);
        Assert.Equal(2, atDefault.Admitted);

        var lower = await ChainDecidedAt(1, cachePages);
        // Decided again at 128 as the default is, its place too
        Assert.Equal(atDefault.Proposed.Count, lower.Proposed.Count);
        Assert.Equal(atDefault.Admitted, lower.Admitted);
    }

    [Fact]
    public async Task ALowBarWhosePlaceDoesNotFitKeepsItsSourcesAtThatBar()
    {
        var lower = await ChainDecidedAt(1, 400);
        Assert.Empty(lower.Skipped);
        Assert.Empty(lower.Proposed);
        // Declined at the default, kept by the plain decision at 1
        Assert.True(Of(lower, "d").Admitted, lower.ToString());
    }

    // The fetches of the chain in ForceOn at one bar
    private static async Task<int> ForcedFetchesAt(int bar)
    {
        await using var stream = new DifferentialStream(Chain, builder => builder.SetLateMaterialization(LateMaterializationMode.ForceOn).SetLateMaterializationMinimumSaving(bar), ChainTables());
        await stream.StartAsync();
        return DifferentialCarrierTests.Count(stream, "Fetch required columns");
    }

    [Fact]
    public async Task ForceOnPlacesItsStoresWhateverTheBar()
    {
        int usual = await ForcedFetchesAt(LateMaterializationPass.DefaultMinimumSaving);
        Assert.True(usual > 0);
        Assert.Equal(usual, await ForcedFetchesAt(int.MaxValue));
    }

    [Fact]
    public async Task PlaceboReportsWithTheStreamsBar()
    {
        var low = await ChainDecidedAt(1, mode: LateMaterializationMode.Placebo);
        var high = await ChainDecidedAt(100_000, mode: LateMaterializationMode.Placebo);
        Assert.True(Of(low, "d").Admitted, low.ToString());
        Assert.Contains("under 100000", Of(high, "a").Reason);
    }
}
