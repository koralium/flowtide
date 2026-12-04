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
using FlowtideDotNet.Core.Sinks;
using FlowtideDotNet.DependencyInjection;
using Microsoft.Extensions.DependencyInjection;

namespace FlowtideDotNet.Lineage.DataHub.Tests
{
    public class DependencyInjectionModeTests
    {
        private static async Task<FlowtideBuilder> Build(Action<IFlowtideDIBuilder> configure)
        {
            FlowtideBuilder? built = null;
            var services = new ServiceCollection();
            services.AddLogging();
            var stream = services.AddFlowtideStream("mode")
                .AddSqlTextAsPlan("INSERT INTO output SELECT 1 AS a")
                .AddConnectors(c => c.AddBlackholeSink("*"))
                .AddStorage(s => s.AddTemporaryDevelopmentStorage())
                .AddCustomOptions((_, builder) => built = builder);
            configure(stream);
            await using var provider = services.BuildServiceProvider();
            provider.GetRequiredKeyedService<FlowtideDotNet.Base.Engine.DataflowStream>("mode");
            return built!;
        }

        [Fact]
        public async Task AStreamDecidesAboutRowStoresUnlessTheModeIsOff()
        {
            var byDefault = await Build(_ => { });
            var off = await Build(x => x.SetLateMaterialization(LateMaterializationMode.Off));
            var placebo = await Build(x => x.SetLateMaterialization(LateMaterializationMode.Placebo));

            Assert.NotNull(byDefault.LateMaterializationReport);
            Assert.Null(off.LateMaterializationReport);
            Assert.NotNull(placebo.LateMaterializationReport);
        }

        [Theory]
        [InlineData(LateMaterializationMode.Off)]
        [InlineData(LateMaterializationMode.Auto)]
        [InlineData(LateMaterializationMode.ForceOn)]
        [InlineData(LateMaterializationMode.Placebo)]
        public async Task TheModeSetOnTheStreamIsTheModeItsBuilderGets(LateMaterializationMode mode)
        {
            var built = await Build(x => x.SetLateMaterialization(mode));

            Assert.Equal(mode, built.LateMaterializationModeForTests);
        }

        [Fact]
        public async Task TheMinimumSavingSetOnTheStreamIsWhatItsBuilderGets()
        {
            var built = await Build(x => x.SetLateMaterializationMinimumSaving(40));
            var byDefault = await Build(_ => { });

            Assert.Equal(40, built.LateMaterializationMinimumSavingForTests);
            Assert.Equal(128, byDefault.LateMaterializationMinimumSavingForTests);
        }

        [Theory]
        [InlineData(-1)]
        [InlineData(0)]
        public void AMinimumSavingUnderOneIsRefusedOnTheStream(int minimumSaving)
        {
            var services = new ServiceCollection();
            Assert.Throws<ArgumentOutOfRangeException>(() => services.AddFlowtideStream("mode").SetLateMaterializationMinimumSaving(minimumSaving));
        }

        [Fact]
        public async Task WithoutASettingTheModeIsAuto()
        {
            var built = await Build(_ => { });

            Assert.Equal(LateMaterializationMode.Auto, built.LateMaterializationModeForTests);
        }
    }
}
