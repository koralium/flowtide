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

namespace FlowtideDotNet.Core.Engine
{
    // Changes one setting through the builder's public settings method
    internal static class LateMaterializationSettingsExtensions
    {
        public static FlowtideBuilder SetLateMaterialization(this FlowtideBuilder builder, LateMaterializationMode mode)
        {
            var settings = builder.OptimizerSettings;
            settings.LateMaterialization = mode;
            return builder.SetOptimizerSettings(settings);
        }

        public static FlowtideBuilder SetLateMaterializationMinimumSaving(this FlowtideBuilder builder, int bytesPerRow)
        {
            var settings = builder.OptimizerSettings;
            settings.LateMaterializationMinimumSaving = bytesPerRow;
            return builder.SetOptimizerSettings(settings);
        }
    }
}
