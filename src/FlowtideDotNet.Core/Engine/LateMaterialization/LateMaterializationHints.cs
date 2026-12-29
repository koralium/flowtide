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

namespace FlowtideDotNet.Core.Engine.LateMaterialization
{
    /// <summary>
    /// Options on a table in a query that late materialization reads
    /// </summary>
    public static class LateMaterializationHints
    {
        /// <summary>
        /// FROM t WITH (FAST_GROWING = true): this table grows a lot
        /// </summary>
        public const string FastGrowing = "FAST_GROWING";

        // Set on an aggregate that groups on a row reference
        internal const string GroupsOnReference = "GROUPS_ON_REFERENCE";
    }
}
