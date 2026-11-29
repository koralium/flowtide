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

namespace FlowtideDotNet.Core.Connectors
{
    public static class SourcePlans
    {
        private static bool IsEveryColumnInOrder(List<int> emit, int width)
        {
            if (emit.Count != width)
            {
                return false;
            }
            for (int i = 0; i < emit.Count; i++)
            {
                if (emit[i] != i)
                {
                    return false;
                }
            }
            return true;
        }

        /// <summary>
        /// Moves a read's filter and emit above it, for sources applying neither.
        /// </summary>
        public static Relation FilterAndEmitAbove(ReadRelation readRelation)
        {
            var filter = readRelation.Filter;
            var emit = readRelation.Emit;
            if (filter == null && (emit == null || IsEveryColumnInOrder(emit, readRelation.BaseSchema.Names.Count)))
            {
                // Nothing to apply, the plan stays as it was
                return readRelation;
            }
            readRelation.Filter = default;
            readRelation.Emit = default;
            if (filter != null)
            {
                // The condition reads every column, the emit picks after
                return new FilterRelation()
                {
                    Condition = filter,
                    Input = readRelation,
                    Emit = emit
                };
            }
            return new ProjectRelation()
            {
                Expressions = [],
                Input = readRelation,
                Emit = emit
            };
        }
    }
}
