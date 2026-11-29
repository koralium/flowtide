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

using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.IfThen;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Engine.LateMaterialization
{
    /// <summary>
    /// Tells when a store's kept references alone decide its stored values
    /// </summary>
    internal static class KeyedStoreRule
    {
        // Functions known to give one result for one input
        private static readonly HashSet<string> s_functions = new HashSet<string>(StringComparer.Ordinal)
        {
            FunctionsArithmetic.Urn,
            FunctionsBoolean.Urn,
            FunctionsComparison.Urn,
            FunctionsDatetime.Urn,
            FunctionsGuid.Urn,
            FunctionsHash.Urn,
            FunctionsList.Urn,
            FunctionsLogarithmic.Urn,
            FunctionsRounding.Urn,
            FunctionsString.Urn,
            FunctionsStruct.Urn
        };

        // The input must be a projection whose stored columns are computed
        // only from columns read through references that the store keeps.
        // A reference names one stored row, so it decides those values exactly.
        public static bool Holds(Relation input, List<int> stored)
        {
            if (input is not ProjectRelation project)
            {
                return false;
            }
            int inputLength = project.Input.OutputLength;
            int outputLength = project.OutputLength;
            if (project.EmitSet && project.Emit.Any(x => x < 0 || x >= inputLength + project.Expressions.Count))
            {
                // A broken emit is the validator's to report
                return false;
            }
            // Input columns the store keeps as they are
            var kept = new bool[inputLength];
            for (int i = 0; i < outputLength; i++)
            {
                int source = project.EmitSet ? project.Emit[i] : i;
                if (!stored.Contains(i) && source < inputLength)
                {
                    kept[source] = true;
                }
            }
            var decided = Through(project.Input, kept);
            foreach (var position in stored)
            {
                if (position < 0 || position >= outputLength)
                {
                    return false;
                }
                int source = project.EmitSet ? project.Emit[position] : position;
                if (source < inputLength)
                {
                    if (!decided[source])
                    {
                        return false;
                    }
                    continue;
                }
                if (!Decided(project.Expressions[source - inputLength], decided))
                {
                    return false;
                }
            }
            return true;
        }

        // Which output columns are read through a reference that is kept
        private static bool[] Through(Relation relation, bool[] kept)
        {
            var through = new bool[kept.Length];
            if (relation is FilterRelation filter)
            {
                // A filter only drops rows, the columns come from below it
                var below = new bool[filter.Input.OutputLength];
                for (int i = 0; i < kept.Length; i++)
                {
                    int source = filter.EmitSet ? filter.Emit[i] : i;
                    if (kept[i] && source >= 0 && source < below.Length)
                    {
                        below[source] = true;
                    }
                }
                var inner = Through(filter.Input, below);
                for (int i = 0; i < kept.Length; i++)
                {
                    int source = filter.EmitSet ? filter.Emit[i] : i;
                    through[i] = source >= 0 && source < inner.Length && inner[source];
                }
            }
            else if (relation is FetchRequiredColumnsRelation fetch)
            {
                int inputLength = fetch.Input.OutputLength;
                int total = inputLength;
                foreach (var read in fetch.Fetches)
                {
                    total += read.Columns.Count;
                }
                // Before the emit: is the column a kept one after it
                var before = new bool[total];
                for (int i = 0; i < kept.Length; i++)
                {
                    int source = fetch.EmitSet ? fetch.Emit[i] : i;
                    if (kept[i] && source >= 0 && source < total)
                    {
                        before[source] = true;
                    }
                }
                var fetched = new bool[total];
                int at = inputLength;
                foreach (var read in fetch.Fetches)
                {
                    bool reference = read.ReferenceColumn >= 0 && read.ReferenceColumn < inputLength && before[read.ReferenceColumn];
                    for (int i = 0; i < read.Columns.Count; i++)
                    {
                        fetched[at++] = reference;
                    }
                }
                for (int i = 0; i < kept.Length; i++)
                {
                    int source = fetch.EmitSet ? fetch.Emit[i] : i;
                    through[i] = source >= 0 && source < total && fetched[source];
                }
            }
            return through;
        }

        private static bool Decided(Expression? expression, bool[] decided)
        {
            switch (expression)
            {
                case null:
                    return true;
                case DirectFieldReference field:
                    return field.Root is RootReference && field.ReferenceSegment is StructReferenceSegment segment &&
                        segment.Field >= 0 && segment.Field < decided.Length && decided[segment.Field];
                case ArrayLiteral array:
                    return array.Expressions.All(x => Decided(x, decided));
                case StringLiteral:
                case NumericLiteral:
                case NullLiteral:
                case BoolLiteral:
                case BinaryLiteral:
                    return true;
                case ScalarFunction function:
                    // The time of day is another value on every call
                    return s_functions.Contains(function.ExtensionUrn) &&
                        function.ExtensionName != FunctionsDatetime.GetTimestamp &&
                        function.Arguments.All(x => Decided(x, decided));
                case IfThenExpression ifThen:
                    return ifThen.Ifs.All(x => Decided(x.If, decided) && Decided(x.Then, decided)) && Decided(ifThen.Else, decided);
                case SingularOrListExpression singular:
                    return Decided(singular.Value, decided) && singular.Options.All(x => Decided(x, decided));
                case ListNestedExpression list:
                    return list.Values.All(x => Decided(x, decided));
                case MapNestedExpression map:
                    return map.KeyValues.All(x => Decided(x.Key, decided) && Decided(x.Value, decided));
                case CastExpression cast:
                    return Decided(cast.Expression, decided);
                default:
                    return false;
            }
        }
    }
}
