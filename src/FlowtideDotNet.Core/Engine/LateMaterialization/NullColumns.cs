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
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Engine.LateMaterialization
{
    /// <summary>
    /// Tells when a relation's column is null in every row
    /// </summary>
    internal sealed class NullColumns
    {
        // Deeper plans answer no, which is always safe
        private const int MaxDepth = 256;

        private readonly IReadOnlyList<Relation>? _relations;
        // Answers so far, false while a column is being worked out
        private readonly Dictionary<(Relation, int), bool> _known = new Dictionary<(Relation, int), bool>(new Comparer());
        private readonly Dictionary<Relation, bool> _stale = new Dictionary<Relation, bool>(ReferenceEqualityComparer.Instance);
        // The answer under way was cut short by the depth limit
        private bool _cut;

        private sealed class Comparer : IEqualityComparer<(Relation, int)>
        {
            public bool Equals((Relation, int) x, (Relation, int) y)
            {
                return ReferenceEquals(x.Item1, y.Item1) && x.Item2 == y.Item2;
            }

            public int GetHashCode((Relation, int) obj)
            {
                return HashCode.Combine(System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(obj.Item1), obj.Item2);
            }
        }

        // Valid for as long as the plan is not changed
        public NullColumns(IReadOnlyList<Relation>? relations)
        {
            _relations = relations;
        }

        public static bool IsNull(Relation relation, int column, IReadOnlyList<Relation>? relations)
        {
            return new NullColumns(relations).IsNull(relation, column);
        }

        public static bool[] Of(Relation relation, IReadOnlyList<Relation>? relations)
        {
            return new NullColumns(relations).Of(relation);
        }

        // One answer per output column of the relation
        public bool[] Of(Relation relation)
        {
            var nulls = new bool[relation.OutputLength];
            for (int i = 0; i < nulls.Length; i++)
            {
                nulls[i] = IsNull(relation, i, 0);
            }
            return nulls;
        }

        public bool IsNull(Relation relation, int column)
        {
            return IsNull(relation, column, 0);
        }

        private bool IsNull(Relation relation, int column, int depth)
        {
            if (depth > MaxDepth)
            {
                _cut = true;
                return false;
            }
            if (column < 0)
            {
                return false;
            }
            if (_known.TryGetValue((relation, column), out var known))
            {
                return known;
            }
            // A column that depends on itself is not proven null
            _known[(relation, column)] = false;
            // Only this column's own subtree decides if its answer was cut
            bool outer = _cut;
            _cut = false;
            bool result = Find(relation, column, depth);
            if (result || !_cut)
            {
                _known[(relation, column)] = result;
            }
            else
            {
                // A cut answer is not kept, it may prove more later
                _known.Remove((relation, column));
            }
            _cut |= outer;
            if (depth == 0)
            {
                _cut = false;
            }
            return result;
        }

        private bool Find(Relation relation, int column, int depth)
        {
            if (Stale(relation))
            {
                return false;
            }
            switch (relation)
            {
                case ProjectRelation project:
                    if (!Emitted(project, ref column))
                    {
                        return false;
                    }
                    int inputLength = project.Input.OutputLength;
                    if (column < inputLength)
                    {
                        return IsNull(project.Input, column, depth + 1);
                    }
                    if (column - inputLength >= project.Expressions.Count)
                    {
                        return false;
                    }
                    return IsNull(project.Expressions[column - inputLength], project.Input, depth + 1);
                case FilterRelation filter:
                    return Emitted(filter, ref column) && IsNull(filter.Input, column, depth + 1);
                case StoreDataColumnsRelation { RowStore: null } place:
                    // A place for a store gives its input's columns
                    return Emitted(place, ref column) && IsNull(place.Input, column, depth + 1);
                case ReferenceRelation reference:
                    // The stream does not apply a reference's emit
                    if (reference.EmitSet)
                    {
                        return false;
                    }
                    return IsNull(_relations[reference.RelationId], column, depth + 1);
                case SetRelation set when set.Operation == SetOperation.UnionAll:
                    if (!Emitted(set, ref column))
                    {
                        return false;
                    }
                    foreach (var input in set.Inputs)
                    {
                        if (!IsNull(input, column, depth + 1))
                        {
                            return false;
                        }
                    }
                    return set.Inputs.Count > 0;
                default:
                    return false;
            }
        }

        // A reference below is not as wide as its target
        private bool Stale(Relation relation)
        {
            if (_stale.TryGetValue(relation, out var known))
            {
                return known;
            }
            // Reached again through itself: its other inputs decide
            _stale[relation] = false;
            bool stale = false;
            switch (relation)
            {
                case ProjectRelation project:
                    stale = Stale(project.Input);
                    break;
                case FilterRelation filter:
                    stale = Stale(filter.Input);
                    break;
                case StoreDataColumnsRelation { RowStore: null } place:
                    stale = Stale(place.Input);
                    break;
                case SetRelation set:
                    stale = set.Inputs.Any(Stale);
                    break;
                case ReferenceRelation reference:
                    stale = _relations == null || reference.RelationId < 0 || reference.RelationId >= _relations.Count ||
                        _relations[reference.RelationId].OutputLength != reference.ReferenceOutputLength ||
                        Stale(_relations[reference.RelationId]);
                    break;
            }
            _stale[relation] = stale;
            return stale;
        }

        // The column before the relation's emit, false when there is none
        private static bool Emitted(Relation relation, ref int column)
        {
            if (!relation.EmitSet)
            {
                return true;
            }
            if (column >= relation.Emit.Count)
            {
                return false;
            }
            column = relation.Emit[column];
            return column >= 0;
        }

        private bool IsNull(Expression expression, Relation input, int depth)
        {
            switch (expression)
            {
                case NullLiteral:
                    return true;
                case CastExpression cast:
                    // A cast of null is null in every type
                    return IsNull(cast.Expression, input, depth);
                case DirectFieldReference direct when direct.Root is RootReference && direct.ReferenceSegment is StructReferenceSegment segment && segment.Child == null:
                    return IsNull(input, segment.Field, depth);
                default:
                    return false;
            }
        }
    }
}
