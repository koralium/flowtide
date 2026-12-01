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

namespace FlowtideDotNet.Substrait.Relations
{
    /// <summary>
    /// Keeps input columns in a row store of its own.
    /// The output is the other columns, then one reference column.
    /// Without a store it marks where the planner places one.
    /// </summary>
    public sealed class StoreDataColumnsRelation : Relation, IEquatable<StoreDataColumnsRelation>
    {
        public required Relation Input { get; set; }

        /// <summary>
        /// The store and its columns, null until the planner chose them.
        /// </summary>
        public RowStoreDefinition? RowStore { get; set; }

        /// <summary>
        /// True when references among the kept columns decide the stored values.
        /// A row found again is then not read back to compare.
        /// </summary>
        public bool Keyed { get; set; }

        public override int OutputLength => RowStore != null ? RowStore.OutputLength(Input.OutputLength) : EmitSet ? Emit.Count : Input.OutputLength;

        public override TReturn Accept<TReturn, TState>(RelationVisitor<TReturn, TState> visitor, TState state)
        {
            return visitor.VisitStoreDataColumnsRelation(this, state);
        }

        public override bool Equals(object? obj)
        {
            return obj is StoreDataColumnsRelation relation &&
                Equals(relation);
        }

        public bool Equals(StoreDataColumnsRelation? other)
        {
            return other != null &&
                base.Equals(other) &&
                Equals(RowStore, other.RowStore) &&
                Keyed == other.Keyed &&
                Equals(Input, other.Input);
        }

        public override int GetHashCode()
        {
            var code = new HashCode();
            code.Add(base.GetHashCode());
            code.Add(RowStore);
            code.Add(Keyed);
            code.Add(Input);
            return code.ToHashCode();
        }

        public static bool operator ==(StoreDataColumnsRelation? left, StoreDataColumnsRelation? right)
        {
            return EqualityComparer<StoreDataColumnsRelation>.Default.Equals(left, right);
        }

        public static bool operator !=(StoreDataColumnsRelation? left, StoreDataColumnsRelation? right)
        {
            return !(left == right);
        }
    }
}
