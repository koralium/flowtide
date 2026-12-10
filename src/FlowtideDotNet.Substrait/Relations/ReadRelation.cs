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
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Substrait.Relations
{
    public sealed class ReadRelation : Relation, IEquatable<ReadRelation>
    {
        public required NamedStruct BaseSchema { get; set; }

        public required NamedTable NamedTable { get; set; }

        public Expression? Filter { get; set; }

        /// <summary>
        /// Set when columns are kept in a row store.
        /// </summary>
        public RowStoreDefinition? RowStore { get; set; }

        /// <summary>
        /// Set when columns are kept in a content store:
        /// rows with equal values there share one reference.
        /// Its reference column stands before the row store's.
        /// </summary>
        public RowStoreDefinition? ContentStore { get; set; }

        /// <summary>
        /// The output length before the row stores are applied.
        /// </summary>
        public int OutputLengthWithoutRowStore => EmitSet ? Emit.Count : BaseSchema.Names.Count;

        public override int OutputLength
        {
            get
            {
                int length = OutputLengthWithoutRowStore;
                // Each store gives its columns back as one reference
                length -= ContentStore != null ? ContentStore.StoredColumns.Count - 1 : 0;
                return RowStore != null ? RowStore.OutputLength(length) : length;
            }
        }

        /// <summary>
        /// An output column's position without the stores.
        /// -1 for the row store's reference, -2 for the content store's.
        /// </summary>
        public int PositionWithoutRowStore(int outputPosition)
        {
            int length = OutputLengthWithoutRowStore;
            int kept = 0;
            for (int i = 0; i < length; i++)
            {
                if ((RowStore != null && RowStore.StoredColumns.Contains(i)) || (ContentStore != null && ContentStore.StoredColumns.Contains(i)))
                {
                    continue;
                }
                if (kept == outputPosition)
                {
                    return i;
                }
                kept++;
            }
            if (ContentStore != null && outputPosition == kept)
            {
                return -2;
            }
            kept += ContentStore != null ? 1 : 0;
            if (RowStore != null && outputPosition == kept)
            {
                return -1;
            }
            throw new ArgumentOutOfRangeException(nameof(outputPosition), $"The read of '{NamedTable.DotSeperated}' gives {OutputLength} output columns, got position {outputPosition}.");
        }

        public override TReturn Accept<TReturn, TState>(RelationVisitor<TReturn, TState> visitor, TState state)
        {
            return visitor.VisitReadRelation(this, state);
        }

        public override bool Equals(object? obj)
        {
            return obj is ReadRelation relation &&
                Equals(relation);
        }

        public bool Equals(ReadRelation? other)
        {
            return other != null &&
                base.Equals(other) &&
                Equals(BaseSchema, other.BaseSchema) &&
                Equals(NamedTable, other.NamedTable) &&
                Equals(Filter, other.Filter) &&
                Equals(RowStore, other.RowStore) &&
                Equals(ContentStore, other.ContentStore);
        }

        public override int GetHashCode()
        {
            var code = new HashCode();
            code.Add(base.GetHashCode());
            code.Add(BaseSchema);
            code.Add(NamedTable);
            code.Add(Filter);
            code.Add(RowStore);
            code.Add(ContentStore);

            return code.ToHashCode();
        }

        public static bool operator ==(ReadRelation? left, ReadRelation? right)
        {
            return EqualityComparer<ReadRelation>.Default.Equals(left, right);
        }

        public static bool operator !=(ReadRelation? left, ReadRelation? right)
        {
            return !(left == right);
        }

        public ReadRelation Copy()
        {
            var schema = new NamedStruct()
            {
                Names = BaseSchema.Names.ToList(),
                Nullable = BaseSchema.Nullable,
            };
            if (BaseSchema.Struct != null)
            {
                schema.Struct = new Struct()
                {
                    Types = BaseSchema.Struct.Types.ToList()
                };
            }
            return new ReadRelation
            {
                BaseSchema = schema,
                NamedTable = new NamedTable()
                {
                    Names = NamedTable.Names.ToList()
                },
                Filter = Filter,
                Emit = Emit,
                RowStore = RowStore?.Clone(),
                ContentStore = ContentStore?.Clone(),
                Hint = Hint.Clone()
            };
        }
    }
}
