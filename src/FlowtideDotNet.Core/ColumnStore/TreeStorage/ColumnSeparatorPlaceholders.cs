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

using FlowtideDotNet.Core.ColumnStore.DataColumns;
using FlowtideDotNet.Core.ColumnStore.DataValues;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    /// <summary>
    /// The value an omitted cell of a separator holds: never compared.
    /// Chosen from its column alone, so the column keeps its representation.
    /// </summary>
    internal static class ColumnSeparatorPlaceholders
    {
        private static readonly IDataValue s_null = NullValue.Instance;
        private static IDataValue s_integer = new Int64Value(0);
        private static IDataValue s_false = BoolValue.False;
        private static IDataValue s_string = new StringValue(Array.Empty<byte>());
        private static IDataValue s_binary = new BinaryValue(ReadOnlyMemory<byte>.Empty);
        private static IDataValue s_double = new DoubleValue(0);
        private static IDataValue s_decimal = new DecimalValue(0m);
        private static IDataValue s_timestamp = new TimestampTzValue(0, 0);
        private static IDataValue s_rowReference = new RowRefValue(0);
        private static readonly IDataValue s_list = new ListValue(Array.Empty<IDataValue>());
        private static readonly IDataValue s_map = new MapValue(Array.Empty<KeyValuePair<IDataValue, IDataValue>>());

        private static int s_poisoned;

        // True once a test process asked for poison
        internal static bool Poisoned => Volatile.Read(ref s_poisoned) != 0;

        /// <summary>
        /// For a test process, before any tree: omitted cells get values
        /// that would break the order if anything compared them.
        /// </summary>
        internal static void UsePoison()
        {
            if (Interlocked.Exchange(ref s_poisoned, 1) != 0)
            {
                return;
            }
            Volatile.Write(ref s_integer, new Int64Value(-1));
            Volatile.Write(ref s_false, BoolValue.True);
            Volatile.Write(ref s_string, new StringValue("\u0001poison"));
            Volatile.Write(ref s_binary, new BinaryValue(new byte[] { 0x00, 0x01 }));
            Volatile.Write(ref s_double, new DoubleValue(-1e300));
            Volatile.Write(ref s_decimal, new DecimalValue(-1m));
            Volatile.Write(ref s_timestamp, new TimestampTzValue(1, 0));
            Volatile.Write(ref s_rowReference, new RowRefValue(1));
        }

        public static IDataValue For(IColumn column)
        {
            return column.Type == ArrowTypeId.Null ? s_null : For(column.Type, column.DataColumn);
        }

        private static IDataValue For(ArrowTypeId type, IDataColumn dataColumn)
        {
            switch (type)
            {
                case ArrowTypeId.Int64:
                    return s_integer;
                case ArrowTypeId.Boolean:
                    return s_false;
                case ArrowTypeId.String:
                    return s_string;
                case ArrowTypeId.Binary:
                    return s_binary;
                case ArrowTypeId.Double:
                    return s_double;
                case ArrowTypeId.Decimal128:
                    return s_decimal;
                case ArrowTypeId.Timestamp:
                    return s_timestamp;
                case ArrowTypeId.RowRef:
                    return s_rowReference;
                case ArrowTypeId.List:
                    return s_list;
                case ArrowTypeId.Map:
                    return s_map;
                case ArrowTypeId.Struct:
                    return ForStruct((StructColumn)dataColumn);
                case ArrowTypeId.Union:
                    return ForUnion((UnionColumn)dataColumn);
                default:
                    return s_null;
            }
        }

        // The column's own header, each field with its own placeholder
        private static IDataValue ForStruct(StructColumn column)
        {
            var fields = new IDataValue[column._columns.Length];
            for (int i = 0; i < fields.Length; i++)
            {
                fields[i] = For(column._columns[i]);
            }
            return new StructValue(column._header, fields);
        }

        // A member the union already holds, never a new one
        private static IDataValue ForUnion(UnionColumn column)
        {
            var members = column.ValueColumns;
            for (int i = 0; i < members.Count; i++)
            {
                if (members[i].Type != ArrowTypeId.Null)
                {
                    return For(members[i].Type, members[i]);
                }
            }
            return s_null;
        }

        /// <summary>
        /// Untyped parts of a column and its struct fields.
        /// A column with any is watched for a new type.
        /// </summary>
        public static int UntypedCount(IColumn column)
        {
            return column.Type == ArrowTypeId.Null ? 1 : UntypedCount(column.Type, column.DataColumn);
        }

        private static int UntypedCount(ArrowTypeId type, IDataColumn dataColumn)
        {
            int count = 0;
            if (type == ArrowTypeId.Struct)
            {
                var fields = ((StructColumn)dataColumn)._columns;
                for (int i = 0; i < fields.Length; i++)
                {
                    count += UntypedCount(fields[i]);
                }
            }
            else if (type == ArrowTypeId.Union)
            {
                // The union's own null member waits for no type
                var members = ((UnionColumn)dataColumn).ValueColumns;
                bool anyMember = false;
                for (int i = 0; i < members.Count; i++)
                {
                    if (members[i].Type != ArrowTypeId.Null)
                    {
                        anyMember = true;
                        count += UntypedCount(members[i].Type, members[i]);
                    }
                }
                if (!anyMember)
                {
                    // A union of nulls only waits for its first member
                    count++;
                }
            }
            return count;
        }

        /// <summary>
        /// A number for the types of a column and its fields.
        /// It changes whenever one of them gets a type.
        /// </summary>
        public static ulong Shape(IColumn column)
        {
            return column.Type == ArrowTypeId.Null ? 1UL : Shape(column.Type, column.DataColumn);
        }

        private static ulong Shape(ArrowTypeId type, IDataColumn dataColumn)
        {
            ulong shape = Mix(0x9E3779B97F4A7C15UL, (ulong)(byte)type + 2);
            if (type == ArrowTypeId.Struct)
            {
                var fields = ((StructColumn)dataColumn)._columns;
                for (int i = 0; i < fields.Length; i++)
                {
                    shape = Mix(shape, Shape(fields[i]));
                }
            }
            else if (type == ArrowTypeId.Union)
            {
                var members = ((UnionColumn)dataColumn).ValueColumns;
                for (int i = 0; i < members.Count; i++)
                {
                    shape = Mix(shape, members[i].Type == ArrowTypeId.Null ? 1UL : Shape(members[i].Type, members[i]));
                }
            }
            // Zero means "not watched" to the caller
            return shape == 0 ? 2UL : shape;
        }

        private static ulong Mix(ulong seed, ulong value)
        {
            unchecked
            {
                seed ^= value + 0x9E3779B97F4A7C15UL + (seed << 6) + (seed >> 2);
                return seed * 0xFF51AFD7ED558CCDUL;
            }
        }
    }
}
