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

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    /// <summary>
    /// What rows gain when rows of another batch join their page.
    /// A page stores an integer column at its widest value.
    /// </summary>
    internal static class ColumnPageGrowth
    {
        /// <summary>
        /// Bits a stored row and an added row gain. False: their columns differ in more than width.
        /// </summary>
        public static bool TryGet(IReadOnlyList<IColumn> stored, IReadOnlyList<IColumn> added, int columnCount, out int storedGrowth, out int addedGrowth)
        {
            storedGrowth = 0;
            addedGrowth = 0;
            for (int i = 0; i < columnCount; i++)
            {
                var type = added[i].Type;
                var storedType = stored[i].Type;
                if (storedType != type)
                {
                    // One side holds only nulls so far: its rows take the other's form
                    if (type == ArrowTypeId.Null)
                    {
                        int size = NullRowBytes(stored[i]);
                        if (size < 0)
                        {
                            return false;
                        }
                        // Its value, its null bit, and a boolean's value bit
                        addedGrowth += size * 8 + (storedType == ArrowTypeId.Boolean ? 2 : 1);
                        continue;
                    }
                    if (storedType == ArrowTypeId.Null)
                    {
                        int size = NullRowBytes(added[i]);
                        if (size < 0)
                        {
                            return false;
                        }
                        storedGrowth += size * 8 + (type == ArrowTypeId.Boolean ? 2 : 1);
                        continue;
                    }
                    return false;
                }
                if (type == ArrowTypeId.Int64)
                {
                    int storedWidth = IntegerWidth(stored[i]);
                    int addedWidth = IntegerWidth(added[i]);
                    if (storedWidth < 0 || addedWidth < 0)
                    {
                        return false;
                    }
                    int width = Math.Max(storedWidth, addedWidth);
                    storedGrowth += width - storedWidth;
                    addedGrowth += width - addedWidth;
                }
                else if (type == ArrowTypeId.List || type == ArrowTypeId.Map || type == ArrowTypeId.Struct || type == ArrowTypeId.Union)
                {
                    // Nested values are stored by rules of their own
                    return false;
                }
            }
            return true;
        }

        // What a null row takes in a column of this type; -1 when not known
        private static int NullRowBytes(IColumn typed)
        {
            switch (typed.Type)
            {
                case ArrowTypeId.Int64:
                    int width = IntegerWidth(typed);
                    return width < 0 ? -1 : width / 8;
                case ArrowTypeId.String:
                case ArrowTypeId.Binary:
                    // Its offset
                    return sizeof(int);
                case ArrowTypeId.Double:
                    return sizeof(double);
                case ArrowTypeId.RowRef:
                    return sizeof(ulong);
                case ArrowTypeId.Decimal128:
                    return sizeof(decimal);
                case ArrowTypeId.Timestamp:
                    return System.Runtime.CompilerServices.Unsafe.SizeOf<FlowtideDotNet.Core.ColumnStore.DataValues.TimestampTzValue>();
                case ArrowTypeId.Boolean:
                    // Its value is a bit, counted by the caller
                    return 0;
                default:
                    return -1;
            }
        }

        // Bits per value; -1 when the column is not plain integers
        private static int IntegerWidth(IColumn column)
        {
            return column.DataColumn is IntegerColumn integers ? integers.BitWidth : -1;
        }
    }
}
