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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;

namespace FlowtideDotNet.Core.Compute.Columnar.Functions
{
    /// <summary>One NULLIF in an expression, it owns the containers that the values are read into.</summary>
    internal sealed class NullIfFunction
    {
        private readonly DataValueContainer _result = new DataValueContainer();
        private readonly DataValueContainer _nestedX = new DataValueContainer();
        private readonly DataValueContainer _nestedY = new DataValueContainer();

        public IDataValue Evaluate<T1, T2>(in T1 x, in T2 y)
            where T1 : IDataValue
            where T2 : IDataValue
        {
            if (AreEqual(x, y, sameTypes: false))
            {
                _result._type = ArrowTypeId.Null;
                return _result;
            }
            return x;
        }

        private bool AreEqual<T1, T2>(in T1 x, in T2 y, bool sameTypes)
            where T1 : IDataValue
            where T2 : IDataValue
        {
            if (x.Type != y.Type)
            {
                if (sameTypes)
                {
                    return false;
                }
                if (x.Type == ArrowTypeId.Decimal128)
                {
                    return DecimalEqualsNumber(x.AsDecimal, y);
                }
                return y.Type == ArrowTypeId.Decimal128 && DecimalEqualsNumber(y.AsDecimal, x);
            }
            switch (x.Type)
            {
                case ArrowTypeId.List:
                    return ListsAreEqual(x.AsList, y.AsList, sameTypes);
                case ArrowTypeId.Map:
                    return MapsAreEqual(x.AsMap, y.AsMap, sameTypes);
                case ArrowTypeId.Struct:
                    return StructsAreEqual(x.AsStruct, y.AsStruct, sameTypes);
                default:
                    return DataValueComparer.CompareTo(x, y) == 0;
            }
        }

        private bool ListsAreEqual(IListValue x, IListValue y, bool sameTypes)
        {
            if (x.Count != y.Count)
            {
                return false;
            }
            for (int i = 0; i < x.Count; i++)
            {
                ReadItem(x, i, _nestedX);
                ReadItem(y, i, _nestedY);
                if (!AreEqual(_nestedX, _nestedY, sameTypes))
                {
                    return false;
                }
            }
            return true;
        }

        private static void ReadItem(IListValue list, int index, DataValueContainer item)
        {
            if (list is ReferenceListValue reference)
            {
                // GetAt would create an object for every item
                reference.column.GetValueAt(reference.start + index, item, default);
                return;
            }
            list.GetAt(index).CopyToContainer(item);
        }

        private bool MapsAreEqual(IMapValue x, IMapValue y, bool sameTypes)
        {
            var length = x.GetLength();
            if (length != y.GetLength())
            {
                return false;
            }
            for (int i = 0; i < length; i++)
            {
                // Keys are sorted by type and value, so they must have the same types to be equal, as in =
                // A nested value uses the same containers, they are not read again after the call
                x.GetKeyAt(i, _nestedX);
                y.GetKeyAt(i, _nestedY);
                if (!AreEqual(_nestedX, _nestedY, sameTypes: true))
                {
                    return false;
                }
                x.GetValueAt(i, _nestedX);
                y.GetValueAt(i, _nestedY);
                if (!AreEqual(_nestedX, _nestedY, sameTypes))
                {
                    return false;
                }
            }
            return true;
        }

        private bool StructsAreEqual(IStructValue x, IStructValue y, bool sameTypes)
        {
            if (!x.Header.Equals(y.Header))
            {
                return false;
            }
            for (int i = 0; i < x.Header.Count; i++)
            {
                x.GetAt(i, _nestedX);
                y.GetAt(i, _nestedY);
                if (!AreEqual(_nestedX, _nestedY, sameTypes))
                {
                    return false;
                }
            }
            return true;
        }

        /// <summary>An integer or a double is equal to a decimal when casting it to decimal gives the same value.</summary>
        private static bool DecimalEqualsNumber<T>(decimal value, in T number)
            where T : IDataValue
        {
            if (number.Type == ArrowTypeId.Int64)
            {
                return value == number.AsLong;
            }
            if (number.Type == ArrowTypeId.Double)
            {
                var doubleValue = number.AsDouble;
                // The cast would throw for NaN, infinity and numbers that do not fit in a decimal
                return Math.Abs(doubleValue) < (double)decimal.MaxValue && value == (decimal)doubleValue;
            }
            return false;
        }
    }
}
