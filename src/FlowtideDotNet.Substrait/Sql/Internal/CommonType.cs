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

using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Substrait.Sql.Internal
{
    internal static class CommonType
    {
        private const int MaxDecimalPrecision = 38;
        // The values are System.Decimal, which has no more digits or decimals
        private const int MaxValueDigits = 29;
        private const int MaxValueScale = 28;

        // The type of a value that comes from either side, nullable if one side is. Left is null before the first type.
        public static SubstraitBaseType Merge(SubstraitBaseType? left, SubstraitBaseType right)
        {
            if (left is null)
            {
                return right;
            }
            // A null fits every type
            if (right is NullType)
            {
                return left is NullType ? left : left.WithNullable(true);
            }
            if (left is NullType)
            {
                return right.WithNullable(true);
            }

            var nullable = left.Nullable || right.Nullable;
            switch (left, right)
            {
                case (DecimalType l, DecimalType r):
                    return MergeDecimal(l, r).WithNullable(nullable);
                case (ListType l, ListType r):
                    return new ListType(Merge(l.ValueType, r.ValueType)) { Nullable = nullable };
                case (MapType l, MapType r):
                    return new MapType(MergeInMap(l.KeyType, r.KeyType), MergeInMap(l.ValueType, r.ValueType)) { Nullable = nullable };
                case (NamedStruct l, NamedStruct r):
                    // Fields are read by position, so the names must match
                    if (l.Struct is null || r.Struct is null || !l.Names.SequenceEqual(r.Names))
                    {
                        return AnyType.Instance;
                    }
                    return new NamedStruct()
                    {
                        Names = l.Names,
                        Struct = new Struct() { Types = l.Struct.Types.Zip(r.Struct.Types, Merge).ToList() },
                        Nullable = nullable
                    };
                default:
                    return left.Type == right.Type ? left.WithNullable(nullable) : AnyType.Instance;
            }
        }

        // A union has the type of the left side, but struct fields are read by position so both sides must have the same.
        // What a recursive WITH reads from itself has no known type, the left side is taken for that.
        public static SubstraitBaseType MergeUnion(SubstraitBaseType left, SubstraitBaseType right, bool isRecursive)
        {
            switch (left)
            {
                case NamedStruct l when right is not NullType && !(isRecursive && right is AnyType):
                    if (l.Struct is null || right is not NamedStruct { Struct: not null } r || !l.Names.SequenceEqual(r.Names))
                    {
                        return AnyType.Instance;
                    }
                    return new NamedStruct()
                    {
                        Names = l.Names,
                        Struct = new Struct() { Types = l.Struct.Types.Zip(r.Struct.Types, (x, y) => MergeUnion(x, y, isRecursive)).ToList() },
                        Nullable = l.Nullable
                    };
                case ListType l:
                    return new ListType(MergeUnion(l.ValueType, right is ListType list ? list.ValueType : right, isRecursive)) { Nullable = l.Nullable };
                default:
                    return left;
            }
        }

        // map() has Any inside whatever it holds, so that does not hide a known type
        private static SubstraitBaseType MergeInMap(SubstraitBaseType left, SubstraitBaseType right)
        {
            return right is AnyType ? left : Merge(left, right);
        }

        // Two sizes give one with room for both, otherwise the left is kept
        private static DecimalType MergeDecimal(DecimalType left, DecimalType right)
        {
            if (left is not { Precision: int leftPrecision, Scale: int leftScale }
                || right is not { Precision: int rightPrecision, Scale: int rightScale }
                || (leftPrecision == rightPrecision && leftScale == rightScale))
            {
                return left;
            }
            var scale = Math.Max(leftScale, rightScale);
            var wholeDigits = Math.Max(leftPrecision - leftScale, rightPrecision - rightScale);
            if (scale > MaxValueScale || Math.Min(wholeDigits, MaxValueDigits) + scale > MaxDecimalPrecision)
            {
                // No size holds every value of both
                return left;
            }
            return new DecimalType() { Precision = Math.Min(wholeDigits + scale, MaxDecimalPrecision), Scale = scale };
        }
    }
}
