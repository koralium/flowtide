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

namespace FlowtideDotNet.Substrait.Type
{
    public abstract class SubstraitBaseType : IEquatable<SubstraitBaseType>
    {
        public abstract SubstraitType Type { get; }

        public bool Nullable { get; set; }

        // Copies the type when it must change, since types are shared between columns and expressions
        internal SubstraitBaseType WithNullable(bool nullable)
        {
            // Any can hold a null whatever it came from
            if (Nullable == nullable || (Type == SubstraitType.Any && !nullable))
            {
                return this;
            }
            var copy = (SubstraitBaseType)MemberwiseClone();
            copy.Nullable = nullable;
            return copy;
        }

        public override bool Equals(object? obj)
        {
            return obj is SubstraitBaseType type &&
                   Equals(type);
        }

        public virtual bool Equals(SubstraitBaseType? other)
        {
            return other != null &&
                   Type == other.Type &&
                   Nullable == other.Nullable;
        }

        public override int GetHashCode()
        {
            return HashCode.Combine(Type, Nullable);
        }

        public static bool operator ==(SubstraitBaseType? left, SubstraitBaseType? right)
        {
            return EqualityComparer<SubstraitBaseType>.Default.Equals(left, right);
        }

        public static bool operator !=(SubstraitBaseType? left, SubstraitBaseType? right)
        {
            return !(left == right);
        }
    }
}
