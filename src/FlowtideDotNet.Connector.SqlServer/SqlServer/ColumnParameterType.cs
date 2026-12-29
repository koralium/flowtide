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

using Microsoft.Data.SqlClient;
using System.Data;

namespace FlowtideDotNet.Connector.SqlServer.SqlServer
{
    // Column type resolved once, null type means inferred
    internal sealed record ColumnParameterType(SqlDbType? Type, int? Size, byte? Precision, byte? Scale)
    {
        public SqlParameter Create(string name, object value)
        {
            var parameter = new SqlParameter(name, value);

            if (Type == null)
            {
                return parameter;
            }

            parameter.SqlDbType = Type.Value;
            if (Size.HasValue)
            {
                parameter.Size = Size.Value;
            }
            if (Precision.HasValue)
            {
                parameter.Precision = Precision.Value;
            }
            if (Scale.HasValue)
            {
                parameter.Scale = Scale.Value;
            }
            return parameter;
        }
    }
}
