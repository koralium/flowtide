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

using FlowtideDotNet.Substrait.Tests.SqlServer;
using System.Data;
using System.Data.Common;

namespace FlowtideDotNet.SqlServer.Tests
{
    public class ColumnTypedParameterTests
    {
        private sealed class TestColumn : DbColumn
        {
            public TestColumn(string dataTypeName, int? columnSize = null, int? precision = null, int? scale = null)
            {
                DataTypeName = dataTypeName;
                ColumnSize = columnSize;
                NumericPrecision = precision;
                NumericScale = scale;
            }
        }

        [Fact]
        public void VarcharColumnGivesVarcharParameter()
        {
            var parameter = SqlServerUtils.GetColumnParameterType(new TestColumn("varchar", 50)).Create("@pk0", "abc");

            Assert.Equal(SqlDbType.VarChar, parameter.SqlDbType);
            Assert.Equal(50, parameter.Size);
            Assert.Equal("abc", parameter.Value);
        }

        [Fact]
        public void NVarcharColumnGivesNVarcharParameter()
        {
            var parameter = SqlServerUtils.GetColumnParameterType(new TestColumn("nvarchar", 20)).Create("@pk0", "abc");

            Assert.Equal(SqlDbType.NVarChar, parameter.SqlDbType);
            Assert.Equal(20, parameter.Size);
        }

        [Fact]
        public void VarcharMaxColumnGivesMaxSize()
        {
            var parameter = SqlServerUtils.GetColumnParameterType(new TestColumn("varchar", int.MaxValue)).Create("@pk0", "abc");

            Assert.Equal(SqlDbType.VarChar, parameter.SqlDbType);
            Assert.Equal(-1, parameter.Size);
        }

        [Fact]
        public void CharColumnGivesCharParameter()
        {
            var parameter = SqlServerUtils.GetColumnParameterType(new TestColumn("char", 10)).Create("@pk0", "abc       ");

            Assert.Equal(SqlDbType.Char, parameter.SqlDbType);
            Assert.Equal(10, parameter.Size);
        }

        [Fact]
        public void DecimalColumnKeepsPrecisionAndScale()
        {
            var parameter = SqlServerUtils.GetColumnParameterType(new TestColumn("numeric", precision: 18, scale: 4)).Create("@pk0", 1.5m);

            Assert.Equal(SqlDbType.Decimal, parameter.SqlDbType);
            Assert.Equal(18, parameter.Precision);
            Assert.Equal(4, parameter.Scale);
        }

        [Fact]
        public void DateTime2ColumnKeepsScale()
        {
            var parameter = SqlServerUtils.GetColumnParameterType(new TestColumn("datetime2", precision: 23, scale: 3)).Create("@pk0", new DateTime(2024, 1, 1));

            Assert.Equal(SqlDbType.DateTime2, parameter.SqlDbType);
            Assert.Equal(3, parameter.Scale);
        }

        [Fact]
        public void IntColumnGivesIntParameter()
        {
            var parameter = SqlServerUtils.GetColumnParameterType(new TestColumn("int")).Create("@pk0", 17);

            Assert.Equal(SqlDbType.Int, parameter.SqlDbType);
        }

        [Fact]
        public void UnknownTypeFallsBackToInferred()
        {
            var parameter = SqlServerUtils.GetColumnParameterType(new TestColumn("geography")).Create("@pk0", "abc");

            Assert.Equal(SqlDbType.NVarChar, parameter.SqlDbType);
        }
    }
}
