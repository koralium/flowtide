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
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static object?[] FactRow(long key, string text, long? field)
    {
        var row = new object?[10];
        row[0] = key;
        for (int i = 1; i < 9; i++)
        {
            row[i] = text + i;
        }
        row[9] = field == null ? null : new StructValue(StructHeader.Create("a"), new Int64Value(field.Value));
        return row;
    }

    private static DifferentialTable[] StructTables()
    {
        var fact = new DifferentialTable("fact", 10);
        fact.Load(FactRow(1, "x", 10), FactRow(2, "y", 20), FactRow(3, "z", null), FactRow(4, "w", 40));
        var tables = new List<DifferentialTable>() { fact };
        foreach (var name in new[] { "d1", "d2", "d3", "d4" })
        {
            var dimension = new DifferentialTable(name, 1);
            dimension.Load([1L], [2L], [3L], [4L], [5L]);
            tables.Add(dimension);
        }
        return tables.ToArray();
    }

    [Theory]
    [InlineData(LateMaterializationMode.Auto)]
    [InlineData(LateMaterializationMode.ForceOn)]
    public async Task AStructColumnHeldInAStoreGivesThePlainRows(LateMaterializationMode mode)
    {
        FlowtideBuilder? planned = null;
        Plan MakePlan() => Write(FourJoins(FactWithAStruct()), 14);
        await using var pair = DifferentialPair.Planned(MakePlan, StructTables, builder => planned ??= builder, null, mode);
        await pair.StartAsync();
        await pair.SettleBoth();
        Assert.NotEmpty(pair.Hosted.Result());
        Assert.Contains(pair.Plain.Result(), x => x.Contains("{\"a\":10}"));
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        Assert.Equal(1, Count(pair.Hosted, "Fetch required columns"));
        if (mode == LateMaterializationMode.Auto)
        {
            var fact = Of(planned!.LateMaterializationReport!, "fact");
            Assert.Contains(9, fact.Columns);
        }

        pair.Change(tables =>
        {
            tables["fact"].Upsert(FactRow(1, "x", 11), FactRow(5, "v", 50), FactRow(3, "z", 30));
            tables["fact"].Delete(4);
        });
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

        await pair.RestartAsync();
        pair.Change(tables => tables["fact"].Upsert(FactRow(2, "y", null), FactRow(5, "v2", 50)));
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        Assert.Contains(pair.Hosted.Result(), x => x.Contains("{\"a\":11}"));
    }

    [Theory]
    [InlineData(LateMaterializationMode.Auto)]
    [InlineData(LateMaterializationMode.ForceOn)]
    public async Task AFilterOnAStoredStructsFieldGivesThePlainRows(LateMaterializationMode mode)
    {
        Plan MakePlan()
        {
            var field = new Substrait.Expressions.DirectFieldReference()
            {
                ReferenceSegment = new Substrait.Expressions.StructReferenceSegment()
                {
                    Field = 9,
                    Child = new Substrait.Expressions.StructReferenceSegment() { Field = 0 }
                }
            };
            var condition = Compare(Substrait.FunctionExtensions.FunctionsComparison.GreaterThan, field, new Substrait.Expressions.Literals.NumericLiteral() { Value = 15 });
            return Write(new Substrait.Relations.FilterRelation() { Input = FourJoins(FactWithAStruct()), Condition = condition }, 14);
        }
        await using var pair = DifferentialPair.Planned(MakePlan, StructTables, null, null, mode);
        await pair.StartAsync();
        await pair.SettleBoth();
        Assert.Equal(2, pair.Plain.Result().Count);
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

        pair.Change(tables => tables["fact"].Upsert(FactRow(1, "x", 16), FactRow(2, "y", 5), FactRow(3, "z", 30)));
        await pair.SettleBoth();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
    }
}
