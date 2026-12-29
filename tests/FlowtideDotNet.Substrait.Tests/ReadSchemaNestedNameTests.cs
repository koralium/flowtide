using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Substrait.Tests;

public class ReadSchemaNestedNameTests
{
    private static NamedStruct Field(string name, bool nullable = false) => new()
    {
        Nullable = nullable,
        Names = [name],
        Struct = new Struct() { Types = [new Int64Type() { Nullable = true }] }
    };

    private static Plan PlanWithSchema(NamedStruct schema, bool virtualTable)
    {
        Relation read = virtualTable
            ? new VirtualTableReadRelation() { BaseSchema = schema, Values = new VirtualTable() { Expressions = [] } }
            : new ReadRelation() { BaseSchema = schema, NamedTable = new NamedTable() { Names = ["t"] } };
        return new Plan() { Relations = [read] };
    }

    private static NamedStruct Schema(Plan plan) => plan.Relations[0] switch
    {
        ReadRelation read => read.BaseSchema,
        VirtualTableReadRelation read => read.BaseSchema,
        _ => throw new InvalidOperationException()
    };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ListAndMapStructNamesStayWithTheirFields(bool virtualTable)
    {
        var plan = PlanWithSchema(new NamedStruct()
        {
            Names = ["before", "items", "mapping", "after"],
            Struct = new Struct()
            {
                Types =
                [
                    new StringType(),
                    new ListType(Field("list_value")) { Nullable = true },
                    new MapType(Field("key_value"), Field("map_value")) { Nullable = true },
                    new Int64Type()
                ]
            }
        }, virtualTable);
        var json = SubstraitSerializer.SerializeToJson(plan);
        var parsedPlan = SubstraitDeserializer.DeserializeFromJson(json);
        var parsed = Schema(parsedPlan);

        Assert.Equal(["before", "items", "mapping", "after"], parsed.Names);
        var list = Assert.IsType<ListType>(parsed.Struct!.Types[1]);
        var map = Assert.IsType<MapType>(parsed.Struct.Types[2]);
        Assert.Equal(["list_value"], Assert.IsType<NamedStruct>(list.ValueType).Names);
        Assert.Equal(["key_value"], Assert.IsType<NamedStruct>(map.KeyType).Names);
        Assert.Equal(["map_value"], Assert.IsType<NamedStruct>(map.ValueType).Names);
        Assert.True(list.Nullable);
        Assert.True(map.Nullable);
        Assert.Equal(json, SubstraitSerializer.SerializeToJson(parsedPlan));
    }
}
