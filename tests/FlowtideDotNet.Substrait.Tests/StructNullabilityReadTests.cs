using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Protobuf = global::Substrait.Protobuf;

namespace FlowtideDotNet.Substrait.Tests;

public class StructNullabilityReadTests
{
    private static NamedStruct Field(bool nullable = false) => new()
    {
        Nullable = nullable,
        Names = ["value"],
        Struct = new Struct() { Types = [new Int64Type() { Nullable = true }] }
    };

    private static Plan Read(SubstraitBaseType column, bool virtualTable)
    {
        var schema = new NamedStruct() { Names = ["payload"], Struct = new Struct() { Types = [column] } };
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
    [InlineData(false, 0)]
    [InlineData(false, 1)]
    [InlineData(false, 2)]
    [InlineData(false, 3)]
    [InlineData(false, 4)]
    [InlineData(true, 0)]
    [InlineData(true, 1)]
    [InlineData(true, 2)]
    [InlineData(true, 3)]
    [InlineData(true, 4)]
    public void NullableStructFieldsKeepTheirNullability(bool virtualTable, int wrapper)
    {
        var nullableField = Field(true);
        SubstraitBaseType column = wrapper switch
        {
            0 => nullableField,
            1 => new NamedStruct() { Names = ["inner"], Struct = new Struct() { Types = [nullableField] } },
            2 => new ListType(nullableField),
            3 => new MapType(new StringType(), nullableField),
            4 => new MapType(nullableField, new StringType()),
            _ => throw new InvalidOperationException()
        };
        var plan = Read(column, virtualTable);
        var parsedPlan = SubstraitDeserializer.DeserializeFromJson(SubstraitSerializer.SerializeToJson(plan));
        var parsedColumn = Schema(parsedPlan).Struct!.Types[0];
        var parsedField = wrapper switch
        {
            0 => (NamedStruct)parsedColumn,
            1 => (NamedStruct)((NamedStruct)parsedColumn).Struct!.Types[0],
            2 => (NamedStruct)((ListType)parsedColumn).ValueType,
            3 => (NamedStruct)((MapType)parsedColumn).ValueType,
            4 => (NamedStruct)((MapType)parsedColumn).KeyType,
            _ => throw new InvalidOperationException()
        };

        Assert.True(parsedField.Nullable);
        Assert.True(parsedField.Struct!.Types[0].Nullable);
        Assert.Equal(plan, parsedPlan);
    }

    [Theory]
    [InlineData(Protobuf.Type.Types.Nullability.Nullable, true)]
    [InlineData(Protobuf.Type.Types.Nullability.Required, false)]
    [InlineData(Protobuf.Type.Types.Nullability.Unspecified, false)]
    public void ExplicitNativeStructNullabilityIsRead(Protobuf.Type.Types.Nullability nullability, bool expected)
    {
        var serialized = SubstraitSerializer.Serialize(Read(Field(), false));
        serialized.Relations[0].Rel.Read.BaseSchema.Struct.Types_[0].Struct.Nullability = nullability;

        var parsed = Schema(new SubstraitDeserializer().Deserialize(serialized));

        Assert.Equal(expected, parsed.Struct!.Types[0].Nullable);
    }
}
