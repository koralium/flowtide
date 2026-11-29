using FlowtideDotNet.Substrait.Relations;
using Protobuf = Substrait.Protobuf;

namespace FlowtideDotNet.Substrait.Tests;

public class ReadSchemaCompatibilityTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void ASchemaWhoseNamesDoNotMatchItsTypesIsRefused(int typeCount)
    {
        var error = Assert.Throws<InvalidOperationException>(() => PreviouslyAcceptedFlatSchemaPreservesItsNamesAndTypes(typeCount));
        Assert.Contains("The schema has 2 names", error.Message);
    }

    [Theory]
    [InlineData(0)]
    public void PreviouslyAcceptedFlatSchemaPreservesItsNamesAndTypes(int typeCount)
    {
        var schema = new Protobuf.NamedStruct()
        {
            Struct = new Protobuf.Type.Types.Struct()
        };
        schema.Names.AddRange(new[] { "a", "b" });
        for (int i = 0; i < typeCount; i++)
        {
            schema.Struct.Types_.Add(new Protobuf.Type()
            {
                I64 = new Protobuf.Type.Types.I64()
            });
        }
        var namedTable = new Protobuf.ReadRel.Types.NamedTable();
        namedTable.Names.Add("t");
        var plan = new Protobuf.Plan();
        plan.Relations.Add(new Protobuf.PlanRel()
        {
            Rel = new Protobuf.Rel()
            {
                Read = new Protobuf.ReadRel()
                {
                    BaseSchema = schema,
                    NamedTable = namedTable
                }
            }
        });

        var result = Assert.IsType<ReadRelation>(new SubstraitDeserializer().Deserialize(plan).Relations[0]);

        Assert.Equal(new[] { "a", "b" }, result.BaseSchema.Names);
        Assert.Null(result.BaseSchema.Struct);
        Assert.Equal(2, result.OutputLength);
    }
}
