using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Substrait.Tests
{
    public class StoreEmitSerializationTests
    {
        [Fact]
        public void SerializingAStoreWithAnEmitDoesNotSilentlyAcceptIt()
        {
            var store = new StoreDataColumnsRelation()
            {
                Input = new ReadRelation()
                {
                    BaseSchema = new NamedStruct() { Names = ["key", "payload"] },
                    NamedTable = new NamedTable() { Names = ["input"] }
                },
                RowStore = new RowStoreDefinition() { Name = "own", StoredColumns = [1] },
                Emit = [0]
            };
            var plan = new Plan() { Relations = [store] };

            var exception = Assert.Throws<InvalidOperationException>(() =>
                SubstraitDeserializer.DeserializeFromJson(SubstraitSerializer.SerializeToJson(plan)));
            Assert.Contains("has an emit", exception.Message);
        }
    }
}
