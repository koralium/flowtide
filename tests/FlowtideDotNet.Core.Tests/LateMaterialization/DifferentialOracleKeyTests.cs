using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class DifferentialOracleKeyTests
{
    [Fact]
    public void StructAndItsRenderedStringHaveDifferentOracleKeys()
    {
        var value = new StructValue(StructHeader.Create("a"), new Int64Value(10));
        var text = new StringValue("{a:10}");

        Assert.NotEqual(DifferentialSink.Text(value), DifferentialSink.Text(text));
    }

    [Fact]
    public void NestedStructAndStringFieldHaveDifferentOracleKeys()
    {
        var inner = new StructValue(StructHeader.Create("b"), new Int64Value(1));
        var structured = new StructValue(StructHeader.Create("a"), inner);
        var text = new StructValue(StructHeader.Create("a"), new StringValue("{b:1}"));

        Assert.NotEqual(DifferentialSink.Text(structured), DifferentialSink.Text(text));
    }
}
