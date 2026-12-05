using System.Buffers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class BlobFileWriterRentTests
{
    [Fact]
    public void AWriterReturnedTwiceIsNeverRentedAgain()
    {
        var writer = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        writer.Return();
        // A second owner's return takes the count below zero
        writer.Return();

        bool rented = writer.TryRent();

        Assert.False(rented, "A disposed writer was rented again after a double return.");
    }
}
