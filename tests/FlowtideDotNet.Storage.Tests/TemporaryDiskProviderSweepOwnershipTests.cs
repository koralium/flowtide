using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;

namespace FlowtideDotNet.Storage.Tests;

public class TemporaryDiskProviderSweepOwnershipTests
{
    [Fact]
    public void ASweepPreservesUnrelatedFoldersWithLiveFilesBesideThem()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "provider-sweep-ownership", Guid.NewGuid().ToString("N")));
        var unrelatedFolder = Path.Combine(directory, "application");
        var unrelatedFile = Path.Combine(unrelatedFolder, "important.txt");
        var unrelatedMarker = unrelatedFolder + ".live";
        Directory.CreateDirectory(unrelatedFolder);
        File.WriteAllText(unrelatedFile, "Unrelated application data");
        File.WriteAllText(unrelatedMarker, "Unrelated application marker");
        try
        {
            using var provider = new TemporaryDiskProvider(directory);

            Assert.True(File.Exists(unrelatedFile), "Constructing a provider deleted unrelated application data.");
            Assert.Equal("Unrelated application data", File.ReadAllText(unrelatedFile));
            Assert.True(File.Exists(unrelatedMarker), "Constructing a provider deleted an unrelated marker.");
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
