using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;

namespace FlowtideDotNet.Storage.Tests;

public class TemporaryDiskProviderGuidSweepOwnershipTests
{
    [Fact]
    public void ASweepPreservesAnUnrelatedMarkerOfTheSameLength()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "provider-guid-sweep-content", Guid.NewGuid().ToString("N")));
        var applicationDirectory = Path.Combine(directory, Guid.NewGuid().ToString("N"));
        var applicationData = Path.Combine(applicationDirectory, "important.txt");
        var applicationMarker = applicationDirectory + ".live";
        var marker = TemporaryDiskProvider.LiveMarker.ToArray();
        marker[0] ^= 1;
        Directory.CreateDirectory(applicationDirectory);
        File.WriteAllText(applicationData, "Unrelated application data");
        File.WriteAllBytes(applicationMarker, marker);
        try
        {
            using var provider = new TemporaryDiskProvider(directory);

            Assert.True(File.Exists(applicationData), "Constructing a provider accepted an unrelated marker of the same length.");
            Assert.Equal("Unrelated application data", File.ReadAllText(applicationData));
            Assert.Equal(marker, File.ReadAllBytes(applicationMarker));
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    [Fact]
    public void ASweepPreservesUnrelatedGuidDirectoriesAndMarkers()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "provider-guid-sweep-ownership", Guid.NewGuid().ToString("N")));
        var applicationDirectory = Path.Combine(directory, Guid.NewGuid().ToString("N"));
        var applicationData = Path.Combine(applicationDirectory, "important.txt");
        var applicationMarker = applicationDirectory + ".live";
        Directory.CreateDirectory(applicationDirectory);
        File.WriteAllText(applicationData, "Unrelated application data");
        File.WriteAllText(applicationMarker, "Unrelated application marker");
        try
        {
            using var provider = new TemporaryDiskProvider(directory);

            Assert.True(File.Exists(applicationData), "Constructing a provider deleted unrelated GUID-named application data.");
            Assert.Equal("Unrelated application data", File.ReadAllText(applicationData));
            Assert.Equal("Unrelated application marker", File.ReadAllText(applicationMarker));
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
