using System.Buffers;
using System.IO.Pipelines;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;

namespace FlowtideDotNet.Storage.Tests;

public class TemporaryDiskProviderUnlinkedFileTests
{
    [LinuxOnlyFact]
    public async Task LiveFilesAreUnlinkedWhileReadsAndListingsKeepWorking()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "unlinked-files", Guid.NewGuid().ToString("N")));
        var provider = new TemporaryDiskProvider(directory);
        try
        {
            await provider.InitializeAsync(new StorageProviderContext("stream", "version", GlobalMemoryManager.Instance));
            byte[] expected = new byte[128 * 1024];
            new Random(7).NextBytes(expected);
            var input = PipeReader.Create(new ReadOnlySequence<byte>(expected));
            try
            {
                await provider.WriteDataFileAsync(7, 0, expected.Length, false, input);
            }
            finally
            {
                await input.CompleteAsync();
            }

            byte[] metadata = [10, 11, 12];
            input = PipeReader.Create(new ReadOnlySequence<byte>(metadata));
            try
            {
                await provider.WriteStreamsMetadataFileAsync("stream", input);
            }
            finally
            {
                await input.CompleteAsync();
            }

            Assert.True(Directory.Exists(provider.RootDirectory));
            Assert.Empty(Directory.EnumerateFiles(provider.RootDirectory, "*", SearchOption.AllDirectories));
            Assert.Equal(new ulong[] { 7 }, await provider.GetStoredDataFileIdsAsync());
            Assert.Equal(expected, (await provider.GetMemoryAsync(7, 0, expected.Length, 0)).ToArray());
            var reader = await provider.ReadStreamsMetadataFileAsync("stream");
            Assert.NotNull(reader);
            Assert.Equal(metadata, await ReadAll(reader!));
        }
        finally
        {
            provider.Dispose();
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private static async Task<byte[]> ReadAll(PipeReader reader)
    {
        try
        {
            using var output = new MemoryStream();
            await reader.CopyToAsync(output);
            return output.ToArray();
        }
        finally
        {
            await reader.CompleteAsync();
        }
    }
}
