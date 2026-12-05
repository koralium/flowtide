using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using System.IO.Pipelines;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirPipeTests
{
    [Fact]
    public async Task DataFileLargerThanPipePauseThresholdCanBeRead()
    {
        string directory = Path.GetFullPath(Path.Combine("data", "reviewer-c-pipes", Guid.NewGuid().ToString("N")));
        try
        {
            using var provider = new TemporaryDiskProvider(directory);
            await provider.InitializeAsync(new StorageProviderContext("stream", "version", GlobalMemoryManager.Instance));
            byte[] expected = new byte[128 * 1024];
            new Random(17).NextBytes(expected);
            using var source = new MemoryStream(expected);
            var input = PipeReader.Create(source);
            try
            {
                await provider.WriteDataFileAsync(1, 0, expected.Length, false, input);
            }
            finally
            {
                await input.CompleteAsync();
            }

            // The deadline only bounds a deterministic backpressure deadlock.
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            PipeReader? reader = null;
            try
            {
                reader = await provider.ReadDataFileAsync(1, expected.Length, deadline.Token);
                using var destination = new MemoryStream();
                await reader.CopyToAsync(destination, deadline.Token);
                Assert.Equal(expected, destination.ToArray());
            }
            finally
            {
                deadline.Cancel();
                if (reader != null)
                {
                    await reader.CompleteAsync();
                }
            }
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }
}
