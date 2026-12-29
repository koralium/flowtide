using System.Buffers;
using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirQueuedDisposeTests
{
    [Fact]
    public async Task DisposingAHealthyWorkerReturnsEveryQueuedFile()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "queued-dispose-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("queued-dispose-" + Guid.NewGuid().ToString("N"));
        var allocator = memory.CreateOperatorMemoryManager("reservoir");
        using var provider = new TemporaryDiskProvider(directory);
        await provider.InitializeAsync(new StorageProviderContext("stream", "default", allocator));
        using var handler = new CheckpointHandler(provider, MemoryPool<byte>.Shared, allocator, 5, NullLogger.Instance, null);
        handler.ForceSnapshotNext_Test();
        var gate = (SemaphoreSlim)typeof(TemporaryDiskProvider)
            .GetField("_writeLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(provider)!;
        var files = new List<BlobFileWriter>();
        bool gateHeld = true;
        await gate.WaitAsync();
        try
        {
            // The fifth enqueue proves the worker consumed the first.
            for (int i = 0; i < 5; i++)
            {
                var file = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, allocator);
                files.Add(file);
                file.Write(i + 1, new SerializableObject(new byte[4]));
                file.Finish();
                await handler.EnqueueFileAsync(file).WaitAsync(TimeSpan.FromSeconds(5));
            }
            var disposing = handler.DisposeAsync().AsTask();
            gate.Release();
            gateHeld = false;
            await disposing.WaitAsync(TimeSpan.FromSeconds(5));

            foreach (var file in files)
            {
                bool stillOwned = file.TryRent();
                if (stillOwned) file.Return();
                Assert.False(stillOwned, "Healthy disposal abandoned a file in its completed channel.");
            }
            Assert.Equal(0, memory.GetAllocatedMemory());
        }
        finally
        {
            if (gateHeld) gate.Release();
            await handler.DisposeAsync();
            // Return leaked rents after checking production disposal.
            foreach (var file in files)
            {
                if (file.TryRent())
                {
                    file.Return();
                    file.Return();
                }
            }
            provider.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
