using System.Buffers;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public class SeparatorModeCompressorTests
{
    [Fact]
    public async Task RejectedFingerprintReopenReleasesUnusedCompressorAfterManagerDisposal()
    {
        string directory = $"./data/temp/separator_ownership_mode_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = directory });
            using var meter = new Meter("separator_compressor");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                SerializeOptions = new StateSerializeOptions
                {
                    CompressionType = CompressionType.Zstd,
                    CompressionMethod = CompressionMethod.Page
                },
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, meter, "separator_compressor", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var client = manager.GetOrCreateClient("node");
            await client.GetOrCreateTree("tree", Options("layout-1", GlobalMemoryManager.Instance));

            var allocators = new WeakReference[3];
            for (int i = 0; i < allocators.Length; i++)
            {
                allocators[i] = RejectedOpen(client);
            }

            manager.Dispose();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            Assert.All(allocators, allocator => Assert.False(allocator.IsAlive));
            GC.KeepAlive(manager);
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
            if (Directory.Exists(directory + "_spill")) Directory.Delete(directory + "_spill", true);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference RejectedOpen(IStateManagerClient client)
    {
        var allocator = new ProbeAllocator();
        var options = Options("layout-2", allocator);
        Assert.Throws<InvalidOperationException>(() => client.GetOrCreateTree("tree", options).GetAwaiter().GetResult());
        return new WeakReference(allocator);
    }

    private static BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>> Options(string fingerprint, IMemoryAllocator allocator) => new()
    {
        BucketSize = 8,
        PageSizeBytes = 256,
        UseByteBasedPageSizes = true,
        SeparatorMode = SeparatorMode.Truncated,
        Comparer = new SeparatorComparer(fingerprint),
        KeySerializer = new TreeCheckFixture.SizedLongKeySerializer(),
        ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
        MemoryAllocator = allocator
    };

    private sealed class ProbeAllocator : IMemoryAllocator
    {
        public IMemoryOwner<byte> Allocate(int size, int alignment) => GlobalMemoryManager.Instance.Allocate(size, alignment);
        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => GlobalMemoryManager.Instance.Realloc(memory, size, alignment);
        public void RegisterAllocationToMetrics(int size) => GlobalMemoryManager.Instance.RegisterAllocationToMetrics(size);
        public void RegisterFreeToMetrics(int size) => GlobalMemoryManager.Instance.RegisterFreeToMetrics(size);
    }

    private sealed class SeparatorComparer(string fingerprint) : BPlusTreeListComparer<long>(Comparer<long>.Default), IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
    {
        public string SeparatorFingerprint => fingerprint;
        public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
        {
            reason = string.Empty;
            return true;
        }
        public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Insert_Internal(destinationIndex, rightMin - 1);
        public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Update(destinationIndex, rightMin - 1);
    }
}
