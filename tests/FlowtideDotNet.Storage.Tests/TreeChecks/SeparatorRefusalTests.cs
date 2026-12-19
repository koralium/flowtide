using System.Diagnostics.Metrics;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public class SeparatorRefusalTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RejectedCountTreeDoesNotRegisterState(bool ephemeralRetry)
    {
        string directory = $"./data/temp/separator_refusal_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = directory });
            using var meter = new Meter("separator_refusal");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, meter, "separator_refusal", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var client = manager.GetOrCreateClient("node");
            Assert.False(client.StateExists("tree"));
            await Assert.ThrowsAsync<NotSupportedException>(async () =>
                await client.GetOrCreateTree("tree", Options(new SeparatorComparer())));

            if (ephemeralRetry)
            {
                var tree = await client.GetOrCreateEphemeralTree("tree", Options(new BPlusTreeListComparer<long>(Comparer<long>.Default)));
                await tree.Upsert(1, "one");
                Assert.True((await tree.GetValue(1)).found);
            }
            else
            {
                Assert.False(client.StateExists("tree"));
            }
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
            if (Directory.Exists(directory + "_spill")) Directory.Delete(directory + "_spill", true);
        }
    }

    // An append tree refuses it, sized by bytes or not
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RejectedAppendTreeDoesNotRegisterState(bool byteSized)
    {
        string directory = $"./data/temp/separator_refusal_append_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = directory });
            using var meter = new Meter("separator_refusal_append");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, meter, "separator_refusal_append", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var client = manager.GetOrCreateClient("node");
            var options = Options(new SeparatorComparer());
            options.UseByteBasedPageSizes = byteSized;
            await Assert.ThrowsAsync<NotSupportedException>(async () => await client.GetOrCreateAppendTree("append", options));
            Assert.False(client.StateExists("append"));
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
            if (Directory.Exists(directory + "_spill")) Directory.Delete(directory + "_spill", true);
        }
    }

    private static BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>> Options(IBplusTreeComparer<long, ListKeyContainer<long>> comparer) => new()
    {
        BucketSize = 8,
        PageSizeBytes = 512,
        UseByteBasedPageSizes = false,
        Comparer = comparer,
        SeparatorMode = comparer is SeparatorComparer ? SeparatorMode.Truncated : null,
        KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
        ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
        MemoryAllocator = GlobalMemoryManager.Instance
    };

    private sealed class SeparatorComparer() : BPlusTreeListComparer<long>(Comparer<long>.Default), IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
    {
        public string SeparatorFingerprint => "test";

        public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
        {
            reason = "";
            return true;
        }

        public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Insert_Internal(destinationIndex, leftMax);
        public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Update(destinationIndex, leftMax);
    }
}
