using System.Buffers;
using System.Diagnostics.Metrics;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public class StructKeyContainerTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(128)]
    public async Task TheLastKeyOfMutableStructKeysIsReturned(int rows)
    {
        string directory = $"./data/temp/struct_last_key_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = directory });
            using var meter = new Meter("struct_last_key");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, meter, "struct_last_key", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<long, long, StructKeys, ListValueContainer<long>>
                {
                    BucketSize = 8,
                    PageSizeBytes = 512,
                    UseByteBasedPageSizes = false,
                    Comparer = new StructComparer(),
                    KeySerializer = new StructKeySerializer(),
                    ValueSerializer = new ValueListSerializer<long>(new LongSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            for (long key = 0; key < rows; key++)
            {
                await tree.Upsert(key, key);
            }

            Assert.Equal((true, rows - 1L), await tree.GetValue(rows - 1L));
            using var lastKey = await tree.GetLastKeyAsync();

            Assert.Equal(1, lastKey.Count);
            Assert.Equal(rows - 1L, lastKey.Get(0));
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
            if (Directory.Exists(directory + "_spill")) Directory.Delete(directory + "_spill", true);
        }
    }

    // Leaf splits and borrows keep a struct parent's separators
    [Fact]
    public async Task ByteSizedTreeWithStructKeysKeepsLeafBoundaries()
    {
        string directory = $"./data/temp/struct_boundary_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = directory });
            using var meter = new Meter("struct_boundary");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, meter, "struct_boundary", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<long, long, StructKeys, ListValueContainer<long>>
                {
                    BucketSize = 8,
                    PageSizeBytes = 128,
                    UseByteBasedPageSizes = true,
                    Comparer = new StructComparer(),
                    KeySerializer = new StructKeySerializer(),
                    ValueSerializer = new ValueListSerializer<long>(new LongSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UsePreviousPointers = true
                });
            var model = new SortedDictionary<long, long>();
            var random = new Random(7);
            for (int op = 0; op < 4000; op++)
            {
                long key = random.Next(600) * 5L;
                if (op > 1000 && random.Next(100) < 45)
                {
                    await tree.Delete(key);
                    model.Remove(key);
                }
                else
                {
                    await tree.Upsert(key, op);
                    model[key] = op;
                }
                if (op % 50 == 0 || op == 3999)
                {
                    var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                    Assert.True(report.Violations.Count == 0, $"after op {op}: {string.Join("; ", report.Violations)}");
                    Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
                }
            }
            foreach (var row in model)
            {
                var found = await tree.GetValue(row.Key);
                Assert.True(found.found, $"missing {row.Key}");
            }
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
            if (Directory.Exists(directory + "_spill")) Directory.Delete(directory + "_spill", true);
        }
    }

    // A builder would get a struct container as a copy
    [Theory]
    [InlineData(SeparatorMode.Lengths)]
    [InlineData(SeparatorMode.Truncated)]
    public async Task StructKeysRefuseAComparerThatBuildsSeparators(SeparatorMode asked)
    {
        string directory = $"./data/temp/struct_refusal_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = directory });
            using var meter = new Meter("struct_refusal");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, meter, "struct_refusal", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var client = manager.GetOrCreateClient("node");
            await Assert.ThrowsAsync<NotSupportedException>(async () => await client.GetOrCreateTree("tree",
                new BPlusTreeOptions<long, long, StructKeys, ListValueContainer<long>>
                {
                    BucketSize = 8,
                    PageSizeBytes = 128,
                    UseByteBasedPageSizes = true,
                    Comparer = new StructGapComparer(),
                    SeparatorMode = asked,
                    KeySerializer = new StructKeySerializer(),
                    ValueSerializer = new ValueListSerializer<long>(new LongSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UsePreviousPointers = true
                }));
            Assert.False(client.StateExists("tree"));
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
            if (Directory.Exists(directory + "_spill")) Directory.Delete(directory + "_spill", true);
        }
    }

    // The largest value below the right leaf's first row
    private sealed class StructGapComparer : IBplusTreeComparer<long, StructKeys>, IBPlusTreeSeparatorComparer<long, StructKeys>
    {
        private readonly StructComparer _inner = new();
        public bool SeekNextPageForValue => false;
        public int FindIndex(in long key, in StructKeys keyContainer) => _inner.FindIndex(in key, in keyContainer);
        public int CompareTo(in long x, in long y) => x.CompareTo(y);
        public int CompareTo(in long key, in StructKeys keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
        public FindBoundriesResult FindBoundries(in long key, in StructKeys keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
        public string SeparatorFingerprint => "test";

        public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, StructKeys> searchComparer, SeparatorSearchPath path, out string reason)
        {
            reason = "";
            return true;
        }

        public void InsertSeparator(StructKeys destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Insert_Internal(destinationIndex, rightMin - 1);
        public void UpdateSeparator(StructKeys destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Update(destinationIndex, rightMin - 1);
    }

    [Fact]
    public async Task CountSizedTreeWithMutableStructKeysSurvivesInternalMerges()
    {
        string directory = $"./data/temp/separator_struct_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = directory });
            using var meter = new Meter("separator_struct");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, meter, "separator_struct", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<long, long, StructKeys, ListValueContainer<long>>
                {
                    BucketSize = 8,
                    PageSizeBytes = 512,
                    UseByteBasedPageSizes = false,
                    Comparer = new StructComparer(),
                    KeySerializer = new StructKeySerializer(),
                    ValueSerializer = new ValueListSerializer<long>(new LongSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UsePreviousPointers = true
                });
            var model = new SortedDictionary<long, long>();
            for (long key = 0; key < 128; key++)
            {
                await tree.Upsert(key, key);
                model[key] = key;
            }
            var initial = await BPlusTreeInvariantChecker.CheckAsync(tree);
            initial.AssertSound();
            Assert.True(initial.Depth >= 2);
            Assert.Equal(model.Select(x => (x.Key, x.Value)), initial.Rows.Select(x => (x.Key, x.Value)));

            for (long key = 0; key < 96; key++)
            {
                await tree.Delete(key);
                model.Remove(key);
                var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                Assert.True(report.Violations.Count == 0, $"after deleting {key}: {string.Join("; ", report.Violations)}");
                Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
            }
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
            if (Directory.Exists(directory + "_spill")) Directory.Delete(directory + "_spill", true);
        }
    }

    [Fact]
    public void InternalMergePreservesMutableStructContainerState()
    {
        var parentKeys = new StructKeys(20);
        var rightKeys = new StructKeys(30);
        var legacyKeys = new StructKeys(10);
        AppendLegacy(ref legacyKeys, parentKeys, rightKeys);
        Assert.Equal(3, legacyKeys.Count);
        Assert.Equal(new long[] { 10, 20, 30 }, Enumerable.Range(0, legacyKeys.Count).Select(i => legacyKeys.Get(i)));

        using var left = new InternalNode<long, long, StructKeys>(1, new StructKeys(10), GlobalMemoryManager.Instance);
        using var right = new InternalNode<long, long, StructKeys>(2, rightKeys, GlobalMemoryManager.Instance);
        left.children.Add(11);
        left.children.Add(12);
        right.children.Add(13);
        right.children.Add(14);
        var tree = new BPlusTree<long, long, StructKeys, ListValueContainer<long>>(null!, new()
        {
            BucketSize = 8,
            PageSizeBytes = 512,
            UseByteBasedPageSizes = true,
            Comparer = new StructComparer(),
            KeySerializer = new StructKeySerializer(),
            ValueSerializer = new ValueListSerializer<long>(new LongSerializer()),
            MemoryAllocator = GlobalMemoryManager.Instance
        });

        tree.MergeInternalNodesIntoLeft(left, right, parentKeys, 0);

        Assert.Equal(3, left.keys.Count);
        Assert.Equal(new long[] { 10, 20, 30 }, Enumerable.Range(0, left.keys.Count).Select(i => left.keys.Get(i)));
        Assert.Equal(left.keys.Count + 1, left.children.Count);
    }

    private static void AppendLegacy<T>(ref T destination, IKeyContainer<long> parent, IKeyContainer<long> right)
        where T : IKeyContainer<long>
    {
        destination.Add(parent.Get(0));
        destination.AddRangeFrom(right, 0, right.Count);
    }

    private struct StructKeys : IKeyContainer<long>
    {
        private readonly long[] _keys;
        private int _count;

        public StructKeys()
        {
            _keys = new long[32];
            _count = 0;
        }

        public StructKeys(long key) : this() => Add(key);

        public int Count => _count;
        public void Add(long key) => _keys[_count++] = key;
        public long Get(in int index) => _keys[index];
        public int BinarySearch(long key, IComparer<long> comparer) => Array.BinarySearch(_keys, 0, _count, key, comparer);
        public void Insert(int index, long key)
        {
            Array.Copy(_keys, index, _keys, index + 1, _count - index);
            _keys[index] = key;
            _count++;
        }
        public void Insert_Internal(int index, long key) => Insert(index, key);
        public void Update(int index, long key) => _keys[index] = key;
        public void RemoveAt(int index) => RemoveRange(index, 1);
        public void RemoveRange(int start, int count)
        {
            Array.Copy(_keys, start + count, _keys, start, _count - start - count);
            _count -= count;
        }
        public void AddRangeFrom(IKeyContainer<long> source, int start, int count)
        {
            for (int i = 0; i < count; i++) Add(source.Get(start + i));
        }
        public int GetByteSize() => _count * sizeof(long);
        public int GetByteSize(int start, int end) => (end - start + 1) * sizeof(long);
        public void Dispose() { }
        public void InsertFrom(long[] keys, ReadOnlySpan<int> sortedLookup, ReadOnlySpan<int> targetPositions, Span<int> lookupBuffer) => throw new NotSupportedException();
        public void DeleteBatch(ReadOnlySpan<int> positions) => throw new NotSupportedException();
    }

    private sealed class StructComparer : IBplusTreeComparer<long, StructKeys>
    {
        public bool SeekNextPageForValue => false;
        public int FindIndex(in long key, in StructKeys keyContainer) => keyContainer.BinarySearch(key, Comparer<long>.Default);
        public int CompareTo(in long x, in long y) => x.CompareTo(y);
        public int CompareTo(in long key, in StructKeys keyContainer, in int index) => key.CompareTo(keyContainer.Get(index));
        public FindBoundriesResult FindBoundries(in long key, in StructKeys keyContainer, int startIndex, int endIndex)
        {
            int index = FindIndex(in key, in keyContainer);
            return new(index, index);
        }
    }

    private sealed class StructKeySerializer : IBPlusTreeKeySerializer<long, StructKeys>
    {
        public StructKeys CreateEmpty() => new();
        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => Task.CompletedTask;
        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => Task.CompletedTask;
        public StructKeys Deserialize(ref SequenceReader<byte> reader) => throw new NotSupportedException();
        public void Serialize(in IBufferWriter<byte> writer, in StructKeys values) => throw new NotSupportedException();
    }
}
