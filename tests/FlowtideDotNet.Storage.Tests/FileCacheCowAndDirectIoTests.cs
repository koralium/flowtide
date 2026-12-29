// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.FileCache.Internal;
using FlowtideDotNet.Storage.FileCache.Internal.Unix;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager.Internal;
using System.Buffers;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Tests
{
    public sealed class FileCacheCowAndDirectIoTests
    {
        private delegate bool TryRentBuffer(out AlignedBuffer buffer);

        [Fact]
        public void RepeatedSameSizeOverwriteDoesNotAllocateManagedObjects()
        {
            using var cache = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = Path.GetTempPath(), SegmentSize = 16384 },
                "filecache_overwrite_allocations", GlobalMemoryManager.Instance, _ => new NoOpWriter());
            var payload = new SerializableObject(new byte[3000]);
            for (int i = 0; i < 128; i++) cache.Write(1, payload);

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 1024; i++) cache.Write(1, payload);
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.Equal(0L, allocated);
        }

        [Fact]
        public void RepeatedSameSizeOverwriteOfFullSegmentDoesNotAllocateManagedObjects()
        {
            using var cache = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = Path.GetTempPath(), SegmentSize = 16384 },
                "filecache_full_segment_allocations", GlobalMemoryManager.Instance, _ => new NoOpWriter());
            var payload = new SerializableObject(new byte[3000]);
            for (int key = 1; key <= 4; key++) cache.Write(key, payload);
            for (int i = 0; i < 128; i++) cache.Write(1, payload);

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 1024; i++) cache.Write(1, payload);
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.Equal(0L, allocated);
        }

        [Fact]
        public void RepeatedLargeOverwriteWithUnusableFreeHoleDoesNotAllocateManagedObjects()
        {
            using var cache = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = Path.GetTempPath(), SegmentSize = 16384 },
                "filecache_fragmented_allocations", GlobalMemoryManager.Instance, _ => new NoOpWriter());
            var largePayload = new SerializableObject(new byte[6000]);
            cache.Write(1, largePayload);
            cache.Write(2, new SerializableObject(new byte[3000]));
            for (int i = 0; i < 128; i++) cache.Write(1, largePayload);

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 1024; i++) cache.Write(1, largePayload);
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.Equal(0L, allocated);
        }

        [Fact]
        public void FailedFreshSegmentIsDisposedRatherThanRetainedAsSpare()
        {
            var writers = new List<TrackingWriter>();
            using var cache = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = Path.GetTempPath(), SegmentSize = 16384 },
                "filecache_failed_spare", GlobalMemoryManager.Instance, _ =>
                {
                    var writer = new TrackingWriter { FailWrite = writers.Count == 1 };
                    writers.Add(writer);
                    return writer;
                });
            var payload = new SerializableObject(new byte[3000]);
            for (int key = 1; key <= 4; key++) cache.Write(key, payload);

            Assert.Throws<IOException>(() => cache.Write(1, payload));
            Assert.Equal(2, writers.Count);
            Assert.True(writers[1].Disposed);
            Assert.Single(cache.GetLayoutForTests().SegmentLengths);
            Assert.True(cache.Exists(1));

            cache.Write(1, payload);
            Assert.Equal(3, writers.Count);
            Assert.False(writers[2].Disposed);
            for (long key = 1; key <= 4; key++) Assert.True(cache.Exists(key));
        }

        [Fact]
        public async Task FullCacheOverwriteKeepsPublishedValueReadableUntilReplacementCompletes()
        {
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int writes = 0;
            using var cache = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = Path.GetTempPath(), SegmentSize = 4096 },
                "filecache_concurrent_overwrite",
                GlobalMemoryManager.Instance,
                _ => new ControlledWriter(() =>
                {
                    if (Interlocked.Increment(ref writes) == 2)
                    {
                        entered.TrySetResult();
                        release.Task.GetAwaiter().GetResult();
                    }
                }));
            var original = Enumerable.Repeat((byte)1, 3000).ToArray();
            cache.Write(1, new SerializableObject(original));
            var overwrite = Task.Run(() => cache.Write(1, new SerializableObject(new byte[3000])));
            try
            {
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(cache.Exists(1));
                Assert.Equal(original, cache.ReadSync(1).ToArray());
            }
            finally
            {
                release.TrySetResult();
                await overwrite.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        [Fact]
        public void FailedFullCacheOverwritePreservesPreviousPublishedValue()
        {
            int writes = 0;
            using var cache = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = Path.GetTempPath(), SegmentSize = 4096 },
                "filecache_overwrite_failure",
                GlobalMemoryManager.Instance,
                _ => new ControlledWriter(() =>
                {
                    if (Interlocked.Increment(ref writes) == 2)
                    {
                        throw new IOException("Injected replacement failure");
                    }
                }));
            var original = Enumerable.Repeat((byte)1, 3000).ToArray();
            cache.Write(1, new SerializableObject(original));
            Assert.Throws<IOException>(() => cache.Write(1, new SerializableObject(new byte[3000])));
            Assert.True(cache.Exists(1));
            Assert.Equal(original, cache.ReadSync(1).ToArray());
        }

        [Fact]
        public void UnixCheckedOutReadBufferIsFreedWhenReturnedAfterDispose()
        {
            var flags = BindingFlags.Instance | BindingFlags.NonPublic;
            var type = typeof(FileCacheUnixDirectWriter);
            var writer = (FileCacheUnixDirectWriter)RuntimeHelpers.GetUninitializedObject(type);
            GC.SuppressFinalize(writer);
            var poolField = type.GetField("_readBuffers", flags)!;
            poolField.SetValue(writer, Activator.CreateInstance(poolField.FieldType));
            type.GetField("_disposeLock", flags)!.SetValue(writer, new object());
            type.GetField("fileDescriptor", flags)!.SetValue(writer, -1);
            var returnBuffer = type.GetMethod("ReturnReadBuffer", flags)!.CreateDelegate<Action<AlignedBuffer>>(writer);
            using var buffer = (IDisposable)new AlignedBuffer(512, 512);
            var checkedOut = (AlignedBuffer)buffer;

            writer.Dispose();
            Assert.NotEqual(IntPtr.Zero, checkedOut.Buffer);
            returnBuffer(checkedOut);
            Assert.Equal(IntPtr.Zero, checkedOut.Buffer);
            Assert.Equal(0, writer.ReadBufferSizeForTests);
        }

        [Fact]
        public void WarmedUnixReadBufferReturnDoesNotAllocateManagedMetadata()
        {
            // Exercise the real read-buffer return path without requiring a Linux file descriptor.
            var writer = (FileCacheUnixDirectWriter)RuntimeHelpers.GetUninitializedObject(typeof(FileCacheUnixDirectWriter));
            GC.SuppressFinalize(writer);
            var flags = BindingFlags.Instance | BindingFlags.NonPublic;
            var poolField = typeof(FileCacheUnixDirectWriter).GetField("_readBuffers", flags)!;
            var pool = Activator.CreateInstance(poolField.FieldType)!;
            poolField.SetValue(writer, pool);
            var returnBuffer = typeof(FileCacheUnixDirectWriter).GetMethod("ReturnReadBuffer", flags)!
                .CreateDelegate<Action<AlignedBuffer>>(writer);
            var tryRentMethod = poolField.FieldType.GetMethod("TryPop") ?? poolField.FieldType.GetMethod("TryTake");
            var tryRent = tryRentMethod!.CreateDelegate<TryRentBuffer>(pool);
            var countField = typeof(FileCacheUnixDirectWriter).GetField("_pooledReadBufferCount", flags)!;
            var markBufferCheckedOut = Expression.Lambda<Action>(Expression.Block(
                Expression.Assign(Expression.Field(Expression.Constant(writer), countField), Expression.Constant(0)),
                Expression.Empty())).Compile();
            using var buffer = (IDisposable)new AlignedBuffer(512, 512);
            var aligned = (AlignedBuffer)buffer;
            for (int i = 0; i < 128; i++)
            {
                returnBuffer(aligned);
                Assert.True(tryRent(out _));
                markBufferCheckedOut();
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 1024; i++)
            {
                returnBuffer(aligned);
                if (!tryRent(out _)) throw new InvalidOperationException("Expected pooled read buffer.");
                markBufferCheckedOut();
            }
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.Equal(0L, allocated);
        }

        private sealed class NoOpWriter : IFileCacheWriter
        {
            public void Write(long position, Memory<byte> data) { }
            public ReadOnlyMemory<byte> Read(long position, int length) => throw new NotSupportedException();
            public T Read<T>(long position, int length, IStateSerializer<T> serializer) where T : ICacheObject => throw new NotSupportedException();
            public void Flush() { }
            public void ClearTemporaryAllocations() { }
            public void Dispose() { }
        }

        private sealed class TrackingWriter : IFileCacheWriter
        {
            public bool FailWrite;
            public bool Disposed;
            public void Write(long position, Memory<byte> data)
            {
                if (FailWrite) throw new IOException("Injected fresh segment write failure");
            }
            public ReadOnlyMemory<byte> Read(long position, int length) => throw new NotSupportedException();
            public T Read<T>(long position, int length, IStateSerializer<T> serializer) where T : ICacheObject => throw new NotSupportedException();
            public void Flush() { }
            public void ClearTemporaryAllocations() { }
            public void Dispose() => Disposed = true;
        }

        private sealed class ControlledWriter : IFileCacheWriter
        {
            private readonly Dictionary<long, byte[]> _data = new Dictionary<long, byte[]>();
            private readonly Action _beforeWrite;

            public ControlledWriter(Action beforeWrite) => _beforeWrite = beforeWrite;

            public void Write(long position, Memory<byte> data)
            {
                _beforeWrite();
                _data[position] = data.ToArray();
            }

            public ReadOnlyMemory<byte> Read(long position, int length) => _data[position].AsMemory(0, length);

            public T Read<T>(long position, int length, IStateSerializer<T> serializer) where T : ICacheObject
                => serializer.Deserialize(new ReadOnlySequence<byte>(Read(position, length)), length);

            public void Flush() { }
            public void ClearTemporaryAllocations() { }
            public void Dispose() { }
        }
    }
}
