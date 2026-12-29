using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using System.Buffers;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Tests;

public class TemporaryDiskProviderReadOwnershipTests
{
    [Fact]
    public async Task ABlockedDecoderDoesNotBlockAnotherPageRead()
    {
        using var fixture = new ProviderFixture();
        await fixture.Initialize("v1");
        byte[] expected = BitConverter.GetBytes(41);
        await fixture.WriteData(1, expected);
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var serializer = new GatedSerializer(entered, release);
        var decoding = Task.Run(async () => await fixture.Provider.ReadAsync(1, 0, expected.Length, 0, serializer));
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var other = await fixture.Provider.GetMemoryAsync(1, 0, expected.Length, 0).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(expected, other.ToArray());
        }
        finally
        {
            release.Set();
            var decoded = await decoding.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(41, decoded.Value);
            decoded.Return();
        }
    }

    [Fact]
    public async Task WholeMetadataReadPreservesAFileAboveThePipeThreshold()
    {
        using var fixture = new ProviderFixture();
        await fixture.Initialize("v1");
        byte[] expected = new byte[128 * 1024];
        new Random(7).NextBytes(expected);
        var input = PipeReader.Create(new ReadOnlySequence<byte>(expected));
        try
        {
            await fixture.Provider.WriteStreamsMetadataFileAsync("stream", input);
        }
        finally
        {
            await input.CompleteAsync();
        }
        var reader = await fixture.Provider.ReadStreamsMetadataFileAsync("stream").WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(reader);
        Assert.Equal(expected, await ReadAll(reader!));
    }

    [Fact]
    public async Task FailedCopyClosesItsFileAndAllowsTheSameIdToBeWritten()
    {
        using var fixture = new ProviderFixture();
        await fixture.Initialize("v1");
        using var source = new ThrowAfterFirstReadStream();
        var input = PipeReader.Create(source);
        try
        {
            await Assert.ThrowsAsync<IOException>(() => fixture.Provider.WriteDataFileAsync(1, 0, 4, false, input));
        }
        finally
        {
            await input.CompleteAsync();
        }
        Assert.Empty(await fixture.Provider.GetStoredDataFileIdsAsync());
        Assert.False(File.Exists(Path.Combine(fixture.Provider.RootDirectory, "stream", "v1", "dataFile_1.data")));
        byte[] expected = [1, 2, 3, 4];
        await fixture.WriteData(1, expected);
        Assert.Equal(expected, (await fixture.Provider.GetMemoryAsync(1, 0, expected.Length, 0)).ToArray());
    }

    [Fact]
    public async Task DeletingOneVersionPreservesMetadataAndTheOtherVersion()
    {
        using var fixture = new ProviderFixture();
        await fixture.Initialize("v1");
        byte[] metadata = [10, 11, 12];
        var input = PipeReader.Create(new ReadOnlySequence<byte>(metadata));
        try
        {
            await fixture.Provider.WriteStreamsMetadataFileAsync("stream", input);
        }
        finally
        {
            await input.CompleteAsync();
        }
        await fixture.WriteData(1, [1]);
        await fixture.Initialize("v2");
        await fixture.WriteData(1, [2]);

        await fixture.Provider.DeleteStreamVersionAsync("stream", "v1");
        var reader = await fixture.Provider.ReadStreamsMetadataFileAsync("stream");
        Assert.NotNull(reader);
        Assert.Equal(metadata, await ReadAll(reader!));
        Assert.Equal(new byte[] { 2 }, (await fixture.Provider.GetMemoryAsync(1, 0, 1, 0)).ToArray());
        Assert.False(File.Exists(Path.Combine(fixture.Provider.RootDirectory, "stream", "v1", "dataFile_1.data")));
        await fixture.Initialize("v1");
        Assert.Empty(await fixture.Provider.GetStoredDataFileIdsAsync());
    }

    private static async Task<byte[]> ReadAll(PipeReader reader)
    {
        try
        {
            using var output = new MemoryStream();
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await reader.CopyToAsync(output, deadline.Token);
            return output.ToArray();
        }
        finally
        {
            await reader.CompleteAsync();
        }
    }

    private sealed class ProviderFixture : IDisposable
    {
        private readonly string _directory = Path.GetFullPath(Path.Combine("data", "provider-ownership", Guid.NewGuid().ToString("N")));
        public TemporaryDiskProvider Provider { get; }

        public ProviderFixture() => Provider = new TemporaryDiskProvider(_directory);

        public Task Initialize(string version) => Provider.InitializeAsync(new StorageProviderContext("stream", version, GlobalMemoryManager.Instance));

        public async Task WriteData(ulong id, byte[] bytes)
        {
            var reader = PipeReader.Create(new ReadOnlySequence<byte>(bytes));
            try
            {
                await Provider.WriteDataFileAsync(id, 0, bytes.Length, false, reader);
            }
            finally
            {
                await reader.CompleteAsync();
            }
        }

        public void Dispose()
        {
            Provider.Dispose();
            if (Directory.Exists(_directory)) Directory.Delete(_directory, true);
        }
    }

    private sealed class GatedSerializer(TaskCompletionSource entered, ManualResetEventSlim release) : IStateSerializer<TestPage>
    {
        private readonly TestPageSerializer _inner = new();

        public TestPage Deserialize(ReadOnlySequence<byte> bytes, int length)
        {
            entered.TrySetResult();
            release.Wait();
            return _inner.Deserialize(bytes, length);
        }

        public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);
        public void Serialize(in IBufferWriter<byte> writer, in TestPage value) => _inner.Serialize(writer, value);
        public void Serialize(in IBufferWriter<byte> writer, in ICacheObject value) => _inner.Serialize(writer, value);
        public void ClearTemporaryAllocations() => _inner.ClearTemporaryAllocations();
        public void Dispose() => _inner.Dispose();
        public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter writer, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
        public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
    }

    private sealed class ThrowAfterFirstReadStream : Stream
    {
        private bool _returnedData;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            return ValueTask.FromResult(Read(buffer.Span));
        }

        public override int Read(Span<byte> buffer)
        {
            if (_returnedData) throw new IOException("Injected read failure after a partial copy.");
            _returnedData = true;
            new byte[] { 1, 2, 3, 4 }.CopyTo(buffer);
            return 4;
        }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));
        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
