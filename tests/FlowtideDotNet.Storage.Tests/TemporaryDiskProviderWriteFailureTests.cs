using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using System.Buffers;
using System.IO.Pipelines;
using System.Reflection;

namespace FlowtideDotNet.Storage.Tests;

public class TemporaryDiskProviderWriteFailureTests
{
    [Fact]
    public async Task AWriteQueuedBeforeDisposeDoesNotPublishAfterDispose()
    {
        using var fixture = new Fixture();
        var firstInput = new Pipe();
        var secondInput = PipeReader.Create(new ReadOnlySequence<byte>(new byte[] { 2 }));
        var firstWrite = fixture.Provider.WriteDataFileAsync(1, 0, 1, false, firstInput.Reader);
        var queuedWrite = fixture.Provider.WriteDataFileAsync(2, 0, 1, false, secondInput);
        try
        {
            Assert.False(firstWrite.IsCompleted);
            Assert.False(queuedWrite.IsCompleted);
            fixture.Provider.Dispose();
            await firstInput.Writer.WriteAsync(new byte[] { 1 });
            await firstInput.Writer.CompleteAsync();

            await Assert.ThrowsAsync<ObjectDisposedException>(() => firstWrite.WaitAsync(TimeSpan.FromSeconds(5)));
            _ = await Record.ExceptionAsync(() => queuedWrite.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Empty(await fixture.Provider.GetStoredDataFileIdsAsync());
        }
        finally
        {
            await firstInput.Writer.CompleteAsync();
            _ = await Record.ExceptionAsync(() => firstWrite.WaitAsync(TimeSpan.FromSeconds(5)));
            _ = await Record.ExceptionAsync(() => queuedWrite.WaitAsync(TimeSpan.FromSeconds(5)));
            await firstInput.Reader.CompleteAsync();
            await secondInput.CompleteAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeletingAFileBeingWrittenDoesNotLeaveItPublished(bool deleteVersion)
    {
        using var fixture = new Fixture();
        var input = new Pipe();
        var write = fixture.Provider.WriteDataFileAsync(1, 0, 1, false, input.Reader);
        Task? deletion = null;
        try
        {
            Assert.False(write.IsCompleted);
            deletion = deleteVersion
                ? fixture.Provider.DeleteStreamVersionAsync("stream", "version")
                : fixture.Provider.DeleteDataFileAsync(1);
            await input.Writer.WriteAsync(new byte[] { 1 });
            await input.Writer.CompleteAsync();

            _ = await Record.ExceptionAsync(() => write.WaitAsync(TimeSpan.FromSeconds(5)));
            await deletion.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Empty(await fixture.Provider.GetStoredDataFileIdsAsync());
        }
        finally
        {
            await input.Writer.CompleteAsync();
            _ = await Record.ExceptionAsync(() => write.WaitAsync(TimeSpan.FromSeconds(5)));
            if (deletion != null)
            {
                _ = await Record.ExceptionAsync(() => deletion.WaitAsync(TimeSpan.FromSeconds(5)));
            }
            await input.Reader.CompleteAsync();
        }
    }

    [Fact]
    public async Task AFailedDiskWritePreservesThePreviousMetadata()
    {
        using var fixture = new Fixture();
        byte[] previous = [1, 2, 3, 4];
        var originalInput = PipeReader.Create(new ReadOnlySequence<byte>(previous));
        try
        {
            await fixture.Provider.WriteStreamsMetadataFileAsync("stream", originalInput);
        }
        finally
        {
            await originalInput.CompleteAsync();
        }

        var files = (Dictionary<string, FileStream>)typeof(TemporaryDiskProvider)
            .GetField("_openFiles", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(fixture.Provider)!;
        string metadataPath = files.Keys.Single();
        long number = (long)typeof(TemporaryDiskProvider)
            .GetField("_fileNumber", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(fixture.Provider)!;
        // A folder in the replacement's place: its write cannot start
        Directory.CreateDirectory($"{metadataPath}.{number + 1}");

        byte[] replacementBytes = [9, 8, 7, 6];
        var replacement = PipeReader.Create(new ReadOnlySequence<byte>(replacementBytes));
        Exception? failure;
        try
        {
            failure = await Record.ExceptionAsync(() => fixture.Provider.WriteStreamsMetadataFileAsync("stream", replacement));
            Assert.True(failure is IOException or UnauthorizedAccessException, failure?.ToString() ?? "The replacement was written.");
        }
        finally
        {
            await replacement.CompleteAsync();
        }

        var reader = await fixture.Provider.ReadStreamsMetadataFileAsync("stream");
        Assert.NotNull(reader);
        try
        {
            using var output = new MemoryStream();
            await reader!.CopyToAsync(output);
            Assert.Equal(previous, output.ToArray());
        }
        finally
        {
            await reader!.CompleteAsync();
        }
    }

    private sealed class Fixture : IDisposable
    {
        public string DirectoryPath { get; } = Path.GetFullPath(Path.Combine("data", "provider-write-failure", Guid.NewGuid().ToString("N")));
        public TemporaryDiskProvider Provider { get; }

        public Fixture()
        {
            Provider = new TemporaryDiskProvider(DirectoryPath);
            Provider.InitializeAsync(new StorageProviderContext("stream", "version", GlobalMemoryManager.Instance)).GetAwaiter().GetResult();
        }

        public void Dispose()
        {
            Provider.Dispose();
            if (Directory.Exists(DirectoryPath)) Directory.Delete(DirectoryPath, true);
        }
    }
}
