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

using Azure;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Storage.Blobs;
using FlowtideDotNet.Storage.AzureBlobs;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using System.Diagnostics.CodeAnalysis;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Tests.Reservoir
{
    public sealed class ReservoirRangeReadProviderTests
    {
        private static byte[] CreatePatternBytes(int length)
        {
            var data = new byte[length];
            for (int i = 0; i < data.Length; i++)
            {
                data[i] = (byte)((i * 31 + 17) & 0xFF);
            }
            return data;
        }

        private static async Task WriteBytesAsync(IReservoirStorageProvider provider, ulong fileId, byte[] bytes)
        {
            var pipe = new Pipe();
            await pipe.Writer.WriteAsync(bytes);
            await pipe.Writer.CompleteAsync();
            await provider.WriteDataFileAsync(fileId, 0, bytes.Length, false, pipe.Reader);
        }

        [Fact]
        public async Task MemoryFileProvider_RangeRead_ExactEmptyShortAndMissing()
        {
            using var provider = new MemoryFileProvider();
            var data = CreatePatternBytes(1024);
            await WriteBytesAsync(provider, 7, data);

            var dest = new byte[128];
            await provider.ReadDataFileRangeAsync(7, 250, dest);
            Assert.Equal(data.AsSpan(250, 128).ToArray(), dest);

            // Empty range must succeed without touching missing or existing files.
            await provider.ReadDataFileRangeAsync(7, 0, Memory<byte>.Empty);
            await provider.ReadDataFileRangeAsync(999, 0, Memory<byte>.Empty);

            await Assert.ThrowsAsync<EndOfStreamException>(() =>
                provider.ReadDataFileRangeAsync(7, 1000, new byte[64]).AsTask());

            await Assert.ThrowsAsync<FileNotFoundException>(() =>
                provider.ReadDataFileRangeAsync(999, 0, new byte[16]).AsTask());

            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
                provider.ReadDataFileRangeAsync(7, -1, new byte[4]).AsTask());
        }

        [Fact]
        public async Task LocalDiskProvider_RangeRead_ExactEmptyShortMissingAndDeleteAfterRead()
        {
            var root = Path.Combine(Path.GetTempPath(), $"ft_rangeread_{Guid.NewGuid():N}");
            var allocator = GlobalMemoryManager.Instance;
            try
            {
                using var provider = new LocalDiskProvider(root);
                await provider.InitializeAsync(new StorageProviderContext("__spill_test", "r_0000000000000001_00000000000000000000000000000001", allocator));

                var data = CreatePatternBytes(8192);
                await WriteBytesAsync(provider, 42, data);

                var dest = new byte[513];
                await provider.ReadDataFileRangeAsync(42, 1337, dest);
                Assert.Equal(data.AsSpan(1337, 513).ToArray(), dest);

                // Empty destination short-circuits without I/O even for missing files.
                await provider.ReadDataFileRangeAsync(42, 0, Memory<byte>.Empty);
                await provider.ReadDataFileRangeAsync(777, 0, Memory<byte>.Empty);

                await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
                    provider.ReadDataFileRangeAsync(42, -1, new byte[8]).AsTask());

                using (var canceledCts = new CancellationTokenSource())
                {
                    canceledCts.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                        provider.ReadDataFileRangeAsync(42, 0, new byte[8], canceledCts.Token).AsTask());
                }

                await Assert.ThrowsAsync<EndOfStreamException>(() =>
                    provider.ReadDataFileRangeAsync(42, 8100, new byte[200]).AsTask());

                await Assert.ThrowsAsync<FileNotFoundException>(() =>
                    provider.ReadDataFileRangeAsync(777, 0, new byte[16]).AsTask());

                // Deletion immediately after range read must succeed on Windows without sharing violations.
                await provider.DeleteDataFileAsync(42);
                await Assert.ThrowsAsync<FileNotFoundException>(() =>
                    provider.ReadDataFileRangeAsync(42, 0, new byte[8]).AsTask());
            }
            finally
            {
                if (Directory.Exists(root))
                {
                    Directory.Delete(root, recursive: true);
                }
            }
        }

        [Fact]
        public async Task AzureFileProvider_RangeRead_SendsRangeHeaderHandlesShortBodyEmptyAndHttpErrors()
        {
            var data = CreatePatternBytes(4096);
            var transport = new StubBlobHttpTransport(data);
            var clientOptions = new BlobClientOptions
            {
                Transport = transport,
                Retry = { MaxRetries = 0 }
            };
            var containerClient = new BlobContainerClient(
                new Uri("https://unit.blob.core.windows.net/testcontainer"),
                clientOptions);

            var options = new FlowtideAzureBlobOptions
            {
                DirectoryPath = "state-spill",
                ClientFactory = () => containerClient
            };
            var allocator = GlobalMemoryManager.Instance;
            using var provider = new AzureFileProvider(options);
            await provider.InitializeAsync(new StorageProviderContext("__spill_s", "r_0000000000000001_00000000000000000000000000000001", allocator));
            transport.ResetCounts();

            // Exact range read sends expected HTTP Range header and fills destination across chunked reads.
            var dest = new byte[300];
            await provider.ReadDataFileRangeAsync(5, 1000, dest);
            Assert.Equal(data.AsSpan(1000, 300).ToArray(), dest);
            Assert.Equal(1, transport.GetCount);
            Assert.Equal("bytes=1000-1299", transport.LastRangeHeader);

            // Empty destination makes zero HTTP calls.
            transport.ResetCounts();
            await provider.ReadDataFileRangeAsync(5, 0, Memory<byte>.Empty);
            Assert.Equal(0, transport.GetCount);

            // Truncated response body throws EndOfStreamException.
            transport.ForceTruncatedBodyLength = 50;
            await Assert.ThrowsAsync<EndOfStreamException>(() =>
                provider.ReadDataFileRangeAsync(5, 100, new byte[120]).AsTask());
            transport.ForceTruncatedBodyLength = null;

            // HTTP 416 InvalidRange maps to EndOfStreamException wrapping RequestFailedException.
            transport.ForceStatus = 416;
            var eosEx = await Assert.ThrowsAsync<EndOfStreamException>(() =>
                provider.ReadDataFileRangeAsync(5, 99999, new byte[16]).AsTask());
            Assert.IsType<RequestFailedException>(eosEx.InnerException);

            // HTTP 404 maps to FileNotFoundException (an IOException subclass) wrapping RequestFailedException.
            transport.ForceStatus = 404;
            var notFoundEx = await Assert.ThrowsAsync<FileNotFoundException>(() =>
                provider.ReadDataFileRangeAsync(5, 0, new byte[16]).AsTask());
            Assert.IsType<RequestFailedException>(notFoundEx.InnerException);

            // HTTP 500 wraps RequestFailedException in IOException.
            transport.ForceStatus = 500;
            var serverEx = await Assert.ThrowsAsync<IOException>(() =>
                provider.ReadDataFileRangeAsync(5, 0, new byte[16]).AsTask());
            Assert.IsType<RequestFailedException>(serverEx.InnerException);
            transport.ForceStatus = null;

            // Pre-canceled token surfaces OperationCanceledException without wrapping into IOException.
            using (var canceledCts = new CancellationTokenSource())
            {
                canceledCts.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    provider.ReadDataFileRangeAsync(5, 0, new byte[16], canceledCts.Token).AsTask());
            }
        }

        private sealed class StubBlobHttpTransport : HttpPipelineTransport
        {
            private readonly byte[] _blobData;

            public StubBlobHttpTransport(byte[] blobData)
            {
                _blobData = blobData;
            }

            public int GetCount { get; private set; }
            public string? LastRangeHeader { get; private set; }
            public int? ForceStatus { get; set; }
            public int? ForceTruncatedBodyLength { get; set; }

            public void ResetCounts()
            {
                GetCount = 0;
                LastRangeHeader = null;
            }

            public override Request CreateRequest() => new StubRequest();

            public override void Process(HttpMessage message) => Handle(message);

            public override ValueTask ProcessAsync(HttpMessage message)
            {
                Handle(message);
                return ValueTask.CompletedTask;
            }

            private void Handle(HttpMessage message)
            {
                var req = (StubRequest)message.Request;
                if (req.Method == RequestMethod.Head || req.Uri.Query.Contains("restype=container", StringComparison.Ordinal))
                {
                    message.Response = new StubResponse(200, Array.Empty<byte>());
                    return;
                }

                if (req.Method == RequestMethod.Get)
                {
                    GetCount++;
                    string? rangeHeader = null;
                    if (!req.Headers.TryGetValue("x-ms-range", out rangeHeader))
                    {
                        req.Headers.TryGetValue("Range", out rangeHeader);
                    }
                    LastRangeHeader = rangeHeader;

                    if (ForceStatus.HasValue)
                    {
                        message.Response = new StubResponse(ForceStatus.Value, Array.Empty<byte>());
                        return;
                    }

                    long start = 0;
                    long end = _blobData.Length - 1;
                    if (!string.IsNullOrEmpty(rangeHeader) && rangeHeader.StartsWith("bytes=", StringComparison.Ordinal))
                    {
                        var parts = rangeHeader.Substring(6).Split('-');
                        start = long.Parse(parts[0]);
                        end = long.Parse(parts[1]);
                    }

                    if (start >= _blobData.Length)
                    {
                        message.Response = new StubResponse(416, Array.Empty<byte>());
                        return;
                    }

                    long clampedEnd = Math.Min(end, _blobData.Length - 1);
                    int length = (int)(clampedEnd - start + 1);
                    if (ForceTruncatedBodyLength.HasValue && ForceTruncatedBodyLength.Value < length)
                    {
                        length = ForceTruncatedBodyLength.Value;
                    }

                    var slice = _blobData.AsSpan((int)start, length).ToArray();
                    var resp = new StubResponse(206, slice, chunkSize: 37);
                    resp.AddHeader("Content-Range", $"bytes {start}-{start + length - 1}/{_blobData.Length}");
                    resp.AddHeader("Content-Length", length.ToString());
                    resp.AddHeader("ETag", "\"0x1\"");
                    message.Response = resp;
                    return;
                }

                message.Response = new StubResponse(201, Array.Empty<byte>());
            }

            private sealed class StubRequest : Request
            {
                private readonly Dictionary<string, List<string>> _headers = new(StringComparer.OrdinalIgnoreCase);

                public override string ClientRequestId { get; set; } = Guid.NewGuid().ToString();

                protected override void AddHeader(string name, string value)
                {
                    if (!_headers.TryGetValue(name, out var list))
                    {
                        list = new List<string>();
                        _headers[name] = list;
                    }
                    list.Add(value);
                }

                protected override bool ContainsHeader(string name) => _headers.ContainsKey(name);

                protected override IEnumerable<HttpHeader> EnumerateHeaders()
                {
                    foreach (var kvp in _headers)
                    {
                        foreach (var val in kvp.Value)
                        {
                            yield return new HttpHeader(kvp.Key, val);
                        }
                    }
                }

                protected override bool RemoveHeader(string name) => _headers.Remove(name);

                protected override bool TryGetHeader(string name, [NotNullWhen(true)] out string? value)
                {
                    if (_headers.TryGetValue(name, out var list) && list.Count > 0)
                    {
                        value = string.Join(",", list);
                        return true;
                    }
                    value = null;
                    return false;
                }

                protected override bool TryGetHeaderValues(string name, [NotNullWhen(true)] out IEnumerable<string>? values)
                {
                    if (_headers.TryGetValue(name, out var list))
                    {
                        values = list;
                        return true;
                    }
                    values = null;
                    return false;
                }

                public override void Dispose()
                {
                }
            }

            private sealed class StubResponse : Response
            {
                private readonly Dictionary<string, List<string>> _headers = new(StringComparer.OrdinalIgnoreCase);
                private readonly int _status;
                private Stream? _contentStream;

                public StubResponse(int status, byte[] body, int chunkSize = int.MaxValue)
                {
                    _status = status;
                    _contentStream = chunkSize < body.Length
                        ? new ChunkedReadStream(body, chunkSize)
                        : new MemoryStream(body, writable: false);
                }

                public void AddHeader(string name, string value)
                {
                    if (!_headers.TryGetValue(name, out var list))
                    {
                        list = new List<string>();
                        _headers[name] = list;
                    }
                    list.Add(value);
                }

                public override int Status => _status;
                public override string ReasonPhrase => _status.ToString();
                public override Stream? ContentStream { get => _contentStream; set => _contentStream = value; }
                public override string ClientRequestId { get; set; } = string.Empty;

                protected override bool ContainsHeader(string name) => _headers.ContainsKey(name);

                protected override IEnumerable<HttpHeader> EnumerateHeaders()
                {
                    foreach (var kvp in _headers)
                    {
                        foreach (var val in kvp.Value)
                        {
                            yield return new HttpHeader(kvp.Key, val);
                        }
                    }
                }

                protected override bool TryGetHeader(string name, [NotNullWhen(true)] out string? value)
                {
                    if (_headers.TryGetValue(name, out var list) && list.Count > 0)
                    {
                        value = string.Join(",", list);
                        return true;
                    }
                    value = null;
                    return false;
                }

                protected override bool TryGetHeaderValues(string name, [NotNullWhen(true)] out IEnumerable<string>? values)
                {
                    if (_headers.TryGetValue(name, out var list))
                    {
                        values = list;
                        return true;
                    }
                    values = null;
                    return false;
                }

                public override void Dispose()
                {
                    _contentStream?.Dispose();
                }
            }

            private sealed class ChunkedReadStream : Stream
            {
                private readonly byte[] _data;
                private readonly int _maxChunk;
                private int _pos;

                public ChunkedReadStream(byte[] data, int maxChunk)
                {
                    _data = data;
                    _maxChunk = maxChunk;
                }

                public override bool CanRead => true;
                public override bool CanSeek => false;
                public override bool CanWrite => false;
                public override long Length => _data.Length;
                public override long Position { get => _pos; set => throw new NotSupportedException(); }

                public override void Flush()
                {
                }

                public override int Read(byte[] buffer, int offset, int count)
                {
                    return Read(buffer.AsSpan(offset, count));
                }

                public override int Read(Span<byte> buffer)
                {
                    int remaining = _data.Length - _pos;
                    if (remaining <= 0)
                    {
                        return 0;
                    }
                    int toCopy = Math.Min(Math.Min(remaining, buffer.Length), _maxChunk);
                    _data.AsSpan(_pos, toCopy).CopyTo(buffer);
                    _pos += toCopy;
                    return toCopy;
                }

                public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
                {
                    return ValueTask.FromResult(Read(buffer.Span));
                }

                public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
                {
                    return Task.FromResult(Read(buffer, offset, count));
                }

                public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
                public override void SetLength(long value) => throw new NotSupportedException();
                public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
            }
        }
    }
}
