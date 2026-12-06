using Authzed.Api.V1;
using Authzed.Internal;
using FlowtideDotNet.AcceptanceTests.Internal;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.Optimizer;
using Google.Protobuf;
using Grpc.Core;
using System.Collections.Concurrent;

namespace FlowtideDotNet.Connector.SpiceDB.Tests;

public class SharedReadCursorTests
{
    [Fact]
    public async Task EachResourceTypeStartsWithoutAnotherTypesCursor()
    {
        var channel = new CapturingChannel();
        await using var stream = new CapturingStream(nameof(EachResourceTypeStartsWithoutAnotherTypesCursor), channel);
        // No type in the filter: one source reads every type
        await stream.StartStream(@"
            CREATE TABLE spicedb (subject_id, subject_type, relation, resource_id, resource_type);
            INSERT INTO outdata
            SELECT resource_id FROM spicedb WHERE relation = 'reader';");
        await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(20));

        var firstRequests = channel.Invoker.ReadRequests
            .GroupBy(request => request.RelationshipFilter.ResourceType)
            .Select(group => group.First()).ToList();
        Assert.Equal(new[] { "document", "folder", "user" }, firstRequests.Select(x => x.RelationshipFilter.ResourceType).OrderBy(x => x));
        Assert.All(firstRequests, request => Assert.Null(request.OptionalCursor));
    }

    private sealed class CapturingStream(string name, ChannelBase channel) : FlowtideTestStream(name)
    {
        protected override void AddReadResolvers(IConnectorManager factory)
        {
            factory.AddSpiceDbSource("spicedb", new SpiceDbSourceOptions() { Channel = channel });
        }
    }

    private sealed class CapturingChannel() : ChannelBase("fake-spicedb")
    {
        public CapturingInvoker Invoker { get; } = new();
        public override CallInvoker CreateCallInvoker() => Invoker;
    }

    private sealed class CapturingInvoker : CallInvoker
    {
        public ConcurrentQueue<ReadRelationshipsRequest> ReadRequests { get; } = new();

        public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request)
        {
            if (request is ReadRelationshipsRequest read)
            {
                ReadRequests.Enqueue(read.Clone());
                var resourceType = read.RelationshipFilter.ResourceType;
                var token = Convert.ToBase64String(new DecodedZedToken()
                {
                    V1 = new DecodedZedToken.Types.V1ZedToken() { Revision = "1" }
                }.ToByteArray());
                // Every type fills a batch and leaves a cursor behind
                var rows = Enumerable.Range(0, read.OptionalCursor == null ? 100 : 0)
                    .Select(index => (TResponse)(object)new ReadRelationshipsResponse()
                    {
                        ReadAt = new ZedToken() { Token = token },
                        AfterResultCursor = new Cursor() { Token = resourceType + ":" + index },
                        Relationship = new Relationship()
                        {
                            Resource = new ObjectReference() { ObjectType = resourceType, ObjectId = index.ToString() },
                            Relation = "reader",
                            Subject = new SubjectReference()
                            {
                                Object = new ObjectReference() { ObjectType = "user", ObjectId = "one" }
                            }
                        }
                    });
                return Wrap(new SequenceReader<TResponse>(rows.GetEnumerator()));
            }
            if (request is WatchRequest)
            {
                return Wrap(new WaitingReader<TResponse>());
            }
            throw new NotSupportedException(method.FullName);
        }

        private static AsyncServerStreamingCall<T> Wrap<T>(IAsyncStreamReader<T> reader) =>
            new(reader, Task.FromResult(new Metadata()), () => Status.DefaultSuccess, () => new Metadata(), () => { });

        public override TResponse BlockingUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method,
            string? host, CallOptions options, TRequest request) => throw new NotSupportedException();
        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method,
            string? host, CallOptions options, TRequest request)
        {
            if (request is ReadSchemaRequest)
            {
                var schema = (TResponse)(object)new ReadSchemaResponse()
                {
                    SchemaText = "definition user {}\ndefinition document {\n  relation reader: user\n}\ndefinition folder {\n  relation reader: user\n}"
                };
                return new AsyncUnaryCall<TResponse>(Task.FromResult(schema), Task.FromResult(new Metadata()), () => Status.DefaultSuccess, () => new Metadata(), () => { });
            }
            throw new NotSupportedException(method.FullName);
        }
        public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options) => throw new NotSupportedException();
        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options) => throw new NotSupportedException();
    }

    private sealed class SequenceReader<T>(IEnumerator<T> rows) : IAsyncStreamReader<T>
    {
        public T Current => rows.Current;
        public Task<bool> MoveNext(CancellationToken cancellationToken) => Task.FromResult(rows.MoveNext());
    }

    private sealed class WaitingReader<T> : IAsyncStreamReader<T>
    {
        public T Current => throw new InvalidOperationException();
        public async Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            await Task.Delay(10, cancellationToken);
            return false;
        }
    }
}
