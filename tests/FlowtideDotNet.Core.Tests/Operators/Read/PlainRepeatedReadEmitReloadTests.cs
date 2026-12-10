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

using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Operators.Read;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators.Read;

public class PlainRepeatedReadEmitReloadTests : OperatorTestBase
{
    protected override StateManagerOptions CreateStateManagerOptions() => new()
    {
        PersistentStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() })
    };

    private sealed class Source(bool repeatKey) : ColumnBatchReadBaseOperator(new ReadRelation
    {
        NamedTable = new NamedTable { Names = ["t"] },
        BaseSchema = new NamedStruct
        {
            Names = ["key", "number", "text"],
            Struct = new Struct { Types = [new AnyType(), new AnyType(), new AnyType()] }
        },
        Emit = repeatKey ? [0, 0, 1, 2] : [0, 1, 1, 2]
    }, new FunctionsRegister(), new DataflowBlockOptions())
    {
        public EventBatchWeighted? Batch { get; set; }
        public override string DisplayName => "repeated emit reload test";
        public override Task Compact() => Task.CompletedTask;
        protected override Task Checkpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string> { "t" });
        protected override ValueTask<List<int>> GetPrimaryKeyColumns() => ValueTask.FromResult(new List<int> { 0 });
        public Task RunInitial(IngressOutput<StreamEventBatch> output) => SendInitial(output);
        public Task RunFull(IngressOutput<StreamEventBatch> output) => DoFullLoad(output);

        protected override async IAsyncEnumerable<ColumnReadEvent> FullLoad(CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
        {
            await Task.CompletedTask;
            if (Batch != null)
            {
                var batch = Batch;
                Batch = null;
                yield return new ColumnReadEvent(batch, 1);
            }
        }

        protected override async IAsyncEnumerable<DeltaReadEvent> DeltaLoad(Func<Task> enter, Action exit, CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
    }

    private sealed class CapturingTarget : ITargetBlock<IStreamEvent>
    {
        public List<string> Rows { get; } = [];
        public Task Completion => Task.CompletedTask;
        public void Complete() { }
        public void Fault(Exception exception) { }

        public DataflowMessageStatus OfferMessage(DataflowMessageHeader header, IStreamEvent value, ISourceBlock<IStreamEvent>? source, bool consumeToAccept)
        {
            if (consumeToAccept && source != null)
            {
                value = source.ConsumeMessage(header, this, out var consumed)!;
                if (!consumed)
                {
                    return DataflowMessageStatus.NotAvailable;
                }
            }
            if (value is StreamMessage<StreamEventBatch> message)
            {
                var data = message.Data.Data;
                for (int i = 0; i < data.Count; i++)
                {
                    var index = i;
                    Rows.Add($"{data.Weights.Get(i)}: {string.Join("|", data.EventBatchData.Columns.Select(column => column.GetValueAt(index, default).ToString()))}");
                }
                message.Data.Return();
            }
            return DataflowMessageStatus.Accepted;
        }
    }

    private static EventBatchWeighted Batch(params (long key, long number, string text)[] rows)
    {
        var allocator = GlobalMemoryManager.Instance;
        IColumn[] columns = [Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)];
        var weights = new PrimitiveList<int>(allocator);
        var iterations = new PrimitiveList<uint>(allocator);
        foreach (var (key, number, text) in rows)
        {
            columns[0].Add(new Int64Value(key));
            columns[1].Add(new Int64Value(number));
            columns[2].Add(new StringValue(text));
            weights.Add(1);
            iterations.Add(0);
        }
        return new EventBatchWeighted(weights, iterations, new EventBatchData(columns));
    }

    private static string Row(bool repeatKey, int weight, long key, long number, string text)
        => repeatKey ? $"{weight}: {key}|{key}|{number}|{text}" : $"{weight}: {key}|{number}|{number}|{text}";

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task RepeatedReadEmitsPreserveRowsWhenAFullReloadRemovesOrReplacesKeys(bool repeatKey, bool replace)
    {
        var source = new Source(repeatKey);
        await InitializeOperator(source);
        var initialized = (IngressState<StreamEventBatch>)typeof(IngressVertex<StreamEventBatch>)
            .GetField("_ingressState", BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance)!.GetValue(source)!;
        var target = new CapturingTarget();
        using var output = new IngressOutput<StreamEventBatch>(new IngressState<StreamEventBatch>
        {
            _linkCount = 1,
            _tokenSource = new CancellationTokenSource(),
            _checkpointLock = new SemaphoreSlim(1, 1),
            _vertexHandler = initialized._vertexHandler
        }, target);
        try
        {
            source.Batch = Batch((1, 10, "a"), (2, 20, "b"));
            await source.RunInitial(output).WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(new[] { Row(repeatKey, 1, 1, 10, "a"), Row(repeatKey, 1, 2, 20, "b") }, target.Rows);
            target.Rows.Clear();

            if (replace)
            {
                source.Batch = Batch((1, 11, "c"), (2, 21, "d"));
            }
            await source.RunFull(output).WaitAsync(TimeSpan.FromSeconds(15));

            var expected = new List<string>();
            if (replace)
            {
                expected.Add(Row(repeatKey, 1, 1, 11, "c"));
                expected.Add(Row(repeatKey, 1, 2, 21, "d"));
            }
            expected.Add(Row(repeatKey, -1, 1, 10, "a"));
            expected.Add(Row(repeatKey, -1, 2, 20, "b"));
            Assert.Equal(expected, target.Rows);
        }
        finally
        {
            await source.DisposeAsync();
        }
    }
}
