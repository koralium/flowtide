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

// A plain read sending a column twice takes rows back
public class PlainRepeatedEmitDeleteTests : OperatorTestBase
{
    protected override StateManagerOptions CreateStateManagerOptions() => new()
    {
        PersistentStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() })
    };

    private sealed class Source(List<int> emit) : ColumnBatchReadBaseOperator(new ReadRelation
    {
        NamedTable = new NamedTable { Names = ["t"] },
        BaseSchema = new NamedStruct
        {
            Names = ["key", "number", "text"],
            Struct = new Struct { Types = [new AnyType(), new AnyType(), new AnyType()] }
        },
        Emit = emit
    }, new FunctionsRegister(), new DataflowBlockOptions())
    {
        public EventBatchWeighted? Load { get; set; }
        public EventBatchWeighted? Delta { get; set; }
        public override string DisplayName => "repeated emit delete test";
        public override Task Compact() => Task.CompletedTask;
        protected override Task Checkpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string> { "t" });
        protected override ValueTask<List<int>> GetPrimaryKeyColumns() => ValueTask.FromResult(new List<int> { 0 });
        public Task RunDelta(IngressOutput<StreamEventBatch> output) => DoDeltaLoad(output);
        public Task RunFull(IngressOutput<StreamEventBatch> output) => DoFullLoad(output);

        protected override async IAsyncEnumerable<ColumnReadEvent> FullLoad(CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
        {
            await Task.CompletedTask;
            if (Load != null)
            {
                var batch = Load;
                Load = null;
                yield return new ColumnReadEvent(batch, 1);
            }
        }

        protected override async IAsyncEnumerable<DeltaReadEvent> DeltaLoad(Func<Task> enter, Action exit, CancellationToken cancellationToken, [EnumeratorCancellation] CancellationToken enumeratorCancellationToken = default)
        {
            await Task.CompletedTask;
            if (Delta != null)
            {
                var batch = Delta;
                Delta = null;
                yield return new DeltaReadEvent(batch, null);
            }
        }
    }

    // Keeps every row of every batch as text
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
                    Rows.Add($"{data.Weights.Get(i)}: " + string.Join("|", data.EventBatchData.Columns.Select(column => column.GetValueAt(i, default).ToString())));
                }
                message.Data.Return();
            }
            return DataflowMessageStatus.Accepted;
        }

        public List<string> Take()
        {
            var rows = Rows.OrderBy(x => x).ToList();
            Rows.Clear();
            return rows;
        }
    }

    private static EventBatchWeighted Batch(int weight, params (long key, long number, string text)[] rows)
    {
        var allocator = GlobalMemoryManager.Instance;
        var key = Column.Create(allocator);
        var number = Column.Create(allocator);
        var text = Column.Create(allocator);
        var weights = new PrimitiveList<int>(allocator);
        var iterations = new PrimitiveList<uint>(allocator);
        foreach (var row in rows)
        {
            key.Add(new Int64Value(row.key));
            number.Add(new Int64Value(row.number));
            text.Add(new StringValue(row.text));
            weights.Add(weight);
            iterations.Add(0);
        }
        return new EventBatchWeighted(weights, iterations, new EventBatchData([key, number, text]));
    }

    private static string Line(List<int> emit, int weight, (long key, long number, string text) row)
    {
        var values = new[] { row.key.ToString(), row.number.ToString(), row.text };
        return $"{weight}: " + string.Join("|", emit.Select(x => values[x]));
    }

    private static List<string> Lines(List<int> emit, int weight, params (long key, long number, string text)[] rows)
    {
        return rows.Select(x => Line(emit, weight, x)).OrderBy(x => x).ToList();
    }

    public static TheoryData<int[]> Emits => new()
    {
        new[] { 0, 1, 1, 2 },
        new[] { 0, 0, 1, 2 },
        new[] { 0, 1, 2, 1 },
    };

    [Theory]
    [MemberData(nameof(Emits))]
    public async Task SeveralRowsAreTakenBackWithTheirOwnValuesAtEveryPosition(int[] emitArray)
    {
        var emit = emitArray.ToList();
        var source = new Source(emit);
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
        var initialSent = (IObjectState<bool>)typeof(ColumnBatchReadBaseOperator)
            .GetField("_initialSent", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(source)!;
        try
        {
            (long, long, string) a = (1, 10, "a"), b = (2, 20, "b"), a2 = (1, 11, "a2"), b2 = (2, 21, "b2");

            // A first full load
            source.Load = Batch(1, a, b);
            await source.RunFull(output).WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(Lines(emit, 1, a, b), target.Take());
            initialSent.Value = true;

            // A full load that changes both rows
            source.Load = Batch(1, a2, b2);
            await source.RunFull(output).WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(Lines(emit, 1, a2, b2).Concat(Lines(emit, -1, a, b)).OrderBy(x => x).ToList(), target.Take());

            // A full load that no longer has them
            await source.RunFull(output).WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(Lines(emit, -1, a2, b2), target.Take());

            // A delta that adds both and takes both back
            source.Delta = Batch(1, a, b);
            await source.RunDelta(output).WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(Lines(emit, 1, a, b), target.Take());
            source.Delta = Batch(-1, a, b);
            await source.RunDelta(output).WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(Lines(emit, -1, a, b), target.Take());
        }
        finally
        {
            await source.DisposeAsync();
        }
    }
}
