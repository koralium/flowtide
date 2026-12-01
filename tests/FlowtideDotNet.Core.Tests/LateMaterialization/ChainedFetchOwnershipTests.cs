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

using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class ChainedFetchOwnershipTests
{
    private sealed class CountingMemoryManager : IOperatorMemoryManager
    {
        private readonly RowHeapTests.CountingAllocator _inner = new();
        public long OutstandingBytes => _inner.OutstandingBytes;
        public long BytesFreedByFinalizers => _inner.BytesFreedByFinalizers;
        public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
        public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
        public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);
    }

    private static ReadRelation Relation(string name, RowStoreDefinition definition)
    {
        return new ReadRelation
        {
            NamedTable = new NamedTable { Names = [name] },
            BaseSchema = new NamedStruct { Names = ["key", "payload"] },
            RowStore = definition
        };
    }

    // Both levels come back out of order
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChainedFetchFreesItsMiddleColumnAndOffsets(bool sendMiddle)
    {
        using var stream = await RowHeapTests.Open();
        var allocator = GlobalMemoryManager.Instance;
        var innerDefinition = new RowStoreDefinition { Name = "inner", StoredColumns = [1] };
        var outerDefinition = new RowStoreDefinition { Name = "outer", StoredColumns = [1] };
        using var inner = await RowStoreHost.CreateAsync(stream.Client, "innerkeys", "innerrows", RowStoreHost.ReadLayout(innerDefinition, 2, [0], [0, 1])!, new RowStoreOptions { Mode = RowStoreMode.Keyed }, allocator);
        using var outer = await RowStoreHost.CreateAsync(stream.Client, "outerkeys", "outerrows", RowStoreHost.ReadLayout(outerDefinition, 2, [0], [0, 1])!, new RowStoreOptions { Mode = RowStoreMode.Keyed }, allocator);

        using var innerRows = new EventBatchData(new IColumn[] { Column.Create(allocator), Column.Create(allocator) });
        for (int i = 0; i < 3; i++)
        {
            innerRows.Columns[0].Add(new Int64Value(i));
            innerRows.Columns[1].Add(new StringValue("text " + i));
        }
        using var innerWeights = new PrimitiveList<int>(allocator) { 1, 1, 1 };
        using var innerApplied = await inner.ApplyAsync(innerRows, innerWeights, null);

        // Outer rows keep the inner references in reverse, one is null
        using var outerRows = new EventBatchData(new IColumn[] { Column.Create(allocator), Column.Create(allocator) });
        for (int i = 0; i < 3; i++)
        {
            outerRows.Columns[0].Add(new Int64Value(i));
            outerRows.Columns[1].Add(new RowRefValue((ulong)innerApplied.InsertReferences.GetValueAt(2 - i, default).AsLong));
        }
        outerRows.Columns[0].Add(new Int64Value(3));
        outerRows.Columns[1].Add(NullValue.Instance);
        using var outerWeights = new PrimitiveList<int>(allocator) { 1, 1, 1, 1 };
        using var outerApplied = await outer.ApplyAsync(outerRows, outerWeights, null);

        var innerHandle = new RowStoreHandle("inner") { HasHost = true };
        innerHandle.Open(inner);
        var outerHandle = new RowStoreHandle("outer") { HasHost = true };
        outerHandle.Open(outer);
        var fetch = new FetchRequiredColumnsOperator(new FetchRequiredColumnsRelation
        {
            Input = Relation("t", outerDefinition),
            Fetches =
            [
                new RowStoreFetch { StoreName = "outer", ReferenceColumn = 1, Columns = [0] },
                new RowStoreFetch { StoreName = "inner", ReferenceColumn = 2, Columns = [0] }
            ],
            Emit = sendMiddle ? [0, 2, 3] : [0, 3]
        }, [outerHandle, innerHandle], new ExecutionDataflowBlockOptions { MaxDegreeOfParallelism = 1 });
        var memory = new CountingMemoryManager();
        using var metrics = new StreamMetrics("chained-ownership");
        fetch.Setup("chained-ownership", "fetch");
        fetch.CreateBlock();
        fetch.LinkTo(new BufferBlock<FlowtideDotNet.Base.IStreamEvent>());
        fetch.Link();
        var handler = new VertexHandler("chained-ownership", "fetch", (_, _) => { }, (_, _, _) => Task.CompletedTask,
            metrics.GetOrCreateVertexMeter("fetch", () => "fetch"), stream.Client, NullLoggerFactory.Instance, memory, (_, _) => Task.CompletedTask);
        await fetch.Initialize("fetch", 0, 0, handler, null);

        // Outer references in descending order, so the outer read reorders too
        var columns = new IColumn[] { Column.Create(allocator), Column.Create(allocator) };
        for (int i = 3; i >= 0; i--)
        {
            columns[0].Add(new Int64Value(i));
            columns[1].Add(new RowRefValue((ulong)outerApplied.InsertReferences.GetValueAt(i, default).AsLong));
        }
        var input = new StreamEventBatch(new EventBatchWeighted(new PrimitiveList<int>(allocator) { 1, 1, 1, 1 },
            new PrimitiveList<uint>(allocator) { 0, 0, 0, 0 }, new EventBatchData(columns)));
        input.Rent(1);
        var texts = new List<string>();
        try
        {
            await foreach (var output in fetch.OnRecieve(input, 0))
            {
                output.Rent(1);
                var text = output.Data.EventBatchData.Columns[sendMiddle ? 2 : 1];
                for (int i = 0; i < output.Data.Count; i++)
                {
                    var value = text.GetValueAt(i, default);
                    texts.Add(value.IsNull ? "null" : value.AsString.ToString());
                }
                output.Return();
            }
        }
        finally
        {
            input.Return();
            await fetch.DisposeAsync();
        }
        // Row 3 has a null inner reference
        Assert.Equal(["null", "text 0", "text 1", "text 2"], texts);
        Assert.Equal(0, memory.OutstandingBytes + memory.BytesFreedByFinalizers);
    }

    // The outer read completes, the inner read then fails
    [Fact]
    public async Task AChainedFetchFreesTheFirstReadWhenTheSecondFails()
    {
        using var stream = await RowHeapTests.Open();
        var allocator = GlobalMemoryManager.Instance;
        bool armed = false;
        var innerDefinition = new RowStoreDefinition { Name = "inner", StoredColumns = [1] };
        var outerDefinition = new RowStoreDefinition { Name = "outer", StoredColumns = [1] };
        var innerOptions = new RowStoreOptions
        {
            Mode = RowStoreMode.Keyed,
            Heap = new RowHeapOptions { PagesResolvedHookForTests = () => { if (armed) throw new InvalidOperationException("inner read failed"); } }
        };
        using var inner = await RowStoreHost.CreateAsync(stream.Client, "innerkeys", "innerrows", RowStoreHost.ReadLayout(innerDefinition, 2, [0], [0, 1])!, innerOptions, allocator);
        using var outer = await RowStoreHost.CreateAsync(stream.Client, "outerkeys", "outerrows", RowStoreHost.ReadLayout(outerDefinition, 2, [0], [0, 1])!, new RowStoreOptions { Mode = RowStoreMode.Keyed }, allocator);

        using var innerRows = new EventBatchData(new IColumn[] { Column.Create(allocator), Column.Create(allocator) });
        for (int i = 0; i < 3; i++)
        {
            innerRows.Columns[0].Add(new Int64Value(i));
            innerRows.Columns[1].Add(new StringValue("text " + i));
        }
        using var innerWeights = new PrimitiveList<int>(allocator) { 1, 1, 1 };
        using var innerApplied = await inner.ApplyAsync(innerRows, innerWeights, null);

        using var outerRows = new EventBatchData(new IColumn[] { Column.Create(allocator), Column.Create(allocator) });
        for (int i = 0; i < 3; i++)
        {
            outerRows.Columns[0].Add(new Int64Value(i));
            outerRows.Columns[1].Add(new RowRefValue((ulong)innerApplied.InsertReferences.GetValueAt(2 - i, default).AsLong));
        }
        using var outerWeights = new PrimitiveList<int>(allocator) { 1, 1, 1 };
        using var outerApplied = await outer.ApplyAsync(outerRows, outerWeights, null);

        var innerHandle = new RowStoreHandle("inner") { HasHost = true };
        innerHandle.Open(inner);
        var outerHandle = new RowStoreHandle("outer") { HasHost = true };
        outerHandle.Open(outer);
        var fetch = new FetchRequiredColumnsOperator(new FetchRequiredColumnsRelation
        {
            Input = Relation("t", outerDefinition),
            Fetches =
            [
                new RowStoreFetch { StoreName = "outer", ReferenceColumn = 1, Columns = [0] },
                new RowStoreFetch { StoreName = "inner", ReferenceColumn = 2, Columns = [0] }
            ],
            Emit = [0, 2, 3]
        }, [outerHandle, innerHandle], new ExecutionDataflowBlockOptions { MaxDegreeOfParallelism = 1 });
        var memory = new CountingMemoryManager();
        using var metrics = new StreamMetrics("chained-failure");
        fetch.Setup("chained-failure", "fetch");
        fetch.CreateBlock();
        fetch.LinkTo(new BufferBlock<FlowtideDotNet.Base.IStreamEvent>());
        fetch.Link();
        var handler = new VertexHandler("chained-failure", "fetch", (_, _) => { }, (_, _, _) => Task.CompletedTask,
            metrics.GetOrCreateVertexMeter("fetch", () => "fetch"), stream.Client, NullLoggerFactory.Instance, memory, (_, _) => Task.CompletedTask);
        await fetch.Initialize("fetch", 0, 0, handler, null);

        // Outer references in descending order, so the outer read has offsets
        var columns = new IColumn[] { Column.Create(allocator), Column.Create(allocator) };
        for (int i = 2; i >= 0; i--)
        {
            columns[0].Add(new Int64Value(i));
            columns[1].Add(new RowRefValue((ulong)outerApplied.InsertReferences.GetValueAt(i, default).AsLong));
        }
        var input = new StreamEventBatch(new EventBatchWeighted(new PrimitiveList<int>(allocator) { 1, 1, 1 },
            new PrimitiveList<uint>(allocator) { 0, 0, 0 }, new EventBatchData(columns)));
        input.Rent(1);
        armed = true;
        int sent = 0;
        try
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await foreach (var output in fetch.OnRecieve(input, 0))
                {
                    sent++;
                    output.Return();
                }
            });
            Assert.Equal("inner read failed", error.Message);
        }
        finally
        {
            armed = false;
            input.Return();
            await fetch.DisposeAsync();
        }
        Assert.Equal(0, sent);
        Assert.Equal(0, memory.OutstandingBytes + memory.BytesFreedByFinalizers);
    }
}
