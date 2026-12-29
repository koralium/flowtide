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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Storage.Memory;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.ColumnStore.Serialization
{
    public sealed class EventBatchBPlusTreeSerializerTests
    {
        private sealed class GatedBufferWriter : IBufferWriter<byte>
        {
            private readonly ArrayBufferWriter<byte> _inner = new();
            private readonly ManualResetEventSlim _enteredGetSpan;
            private readonly ManualResetEventSlim _releaseGetSpan;
            private int _gatedOnce;

            public GatedBufferWriter(ManualResetEventSlim enteredGetSpan, ManualResetEventSlim releaseGetSpan)
            {
                _enteredGetSpan = enteredGetSpan;
                _releaseGetSpan = releaseGetSpan;
            }

            public ReadOnlyMemory<byte> WrittenMemory => _inner.WrittenMemory;

            public void Advance(int count) => _inner.Advance(count);

            public Memory<byte> GetMemory(int sizeHint = 0) => _inner.GetMemory(sizeHint);

            public Span<byte> GetSpan(int sizeHint = 0)
            {
                if (Interlocked.Exchange(ref _gatedOnce, 1) == 0)
                {
                    _enteredGetSpan.Set();
                    Assert.True(_releaseGetSpan.Wait(TimeSpan.FromSeconds(10)), "Timed out waiting for release signal inside GetSpan.");
                }
                return _inner.GetSpan(sizeHint);
            }
        }

        [Fact]
        public void Serialize_OverlappingCallers_RunConcurrentlyWithoutSharedMonitor()
        {
            using var meter = new Meter($"eb_ser_lockfree_{Guid.NewGuid():N}");
            var streamMemory = new StreamMemoryManager($"eb_ser_lockfree_{Guid.NewGuid():N}");
            var allocator = new OperatorMemoryManager("eb_ser_lockfree", "test", meter, streamMemory);
            var sharedSerializer = new EventBatchBPlusTreeSerializer();

            var colA = Column.Create(allocator);
            var colB = Column.Create(allocator);
            bool threadsSafeToDispose = true;
            try
            {
                for (int r = 0; r < 16; r++)
                {
                    colA.Add(new Int64Value(r));
                    colB.Add(new StringValue($"row_{r}"));
                }
                var batch = new EventBatchData(new IColumn[] { colA, colB });

                using var enteredGetSpan = new ManualResetEventSlim(false);
                using var releaseGetSpan = new ManualResetEventSlim(false);
                var writer1 = new GatedBufferWriter(enteredGetSpan, releaseGetSpan);
                var writer2 = new ArrayBufferWriter<byte>();
                Exception? thread1Error = null;

                var t1 = new Thread(() =>
                {
                    try
                    {
                        sharedSerializer.Serialize(writer1, batch, 16);
                    }
                    catch (Exception ex)
                    {
                        thread1Error = ex;
                    }
                })
                {
                    IsBackground = true
                };

                Thread? t2 = null;
                try
                {
                    t1.Start();
                    Assert.True(enteredGetSpan.Wait(TimeSpan.FromSeconds(10)), "Caller 1 never entered GetSpan.");

                    // Caller 2 must complete Serialize on the shared instance while Caller 1 is paused inside Serialize.
                    Exception? thread2Error = null;
                    t2 = new Thread(() =>
                    {
                        try
                        {
                            sharedSerializer.Serialize(writer2, batch, 16);
                        }
                        catch (Exception ex)
                        {
                            thread2Error = ex;
                        }
                    })
                    {
                        IsBackground = true
                    };
                    t2.Start();
                    bool t2Completed = t2.Join(TimeSpan.FromSeconds(5));
                    releaseGetSpan.Set();
                    bool t1Exited = t1.Join(TimeSpan.FromSeconds(10));
                    bool t2Exited = t2Completed || t2.Join(TimeSpan.FromSeconds(5));
                    threadsSafeToDispose = t1Exited && t2Exited;
                    Assert.True(t1Exited, "Caller 1 did not exit after release.");
                    Assert.True(t2Completed, "Second caller blocked while first caller was inside Serialize (shared monitor detected).");
                    Assert.Null(thread1Error);
                    Assert.Null(thread2Error);
                }
                finally
                {
                    releaseGetSpan.Set();
                    if (t1.IsAlive)
                    {
                        threadsSafeToDispose &= t1.Join(TimeSpan.FromSeconds(5));
                    }
                    if (t2 != null && t2.IsAlive)
                    {
                        threadsSafeToDispose &= t2.Join(TimeSpan.FromSeconds(5));
                    }
                }

                // Both serialized payloads round-trip cleanly.
                foreach (var mem in new[] { writer1.WrittenMemory, writer2.WrittenMemory })
                {
                    var seq = new ReadOnlySequence<byte>(mem);
                    var reader = new SequenceReader<byte>(seq);
                    var deser = sharedSerializer.Deserialize(ref reader, allocator);
                    try
                    {
                        Assert.Equal(16, deser.Count);
                        Assert.Equal(15L, deser.EventBatch.Columns[0].GetValueAt(15, default).AsLong);
                        Assert.Equal("row_15", deser.EventBatch.Columns[1].GetValueAt(15, default).AsString.ToString());
                    }
                    finally
                    {
                        deser.EventBatch.Dispose();
                    }
                }
            }
            finally
            {
                if (threadsSafeToDispose)
                {
                    colA.Dispose();
                    colB.Dispose();
                }
            }

            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }

        [Fact]
        public void Serialize_ConcurrentCallersOnSharedBatchWithComplexColumnsAndLargeSchema_ProducesExactRoundTrip()
        {
            const int threadCount = 8;
            const int iterations = 16;
            const int rowsPerBatch = 16;
            const int extraScalarCols = 140; // Forces fieldNodeCount > 128 to exercise RentScratch growth.

            using var meter = new Meter($"eb_ser_conc_{Guid.NewGuid():N}");
            var streamMemory = new StreamMemoryManager($"eb_ser_conc_{Guid.NewGuid():N}");
            var allocator = new OperatorMemoryManager("eb_ser_conc", "test", meter, streamMemory);
            var sharedSerializer = new EventBatchBPlusTreeSerializer();

            var baseTimestamp = new DateTimeOffset(2026, 6, 15, 12, 30, 0, TimeSpan.FromHours(2));
            var columns = new List<IColumn>(8 + extraScalarCols);
            var intCol = Column.Create(allocator);
            var strCol = Column.Create(allocator);
            var binCol = Column.Create(allocator);
            var boolCol = Column.Create(allocator);
            var decCol = Column.Create(allocator);
            var tsCol = Column.Create(allocator);
            var listCol = Column.Create(allocator);
            var mapCol = Column.Create(allocator);
            columns.AddRange(new IColumn[] { intCol, strCol, binCol, boolCol, decCol, tsCol, listCol, mapCol });
            for (int c = 0; c < extraScalarCols; c++)
            {
                columns.Add(Column.Create(allocator));
            }

            bool allWorkersExited = true;
            try
            {
                for (int r = 0; r < rowsPerBatch; r++)
                {
                    intCol.Add(new Int64Value(1000L + r));
                    if ((r & 3) == 0)
                    {
                        strCol.Add(NullValue.Instance);
                    }
                    else
                    {
                        strCol.Add(new StringValue($"shared_row_{r}_payload"));
                    }
                    binCol.Add(new BinaryValue(new byte[] { (byte)r, (byte)(r ^ 0x5A), 0xFF }));
                    boolCol.Add(new BoolValue((r & 1) == 0));
                    decCol.Add(new DecimalValue(r + 0.75m));
                    tsCol.Add(new TimestampTzValue(baseTimestamp.AddMinutes(r)));
                    listCol.Add(new ListValue(new List<IDataValue> { new Int64Value(r), new StringValue($"el_{r}") }));
                    mapCol.Add(new MapValue(new Dictionary<IDataValue, IDataValue> { { new StringValue($"k{r}"), new Int64Value(r * 10L) } }));
                    for (int c = 0; c < extraScalarCols; c++)
                    {
                        columns[8 + c].Add(new Int64Value((c * 100L) + r));
                    }
                }

                var sharedBatch = new EventBatchData(columns.ToArray());
                var barrier = new Barrier(threadCount);
                var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
                var errors = new ConcurrentQueue<Exception>();

                try
                {
                    var threads = new Thread[threadCount];
                    for (int w = 0; w < threadCount; w++)
                    {
                        int workerId = w;
                        threads[w] = new Thread(() =>
                        {
                            try
                            {
                                for (int iter = 0; iter < iterations; iter++)
                                {
                                    var writer = new ArrayBufferWriter<byte>();
                                    barrier.SignalAndWait(cts.Token);
                                    sharedSerializer.Serialize(writer, sharedBatch, rowsPerBatch);

                                    var seq = new ReadOnlySequence<byte>(writer.WrittenMemory);
                                    var reader = new SequenceReader<byte>(seq);
                                    var deser = sharedSerializer.Deserialize(ref reader, allocator);
                                    try
                                    {
                                        Assert.Equal(rowsPerBatch, deser.Count);
                                        Assert.Equal(8 + extraScalarCols, deser.EventBatch.Columns.Count);
                                        for (int r = 0; r < rowsPerBatch; r++)
                                        {
                                            Assert.Equal(1000L + r, deser.EventBatch.Columns[0].GetValueAt(r, default).AsLong);
                                            if ((r & 3) == 0)
                                            {
                                                Assert.True(deser.EventBatch.Columns[1].GetValueAt(r, default).IsNull);
                                            }
                                            else
                                            {
                                                Assert.Equal($"shared_row_{r}_payload", deser.EventBatch.Columns[1].GetValueAt(r, default).AsString.ToString());
                                            }
                                            Assert.Equal(new byte[] { (byte)r, (byte)(r ^ 0x5A), 0xFF }, deser.EventBatch.Columns[2].GetValueAt(r, default).AsBinary.ToArray());
                                            Assert.Equal((r & 1) == 0, deser.EventBatch.Columns[3].GetValueAt(r, default).AsBool);
                                            Assert.Equal(r + 0.75m, deser.EventBatch.Columns[4].GetValueAt(r, default).AsDecimal);
                                            Assert.Equal(baseTimestamp.AddMinutes(r), deser.EventBatch.Columns[5].GetValueAt(r, default).AsTimestamp.ToDateTimeOffset());
                                            Assert.Equal(2, deser.EventBatch.Columns[6].GetValueAt(r, default).AsList.Count);
                                            Assert.Equal(1, deser.EventBatch.Columns[7].GetValueAt(r, default).AsMap.GetLength());
                                            Assert.Equal(((extraScalarCols - 1) * 100L) + r, deser.EventBatch.Columns[8 + extraScalarCols - 1].GetValueAt(r, default).AsLong);
                                        }
                                    }
                                    finally
                                    {
                                        deser.EventBatch.Dispose();
                                    }
                                }
                            }
                            catch (OperationCanceledException) when (cts.IsCancellationRequested && !errors.IsEmpty)
                            {
                                // Sibling worker already recorded the root failure.
                            }
                            catch (Exception ex)
                            {
                                errors.Enqueue(new InvalidOperationException($"Worker {workerId} failed.", ex));
                                try
                                {
                                    cts.Cancel();
                                }
                                catch (ObjectDisposedException)
                                {
                                }
                            }
                            finally
                            {
                                try
                                {
                                    barrier.RemoveParticipant();
                                }
                                catch (ObjectDisposedException)
                                {
                                }
                            }
                        })
                        {
                            IsBackground = true
                        };
                    }

                    for (int w = 0; w < threadCount; w++) threads[w].Start();
                    for (int w = 0; w < threadCount; w++)
                    {
                        bool joined = threads[w].Join(TimeSpan.FromSeconds(25));
                        allWorkersExited &= joined;
                    }
                    Assert.True(allWorkersExited, "One or more serializer workers did not finish.");
                    if (!errors.IsEmpty)
                    {
                        throw new AggregateException(errors);
                    }
                }
                finally
                {
                    if (allWorkersExited)
                    {
                        barrier.Dispose();
                        cts.Dispose();
                    }
                }
            }
            finally
            {
                if (allWorkersExited)
                {
                    for (int i = 0; i < columns.Count; i++)
                    {
                        columns[i].Dispose();
                    }
                }
            }

            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }

        [Fact]
        public void Serialize_ConcurrentCallersOnDistinctPerWorkerBatches_ProducesExactRoundTrip()
        {
            const int threadCount = 8;
            const int iterations = 20;
            const int rowsPerBatch = 16;

            using var meter = new Meter($"eb_ser_distinct_{Guid.NewGuid():N}");
            var streamMemory = new StreamMemoryManager($"eb_ser_distinct_{Guid.NewGuid():N}");
            var allocator = new OperatorMemoryManager("eb_ser_distinct", "test", meter, streamMemory);
            var sharedSerializer = new EventBatchBPlusTreeSerializer();

            var barrier = new Barrier(threadCount);
            var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            var errors = new ConcurrentQueue<Exception>();
            bool allWorkersExited = true;

            try
            {
                var threads = new Thread[threadCount];
                for (int w = 0; w < threadCount; w++)
                {
                    int workerId = w;
                    threads[w] = new Thread(() =>
                    {
                        try
                        {
                            for (int iter = 0; iter < iterations; iter++)
                            {
                                var colKey = Column.Create(allocator);
                                var colVal = Column.Create(allocator);
                                var colList = Column.Create(allocator);
                                try
                                {
                                    long baseKey = (workerId * 1_000_000L) + (iter * 1_000L);
                                    for (int r = 0; r < rowsPerBatch; r++)
                                    {
                                        colKey.Add(new Int64Value(baseKey + r));
                                        colVal.Add(new StringValue($"w{workerId}_i{iter}_r{r}"));
                                        colList.Add(new ListValue(new List<IDataValue> { new Int64Value(baseKey + r) }));
                                    }
                                    var batch = new EventBatchData(new IColumn[] { colKey, colVal, colList });
                                    var writer = new ArrayBufferWriter<byte>();
                                    barrier.SignalAndWait(cts.Token);
                                    sharedSerializer.Serialize(writer, batch, rowsPerBatch);

                                    var seq = new ReadOnlySequence<byte>(writer.WrittenMemory);
                                    var reader = new SequenceReader<byte>(seq);
                                    var deser = sharedSerializer.Deserialize(ref reader, allocator);
                                    try
                                    {
                                        Assert.Equal(rowsPerBatch, deser.Count);
                                        for (int r = 0; r < rowsPerBatch; r++)
                                        {
                                            Assert.Equal(baseKey + r, deser.EventBatch.Columns[0].GetValueAt(r, default).AsLong);
                                            Assert.Equal($"w{workerId}_i{iter}_r{r}", deser.EventBatch.Columns[1].GetValueAt(r, default).AsString.ToString());
                                            Assert.Equal(baseKey + r, deser.EventBatch.Columns[2].GetValueAt(r, default).AsList.GetAt(0).AsLong);
                                        }
                                    }
                                    finally
                                    {
                                        deser.EventBatch.Dispose();
                                    }
                                }
                                finally
                                {
                                    colKey.Dispose();
                                    colVal.Dispose();
                                    colList.Dispose();
                                }
                            }
                        }
                        catch (OperationCanceledException) when (cts.IsCancellationRequested && !errors.IsEmpty)
                        {
                        }
                        catch (Exception ex)
                        {
                            errors.Enqueue(new InvalidOperationException($"Distinct worker {workerId} failed.", ex));
                            try
                            {
                                cts.Cancel();
                            }
                            catch (ObjectDisposedException)
                            {
                            }
                        }
                        finally
                        {
                            try
                            {
                                barrier.RemoveParticipant();
                            }
                            catch (ObjectDisposedException)
                            {
                            }
                        }
                    })
                    {
                        IsBackground = true
                    };
                }

                for (int w = 0; w < threadCount; w++) threads[w].Start();
                for (int w = 0; w < threadCount; w++)
                {
                    bool joined = threads[w].Join(TimeSpan.FromSeconds(25));
                    allWorkersExited &= joined;
                }
                Assert.True(allWorkersExited, "One or more distinct-batch serializer workers did not finish.");
                if (!errors.IsEmpty)
                {
                    throw new AggregateException(errors);
                }
            }
            finally
            {
                if (allWorkersExited)
                {
                    barrier.Dispose();
                    cts.Dispose();
                }
            }
            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }
    }
}
