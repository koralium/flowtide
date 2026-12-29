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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillStoreRemoteReadTests
    {
        private sealed class TestSequencePipeReader : PipeReader, IFileWithSequence
        {
            private readonly ReadOnlyMemory<byte> _memory;
            private ReadOnlySequence<byte> _lastReturned;
            private int _offset;
            private bool _completed;

            public TestSequencePipeReader(ReadOnlyMemory<byte> memory) => _memory = memory;
            public ReadOnlySequence<byte> WrittenData => new ReadOnlySequence<byte>(_memory);
            public override void AdvanceTo(SequencePosition consumed) => AdvanceTo(consumed, consumed);
            public override void AdvanceTo(SequencePosition consumed, SequencePosition examined)
            {
                if (_completed) return;
                _offset = Math.Min(_memory.Length, _offset + (int)_lastReturned.Slice(0, consumed).Length);
            }
            public override void CancelPendingRead() { }
            public override void Complete(Exception? exception = null) { _completed = true; _lastReturned = ReadOnlySequence<byte>.Empty; }
            public override ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
            {
                cancellationToken.ThrowIfCancellationRequested();
                TryRead(out var result);
                return ValueTask.FromResult(result);
            }
            public override bool TryRead(out ReadResult result)
            {
                if (_completed || _offset >= _memory.Length)
                {
                    _lastReturned = ReadOnlySequence<byte>.Empty;
                    result = new ReadResult(ReadOnlySequence<byte>.Empty, isCanceled: false, isCompleted: true);
                    return true;
                }
                _lastReturned = new ReadOnlySequence<byte>(_memory.Slice(_offset));
                result = new ReadResult(_lastReturned, isCanceled: false, isCompleted: true);
                return true;
            }
        }

        private sealed class TrackingDisposableMemoryProvider : MemoryFileProvider, IDisposable
        {
            public int DisposeCount { get; private set; }
            public new void Dispose()
            {
                DisposeCount++;
                base.Dispose();
            }
        }

        private sealed class RecordingRangeMemoryProvider : MemoryFileProvider, IReservoirStorageProvider
        {
            private readonly ConcurrentQueue<(ulong FileId, long Offset, int Length)> _rangeReads = new();
            public Func<ulong, long, int, CancellationToken, ValueTask>? OnRangeReadAsync { get; set; }
            public Action<ulong, long, int>? OnSyncRangeReadPrefix { get; set; }
            public Action? OnSyncInitializePrefix { get; set; }
            public bool YieldOnRangeRead { get; set; }
            public bool IgnoreCancellationOnCopy { get; set; }
            public int RangeReadCount => _rangeReads.Count;
            public (ulong FileId, long Offset, int Length)[] SnapshotSortedRangeReads()
                => _rangeReads.OrderBy(static r => r.FileId).ThenBy(static r => r.Offset).ToArray();
            public void ClearRangeReads() { while (_rangeReads.TryDequeue(out _)) { } }

            public new Task InitializeAsync(StorageProviderContext providerContext, CancellationToken cancellationToken = default)
            {
                OnSyncInitializePrefix?.Invoke();
                return base.InitializeAsync(providerContext, cancellationToken);
            }

            public override async ValueTask ReadDataFileRangeAsync(
                ulong fileId,
                long offset,
                Memory<byte> destination,
                CancellationToken cancellationToken = default)
            {
                OnSyncRangeReadPrefix?.Invoke(fileId, offset, destination.Length);
                if (YieldOnRangeRead)
                {
                    await Task.Yield();
                }
                if (OnRangeReadAsync != null)
                {
                    await OnRangeReadAsync(fileId, offset, destination.Length, cancellationToken).ConfigureAwait(false);
                }
                _rangeReads.Enqueue((fileId, offset, destination.Length));
                var copyCt = IgnoreCancellationOnCopy ? CancellationToken.None : cancellationToken;
                await base.ReadDataFileRangeAsync(fileId, offset, destination, copyCt).ConfigureAwait(false);
            }
        }

        private sealed class NonRangeMemoryProviderWrapper : IReservoirStorageProvider
        {
            private readonly MemoryFileProvider _inner;
            private int _readDataFileCount;

            public NonRangeMemoryProviderWrapper(MemoryFileProvider inner)
            {
                _inner = inner;
            }

            public Func<ulong, int, CancellationToken, Task<PipeReader>>? ReadDataFileOverride { get; set; }
            public int ReadDataFileCount => Volatile.Read(ref _readDataFileCount);
            public void ResetReadCount() => Interlocked.Exchange(ref _readDataFileCount, 0);
            public bool SupportsFileListing => _inner.SupportsFileListing;
            public Task<PipeReader?> ReadStreamsMetadataFileAsync(string streamName, CancellationToken ct = default) => _inner.ReadStreamsMetadataFileAsync(streamName, ct);
            public Task WriteStreamsMetadataFileAsync(string streamName, PipeReader data, CancellationToken ct = default) => _inner.WriteStreamsMetadataFileAsync(streamName, data, ct);
            public Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken ct = default) => _inner.DeleteStreamVersionAsync(streamName, streamVersion, ct);
            public Task InitializeAsync(StorageProviderContext providerContext, CancellationToken ct = default) => _inner.InitializeAsync(providerContext, ct);
            public Task<IEnumerable<ulong>> ListDataFilesAboveVersionAsync(ulong minVersion, CancellationToken ct = default) => _inner.ListDataFilesAboveVersionAsync(minVersion, ct);
            public Task<PipeReader?> ReadCheckpointRegistryFileAsync(CancellationToken ct = default) => _inner.ReadCheckpointRegistryFileAsync(ct);
            public Task WriteCheckpointRegistryFile(PipeReader data, CancellationToken ct = default) => _inner.WriteCheckpointRegistryFile(data, ct);
            public Task<IEnumerable<ulong>> GetStoredDataFileIdsAsync(CancellationToken ct = default) => _inner.GetStoredDataFileIdsAsync(ct);
            public Task<PipeReader> ReadCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken ct = default) => _inner.ReadCheckpointFileAsync(checkpointVersion, ct);
            public Task WriteCheckpointFileAsync(CheckpointId checkpointVersion, PipeReader data, CancellationToken ct = default) => _inner.WriteCheckpointFileAsync(checkpointVersion, data, ct);
            public Task DeleteCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken ct = default) => _inner.DeleteCheckpointFileAsync(checkpointVersion, ct);
            public Task<IEnumerable<CheckpointId>> ListCheckpointFilesAsync(CancellationToken ct = default) => _inner.ListCheckpointFilesAsync(ct);
            public Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken ct = default) => _inner.WriteDataFileAsync(fileId, crc64, size, isBundled, data, ct);
            public Task DeleteDataFileAsync(ulong fileId, CancellationToken ct = default) => _inner.DeleteDataFileAsync(fileId, ct);
            public Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken ct = default)
            {
                Interlocked.Increment(ref _readDataFileCount);
                if (ReadDataFileOverride != null)
                {
                    return ReadDataFileOverride(fileId, fileSize, ct);
                }
                return _inner.ReadDataFileAsync(fileId, fileSize, ct);
            }
            public ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken ct = default) where T : ICacheObject => _inner.ReadAsync(fileId, offset, length, crc32, stateSerializer, ct);
            public ValueTask<ReadOnlyMemory<byte>> GetMemoryAsync(ulong fileId, int offset, int length, uint crc32, CancellationToken ct = default) => _inner.GetMemoryAsync(fileId, offset, length, crc32, ct);
            public void Dispose() => _inner.Dispose();
        }

        private sealed class ReturnTrackingPayload : ICacheObject
        {
            private readonly Action _onReturn;
            public byte[] Data { get; }
            public ReturnTrackingPayload(byte[] data, Action onReturn) { Data = data; _onReturn = onReturn; }
            public int RentCount => 1;
            public bool RemovedFromCache { get; set; }
            public void Dispose() { }
            public void Rent(int count) { }
            public bool TryRent() => true;
            public bool TryReclaimForEviction() => true;
            public void Return() => _onReturn();
            public void EnterWriteLock() { }
            public void ExitWriteLock() { }
        }

        private sealed class ReturnTrackingSerializer : IStateSerializer<ReturnTrackingPayload>
        {
            private readonly Action _onReturn;
            private readonly int _throwOnDeserializeCall;
            private int _deserializeCount;

            public ReturnTrackingSerializer(Action onReturn, int throwOnDeserializeCall = -1)
            {
                _onReturn = onReturn;
                _throwOnDeserializeCall = throwOnDeserializeCall;
            }

            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void ClearTemporaryAllocations() { }
            public void Dispose() { }
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;

            public ReturnTrackingPayload Deserialize(ReadOnlySequence<byte> bytes, int length)
            {
                if (Interlocked.Increment(ref _deserializeCount) == _throwOnDeserializeCall)
                {
                    throw new InvalidOperationException("Injected mid-batch deserializer failure.");
                }
                var arr = new byte[length];
                bytes.Slice(0, length).CopyTo(arr);
                return new ReturnTrackingPayload(arr, _onReturn);
            }

            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);

            public void Serialize(in IBufferWriter<byte> bufferWriter, in ReturnTrackingPayload value)
            {
                if (value.Data.Length > 0)
                {
                    var span = bufferWriter.GetSpan(value.Data.Length);
                    value.Data.AsSpan().CopyTo(span);
                    bufferWriter.Advance(value.Data.Length);
                }
            }

            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(bufferWriter, (ReturnTrackingPayload)value);
        }

        private sealed class AlwaysCanceledPipeReader : PipeReader
        {
            private readonly TaskCompletionSource? _entered;
            private readonly bool _waitForCancel;
            private readonly bool _completeInsteadOfCancel;
            private int _readCount;
            public int ReadCount => Volatile.Read(ref _readCount);

            public AlwaysCanceledPipeReader(TaskCompletionSource? entered = null, bool waitForCancel = false, bool completeInsteadOfCancel = false)
            {
                _entered = entered;
                _waitForCancel = waitForCancel;
                _completeInsteadOfCancel = completeInsteadOfCancel;
            }

            public override void AdvanceTo(SequencePosition consumed) { }
            public override void AdvanceTo(SequencePosition consumed, SequencePosition examined) { }
            public override void CancelPendingRead() { }
            public override void Complete(Exception? exception = null) { }
            public override async ValueTask<ReadResult> ReadAsync(CancellationToken cancellationToken = default)
            {
                int count = Interlocked.Increment(ref _readCount);
                _entered?.TrySetResult();
                if (count > 32)
                {
                    // Terminate repeated reads cleanly if a consumer ignores IsCanceled so mutations fail by assertion instead of hanging disposal.
                    return new ReadResult(ReadOnlySequence<byte>.Empty, isCanceled: false, isCompleted: true);
                }
                if (_waitForCancel && count == 1)
                {
                    var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    using var reg = cancellationToken.Register(() => tcs.TrySetResult());
                    await tcs.Task.ConfigureAwait(false);
                }
                return new ReadResult(ReadOnlySequence<byte>.Empty, isCanceled: !_completeInsteadOfCancel, isCompleted: _completeInsteadOfCancel);
            }
            public override bool TryRead(out ReadResult result)
            {
                int count = Interlocked.Increment(ref _readCount);
                if (count > 32)
                {
                    result = new ReadResult(ReadOnlySequence<byte>.Empty, isCanceled: false, isCompleted: true);
                    return true;
                }
                result = new ReadResult(ReadOnlySequence<byte>.Empty, isCanceled: !_completeInsteadOfCancel, isCompleted: _completeInsteadOfCancel);
                return true;
            }
        }

        /// <summary>
        /// Test-only helper flushing local entries to disk and moving them into remote blobs via SpillRemoteTier primitives.
        /// </summary>
        internal static async Task<int> OffloadTreeEntriesForTestAsync(SpillStore store, SpillTreeHandle handle, int targetBytesOverride = 0)
        {
            await store.FlushAllAsync().ConfigureAwait(false);
            await store.InitializeRemoteAsync().ConfigureAwait(false);
            var remote = store.RemoteTier!;
            int targetBytes = targetBytesOverride > 0 ? targetBytesOverride : remote.Directory.RemoteBlobTargetBytes;

            var entries = new List<SpillTableEntry>();
            handle.Table.ForEachEntry(e =>
            {
                if (e.LocationKind != SpillLocationKind.RemoteBlob)
                {
                    entries.Add(e);
                }
            });
            if (entries.Count == 0)
            {
                return 0;
            }
            entries.Sort(static (a, b) => a.PageId.CompareTo(b.PageId));

            int movedTotal = 0;
            int idx = 0;
            while (idx < entries.Count)
            {
                int batchStart = idx;
                int batchBytes = 0;
                while (idx < entries.Count)
                {
                    int frameBytes = SpillLayout.ComputeRecordFrameBytes((int)entries[idx].Length);
                    if (batchBytes > 0 && batchBytes + frameBytes > targetBytes)
                    {
                        break;
                    }
                    batchBytes = checked(batchBytes + frameBytes);
                    idx++;
                    if (frameBytes > targetBytes)
                    {
                        break;
                    }
                }

                if (!store.ScratchPool.TryRent(batchBytes, allowOutOfBudget: true, out var uploadBuf))
                {
                    throw new InvalidOperationException($"Unable to rent upload buffer of {batchBytes} bytes.");
                }

                var offsets = new int[idx - batchStart];
                var originals = new SpillTableEntry[idx - batchStart];
                int count = 0;
                int writePos = 0;
                int incarnation = handle.CurrentIncarnation;
                try
                {
                    for (int i = batchStart; i < idx; i++)
                    {
                        var e = entries[i];
                        OwnedSpillBytes owned;
                        try
                        {
                            owned = await store.ReadOwnedAsync(handle, e.PageId, e.SpillVersion, checkVersion: true).ConfigureAwait(false);
                        }
                        catch (InvalidOperationException)
                        {
                            continue;
                        }
                        using (owned)
                        {
                            int payloadLen = owned.Memory.Length;
                            int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
                            var hdr = new SpillRecordHeader(handle.HandleId, incarnation, e.PageId, e.SpillVersion, payloadLen, 0, 0);
                            hdr.WriteTo(uploadBuf.Span.Slice(writePos, SpillLayout.RecordHeaderSize));
                            if (payloadLen > 0)
                            {
                                owned.Memory.Span.CopyTo(uploadBuf.Span.Slice(writePos + SpillLayout.RecordHeaderSize, payloadLen));
                            }
                            offsets[count] = writePos;
                            originals[count] = e;
                            count++;
                            writePos += frameBytes;
                        }
                    }

                    if (count == 0)
                    {
                        continue;
                    }

                    var res = remote.Directory.TryReserveUploadSlot(writePos, false, true, true, (byte)originals[0].PlacementClass,
                        out uint slotId, out uint gen, out ulong fileId, out _);
                    Assert.Equal(RemoteReservationOutcome.Reserved, res);

                    var pipeReader = new TestSequencePipeReader(uploadBuf.Memory.Slice(0, writePos));
                    await remote.ProviderForTests.WriteDataFileAsync(fileId, 0, writePos, isBundled: false, pipeReader).ConfigureAwait(false);
                    remote.Directory.PublishSlot(slotId, gen, writePos, writePos, count);

                    try
                    {
                        for (int i = 0; i < count; i++)
                        {
                            var orig = originals[i];
                            int frameBytes = SpillLayout.ComputeRecordFrameBytes((int)orig.Length);
                            var remoteEntry = SpillTableEntry.Create(
                                orig.PageId,
                                orig.SpillVersion,
                                SpillLocationKind.RemoteBlob,
                                slotId,
                                (uint)offsets[i],
                                orig.Length,
                                orig.RecordClass,
                                orig.PlacementClass,
                                chunkGeneration: gen);

                            bool didMove;
                            lock (handle.Table.SyncRoot)
                            {
                                didMove = handle.Table.TryConditionalMove_Locked(
                                    orig.PageId,
                                    orig.SpillVersion,
                                    orig.LocationKind,
                                    orig.Location,
                                    orig.Offset,
                                    in remoteEntry,
                                    expectedChunkGeneration: orig.ChunkGeneration);
                            }

                            if (didMove)
                            {
                                store.ReleaseStorageForEntry(in orig);
                                movedTotal++;
                            }
                            else
                            {
                                remote.ReleaseRecord(slotId, gen, frameBytes);
                            }
                        }
                    }
                    finally
                    {
                        remote.Directory.EndPublish(slotId, gen, out _, out _, out _);
                    }
                }
                finally
                {
                    uploadBuf.Dispose();
                }
            }
            return movedTotal;
        }

        [Fact]
        public void ConfigurationValidation_DisableRemoteSimultaneousConfigSingleOwnerAndOwnershipDisposal()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_cfg");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            using var callerOwned = new TrackingDisposableMemoryProvider();

            // Simultaneous provider and factory is rejected.
            Assert.Throws<ArgumentException>(() =>
            {
                using var _ = new SpillStore(
                    alloc,
                    new SpillStoreOptions
                    {
                        RemoteStorageProvider = callerOwned,
                        RemoteStorageProviderFactory = () => new MemoryFileProvider()
                    },
                    spillFilePath: null,
                    transportOverride: new InMemoryFaultRawFileTransport(4096));
            });

            // DisableRemoteSpill never invokes the factory and leaves RemoteTier null.
            int factoryCalls = 0;
            using (var disabledStore = new SpillStore(
                alloc,
                new SpillStoreOptions
                {
                    DisableRemoteSpill = true,
                    RemoteStorageProviderFactory = () =>
                    {
                        factoryCalls++;
                        return new MemoryFileProvider();
                    }
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            {
                Assert.Null(disabledStore.RemoteTier);
                Assert.Equal(0, factoryCalls);
            }

            // Caller-owned provider cannot be attached concurrently to two live SpillStore instances and is not disposed on Dispose.
            using (var store1 = new SpillStore(
                alloc,
                new SpillStoreOptions { RemoteStorageProvider = callerOwned },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            {
                Assert.Throws<InvalidOperationException>(() =>
                {
                    using var _ = new SpillStore(
                        alloc,
                        new SpillStoreOptions { RemoteStorageProvider = callerOwned },
                        spillFilePath: null,
                        transportOverride: new InMemoryFaultRawFileTransport(4096));
                });
            }
            Assert.Equal(0, callerOwned.DisposeCount);

            // Sequential reuse after disposal succeeds; factory-owned provider IS disposed with SpillStore.
            TrackingDisposableMemoryProvider? factoryCreated = null;
            using (var store2 = new SpillStore(
                alloc,
                new SpillStoreOptions
                {
                    RemoteStorageProviderFactory = () =>
                    {
                        factoryCreated = new TrackingDisposableMemoryProvider();
                        return factoryCreated;
                    }
                },
                spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            {
                Assert.NotNull(store2.RemoteTier);
                Assert.NotNull(factoryCreated);
                Assert.Equal(0, factoryCreated!.DisposeCount);
            }
            Assert.Equal(1, factoryCreated!.DisposeCount);

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task SingleReads_AsyncTryReadOwnedDirectCommitWalkZeroLengthAndOversized()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_single");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeMemoryProvider { YieldOnRangeRead = true };

            var options = new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 64 * 1024
            };

            using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var p1 = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 10, 1024);
                var p2 = Array.Empty<byte>();
                var p3 = SpillStoreTestHelpers.MakeKeyStampedPayload(3, 30, 96 * 1024); // Exceeds 64 KiB target.
                var p4 = SpillStoreTestHelpers.MakeKeyStampedPayload(4, 40, 2048);

                tree.Write(1, 10, new SerializableObject(new SpillTestPayload(p1), serializer));
                tree.Write(2, 20, new SerializableObject(new SpillTestPayload(p2), serializer));
                tree.Write(3, 30, new SerializableObject(new SpillTestPayload(p3), serializer));
                tree.WriteDirect(4, new SerializableObject(new SpillTestPayload(p4), serializer));

                int moved = await OffloadTreeEntriesForTestAsync(store, tree);
                Assert.Equal(4, moved);

                var r1 = await tree.ReadAsync(1, serializer);
                Assert.Equal(p1, r1.Data);

                var r2 = await tree.ReadAsync(2, serializer);
                Assert.Empty(r2.Data);

                var r3 = await tree.ReadAsync(3, serializer);
                Assert.Equal(p3, r3.Data);

                Assert.True(tree.TryReadAsync(1, serializer, out var tryVt));
                Assert.Equal(p1, (await tryVt).Data);
                Assert.False(tree.TryReadAsync(999, serializer, out _));

                using (var walk = tree.BeginCommitWalk(new long[] { 1, 2, 3 }))
                {
                    using var o1 = await walk.ReadOwnedAsync(1, 10);
                    Assert.Equal(p1, o1.Memory.ToArray());

                    using var o2 = await walk.ReadOwnedAsync(2, 20);
                    Assert.Equal(0, o2.Memory.Length);

                    using var o3 = await walk.ReadOwnedAsync(3, 30);
                    Assert.Equal(p3, o3.Memory.ToArray());

                    // Version mismatch on remote owned read throws InvalidOperationException.
                    await Assert.ThrowsAsync<InvalidOperationException>(() => walk.ReadOwnedAsync(1, 999).AsTask());
                }

                var r4 = await tree.ReadAndFreeDirectAsync(4, serializer);
                Assert.Equal(p4, r4.Data);
                Assert.False(tree.ContainsKey(4));

                // Singleton ReadBatchAsync (n == 1) handles remote entries with allowMissing and removeAfterRead.
                var singleRes = new SpillTestPayload?[1];
                await tree.ReadBatchAsync(new long[] { 1 }, serializer, singleRes, allowMissing: false);
                Assert.Equal(p1, singleRes[0]!.Data);

                await tree.ReadBatchAsync(new long[] { 999 }, serializer, singleRes, allowMissing: true);
                Assert.Null(singleRes[0]);

                await tree.ReadAndFreeDirectBatchAsync(new long[] { 1 }, serializer, singleRes);
                Assert.Equal(p1, singleRes[0]!.Data);
                Assert.False(tree.ContainsKey(1));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteReads_NeverRunSynchronousProviderPrefixUnderCallerHeldLock()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_yield_guard");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            // YieldOnRangeRead is deliberately false so removing any production yield guard fails Monitor.IsEntered.
            using var provider = new RecordingRangeMemoryProvider { YieldOnRangeRead = false };

            var callerLock = new object();
            int sawCallerLockHeld = 0;
            int rangePrefixCount = 0;
            int initPrefixCount = 0;
            provider.OnSyncRangeReadPrefix = (_, _, _) =>
            {
                Interlocked.Increment(ref rangePrefixCount);
                if (Monitor.IsEntered(callerLock))
                {
                    Interlocked.Increment(ref sawCallerLockHeld);
                }
            };
            provider.OnSyncInitializePrefix = () =>
            {
                Interlocked.Increment(ref initPrefixCount);
                if (Monitor.IsEntered(callerLock))
                {
                    Interlocked.Increment(ref sawCallerLockHeld);
                }
            };

            using (var store = new SpillStore(alloc, new SpillStoreOptions { RemoteStorageProvider = provider }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // InitializeRemoteAsync yields before invoking provider InitializeAsync.
                Task initTask;
                lock (callerLock)
                {
                    initTask = store.InitializeRemoteAsync();
                }
                await initTask;
                Assert.Equal(0, Volatile.Read(ref sawCallerLockHeld));

                for (long k = 1; k <= 5; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, k, 512);
                    tree.Write(k, k, new SerializableObject(new SpillTestPayload(p), serializer));
                }
                Assert.Equal(5, await OffloadTreeEntriesForTestAsync(store, tree));

                // 1. ReadAsync started under callerLock.
                ValueTask<SpillTestPayload> readVt;
                lock (callerLock)
                {
                    readVt = tree.ReadAsync(1, serializer);
                }
                Assert.Equal(512, (await readVt).Data.Length);

                // 2. TryReadAsync started under callerLock (resolves/pins synchronously, yields before provider).
                ValueTask<SpillTestPayload> tryVt;
                bool tryFound;
                lock (callerLock)
                {
                    tryFound = tree.TryReadAsync(2, serializer, out tryVt);
                }
                Assert.True(tryFound);
                Assert.Equal(512, (await tryVt).Data.Length);

                // 3. ReadOwnedAsync started under callerLock.
                ValueTask<OwnedSpillBytes> ownedVt;
                lock (callerLock)
                {
                    ownedVt = tree.ReadOwnedAsync(3, 3);
                }
                using (var owned = await ownedVt)
                {
                    Assert.Equal(512, owned.Memory.Length);
                }

                // 4. ReadAndFreeDirectAsync started under callerLock.
                ValueTask<SpillTestPayload> directVt;
                lock (callerLock)
                {
                    directVt = tree.ReadAndFreeDirectAsync(4, serializer);
                }
                Assert.Equal(512, (await directVt).Data.Length);

                // 5. StartBatchRead remote prefetch launched under callerLock.
                ISpillBatchReadHandle batchHandle;
                lock (callerLock)
                {
                    batchHandle = tree.StartBatchRead(new long[] { 1, 5 })!;
                }
                var batchRes = new SpillTestPayload?[2];
                await batchHandle.CompleteAsync(serializer, batchRes);
                Assert.Equal(512, batchRes[0]!.Data.Length);
                Assert.Equal(512, batchRes[1]!.Data.Length);

                Assert.Equal(0, Volatile.Read(ref sawCallerLockHeld));
                Assert.Equal(1, Volatile.Read(ref initPrefixCount));
                Assert.True(Volatile.Read(ref rangePrefixCount) >= 5);
                Assert.True(provider.RangeReadCount >= 5);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IntegratedRemotePinLifecycle_HoldsRetiredPendingUnpinUntilProviderCompletesAndBalancesEveryReleasePath()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_pin_balance");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeMemoryProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 1024 * 1024
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            {
                var dir = store.RemoteTier!.Directory;

                // Part A: Single gated read racing final record removal holds RetiredPendingUnpin until provider finishes.
                using (var tree1 = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 1024);
                    tree1.Write(1, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                    Assert.Equal(1, await OffloadTreeEntriesForTestAsync(store, tree1));

                    int frameBytes = SpillLayout.ComputeRecordFrameBytes(1024);
                    Assert.Equal(frameBytes, dir.LiveBytes);
                    Assert.Equal(0L, dir.RetiredPendingUnpinBytes);

                    var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    provider.OnRangeReadAsync = async (_, _, _, _) =>
                    {
                        entered.TrySetResult();
                        await release.Task.ConfigureAwait(false);
                    };

                    var readTask = tree1.ReadAsync(1, serializer).AsTask();
                    try
                    {
                        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                        // Remove final record while read is actively pinned -> must stay RetiredPendingUnpin and reject CompleteDelete.
                        tree1.Free(1);
                        Assert.Equal(0L, dir.LiveBytes);
                        Assert.Equal(frameBytes, dir.RetiredPendingUnpinBytes);
                        Assert.Equal(frameBytes, dir.DeletingBytes);
                        Assert.False(dir.CompleteDelete(0, 1));

                        // Releasing provider finishes the read, unpins, and lets the background delete worker reclaim the blob.
                        release.TrySetResult();
                        Assert.Equal(p, (await readTask).Data);
                        Assert.Equal(0L, dir.RetiredPendingUnpinBytes);
                        await WaitUntilAsync(() => dir.ActiveBlobCount == 0 && dir.DeletingBytes == 0, TimeSpan.FromSeconds(5));
                        Assert.Equal(0L, dir.ActiveBlobCount);
                        Assert.Equal(0L, dir.DeletingBytes);
                    }
                    finally
                    {
                        release.TrySetResult();
                        try { await readTask.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                    }
                }

                // Part B: Prefetched batch read holds pin during provider call, then early-unpins BEFORE CompleteAsync.
                using (var tree2 = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(10, 1, 1024);
                    tree2.Write(10, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                    Assert.Equal(1, await OffloadTreeEntriesForTestAsync(store, tree2));
                    int frameBytes = SpillLayout.ComputeRecordFrameBytes(1024);

                    var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    provider.OnRangeReadAsync = async (_, _, _, _) =>
                    {
                        entered.TrySetResult();
                        await release.Task.ConfigureAwait(false);
                    };

                    await using var handle = tree2.StartBatchRead(new long[] { 10, 999 })!;
                    try
                    {
                        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                        tree2.Free(10);
                        Assert.Equal(frameBytes, dir.RetiredPendingUnpinBytes);
                        Assert.False(dir.CompleteDelete(0, 2));

                        // Release provider; prefetch finishes copying and unpins BEFORE CompleteAsync is even called!
                        release.TrySetResult();
                        await WaitUntilAsync(() => dir.RetiredPendingUnpinBytes == 0 && dir.ActiveBlobCount == 0, TimeSpan.FromSeconds(5));
                        Assert.Equal(0L, dir.RetiredPendingUnpinBytes);
                        Assert.Equal(0L, dir.ActiveBlobCount);

                        var results = new SpillTestPayload?[2];
                        await handle.CompleteAsync(serializer, results, allowMissing: true);
                        Assert.Equal(p, results[0]!.Data);
                        Assert.Null(results[1]);
                    }
                    finally
                    {
                        release.TrySetResult();
                    }
                }

                // Part C: Complete release balance across every read & release path (6 records in one blob + separate RetireTree blob).
                provider.OnRangeReadAsync = null;
                using (var tree3 = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    int payloadLen = 512;
                    int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
                    for (long k = 1; k <= 6; k++)
                    {
                        tree3.Write(k, k, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, k, payloadLen)), serializer));
                    }
                    Assert.Equal(6, await OffloadTreeEntriesForTestAsync(store, tree3));
                    Assert.Equal(6L * frameBytes, dir.LiveBytes);
                    Assert.Equal(0L, dir.RetiredPendingUnpinBytes);

                    // Exercise non-removing reads (must leave zero leaked pins and LiveBytes unchanged).
                    _ = await tree3.ReadAsync(1, serializer);
                    Assert.True(tree3.TryReadAsync(2, serializer, out var tvt));
                    _ = await tvt;
                    using (var owned = await tree3.ReadOwnedAsync(3, 3)) { Assert.Equal(payloadLen, owned.Memory.Length); }
                    var br = new SpillTestPayload?[2];
                    await tree3.ReadBatchAsync(new long[] { 4, 5 }, serializer, br);
                    Assert.Equal(6L * frameBytes, dir.LiveBytes);

                    // 1. ReadAndFreeDirectAsync (-1 record).
                    _ = await tree3.ReadAndFreeDirectAsync(1, serializer);
                    Assert.Equal(5L * frameBytes, dir.LiveBytes);

                    // 2. Batch removeAfterRead with n >= 2 (-2 records).
                    await tree3.ReadAndFreeDirectBatchAsync(new long[] { 2, 3 }, serializer, new SpillTestPayload?[2]);
                    Assert.Equal(3L * frameBytes, dir.LiveBytes);

                    // 3. Overwrite of remote key (-1 remote record).
                    tree3.Write(4, 40, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(4, 40, payloadLen)), serializer));
                    Assert.Equal(2L * frameBytes, dir.LiveBytes);

                    // 4. Free (-1 record).
                    tree3.Free(5);
                    Assert.Equal(1L * frameBytes, dir.LiveBytes);

                    // 5. ResetTree releases final record and background worker deletes the emptied blob.
                    tree3.ResetTree();
                    Assert.Equal(0L, dir.LiveBytes);
                    Assert.Equal(0L, dir.RetiredPendingUnpinBytes);
                    await WaitUntilAsync(() => dir.ActiveBlobCount == 0 && dir.DeletingBytes == 0, TimeSpan.FromSeconds(5));
                    Assert.Equal(0L, dir.ActiveBlobCount);
                }

                // 6. RetireTree releases remote record on Dispose and background worker deletes the emptied blob.
                int retireFrame = SpillLayout.ComputeRecordFrameBytes(512);
                using (var tree4 = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    tree4.Write(99, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(99, 1, 512)), serializer));
                    Assert.Equal(1, await OffloadTreeEntriesForTestAsync(store, tree4));
                    Assert.Equal(retireFrame, dir.LiveBytes);
                }
                Assert.Equal(0L, dir.LiveBytes);
                Assert.Equal(0L, dir.RetiredPendingUnpinBytes);
                await WaitUntilAsync(() => dir.ActiveBlobCount == 0 && dir.DeletingBytes == 0, TimeSpan.FromSeconds(5));
                Assert.Equal(0L, dir.ActiveBlobCount);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task BatchRead_CoalescesAdjacentRangeGetsSplitsAt64KiBBoundaryAndHandlesDuplicates()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_coalesce");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeMemoryProvider { YieldOnRangeRead = true };

            var options = new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 2 * 1024 * 1024
            };

            using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Craft exact 64 KiB gap vs 64 KiB + 1 gap boundaries:
                // key 1: frame 1024 B [0..1024)
                // key 2 (skipped gap): frame 65536 B [1024..66560) -> gap between key 1 and key 3 is exactly 65536 B (64 KiB) -> MERGED!
                // key 3: frame 1024 B [66560..67584)
                // key 4 (skipped gap): frame 65537 B -> gap between key 3 and key 5 is 65537 B (64 KiB + 1) -> SPLIT!
                // key 5: frame 1024 B
                int smallPayload = 1024 - SpillLayout.RecordHeaderSize;
                int exactGapPayload = 65536 - SpillLayout.RecordHeaderSize;
                int overGapPayload = 65537 - SpillLayout.RecordHeaderSize;

                var p1 = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, smallPayload);
                var p2 = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, exactGapPayload);
                var p3 = SpillStoreTestHelpers.MakeKeyStampedPayload(3, 3, smallPayload);
                var p4 = SpillStoreTestHelpers.MakeKeyStampedPayload(4, 4, overGapPayload);
                var p5 = SpillStoreTestHelpers.MakeKeyStampedPayload(5, 5, smallPayload);

                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(p1), serializer));
                tree.Write(2, 2, new SerializableObject(new SpillTestPayload(p2), serializer));
                tree.Write(3, 3, new SerializableObject(new SpillTestPayload(p3), serializer));
                tree.Write(4, 4, new SerializableObject(new SpillTestPayload(p4), serializer));
                tree.Write(5, 5, new SerializableObject(new SpillTestPayload(p5), serializer));

                Assert.Equal(5, await OffloadTreeEntriesForTestAsync(store, tree));
                provider.ClearRangeReads();

                // Read keys {1, 3, 1 (duplicate), 5, 999 (missing)} with allowMissing=true.
                var keys = new long[] { 1, 3, 1, 5, 999 };
                var results = new SpillTestPayload?[keys.Length];
                await tree.ReadBatchAsync(keys, serializer, results, allowMissing: true);

                Assert.Equal(p1, results[0]!.Data);
                Assert.Equal(p3, results[1]!.Data);
                Assert.Equal(p1, results[2]!.Data);
                Assert.NotSame(results[0], results[2]);
                Assert.Equal(p5, results[3]!.Data);
                Assert.Null(results[4]);

                // Sort recorded range requests before asserting so concurrent execution order never flakes.
                var ranges = provider.SnapshotSortedRangeReads();
                Assert.Equal(2, ranges.Length);
                Assert.Equal(0L, ranges[0].Offset);
                Assert.Equal(1024 + 65536 + 1024, ranges[0].Length);
                Assert.Equal(1024L + 65536 + 1024 + 65537, ranges[1].Offset);
                Assert.Equal(1024, ranges[1].Length);

                // Duplicate keys are rejected when removeAfterRead is true.
                await Assert.ThrowsAsync<ArgumentException>(() =>
                    tree.ReadAndFreeDirectBatchAsync(new long[] { 1, 1 }, serializer, new SpillTestPayload?[2]).AsTask());
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task BatchRead_WholeBlobFallbackStreamsOncePerBlobDetectsTruncationAndHonorsIsCanceled()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_fallback");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var inner = new MemoryFileProvider();
            var wrapper = new NonRangeMemoryProviderWrapper(inner);

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = wrapper,
                RemoteBlobTargetBytesForTests = 1024 * 1024
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var payloads = new Dictionary<long, byte[]>();
                for (long k = 1; k <= 5; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, k, 4096);
                    payloads[k] = p;
                    tree.Write(k, k, new SerializableObject(new SpillTestPayload(p), serializer));
                }

                Assert.Equal(5, await OffloadTreeEntriesForTestAsync(store, tree));
                wrapper.ResetReadCount();

                // Multiple keys (including duplicates) in the same blob use exactly 1 ReadDataFileAsync call.
                var keys = new long[] { 5, 1, 3, 1 };
                var results = new SpillTestPayload?[keys.Length];
                await tree.ReadBatchAsync(keys, serializer, results);

                Assert.Equal(1, wrapper.ReadDataFileCount);
                Assert.Equal(payloads[5], results[0]!.Data);
                Assert.Equal(payloads[1], results[1]!.Data);
                Assert.Equal(payloads[3], results[2]!.Data);
                Assert.Equal(payloads[1], results[3]!.Data);
                Assert.NotSame(results[1], results[3]);

                // 1. Requested cancellation returning IsCanceled=true on both single (n=1) and batch (n=2) throws OCE without faulting store.
                var singleCancelEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var singleCanceledPipe = new AlwaysCanceledPipeReader(singleCancelEntered, waitForCancel: true);
                wrapper.ReadDataFileOverride = (_, _, _) => Task.FromResult<PipeReader>(singleCanceledPipe);
                using (var singleCts = new CancellationTokenSource())
                {
                    var singleTask = tree.ReadBatchAsync(new long[] { 3 }, serializer, new SpillTestPayload?[1], singleCts.Token).AsTask();
                    await singleCancelEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    singleCts.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => singleTask.WaitAsync(TimeSpan.FromSeconds(5)));
                }
                Assert.Equal(1, singleCanceledPipe.ReadCount);
                Assert.Null(store.TerminalFailure);

                var batchCancelEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var batchCanceledPipe = new AlwaysCanceledPipeReader(batchCancelEntered, waitForCancel: true);
                wrapper.ReadDataFileOverride = (_, _, _) => Task.FromResult<PipeReader>(batchCanceledPipe);
                using (var batchCts = new CancellationTokenSource())
                {
                    var batchTask = tree.ReadBatchAsync(new long[] { 1, 3 }, serializer, new SpillTestPayload?[2], batchCts.Token).AsTask();
                    await batchCancelEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    batchCts.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => batchTask.WaitAsync(TimeSpan.FromSeconds(5)));
                }
                Assert.Equal(1, batchCanceledPipe.ReadCount);
                Assert.Null(store.TerminalFailure);

                // 2. Requested cancellation where PipeReader returns IsCompleted early on dormant batch DisposeAsync must not fault store.
                var earlyCompleteEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var earlyCompletePipe = new AlwaysCanceledPipeReader(earlyCompleteEntered, waitForCancel: true, completeInsteadOfCancel: true);
                wrapper.ReadDataFileOverride = (_, _, _) => Task.FromResult<PipeReader>(earlyCompletePipe);
                var dormantHandle = tree.StartBatchRead(new long[] { 1, 3 })!;
                await earlyCompleteEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await dormantHandle.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Null(store.TerminalFailure);

                // 3. Unrequested IsCanceled=true on batch whole-blob read classifies as terminal IOException and increments FailuresTotal.
                long strayFailuresBefore = store.RemoteTier!.FailuresTotal;
                var strayCanceledPipe = new AlwaysCanceledPipeReader();
                wrapper.ReadDataFileOverride = (_, _, _) => Task.FromResult<PipeReader>(strayCanceledPipe);
                await Assert.ThrowsAsync<IOException>(() =>
                    tree.ReadBatchAsync(new long[] { 1, 3 }, serializer, new SpillTestPayload?[2]).AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal(1, strayCanceledPipe.ReadCount);
                Assert.Equal(strayFailuresBefore + 1, store.RemoteTier!.FailuresTotal);
                Assert.IsType<IOException>(store.TerminalFailure);
                store.ResetAfterRecovery();
                wrapper.ReadDataFileOverride = null;

                // 4. Truncating the remote blob throws EndOfStreamException, increments FailuresTotal, and triggers terminal failure.
                long failuresBefore = store.RemoteTier!.FailuresTotal;
                inner.SetFileData(1, new byte[64]);
                await Assert.ThrowsAsync<EndOfStreamException>(() =>
                    tree.ReadBatchAsync(new long[] { 1, 3 }, serializer, new SpillTestPayload?[2]).AsTask().WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal(failuresBefore + 1, store.RemoteTier!.FailuresTotal);
                Assert.IsType<EndOfStreamException>(store.TerminalFailure);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task BatchRead_PrefetchStartsBeforeCompleteAsyncOnRemoteAndChunkOnlyBatchesAndBoundsExactScratch()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_prefetch");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeMemoryProvider { YieldOnRangeRead = true };

            var options = new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 16 * 1024
            };

            using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                const int RemoteCount = 14;
                int payloadLen = 16 * 1024 - SpillLayout.RecordHeaderSize; // Exact 16 KiB frame per blob.
                var payloads = new Dictionary<long, byte[]>();
                for (long k = 1; k <= RemoteCount; k++)
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, k, payloadLen);
                    payloads[k] = p;
                    tree.Write(k, k, new SerializableObject(new SpillTestPayload(p), serializer));
                }
                Assert.Equal(RemoteCount, await OffloadTreeEntriesForTestAsync(store, tree));

                // Keep one extra key in a local in-memory chunk (so _diskCount == 0 while remote + chunk keys exist).
                var chunkPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(100, 100, 2048);
                tree.Write(100, 100, new SerializableObject(new SpillTestPayload(chunkPayload), serializer));

                int startedReads = 0;
                var initialWindowReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseReads = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                provider.OnRangeReadAsync = async (_, _, _, ct) =>
                {
                    if (Interlocked.Increment(ref startedReads) == 8)
                    {
                        initialWindowReached.TrySetResult();
                    }
                    await releaseReads.Task.WaitAsync(ct).ConfigureAwait(false);
                };

                var keys = new long[RemoteCount + 1];
                for (int i = 0; i < RemoteCount; i++) keys[i] = i + 1;
                keys[RemoteCount] = 100;

                await using var handle = tree.StartBatchRead(keys)!;
                await initialWindowReached.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Sliding window strictly caps initial prefetch at 8 groups -> exact 8 * 16 KiB in scratch pool (not 14 * 16 KiB).
                Assert.Equal(8, Volatile.Read(ref startedReads));
                Assert.Equal(8L * 16 * 1024, store.ScratchPool.InUseBytes);

                releaseReads.TrySetResult();
                var results = new SpillTestPayload?[keys.Length];
                await handle.CompleteAsync(serializer, results);

                Assert.Equal(RemoteCount, Volatile.Read(ref startedReads));
                for (int i = 0; i < RemoteCount; i++)
                {
                    Assert.Equal(payloads[i + 1], results[i]!.Data);
                }
                Assert.Equal(chunkPayload, results[RemoteCount]!.Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task BatchRead_PhaseB4RemoteFallbackAndMidBatchErrorReturnsResults()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_b4_err");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeMemoryProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 1024 * 1024
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Write a Run record (> 256 KiB, which Phase A puts in fallbackSlots) and offload it AFTER StartBatchRead
                // so Phase B4 encounters RemotePending on a local-only handle.
                var runPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 300 * 1024);
                var smallPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 1024);
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(runPayload), serializer));
                tree.Write(2, 2, new SerializableObject(new SpillTestPayload(smallPayload), serializer));

                await using (var handle = tree.StartBatchRead(new long[] { 1, 2, 999 })!)
                {
                    // Move key 1 (in fallbackSlots) to remote BEFORE CompleteAsync runs Phase B4.
                    Assert.Equal(2, await OffloadTreeEntriesForTestAsync(store, tree));

                    var results = new SpillTestPayload?[3];
                    await handle.CompleteAsync(serializer, results, allowMissing: true);
                    Assert.Equal(runPayload, results[0]!.Data);
                    Assert.Equal(smallPayload, results[1]!.Data);
                    Assert.Null(results[2]);
                }

                // Mid-batch serializer failure on second remote record must Return() the first deserialized result.
                int returnedCount = 0;
                var trackingSerializer = new ReturnTrackingSerializer(() => Interlocked.Increment(ref returnedCount), throwOnDeserializeCall: 2);
                var trackingResults = new ReturnTrackingPayload?[2];
                await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    tree.ReadBatchAsync(new long[] { 1, 2 }, trackingSerializer, trackingResults).AsTask());
                Assert.Equal(1, Volatile.Read(ref returnedCount));
                Assert.Null(trackingResults[0]);
                Assert.Null(trackingResults[1]);
                Assert.Null(store.TerminalFailure);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task CancellationClassification_DistinguishesUnrequestedProviderOceFromCallerCancellation()
        {
            // 1. Provider throws TaskCanceledException when our token is NOT canceled -> normalized to IOException + TerminalFailure.
            using (var streamMem = new StreamMemoryManager("spill_remote_stray_oce"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new RecordingRangeMemoryProvider();

                using (var store = new SpillStore(alloc, new SpillStoreOptions { RemoteStorageProvider = provider }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 512)), serializer));
                    Assert.Equal(1, await OffloadTreeEntriesForTestAsync(store, tree));

                    provider.OnRangeReadAsync = (_, _, _, _) => throw new TaskCanceledException("Simulated Azure network timeout.");

                    var ioEx = await Assert.ThrowsAsync<IOException>(() => tree.ReadAsync(1, serializer).AsTask());
                    Assert.IsType<TaskCanceledException>(ioEx.InnerException);
                    Assert.IsType<IOException>(store.TerminalFailure);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 2. Canceled dormant batch handle whose provider throws IOException after observing cancellation -> NOT terminal.
            using (var streamMem = new StreamMemoryManager("spill_remote_cancel_nonterminal"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new RecordingRangeMemoryProvider();

                using (var store = new SpillStore(alloc, new SpillStoreOptions { RemoteStorageProvider = provider }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 512)), serializer));
                    tree.Write(2, 2, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 512)), serializer));
                    Assert.Equal(2, await OffloadTreeEntriesForTestAsync(store, tree));

                    var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    provider.OnRangeReadAsync = async (_, _, _, ct) =>
                    {
                        entered.TrySetResult();
                        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        using var reg = ct.Register(() => tcs.TrySetResult());
                        await tcs.Task.ConfigureAwait(false);
                        throw new IOException("Provider wrapped cancellation into IOException.");
                    };

                    var handle = tree.StartBatchRead(new long[] { 1, 2 })!;
                    await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    await handle.DisposeAsync();
                    Assert.Null(store.TerminalFailure);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 3. Single-read (n=1) and multi-key batch (n=2) caller CancellationToken cancellation throw OCE, leave TerminalFailure null, and unpin cleanly.
            using (var streamMem = new StreamMemoryManager("spill_remote_single_cancel"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new RecordingRangeMemoryProvider();

                using (var store = new SpillStore(alloc, new SpillStoreOptions { RemoteStorageProvider = provider }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 512)), serializer));
                    tree.Write(2, 2, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 512)), serializer));
                    Assert.Equal(2, await OffloadTreeEntriesForTestAsync(store, tree));

                    var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    provider.OnRangeReadAsync = async (_, _, _, ct) =>
                    {
                        entered.TrySetResult();
                        await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                    };

                    using var singleCts = new CancellationTokenSource();
                    var singleTask = tree.ReadBatchAsync(new long[] { 1 }, serializer, new SpillTestPayload?[1], singleCts.Token).AsTask();
                    await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    singleCts.Cancel();

                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => singleTask.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.Null(store.TerminalFailure);

                    var batchEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    provider.OnRangeReadAsync = async (_, _, _, ct) =>
                    {
                        batchEntered.TrySetResult();
                        await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                    };

                    using var batchCts = new CancellationTokenSource();
                    var batchTask = tree.ReadBatchAsync(new long[] { 1, 2 }, serializer, new SpillTestPayload?[2], batchCts.Token).AsTask();
                    await batchEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    batchCts.Cancel();

                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => batchTask.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.Null(store.TerminalFailure);

                    tree.Free(1);
                    tree.Free(2);
                    Assert.Equal(0L, store.RemoteTier!.Directory.RetiredPendingUnpinBytes);
                    await WaitUntilAsync(() => store.RemoteTier.Directory.ActiveBlobCount == 0 && store.RemoteTier.Directory.DeletingBytes == 0, TimeSpan.FromSeconds(5));
                    Assert.Equal(0L, store.RemoteTier.Directory.ActiveBlobCount);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task RemoteReadErrors_CorruptHeaderMissingBlobAndSyncFailureCallbackDoNotDeadlock()
        {
            // 1. Corrupt header + synchronous onTerminalFailure calling store.Dispose() must not self-deadlock.
            using (var streamMem = new StreamMemoryManager("spill_remote_corrupt"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new MemoryFileProvider();

                SpillStore? storeRef = null;
                var store = new SpillStore(
                    alloc,
                    new SpillStoreOptions { RemoteStorageProvider = provider },
                    spillFilePath: null,
                    onTerminalFailure: _ => storeRef?.Dispose(),
                    transportOverride: new InMemoryFaultRawFileTransport(4096));
                storeRef = store;

                using (store)
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 512);
                    tree.Write(1, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                    Assert.Equal(1, await OffloadTreeEntriesForTestAsync(store, tree));

                    Assert.True(provider.TryGetFileData(1, out var raw));
                    var corrupted = (byte[])raw!.Clone();
                    corrupted[8] ^= 0xFF;
                    provider.SetFileData(1, corrupted);

                    await Assert.ThrowsAsync<InvalidDataException>(() => tree.ReadAsync(1, serializer).AsTask().WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.IsType<InvalidDataException>(store.TerminalFailure);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 1b. Batch corrupt header + synchronous onTerminalFailure calling store.Dispose() with sibling group in flight must not deadlock.
            using (var streamMem = new StreamMemoryManager("spill_remote_batch_corrupt_cb"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new RecordingRangeMemoryProvider();

                SpillStore? storeRef = null;
                var store = new SpillStore(
                    alloc,
                    new SpillStoreOptions
                    {
                        RemoteStorageProvider = provider,
                        RemoteBlobTargetBytesForTests = 16 * 1024
                    },
                    spillFilePath: null,
                    onTerminalFailure: _ => storeRef?.Dispose(),
                    transportOverride: new InMemoryFaultRawFileTransport(4096));
                storeRef = store;

                var siblingEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var siblingCanceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var siblingRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using (store)
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    try
                    {
                        int payloadLen = 16 * 1024 - SpillLayout.RecordHeaderSize;
                        tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, payloadLen)), serializer));
                        tree.Write(2, 2, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, payloadLen)), serializer));
                        Assert.Equal(2, await OffloadTreeEntriesForTestAsync(store, tree));

                        Assert.True(provider.TryGetFileData(1, out var raw));
                        var corrupted = (byte[])raw!.Clone();
                        corrupted[8] ^= 0xFF;
                        provider.SetFileData(1, corrupted);

                        provider.OnRangeReadAsync = async (fileId, _, _, ct) =>
                        {
                            if (fileId == 1)
                            {
                                await siblingEntered.Task.ConfigureAwait(false);
                            }
                            else if (fileId == 2)
                            {
                                using var reg = ct.Register(() => siblingCanceled.TrySetResult());
                                siblingEntered.TrySetResult();
                                await siblingRelease.Task.ConfigureAwait(false);
                            }
                        };

                        var batchTask = Task.Run(async () => await tree.ReadBatchAsync(new long[] { 1, 2 }, serializer, new SpillTestPayload?[2]));
                        await siblingCanceled.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        siblingRelease.TrySetResult();
                        await Assert.ThrowsAsync<InvalidDataException>(() => batchTask.WaitAsync(TimeSpan.FromSeconds(10)));
                        Assert.IsType<InvalidDataException>(store.TerminalFailure);
                    }
                    finally
                    {
                        siblingEntered.TrySetResult();
                        siblingRelease.TrySetResult();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 2. Missing blob via non-range wrapper normalizes InvalidOperationException to IOException.
            using (var streamMem = new StreamMemoryManager("spill_remote_missing"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var inner = new MemoryFileProvider();
                var wrapper = new NonRangeMemoryProviderWrapper(inner);

                using (var store = new SpillStore(alloc, new SpillStoreOptions { RemoteStorageProvider = wrapper }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 512);
                    tree.Write(2, 2, new SerializableObject(new SpillTestPayload(p), serializer));
                    Assert.Equal(1, await OffloadTreeEntriesForTestAsync(store, tree));

                    await inner.DeleteDataFileAsync(1);
                    var ioEx = await Assert.ThrowsAsync<IOException>(() => tree.ReadAsync(2, serializer).AsTask());
                    Assert.IsType<InvalidOperationException>(ioEx.InnerException);
                    Assert.Same(ioEx, store.TerminalFailure);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task DisposeAndRecovery_DrainInFlightCancellationIgnoringOpsDeterministicallyWithoutPoisoningNewEpoch()
        {
            // 1. Dispose waits on deterministic drain-entry rendezvous while provider ignores cancellation and copies into scratch.
            using (var streamMem = new StreamMemoryManager("spill_remote_dispose_drain"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new RecordingRangeMemoryProvider { IgnoreCancellationOnCopy = true };

                var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var drainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseProvider = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                var store = new SpillStore(alloc, new SpillStoreOptions { RemoteStorageProvider = provider }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096));
                var tree = store.CreateTreeHandle(SpillPlacementClass.Committing);

                try
                {
                    var p = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 2048);
                    tree.Write(1, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                    Assert.Equal(1, await OffloadTreeEntriesForTestAsync(store, tree));

                    store.RemoteTier!.OnBeforeDrainWaitForTests = () => drainEntered.TrySetResult();
                    provider.OnRangeReadAsync = async (_, _, _, _) =>
                    {
                        readEntered.TrySetResult();
                        await releaseProvider.Task.ConfigureAwait(false);
                    };

                    var readTask = tree.ReadAsync(1, serializer).AsTask();
                    await readEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    var disposeTask = Task.Run(() =>
                    {
                        tree.Dispose();
                        store.Dispose();
                    });

                    // Rendezvous proves Dispose actually entered StopAndDrain wait and has not completed yet.
                    await drainEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.False(disposeTask.IsCompleted);

                    // Releasing provider writes full 2048 bytes into destination buffer while ignoring CancellationToken.
                    releaseProvider.TrySetResult();
                    await disposeTask.WaitAsync(TimeSpan.FromSeconds(10));
                    await Record.ExceptionAsync(() => readTask.WaitAsync(TimeSpan.FromSeconds(10)));
                }
                finally
                {
                    releaseProvider.TrySetResult();
                    tree.Dispose();
                    store.Dispose();
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 2. ResetAfterRecovery drains in-flight single + batch reads, rejects old-epoch IOException, and reports Recovering (not Disposed) on InitializeRemoteAsync.
            using (var streamMem = new StreamMemoryManager("spill_remote_recovery_inflight"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new RecordingRangeMemoryProvider();

                using (var store = new SpillStore(alloc, new SpillStoreOptions { RemoteStorageProvider = provider }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var p1 = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 1024);
                    var p2 = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 1024);
                    tree.Write(1, 1, new SerializableObject(new SpillTestPayload(p1), serializer));
                    tree.Write(2, 2, new SerializableObject(new SpillTestPayload(p2), serializer));
                    Assert.Equal(2, await OffloadTreeEntriesForTestAsync(store, tree));

                    var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var drainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseOldEpoch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int throwOldEpochIo = 1;

                    store.RemoteTier!.OnBeforeDrainWaitForTests = () => drainEntered.TrySetResult();
                    provider.OnRangeReadAsync = async (_, _, _, _) =>
                    {
                        readEntered.TrySetResult();
                        await releaseOldEpoch.Task.ConfigureAwait(false);
                        if (Interlocked.Exchange(ref throwOldEpochIo, 0) == 1)
                        {
                            throw new IOException("Delayed old-epoch provider failure.");
                        }
                    };

                    var oldRead = tree.ReadAsync(1, serializer).AsTask();
                    try
                    {
                        await readEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                        var recoveryTask = Task.Run(() => store.ResetAfterRecovery());
                        await drainEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.False(recoveryTask.IsCompleted);

                        // Release old-epoch read which throws IOException; recovery must complete and NOT poison the new epoch.
                        releaseOldEpoch.TrySetResult();
                        await recoveryTask.WaitAsync(TimeSpan.FromSeconds(10));
                        await Record.ExceptionAsync(() => oldRead.WaitAsync(TimeSpan.FromSeconds(10)));

                        Assert.Null(store.TerminalFailure);

                        // Post-recovery reads succeed cleanly.
                        provider.OnRangeReadAsync = null;
                        Assert.Equal(p1, (await tree.ReadAsync(1, serializer)).Data);
                        Assert.Equal(p2, (await tree.ReadAsync(2, serializer)).Data);
                    }
                    finally
                    {
                        releaseOldEpoch.TrySetResult();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public void InitializeAsync_DuringResetAfterRecovery_ThrowsInvalidOperationNotObjectDisposed()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_init_recovering");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            using var provider = new MemoryFileProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions { RemoteStorageProvider = provider }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            {
                Exception? initException = null;
                store.OnBeforeRecoveryDrainForTests = () =>
                {
                    try
                    {
                        store.InitializeRemoteAsync().GetAwaiter().GetResult();
                    }
                    catch (Exception ex)
                    {
                        initException = ex;
                    }
                };

                store.ResetAfterRecovery();
                store.OnBeforeRecoveryDrainForTests = null;

                Assert.IsType<InvalidOperationException>(initException);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task BPlusTreeAndDirectStagingWithYieldingRemoteProvider_ReadsOffloadedPagesWithoutMonitorDeadlock()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_bplustree");
            using var meter = new Meter($"remote_tree_meter_{Guid.NewGuid():N}");
            using var provider = new RecordingRangeMemoryProvider { YieldOnRangeRead = true };
            var tempDir = Path.Combine(Path.GetTempPath(), $"ft_remote_tree_{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);

            try
            {
                using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                }))
                {
                    var options = new StateManagerOptions
                    {
                        PersistentStorage = persistent,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(tempDir, "tmp") },
                        CachePageCount = 32,
                        MinCachePageCount = 16,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        SpillStoreOptions = new SpillStoreOptions
                        {
                            UseSpillStore = true,
                            LocalDirectory = Path.Combine(tempDir, "spill"),
                            RemoteStorageProvider = provider,
                            RemoteBlobTargetBytesForTests = 64 * 1024
                        }
                    };

                    using (var stateManager = new StateManagerSync<int>(options, NullLoggerFactory.Instance, meter, "remote_tree_stream", streamMem))
                    {
                        await stateManager.InitializeAsync();
                        var client = stateManager.GetOrCreateClient("op1");
                        var treeAlloc = streamMem.CreateOperatorMemoryManager("op1");

                        // 1. B+Tree with evicted pages offloaded to the yielding remote provider.
                        var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await client.GetOrCreateTree("main", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
                        {
                            BucketSize = 16,
                            Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                            KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                            ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                            MemoryAllocator = treeAlloc,
                            UseByteBasedPageSizes = false
                        });

                        const int TotalKeys = 2000;
                        string pad = new string('z', 80);
                        for (long i = 0; i < TotalKeys; i++)
                        {
                            await tree.Upsert(i, $"v_{i}_{pad}");
                        }

                        var sync = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;
                        var btreeSpillHandle = (SpillTreeHandle)sync.SpillTreeForTests;
                        Assert.NotNull(stateManager.SpillStoreForTests?.RemoteTier);
                        int moved = await OffloadTreeEntriesForTestAsync(stateManager.SpillStoreForTests!, btreeSpillHandle);
                        Assert.True(moved > 0, "Expected evicted B+Tree pages to move to remote tier.");

                        provider.ClearRangeReads();
                        for (long i = 0; i < TotalKeys; i += 13)
                        {
                            var (found, val) = await tree.GetValue(i);
                            Assert.True(found);
                            Assert.Equal($"v_{i}_{pad}", val);
                        }
                        Assert.True(provider.RangeReadCount > 0);

                        // 2. Direct B-Epsilon staging pages (WriteDirect -> offload -> ReadAndFreeDirectAsync & ReadAndFreeDirectBatchAsync).
                        var directSerializer = new SpillTestPayloadSerializer();
                        using var directHandle = stateManager.SpillStoreForTests!.CreateTreeHandle(SpillPlacementClass.StagingBuffer);
                        var dp1 = SpillStoreTestHelpers.MakeKeyStampedPayload(5001, 1, 16 * 1024);
                        var dp2 = SpillStoreTestHelpers.MakeKeyStampedPayload(5002, 2, 16 * 1024);
                        var dp3 = SpillStoreTestHelpers.MakeKeyStampedPayload(5003, 3, 16 * 1024);
                        directHandle.WriteDirect(5001, new SerializableObject(new SpillTestPayload(dp1), directSerializer));
                        directHandle.WriteDirect(5002, new SerializableObject(new SpillTestPayload(dp2), directSerializer));
                        directHandle.WriteDirect(5003, new SerializableObject(new SpillTestPayload(dp3), directSerializer));

                        Assert.Equal(3, await OffloadTreeEntriesForTestAsync(stateManager.SpillStoreForTests!, directHandle));
                        provider.ClearRangeReads();

                        var directSingle = await directHandle.ReadAndFreeDirectAsync(5001, directSerializer);
                        Assert.Equal(dp1, directSingle.Data);

                        var directBatch = new SpillTestPayload?[2];
                        await directHandle.ReadAndFreeDirectBatchAsync(new long[] { 5002, 5003 }, directSerializer, directBatch);
                        Assert.Equal(dp2, directBatch[0]!.Data);
                        Assert.Equal(dp3, directBatch[1]!.Data);
                        Assert.True(provider.RangeReadCount > 0);
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (!predicate() && DateTime.UtcNow < deadline)
            {
                await Task.Delay(5);
            }
            Assert.True(predicate(), $"Condition did not become true within {timeout}.");
        }

        [Fact]
        public async Task MixedBatch_CompleteAsync_ReleasesLocalChunkPinsBeforeGatedRemoteGroupCompletes()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_mixed_local_first");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new RecordingRangeMemoryProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 16 * 1024
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var remotePayload = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 512);
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(remotePayload), serializer));
                Assert.Equal(1, await OffloadTreeEntriesForTestAsync(store, tree));

                // Key 2 lives in an open local in-memory chunk.
                var localPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 512);
                tree.Write(2, 2, new SerializableObject(new SpillTestPayload(localPayload), serializer));

                var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                provider.OnRangeReadAsync = async (_, _, _, _) =>
                {
                    entered.TrySetResult();
                    await release.Task.ConfigureAwait(false);
                };

                var handle = tree.StartBatchRead(new long[] { 1, 2 })!;
                try
                {
                    await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    var results = new SpillTestPayload?[2];
                    var completeTask = handle.CompleteAsync(serializer, results).AsTask();

                    // Local chunk result populates and releases its chunk pin while the remote range-GET is still gated.
                    var deadline = DateTime.UtcNow.AddSeconds(5);
                    while (Volatile.Read(ref results[1]) == null && DateTime.UtcNow < deadline)
                    {
                        await Task.Yield();
                    }
                    Assert.NotNull(Volatile.Read(ref results[1]));
                    Assert.Equal(localPayload, Volatile.Read(ref results[1])!.Data);
                    Assert.False(completeTask.IsCompleted);

                    release.TrySetResult();
                    await completeTask.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(remotePayload, results[0]!.Data);
                }
                finally
                {
                    release.TrySetResult();
                    await handle.DisposeAsync();
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }
    }
}
