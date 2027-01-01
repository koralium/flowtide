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

using System.Collections.Immutable;
using System.Diagnostics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Vertices
{
    /// <summary>
    /// Provides an output for an <see cref="IngressVertex{TData}"/> to push data and watermarks into the stream.
    /// </summary>
    /// <typeparam name="T">The type of the underlying data payload emitted by this output.</typeparam>
    /// <remarks>
    /// This class acts as a synchronized channel to the downstream <see cref="ITargetBlock{IStreamEvent}"/>. 
    /// It ensures that data and watermarks are safely emitted while respecting the operator's checkpoint locking 
    /// mechanisms and any paused execution states within the ingress lifecycle.
    /// </remarks>
    public class IngressOutput<T> : IDisposable
    {
        private readonly IngressState<T> _ingressState;
        private readonly ITargetBlock<IStreamEvent> _targetBlock;
        private bool _inLock;
        private readonly object _gateLock = new object();
        // The two gates are separate on purpose. The stop gate is set at the stop
        // checkpoint and must survive until the run is torn down, the pause gate is
        // released by a resume. With a single shared gate a resume during a stopping
        // stream would release the stop freeze and deliver data after the stop barrier.
        private volatile TaskCompletionSource? _stopGate;
        private volatile TaskCompletionSource? _pauseGate;
        // The last sent value of each watermark name
        private ImmutableDictionary<string, AbstractWatermarkValue> _sentValues = ImmutableDictionary<string, AbstractWatermarkValue>.Empty;
        private bool _batchAfterWatermark;
        // Values from the last run, each is read when its name is sent since its serializer can be registered until then
        private ImmutableDictionary<string, SentWatermarks.SentValue> _savedValues = ImmutableDictionary<string, SentWatermarks.SentValue>.Empty;

        internal IngressOutput(IngressState<T> ingressState, ITargetBlock<IStreamEvent> targetBlock)
        {
            _ingressState = ingressState;
            _targetBlock = targetBlock;
            _inLock = true;
        }

        /// <summary>
        /// Gets the <see cref="System.Threading.CancellationToken"/> associated with the overarching ingress vertex's lifecycle.
        /// </summary>
        public CancellationToken CancellationToken => _ingressState._tokenSource?.Token ?? throw new NotSupportedException("Token source not set before getting cancellation token");

        /// <summary>
        /// Asynchronously sends a data payload into the dataflow stream.
        /// </summary>
        /// <remarks>
        /// If this throws, the payload is left at the reference count it had on entry and the
        /// caller still owns it. A cancelled send must give back the rent taken here, otherwise
        /// the payload never reaches zero and its buffers are only reclaimed by the finalizer.
        /// </remarks>
        /// <param name="data">The structured data element to be emitted.</param>
        /// <returns>A <see cref="Task"/> that represents the asynchronous send operation.</returns>
        public Task SendAsync(T data)
        {
            if (_stopGate != null || _pauseGate != null)
            {
                // Throws before renting, so there is nothing to give back here.
                return SendAsync_WaitForResume(data);
            }
            if (data is IRentable rentable)
            {
                rentable.Rent(_ingressState._linkCount);
            }
            if (_inLock)
            {
                return SendToTarget(data);
            }
            return SendAsync_Slow(data);
        }

        private async Task SendToTarget(T data)
        {
            try
            {
                _batchAfterWatermark = true;
                if (!await _targetBlock.SendAsync(new StreamMessage<T>(data, _ingressState._currentTime), CancellationToken))
                {
                    CancellationToken.ThrowIfCancellationRequested();
                    throw new OperationCanceledException(CancellationToken);
                }
            }
            catch
            {
                ReleaseRent(data);
                throw;
            }
        }

        /// <summary>
        /// Undoes the rent taken in <see cref="SendAsync"/>. Return decrements by one, so a rent
        /// of the link count needs that many returns.
        /// </summary>
        private void ReleaseRent(T data)
        {
            if (data is IRentable rentable)
            {
                for (int i = 0; i < _ingressState._linkCount; i++)
                {
                    rentable.Return();
                }
            }
        }

        /// <summary>
        /// Waits until both gates are open. The wait observes the cancellation, a sender
        /// parked across a stream failure must throw instead of delivering a stale batch,
        /// the rollback replays the data.
        /// </summary>
        private async Task WaitForGatesAsync()
        {
            while (true)
            {
                var gate = _stopGate ?? _pauseGate;
                if (gate == null)
                {
                    break;
                }
                await gate.Task.WaitAsync(CancellationToken);
            }
            CancellationToken.ThrowIfCancellationRequested();
        }

        private async Task SendAsync_WaitForResume(T data)
        {
            // The output is stopped, for example because the stream is paused. The data is
            // held back and sent after the resume, dropping it would look like a successful
            // send to the caller which then commits its position past the lost data.
            await WaitForGatesAsync();
            await SendAsync(data);
        }

        private async Task SendAsync_Slow(T data)
        {
            // Every await below can throw on cancellation after the caller already rented,
            // so all of them have to give the rent back.
            try
            {
                await EnterCheckpointLock();
                while (_stopGate != null || _pauseGate != null)
                {
                    // A gate was set while this sender waited for the lock, for example the
                    // stop barrier that was injected under it. Sending now would deliver the
                    // data after the barrier, so the lock is released and the send parks. The
                    // data was already rented at the entry check, the send happens here once
                    // the gates open instead of re-dispatching.
                    ExitCheckpointLock();
                    await WaitForGatesAsync();
                    await EnterCheckpointLock();
                }
                _batchAfterWatermark = true;
                if (!await _targetBlock.SendAsync(new StreamMessage<T>(data, _ingressState._currentTime), CancellationToken))
                {
                    CancellationToken.ThrowIfCancellationRequested();
                    throw new OperationCanceledException(CancellationToken);
                }
            }
            catch
            {
                ReleaseRent(data);
                throw;
            }
            finally
            {
                if (_inLock)
                {
                    ExitCheckpointLock();
                }
            }
        }

        /// <summary>
        /// Asynchronously acquires the checkpoint lock.
        /// </summary>
        /// <returns>A <see cref="Task"/> representing the asynchronous lock acquisition.</returns>
        public async Task EnterCheckpointLock()
        {
            Debug.Assert(_ingressState._checkpointLock != null, nameof(_ingressState._checkpointLock));
            await _ingressState._checkpointLock.WaitAsync(CancellationToken).ConfigureAwait(false);
            _inLock = true;
        }

        /// <summary>
        /// Releases the previously acquired checkpoint lock.
        /// </summary>
        public void ExitCheckpointLock()
        {
            Debug.Assert(_ingressState._checkpointLock != null, nameof(_ingressState._checkpointLock));

            _inLock = false;
            _ingressState._checkpointLock.Release();
        }

        internal void Stop()
        {
            lock (_gateLock)
            {
                _stopGate ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        internal void Pause()
        {
            lock (_gateLock)
            {
                _pauseGate ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        internal void Resume()
        {
            TaskCompletionSource? gate;
            lock (_gateLock)
            {
                gate = _pauseGate;
                _pauseGate = null;
            }
            gate?.TrySetResult();
        }

        internal void Fault(Exception exception)
        {
            _targetBlock.Fault(exception);
        }

        internal Task SendCheckpoint(ICheckpointEvent checkpointEvent)
        {
            return _targetBlock.SendAsync(checkpointEvent, CancellationToken);
        }

        internal Task SendLockingEvent(ILockingEvent lockingEvent)
        {
            return _targetBlock.SendAsync(lockingEvent, CancellationToken);
        }

        internal Task SendEvent(IStreamEvent streamEvent)
        {
            return _targetBlock.SendAsync(streamEvent, CancellationToken);
        }

        /// <summary>
        /// Asynchronously emits a <see cref="Watermark"/> interval into the stream to advance the downstream logical time.
        /// </summary>
        /// <remarks>
        /// A value repeated after new data gets a higher <see cref="AbstractWatermarkValue.BatchID"/>, a join drops an unchanged watermark.
        /// </remarks>
        /// <param name="watermark">The structured watermark to propagate.</param>
        /// <returns>A <see cref="Task"/> that represents the asynchronous send operation.</returns>
        public Task SendWatermark(Watermark watermark)
        {
            return SendWatermark(watermark, false);
        }

        /// <summary>
        /// Sends a watermark from another substream unchanged, so it still matches its copies on other paths.
        /// </summary>
        internal Task ForwardWatermark(Watermark watermark)
        {
            return SendWatermark(watermark, true);
        }

        private Task SendWatermark(Watermark watermark, bool forwarded)
        {
            if (_stopGate != null || _pauseGate != null)
            {
                return SendWatermark_WaitForResume(watermark, forwarded);
            }
            Debug.Assert(_ingressState._vertexHandler != null, nameof(_ingressState._vertexHandler));
            watermark.SourceOperatorId = _ingressState._vertexHandler.OperatorId;
            if (_inLock)
            {
                return SendWatermarkToTarget(watermark, forwarded);
            }
            return SendWatermark_Slow(watermark, forwarded);
        }

        /// <summary>
        /// Counts a batch that sent no rows, so separate reads of the same table number their batches alike.
        /// </summary>
        internal void MarkBatch()
        {
            _batchAfterWatermark = true;
        }

        /// <summary>
        /// Counts a watermark that is not sent, the next one then gets the same batch id as if it had been.
        /// </summary>
        internal Watermark SkipWatermark(Watermark watermark)
        {
            Debug.Assert(_inLock, "A checkpoint could save the watermark as sent");
            return NumberBatches(watermark);
        }

        internal SentWatermarks GetSentWatermarks()
        {
            return SentWatermarks.Create(_savedValues, _sentValues, _batchAfterWatermark);
        }

        /// <summary>
        /// Continues the numbering of the run that saved the watermarks.
        /// </summary>
        internal void RestoreSentWatermarks(SentWatermarks sentWatermarks)
        {
            _savedValues = sentWatermarks.Values.ToImmutableDictionary();
            _batchAfterWatermark = sentWatermarks.BatchAfterWatermark;
        }

        private Task SendWatermarkToTarget(Watermark watermark, bool forwarded)
        {
            if (!forwarded)
            {
                watermark = NumberBatches(watermark);
            }
            return _targetBlock.SendAsync(watermark, CancellationToken);
        }

        /// <summary>
        /// Continues the batch ids of repeated values, and raises them when a new batch changed no value.
        /// </summary>
        private Watermark NumberBatches(Watermark watermark)
        {
            var values = watermark.Watermarks as ImmutableDictionary<string, AbstractWatermarkValue> ?? watermark.Watermarks.ToImmutableDictionary();
            if (!_savedValues.IsEmpty)
            {
                ReadSavedValues(values);
            }
            bool anyChanged = false;
            bool anyRenumbered = false;
            int valueCount = 0;
            int knownCount = 0;
            foreach (var kv in values)
            {
                if (kv.Value is null)
                {
                    continue;
                }
                valueCount++;
                if (_sentValues.TryGetValue(kv.Key, out var sent))
                {
                    knownCount++;
                }
                anyRenumbered |= ContinueBatchId(kv.Value, sent, out bool changed) != kv.Value.BatchID;
                anyChanged |= changed;
            }
            if (valueCount == 0)
            {
                return watermark;
            }

            int raise = _batchAfterWatermark && !anyChanged ? 1 : 0;
            if (anyRenumbered || raise > 0)
            {
                var builder = values.ToBuilder();
                foreach (var kv in values)
                {
                    if (kv.Value is null)
                    {
                        continue;
                    }
                    long batchId = ContinueBatchId(kv.Value, _sentValues.GetValueOrDefault(kv.Key), out _) + raise;
                    if (batchId != kv.Value.BatchID)
                    {
                        builder[kv.Key] = kv.Value.WithBatchId(batchId);
                    }
                }
                values = builder.ToImmutable();
                watermark = new Watermark(values, watermark.StartTime, watermark.SourceOperatorId);
            }

            // Names left out of this watermark keep their last value
            _sentValues = valueCount == values.Count && knownCount == _sentValues.Count
                ? values
                : _sentValues.SetItems(values.Where(x => x.Value is not null));
            _batchAfterWatermark = false;
            return watermark;
        }

        private void ReadSavedValues(ImmutableDictionary<string, AbstractWatermarkValue> values)
        {
            foreach (var kv in values)
            {
                if (kv.Value is not null && _savedValues.TryGetValue(kv.Key, out var saved))
                {
                    if (saved.Read() is { } value)
                    {
                        _sentValues = _sentValues.SetItem(kv.Key, value);
                    }
                    _savedValues = _savedValues.Remove(kv.Key);
                }
            }
        }

        private static long ContinueBatchId(AbstractWatermarkValue value, AbstractWatermarkValue? sent, out bool changed)
        {
            changed = sent is null || value.TypeId != sent.TypeId || value.Compare(sent) != 0 || value.BatchID > sent.BatchID;
            return changed ? value.BatchID : sent!.BatchID;
        }

        private async Task SendWatermark_WaitForResume(Watermark watermark, bool forwarded)
        {
            // See SendAsync_WaitForResume, a dropped watermark makes downstream consumers
            // believe the data before it never completed.
            await WaitForGatesAsync();
            await SendWatermark(watermark, forwarded);
        }

        private async Task SendWatermark_Slow(Watermark watermark, bool forwarded)
        {
            try
            {
                await EnterCheckpointLock();
                while (_stopGate != null || _pauseGate != null)
                {
                    // See SendAsync_Slow, a gate set while waiting for the lock must park the
                    // watermark instead of delivering it after the barrier.
                    ExitCheckpointLock();
                    await WaitForGatesAsync();
                    await EnterCheckpointLock();
                }
                await SendWatermarkToTarget(watermark, forwarded);
            }
            finally
            {
                if (_inLock)
                {
                    ExitCheckpointLock();
                }
            }
        }

        /// <summary>
        /// Disposes the <see cref="IngressOutput{T}"/>.
        /// </summary>
        public void Dispose()
        {
            TaskCompletionSource? stopGate;
            TaskCompletionSource? pauseGate;
            lock (_gateLock)
            {
                stopGate = _stopGate;
                _stopGate = null;
                pauseGate = _pauseGate;
                _pauseGate = null;
            }
            // Parked senders wake up and observe the cancellation, every teardown path
            // cancels the token before the outputs are disposed.
            stopGate?.TrySetResult();
            pauseGate?.TrySetResult();
        }
    }
}
