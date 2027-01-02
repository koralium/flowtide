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

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Engine.Distributed
{
    /// <summary>
    /// A distributed stream where all substreams run in the same process.
    /// Built with <see cref="DistributedStreamBuilder"/>.
    /// </summary>
    public sealed class DistributedFlowtideStream : IAsyncDisposable
    {
        private readonly IReadOnlyDictionary<string, Base.Engine.DataflowStream> _substreams;
        private readonly ILogger _logger;
        private readonly object _tickLock = new object();
        private CancellationTokenSource? _tickCancellation;
        private Task? _tickLoop;
        private Task? _cancellingTickLoop;
        private bool _deleted;
        private bool _disposed;

        internal DistributedFlowtideStream(string streamName, IReadOnlyDictionary<string, Base.Engine.DataflowStream> substreams, ILogger? logger)
        {
            StreamName = streamName;
            _substreams = substreams;
            _logger = logger ?? NullLogger.Instance;
        }

        public string StreamName { get; }

        /// <summary>
        /// The substreams by substream name.
        /// </summary>
        public IReadOnlyDictionary<string, Base.Engine.DataflowStream> Substreams => _substreams;

        /// <summary>
        /// Test seam: whether the scheduler tick loops are armed. They run while the stream is started
        /// and are torn down on stop, so a stopped stream does not keep driving its schedulers.
        /// </summary>
        internal bool IsTickLoopRunning
        {
            get
            {
                lock (_tickLock)
                {
                    return _tickCancellation != null;
                }
            }
        }

        /// <summary>
        /// The worst health across all substreams. The stream only processes data correctly
        /// when every substream is healthy, per substream details are available through
        /// <see cref="Substreams"/>.
        /// </summary>
        public Base.FlowtideHealth Health => _substreams.Values.Max(x => x.Health);

        /// <summary>
        /// Starts all substreams and drives their schedulers (no need to call RunAsync). A substream
        /// failure does not fail this call, it is retried in the background and surfaces through the
        /// failure listeners and <see cref="Health"/>. If the start itself throws, the substreams
        /// that did start are stopped before rethrowing.
        /// </summary>
        public async Task StartAsync()
        {
            if (!EnsureTickLoop())
            {
                // Permanently deleted stream: do not arm tick loops; delegate no-op StartAsync to substreams.
                await Task.WhenAll(_substreams.Values.Select(x => x.StartAsync()));
                return;
            }
            try
            {
                await Task.WhenAll(_substreams.Values.Select(x => x.StartAsync()));
            }
            catch
            {
                // The stop is bounded by the drain timeout, and its own failures must not
                // hide the start failure.
                try
                {
                    await Task.WhenAll(_substreams.Values.Select(x => x.StopAsync()));
                }
                catch
                {
                }
                // No substream runs after a failed start, tear down the loops cleanly. A retried
                // start re-arms them.
                await CancelTickLoopAsync();
                throw;
            }
        }

        /// <summary>
        /// Pauses all substreams, they stop emitting data to their sinks until
        /// <see cref="Resume"/> is called. Data exchanged between the substreams pauses with
        /// them since it is produced by the paused operators.
        /// </summary>
        public void Pause()
        {
            foreach (var substream in _substreams.Values)
            {
                substream.Pause();
            }
        }

        /// <summary>
        /// Resumes all substreams after <see cref="Pause"/>.
        /// </summary>
        public void Resume()
        {
            foreach (var substream in _substreams.Values)
            {
                substream.Resume();
            }
        }

        /// <summary>
        /// Drives each substream's <see cref="Base.Engine.DefaultStreamScheduler"/> on its own
        /// independent event-driven loop so a paused or backpressured substream neither stalls nor
        /// causes spinning on the others. Custom schedulers are managed externally.
        /// </summary>
        private bool EnsureTickLoop()
        {
            lock (_tickLock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_deleted || AllSubstreamsDeleted())
                {
                    return false;
                }
                if (_tickCancellation != null)
                {
                    return true;
                }

                List<Base.Engine.DefaultStreamScheduler>? defaultSchedulers = null;
                foreach (var substream in _substreams.Values)
                {
                    if (substream.Scheduler is Base.Engine.DefaultStreamScheduler scheduler)
                    {
                        defaultSchedulers ??= new List<Base.Engine.DefaultStreamScheduler>();
                        defaultSchedulers.Add(scheduler);
                    }
                }

                if (defaultSchedulers == null)
                {
                    // All substreams use custom schedulers managed externally.
                    return true;
                }

                var cts = new CancellationTokenSource();
                _tickCancellation = cts;
                var token = cts.Token;
                var loops = new Task[defaultSchedulers.Count];
                for (int i = 0; i < defaultSchedulers.Count; i++)
                {
                    var scheduler = defaultSchedulers[i];
                    loops[i] = Task.Run(() => scheduler.RunTickLoopAsync(token, _logger, swallowTickExceptions: true));
                }
                _tickLoop = Task.WhenAll(loops);
                return true;
            }
        }

        private bool AllSubstreamsDeleted()
        {
            if (_substreams.Count == 0)
            {
                return false;
            }
            foreach (var substream in _substreams.Values)
            {
                if (substream.State != Base.Engine.StreamStateValue.Deleted)
                {
                    return false;
                }
            }
            return true;
        }

        /// <summary>
        /// Stops all substreams.
        /// The substreams are stopped in parallel since a final checkpoint requires
        /// communication between the substreams.
        /// </summary>
        public async Task StopAsync()
        {
            try
            {
                await Task.WhenAll(_substreams.Values.Select(x => x.StopAsync()));
            }
            finally
            {
                // Stop driving the schedulers even if a substream stop threw. StartAsync's
                // EnsureTickLoop restarts the loops on a restart.
                await CancelTickLoopAsync();
            }
        }

        /// <summary>
        /// Deletes the state of all substreams.
        /// </summary>
        public async Task DeleteAsync()
        {
            try
            {
                await Task.WhenAll(_substreams.Values.Select(x => x.DeleteAsync()));
                lock (_tickLock)
                {
                    _deleted = true;
                }
            }
            finally
            {
                await CancelTickLoopAsync();
            }
        }

        /// <summary>
        /// Cancels and awaits the scheduler tick loops, bounded so a stuck trigger dispatch
        /// cannot hang stop or dispose. Concurrent callers (e.g. DisposeAsync racing StopAsync)
        /// await the same in-flight drain before disposing substreams.
        /// </summary>
        private Task CancelTickLoopAsync()
        {
            CancellationTokenSource? cts;
            Task? tickLoop;
            Task? priorCancel;
            TaskCompletionSource cancelTcs;

            lock (_tickLock)
            {
                if (_tickCancellation == null && _tickLoop == null)
                {
                    return _cancellingTickLoop ?? Task.CompletedTask;
                }
                cts = _tickCancellation;
                _tickCancellation = null;
                tickLoop = _tickLoop;
                _tickLoop = null;
                priorCancel = _cancellingTickLoop;
                cancelTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _cancellingTickLoop = cancelTcs.Task;
            }

            return CompleteCancelTickLoopAsync(cts, tickLoop, priorCancel, cancelTcs);
        }

        private async Task CompleteCancelTickLoopAsync(
            CancellationTokenSource? cts,
            Task? tickLoop,
            Task? priorCancel,
            TaskCompletionSource cancelTcs)
        {
            try
            {
                if (cts != null)
                {
                    cts.Cancel();
                }
                if (priorCancel != null)
                {
                    await priorCancel.ConfigureAwait(false);
                }
                if (tickLoop != null)
                {
                    using var delayCts = new CancellationTokenSource();
                    var delayTask = Task.Delay(TimeSpan.FromSeconds(5), delayCts.Token);
                    var finished = await Task.WhenAny(tickLoop, delayTask).ConfigureAwait(false);
                    if (finished == tickLoop)
                    {
                        delayCts.Cancel();
                        if (tickLoop.IsFaulted)
                        {
                            _logger.LogDebug(tickLoop.Exception, "The trigger tick loop of stream {stream} faulted during shutdown.", StreamName);
                        }
                        cts?.Dispose();
                    }
                    else
                    {
                        _logger.LogWarning("The trigger tick loop of stream {stream} did not stop within the timeout, a trigger dispatch is stuck and the loop is abandoned.", StreamName);
                        if (cts != null)
                        {
                            _ = tickLoop.ContinueWith(
                                static (t, state) =>
                                {
                                    _ = t.Exception;
                                    ((CancellationTokenSource)state!).Dispose();
                                },
                                cts,
                                TaskScheduler.Default);
                        }
                    }
                }
                else
                {
                    cts?.Dispose();
                }
            }
            finally
            {
                lock (_tickLock)
                {
                    if (ReferenceEquals(_cancellingTickLoop, cancelTcs.Task))
                    {
                        _cancellingTickLoop = null;
                    }
                }
                cancelTcs.TrySetResult();
            }
        }

        public async ValueTask DisposeAsync()
        {
            lock (_tickLock)
            {
                _disposed = true;
            }
            // Stop all substreams first, disposing them one by one would have live
            // substreams exchanging data with an already disposed one. The stop is bounded
            // by the drain timeout and dispose must always continue to the disposal.
            try
            {
                await Task.WhenAll(_substreams.Values.Select(x => x.StopAsync()));
            }
            catch
            {
            }
            // Stop the tick loops BEFORE disposing the substreams, so they cannot drive a
            // scheduler tick into a substream whose blocks are being completed and disposed.
            await CancelTickLoopAsync();
            // Disposed in parallel like start, stop and delete, the substreams can wait on
            // each other while shutting down.
            await Task.WhenAll(_substreams.Values.Select(x => x.DisposeAsync().AsTask()));
        }
    }
}
