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

using FlowtideDotNet.AcceptanceTests.Internal;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.ObjectConverter;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.Distributed;
using FlowtideDotNet.Core.Operators.Exchange;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.DistributedMode;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Sql;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using System.Diagnostics;

namespace FlowtideDotNet.AcceptanceTests.Distributed
{
    /// <summary>
    /// Protocol tests for the clean handoff a planned migration uses. Runs the real streams
    /// over the local hub without an Orleans cluster; rebuilding a substream over the same hub
    /// and storage is what a grain activation moving to another silo does.
    /// </summary>
    [Collection("StreamContext test hooks")]
    public class DistributedCleanHandoffTests : IAsyncLifetime
    {
        private record UserKeyRow(long UserKey);

        /// <summary>
        /// A memory file provider whose contents survive the owning storage being disposed,
        /// so a rebuilt substream restores what its predecessor persisted, like durable
        /// storage. Relisting the interface remaps its Dispose to the no-op here.
        /// </summary>
        private sealed class KeepAliveMemoryFileProvider : MemoryFileProvider, Storage.Persistence.Reservoir.IReservoirStorageProvider
        {
            public new void Dispose()
            {
            }
        }

        private const string JoinSql = @"
            INSERT INTO output
            SELECT u.userkey FROM users u
            INNER JOIN orders o ON u.userkey = o.userkey;
            ";

        private readonly MockDatabase _db;
        private readonly DatasetGenerator _generator;
        private readonly List<Base.Engine.DataflowStream> _streams = new List<Base.Engine.DataflowStream>();
        private readonly CancellationTokenSource _tickCancellation = new CancellationTokenSource();
        private Task? _tickLoop;

        public DistributedCleanHandoffTests()
        {
            FastEngineTimings.Apply();
            _db = new MockDatabase();
            _generator = new DatasetGenerator(_db);
        }

        public Task InitializeAsync()
        {
            // Drives the substream schedulers so the sources poll for new data, the same loop
            // the distributed host and the Orleans grains run; StartAsync does not tick them.
            _tickLoop = Task.Run(async () =>
            {
                using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(10));
                var inflightTicks = new Dictionary<Base.Engine.DataflowStream, Task>();
                try
                {
                    while (await timer.WaitForNextTickAsync(_tickCancellation.Token))
                    {
                        List<Base.Engine.DataflowStream> snapshot;
                        lock (_streams)
                        {
                            snapshot = new List<Base.Engine.DataflowStream>(_streams);
                        }
                        foreach (var stream in snapshot)
                        {
                            if (stream.Scheduler is not Base.Engine.DefaultStreamScheduler scheduler)
                            {
                                continue;
                            }
                            // One dispatch in flight per stream, a parked dispatch into a
                            // stopping stream must not stall the others.
                            if (inflightTicks.TryGetValue(stream, out var previous) && !previous.IsCompleted)
                            {
                                continue;
                            }
                            inflightTicks[stream] = Task.Run(async () =>
                            {
                                try
                                {
                                    await scheduler.Tick();
                                }
                                catch
                                {
                                    // A stream mid stop or dispose may reject the tick, the
                                    // next tick reaches it again if it is still running.
                                }
                            });
                        }
                    }
                }
                catch (OperationCanceledException)
                {
                }
            });
            return Task.CompletedTask;
        }

        public async Task DisposeAsync()
        {
            _tickCancellation.Cancel();
            if (_tickLoop != null)
            {
                await _tickLoop;
            }
            _tickCancellation.Dispose();
            List<Base.Engine.DataflowStream> streams;
            lock (_streams)
            {
                streams = new List<Base.Engine.DataflowStream>(_streams);
            }
            foreach (var stream in streams)
            {
                await stream.DisposeAsync();
            }
        }

        /// <summary>
        /// A substream restarted through a clean handoff resumes against its running peer
        /// without any substream being failed or rolled back, and data keeps flowing.
        /// </summary>
        [Fact]
        public async Task SubstreamRestartedThroughACleanHandoffResumesWithoutAnyRollback()
        {
            var testName = "e2e_clean_handoff";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();

            var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            await substream0.StartAsync();
            await substream1.StartAsync();

            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

            // Migrating grain's handoff: stop at a peer-acked checkpoint, dispose.
            await AwaitBounded(substream1.StopAsync(), "handoff stop");
            await substream1.DisposeAsync();
            lock (_streams)
            {
                _streams.Remove(substream1);
            }

            // The "new activation": a fresh stream instance restores the final checkpoint
            // from the same storage and announces the clean handoff at its reconnect.
            substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
            await substream1.StartAsync();

            // Data added after the handoff must flow through both substreams again.
            _generator.Generate(250);
            try
            {
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
            }
            catch
            {
                DumpLogBuffers("resume");
                throw;
            }

            // The clean handoff must not have failed or rolled back anything - a coordinated
            // rollback reports a null exception, so the whole bag must stay empty.
            Assert.Empty(failures);

            await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
        }

        /// <summary>
        /// A clean handoff behind the peer's recorded epoch resumes without any rollback.
        /// </summary>
        [Fact]
        public async Task CleanHandoffBehindTheRecordedEpochResumesWithoutAnyRollback()
        {
            var testName = "e2e_clean_handoff_epoch_behind";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();

            // The instance being moved ran on a silo whose clock is a day ahead.
            var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                communicationFactory: new EpochAheadCommunicationFactory(hub.CreateFactory("substream_1"), TimeSpan.FromDays(1)));
            await substream0.StartAsync();
            await substream1.StartAsync();

            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

            await AwaitBounded(substream1.StopAsync(), "handoff stop");
            await substream1.DisposeAsync();
            lock (_streams)
            {
                _streams.Remove(substream1);
            }

            // The new activation's clock epoch is below what substream_0 recorded.
            substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
            await substream1.StartAsync();

            _generator.Generate(250);
            var logs = _logBuffers["substream_1"];
            string Evidence() =>
                $"failures [{string.Join(", ", failures.Select(f => $"{f.Substream}:{f.Exception?.GetType().Name ?? "rollback"}"))}], " +
                $"re-announces {logs.LinesContaining("re-announcing with a fresh epoch").Count}, " +
                $"group restarts {logs.LinesContaining("this stream restarts the group").Count}";
            try
            {
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
            }
            catch (Exception e)
            {
                DumpLogBuffers("epoch_behind");
                Assert.Fail($"{e.Message} {Evidence()}");
            }

            // The setup must have put the new epoch behind the record.
            Assert.True(logs.LinesContaining("re-announcing with a fresh epoch").Count > 0, Evidence());
            Assert.True(failures.IsEmpty, Evidence());

            await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
        }

        /// <summary>
        /// A crash right after a clean handoff does not roll back below committed versions.
        /// </summary>
        [Fact]
        public async Task CrashRightAfterACleanHandoffDoesNotRollBackBelowCommittedVersions()
        {
            var testName = "e2e_handoff_then_crash";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var restores = new ConcurrentQueue<(string Stream, long Version)>();
            var completed = new ConcurrentDictionary<string, long>();

            Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = (streamName, version) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    restores.Enqueue((streamName, version));
                }
            };
            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    completed.AddOrUpdate(streamName, lastVersion, (_, current) => Math.Max(current, lastVersion));
                }
                return Task.CompletedTask;
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                // Both commit well past the version they started at.
                for (int i = 0; i < 3; i++)
                {
                    _generator.Generate(100);
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                }
                await WaitUntil(
                    () => completed.Count == 2 && completed.Values.All(v => v >= 2),
                    () => "both substreams to commit past their startup version");

                await AwaitBounded(substream1.StopAsync(), "handoff stop");
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }
                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
                await substream1.StartAsync();
                await WaitUntil(
                    () => substream1.State == Base.Engine.StreamStateValue.Running,
                    () => "the handed off substream to reach running");
                var floor = completed.Values.Min();

                // Hard death: no stop, no failure notice, no data exchanged since the reconnect.
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }
                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream1.StartAsync();

                _generator.Generate(100);
                var sw = Stopwatch.StartNew();
                while (true)
                {
                    var below = restores.Where(r => r.Version < floor).ToList();
                    Assert.True(
                        below.Count == 0,
                        $"rolled back below version {floor}, which both substreams committed: {string.Join(", ", below.Select(r => $"{r.Stream} to {r.Version}"))}");
                    if (latestData.TryGetValue("substream_0", out var data) && data.Count == GetExpectedJoinResult().Count)
                    {
                        break;
                    }
                    Assert.True(sw.Elapsed < TimeSpan.FromSeconds(60), "the stream did not recover after the crash");
                    await Task.Delay(25);
                }
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = null;
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
            }
        }

        /// <summary>
        /// Handoff with checkpoints in flight neither wedges nor rolls back.
        /// </summary>
        [Fact]
        public async Task HandoffWithCheckpointsInFlightResumesWithoutAnyRollback()
        {
            var testName = "e2e_handoff_ckpt_inflight";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();

            var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            await substream0.StartAsync();
            await substream1.StartAsync();

            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

            for (int round = 0; round < 3; round++)
            {
                // Triggers not awaited, barriers in flight when stop begins.
                _ = substream0.TriggerCheckpoint();
                _ = substream1.TriggerCheckpoint();

                await AwaitBounded(substream1.StopAsync(), $"handoff stop (round {round})");
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }

                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
                await substream1.StartAsync();

                _generator.Generate(100);
                try
                {
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                }
                catch
                {
                    DumpLogBuffers($"ckpt_inflight_round{round}");
                    throw;
                }
            }

            Assert.Empty(failures);

            await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
        }

        /// <summary>
        /// The safety fence: a reconnect that announces the handoff but restored older (here:
        /// no) state must be refused and fall back to coordinated recovery, so the result
        /// stays complete. Only reachable with state loss, not with the durable Orleans tests.
        /// </summary>
        [Fact]
        public async Task CleanHandoffAnnouncedWithLostStateFallsBackToRecovery()
        {
            var testName = "e2e_handoff_lost_state";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();

            var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            await substream0.StartAsync();
            await substream1.StartAsync();

            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

            await AwaitBounded(substream1.StopAsync(), "handoff stop");
            await substream1.DisposeAsync();
            lock (_streams)
            {
                _streams.Remove(substream1);
            }

            // The restarted instance lost its state: an empty provider replaces the one the
            // handoff persisted into, so it restores nothing and announces the clean handoff
            // at a restore point below the commits the peer already acknowledged.
            fileProviders["substream_1"] = new KeepAliveMemoryFileProvider();
            substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
            await substream1.StartAsync();

            try
            {
                _generator.Generate(250);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);

                // The peer must have refused the clean claim and gone through the coordinated
                // recovery instead of resuming over data the returned substream cannot know.
                Assert.NotEmpty(failures);

                await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
            }
            catch
            {
                // This has flaked under full-suite load (net10, recovery cascade missing the
                // wait deadline); the buffers hold both generations of substream_1.
                DumpLogBuffers("lost_state");
                throw;
            }
        }

        /// <summary>
        /// A clean reconnect resumes startup from the restored watermark names, the running
        /// peer never resends its init watermarks event. When the restored state holds no
        /// watermark names there is nothing to resume from and no init will ever arrive; the
        /// stream must fail over loudly so the recovery reconciles the substreams, not wait
        /// forever. The accept fence makes this state unreachable through honest paths (a
        /// clean reconnect needs an acked commit, and every commit follows the init), so the
        /// peer here is hand driven and answers the handshake with a dishonest clean
        /// reconnect accept.
        /// </summary>
        [Fact]
        public async Task CleanReconnectWithoutRestoredWatermarksFailsOverInsteadOfHanging()
        {
            var testName = "e2e_reconnect_no_watermarks";
            _generator.Generate(100);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();

            // The hand driven peer: serves no events and accepts every handshake as a clean
            // reconnect, the state a zombie accept or corrupted restore would produce.
            var peerHandler = hub.CreateFactory("substream_0").GetCommunicationHandler("substream_1", "substream_0");
            peerHandler.Initialize(
                (targets, count, ct) => Task.FromResult<IReadOnlyList<SubstreamEventData>>(Array.Empty<SubstreamEventData>()),
                _ => Task.CompletedTask,
                (restoreVersion, checkpointEpoch, cleanHandoff, wave) => Task.FromResult(
                    new SubstreamInitializeResponse(notStarted: false, success: true, restoreVersion: restoreVersion, checkpointEpoch: 1, recordedCheckpointEpoch: 0, cleanReconnect: true, wave: wave)),
                (_, _, _) => Task.CompletedTask);

            // A fresh substream: nothing restored, so its read operators hold no watermark
            // names to resume the dishonestly accepted reconnect from.
            var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            await substream1.StartAsync();

            var deadline = Stopwatch.StartNew();
            while (failures.IsEmpty && deadline.Elapsed < TimeSpan.FromSeconds(20))
            {
                await Task.Delay(50);
            }

            Assert.False(failures.IsEmpty,
                "The clean reconnect had no restored watermark names to resume from and no failure was reported: the substream is hanging in startup waiting for an init watermarks event that never comes.");
        }

        /// <summary>
        /// A substream that lost its state restores 0, its peer comes down to 0 and the group recovers the full result.
        /// </summary>
        [Fact]
        public async Task PeerThatLostItsStateBringsTheGroupBackToZero()
        {
            var testName = "e2e_peer_lost_state";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var restores = new ConcurrentQueue<(string Stream, long Version)>();

            // Both substreams commit a checkpoint and stop.
            var hub1 = new LocalSubstreamCommunicationHub();
            var substream0 = BuildSubstream(testName, "substream_0", hub1, fileProviders, latestData, failures, announceCleanHandoff: false);
            var substream1 = BuildSubstream(testName, "substream_1", hub1, fileProviders, latestData, failures, announceCleanHandoff: false);
            await AwaitBounded(substream0.StartAsync(), "first start substream_0");
            await AwaitBounded(substream1.StartAsync(), "first start substream_1");
            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
            await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
            foreach (var stream in new[] { substream0, substream1 })
            {
                await stream.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(stream);
                }
            }

            Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = (streamName, version) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    restores.Enqueue((streamName, version));
                }
            };
            try
            {
                // substream_1 lost its state, it restores 0 while substream_0 restores its checkpoint.
                fileProviders["substream_1"] = new KeepAliveMemoryFileProvider();
                var failuresBefore = failures.Count(f => f.Substream == "substream_1");
                var wedgedBefore = WedgedWarnings();
                var hub2 = new LocalSubstreamCommunicationHub();
                substream0 = BuildSubstream(testName, "substream_0", hub2, fileProviders, latestData, failures, announceCleanHandoff: false);
                substream1 = BuildSubstream(testName, "substream_1", hub2, fileProviders, latestData, failures, announceCleanHandoff: false);
                await AwaitBounded(substream0.StartAsync(), "second start substream_0");
                await AwaitBounded(substream1.StartAsync(), "second start substream_1");

                // The versions are compared once both started, the peer's wave restarts substream_1.
                await WaitUntil(
                    () => restores.Any(r => r.Stream.Contains("substream_0", StringComparison.Ordinal) && r.Version == 0),
                    () => $"substream_0 to come down to version 0, restores: {string.Join(", ", restores.Select(r => $"{r.Stream} to {r.Version}"))}");
                await WaitUntil(
                    () => failures.Count(f => f.Substream == "substream_1") > failuresBefore,
                    () => "substream_1 to restart into the peer's recovery");

                _generator.Generate(100);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);
                // Both roll back, substream_0 from its own FinishStart, neither teardown may stall.
                Assert.Equal(wedgedBefore, WedgedWarnings());
                // Idle first, a stop inside one substream's checkpoint waits out the drain timeout.
                await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);
                await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "final stop");
            }
            catch
            {
                DumpLogBuffers("peer_lost_state");
                throw;
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = null;
            }

            int WedgedWarnings() => _logBuffers["substream_0"].LinesContaining("may be wedged on storage").Count
                + _logBuffers["substream_1"].LinesContaining("may be wedged on storage").Count;
        }

        private readonly ConcurrentDictionary<string, RingBufferLoggerProvider> _logBuffers = new ConcurrentDictionary<string, RingBufferLoggerProvider>();

        /// <summary>
        /// Rule 1: barrier pairing keeps every substream on one version.
        /// </summary>
        [Fact]
        public async Task AllSubstreamsCommitTheSameCheckpointVersionsWhileRunning()
        {
            var testName = "e2e_rule1_running";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var committed = new ConcurrentDictionary<string, long>();

            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    committed.AddOrUpdate(streamName, lastVersion, (_, existing) => Math.Max(existing, lastVersion));
                }
                return Task.CompletedTask;
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();

                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                // One checkpoint proves nothing, both sides start equal.
                for (int i = 0; i < 3; i++)
                {
                    _generator.Generate(150);
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                }

                await AssertCommittedVersionsConverge(committed, "while running", minVersion: 2);

                await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
            }
        }

        /// <summary>
        /// Rule 1: rebuilt substream comes back on its peer's version.
        /// </summary>
        [Fact]
        public async Task AllSubstreamsCommitTheSameCheckpointVersionsAfterACleanHandoff()
        {
            var testName = "e2e_rule1_handoff";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var committed = new ConcurrentDictionary<string, long>();

            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    committed.AddOrUpdate(streamName, lastVersion, (_, existing) => Math.Max(existing, lastVersion));
                }
                return Task.CompletedTask;
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();

                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                // One checkpoint proves nothing, both sides start equal.
                for (int i = 0; i < 3; i++)
                {
                    _generator.Generate(150);
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                }

                await AssertCommittedVersionsConverge(committed, "before the handoff", minVersion: 2);

                await AwaitBounded(substream1.StopAsync(), "handoff stop");
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }

                // Only versions committed after the handoff count.
                long beforeHandoff = committed.Values.DefaultIfEmpty(0).Max();
                committed.Clear();

                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
                await substream1.StartAsync();

                _generator.Generate(250);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                await AssertCommittedVersionsConverge(committed, "after the handoff", minVersion: beforeHandoff);

                await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
            }
        }

        /// <summary>
        /// Lets the commits settle, then requires one version everywhere.
        /// </summary>
        private static Task AssertCommittedVersionsConverge(
            ConcurrentDictionary<string, long> committed,
            string phase,
            int expectedSubstreams = 2,
            long minVersion = 0)
        {
            return AssertCommittedVersionsConverge(
                () => committed.ToArray().ToDictionary(x => x.Key, x => x.Value),
                phase,
                expectedSubstreams,
                minVersion);
        }

        /// <summary>
        /// Polls until versions match, minVersion rejects parking at start.
        /// </summary>
        private static async Task AssertCommittedVersionsConverge(
            Func<Dictionary<string, long>> takeSnapshot,
            string phase,
            int expectedSubstreams = 2,
            long minVersion = 0)
        {
            var deadline = DateTime.UtcNow.AddSeconds(20);
            string snapshot = string.Empty;
            while (DateTime.UtcNow < deadline)
            {
                await Task.Delay(250);
                var pairs = takeSnapshot().OrderBy(x => x.Key).ToList();
                snapshot = string.Join(", ", pairs.Select(x => $"{x.Key}={x.Value}"));
                if (pairs.Count >= expectedSubstreams
                    && pairs.All(x => x.Value >= minVersion)
                    && pairs.Select(x => x.Value).Distinct().Count() == 1)
                {
                    return;
                }
            }
            Assert.Fail($"Substream checkpoint versions did not converge {phase}: {snapshot}");
        }

        private static Dictionary<string, long> HighestVersionPerStream(ConcurrentQueue<(string Stream, long Version)> commits)
        {
            var result = new Dictionary<string, long>();
            foreach (var (stream, version) in commits.ToArray())
            {
                result[stream] = result.TryGetValue(stream, out var existing) ? Math.Max(existing, version) : version;
            }
            return result;
        }

        /// <summary>
        /// Rule 3: paired checkpoints carry one version on both substreams.
        /// </summary>
        [Fact]
        public async Task PairedCheckpointsCarryTheSameVersionOnBothSubstreams()
        {
            var testName = "e2e_rule3_pairing";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var pairings = new ConcurrentQueue<(string Stream, long Peer, long Local)>();

            SubstreamReadOperator.PairedCheckpointHookForTests = (streamName, peerVersion, localVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    pairings.Enqueue((streamName, peerVersion, localVersion));
                }
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();

                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                for (int i = 0; i < 3; i++)
                {
                    _generator.Generate(150);
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                }
                AssertPairedVersionsMatch(pairings, "while running");

                // Handoff pairing unchanged; tight bound, AwaitBounded hides drain timeouts.
                var handoffStop = Stopwatch.StartNew();
                await AwaitBounded(substream1.StopAsync(), "handoff stop");
                handoffStop.Stop();
                Assert.True(
                    handoffStop.Elapsed < FastEngineTimings.StopDrainTimeout,
                    $"The handoff stop took {handoffStop.Elapsed}, a drain timeout is being burned.");
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }

                pairings.Clear();
                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
                await substream1.StartAsync();

                _generator.Generate(250);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                for (int i = 0; i < 3; i++)
                {
                    _generator.Generate(150);
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                }
                AssertPairedVersionsMatch(pairings, "after the handoff");

                await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
            }
            finally
            {
                SubstreamReadOperator.PairedCheckpointHookForTests = null;
            }
        }

        /// <summary>
        /// Drifted peer barrier is fatal, both substreams recover.
        /// </summary>
        [Fact]
        public async Task ADriftedPeerBarrierFailsAndRecovers()
        {
            var testName = "e2e_drift_fatal";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var restores = new ConcurrentQueue<(string Stream, long Version)>();
            int drifted = 0;

            Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = (streamName, version) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    restores.Enqueue((streamName, version));
                }
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                // One drifted barrier at substream_0, then versions must reconcile.
                SubstreamReadOperator.PeerBarrierVersionForTests = (streamName, version) =>
                {
                    if (streamName.Contains(testName, StringComparison.Ordinal)
                        && streamName.Contains("substream_0", StringComparison.Ordinal)
                        && Interlocked.CompareExchange(ref drifted, 1, 0) == 0)
                    {
                        return version + 1;
                    }
                    return version;
                };
                _generator.Generate(150);
                await WaitUntil(() => Volatile.Read(ref drifted) == 1, () => "a peer barrier to pair at substream_0");
                await WaitUntil(
                    () => failures.Any(f => f.Substream == "substream_0" && f.Exception != null),
                    () => "substream_0 to fail on the drifted barrier");
                await WaitUntil(
                    () => restores.Any(r => r.Stream.Contains("substream_0", StringComparison.Ordinal)),
                    () => "substream_0 to roll back");

                _generator.Generate(150);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);
            }
            finally
            {
                SubstreamReadOperator.PeerBarrierVersionForTests = null;
                Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = null;
            }
        }

        /// <summary>
        /// Every pairing matched, enough of them to prove exchange.
        /// </summary>
        private static void AssertPairedVersionsMatch(ConcurrentQueue<(string Stream, long Peer, long Local)> pairings, string phase)
        {
            var observed = pairings.ToArray();
            Assert.True(observed.Length >= 4, $"Too few paired checkpoints {phase} to prove anything, saw {observed.Length}.");
            Assert.True(
                observed.Select(x => x.Stream).Distinct().Count() > 1,
                $"Only one substream paired {phase}, the plan is not exchanging: {string.Join("; ", observed.Select(x => x.Stream).Distinct())}");

            var mismatched = observed.Where(x => x.Peer != x.Local).ToList();
            Assert.True(
                mismatched.Count == 0,
                $"Paired checkpoints carried different versions {phase}: {string.Join("; ", mismatched.Select(x => $"{x.Stream} peer={x.Peer} local={x.Local}"))}");
        }

        /// <summary>
        /// Rule 4: failure after handoff lands everyone on one version.
        /// </summary>
        [Fact]
        public async Task AllSubstreamsRollBackToTheSameVersionOnFailure()
        {
            var testName = "e2e_rule4_rollback";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var commits = new ConcurrentQueue<(string Stream, long Version)>();

            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    commits.Enqueue((streamName, lastVersion));
                }
                return Task.CompletedTask;
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();

                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                // Clean handoff first, that makes the versions differ.
                await AwaitBounded(substream1.StopAsync(), "handoff stop");
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }
                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
                await substream1.StartAsync();

                _generator.Generate(250);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                // Fail the sink owner, rollback must reach both.
                await substream0.StopAsync();
                await substream0.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream0);
                }
                substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false, egressCrashOnCheckpointCount: 1);
                await substream0.StartAsync();

                _generator.Generate(250);

                // Data must survive the rollback, versions alone prove nothing.
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);

                commits.Clear();
                _generator.Generate(100);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);

                await AssertCommittedVersionsConverge(
                    () => HighestVersionPerStream(commits),
                    "after the failure",
                    expectedSubstreams: 2,
                    minVersion: 2);

                await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
            }
        }

        /// <summary>
        /// Rule 4: failover restart resets nobody to the start version.
        /// </summary>
        [Fact]
        public async Task AFailoverRestartDoesNotDragTheSubstreamsBackToTheStartVersion()
        {
            var testName = "e2e_rule4_stale";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var commits = new ConcurrentQueue<(string Stream, long Version)>();

            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    commits.Enqueue((streamName, lastVersion));
                }
                return Task.CompletedTask;
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();

                // Run the versions far above the start first.
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                for (int i = 0; i < 6; i++)
                {
                    _generator.Generate(200);
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                }

                long HighestFor(string name) => commits.ToArray()
                    .Where(c => c.Stream.EndsWith(name, StringComparison.Ordinal))
                    .Select(c => c.Version)
                    .DefaultIfEmpty(0)
                    .Max();

                long peerBeforeRestart = HighestFor("substream_0");
                long restartingBeforeRestart = HighestFor("substream_1");
                Assert.True(restartingBeforeRestart > 5, $"Not enough checkpoints to be meaningful, substream_1 was at {restartingBeforeRestart}.");

                // Failover restart, no clean handoff, handshake reconciliation runs.
                await substream1.StopAsync();
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }
                commits.Clear();
                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream1.StartAsync();

                _generator.Generate(200);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);

                long LowestAfterRestartFor(string name) => commits.ToArray()
                    .Where(c => c.Stream.EndsWith(name, StringComparison.Ordinal))
                    .Select(c => c.Version)
                    .DefaultIfEmpty(-1)
                    .Min();

                // Math.Min against the peer's start version would zero it.
                long restartingAfter = LowestAfterRestartFor("substream_1");
                Assert.True(
                    restartingAfter >= restartingBeforeRestart - 2,
                    $"The restarting substream was reset: it was at {restartingBeforeRestart} and resumed at {restartingAfter}.");

                long peerAfter = LowestAfterRestartFor("substream_0");
                Assert.True(
                    peerAfter >= peerBeforeRestart - 2,
                    $"The running peer was dragged back: it was at {peerBeforeRestart} and resumed at {peerAfter}.");

                await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
            }
        }

        /// <summary>
        /// Rule 4, three substreams: pairwise negotiation still converges everyone.
        /// </summary>
        [Fact]
        public async Task AllThreeSubstreamsRollBackToTheSameVersionOnFailure()
        {
            var testName = "e2e_rule4_three";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var commits = new ConcurrentQueue<(string Stream, long Version)>();

            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    commits.Enqueue((streamName, lastVersion));
                }
                return Task.CompletedTask;
            };
            try
            {
                // Sink lives on substream_0, its crash fails the stream.
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false, egressCrashOnCheckpointCount: 1, substreamCount: 3);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false, substreamCount: 3);
                var substream2 = BuildSubstream(testName, "substream_2", hub, fileProviders, latestData, failures, announceCleanHandoff: false, substreamCount: 3);
                await substream0.StartAsync();
                await substream1.StartAsync();
                await substream2.StartAsync();

                _generator.Generate(250);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);

                Assert.True(failures.Any(f => f.Exception != null), "No substream failed, the sink crash did not fire.");

                commits.Clear();
                // One delta can coalesce into a single commit, minVersion 2 needs two.
                for (int i = 0; i < 2; i++)
                {
                    _generator.Generate(100);
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);
                }

                await AssertCommittedVersionsConverge(
                    () => HighestVersionPerStream(commits),
                    "after the failure with three substreams",
                    expectedSubstreams: 3,
                    minVersion: 2);

                await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync(), substream2.StopAsync()), "coordinated stop");
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
            }
        }

        /// <summary>
        /// Rule 2: negotiated rollback version available on every substream.
        /// </summary>
        [Fact]
        public async Task TheNegotiatedRollbackVersionIsAvailableOnEverySubstream()
        {
            var testName = "e2e_rule2_available";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();

            var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false, egressCrashOnCheckpointCount: 1);
            var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            await substream0.StartAsync();
            await substream1.StartAsync();

            _generator.Generate(250);
            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);

            Assert.True(failures.Any(f => f.Exception != null), "No substream failed, the sink crash did not fire.");

            // Missing version throws out of recovery, stream retries forever.
            var recoveryFailures = failures
                .Where(f => f.Exception != null && f.Exception.ToString().Contains("not found for recovery", StringComparison.OrdinalIgnoreCase))
                .ToList();
            Assert.True(
                recoveryFailures.Count == 0,
                $"A negotiated rollback version was not available: {string.Join(" | ", recoveryFailures.Select(f => f.Substream + ": " + f.Exception!.Message))}");

            // Rollback must settle, a stream stuck retrying never produces.
            _generator.Generate(100);
            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);

            await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
        }

        /// <summary>
        /// Failure with the peer away must not lose in-flight rows.
        /// </summary>
        [Fact]
        public async Task AFailureDuringACleanHandoffKeepsTheRowsInFlight()
        {
            await RunFailureUnderLoad("e2e_handoff_loss", HandoffFailureMode.WhilePeerIsAway);
        }

        /// <summary>
        /// Control: same failure without a handoff, must stay green.
        /// </summary>
        [Fact]
        public async Task AFailureWithoutACleanHandoffKeepsTheRowsInFlight()
        {
            await RunFailureUnderLoad("e2e_nohandoff_loss", HandoffFailureMode.NoHandoff);
        }

        /// <summary>
        /// Control: pair commits past the handoff version before failing.
        /// </summary>
        [Fact]
        public async Task AFailureAfterAHandoffHasSettledKeepsTheRowsInFlight()
        {
            await RunFailureUnderLoad("e2e_settled_loss", HandoffFailureMode.AfterHandoffSettled);
        }

        private enum HandoffFailureMode
        {
            // Fail with the peer gone, pinned on the handoff version.
            WhilePeerIsAway,
            // Fail with no handoff anywhere in the run.
            NoHandoff,
            // Hand off, return, let the pair commit before failing.
            AfterHandoffSettled,
        }

        private const string InjectedFailureMessage = "Injected failure for the handoff loss test";

        /// <summary>
        /// Loads, optionally hands substream_1 off, fails substream_0 per mode.
        /// </summary>
        private async Task RunFailureUnderLoad(string testName, HandoffFailureMode mode)
        {
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var commits = new ConcurrentQueue<(string Stream, long Version)>();
            var restores = new ConcurrentQueue<(string Stream, long Version)>();
            bool withHandoff = mode != HandoffFailureMode.NoHandoff;

            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    commits.Enqueue((streamName, lastVersion));
                }
                return Task.CompletedTask;
            };
            Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = (streamName, version) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    restores.Enqueue((streamName, version));
                }
            };
            try
            {

                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();

                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                // Load runs through the handoff, that strands the rows.
                using var loadDone = new CancellationTokenSource();
                var load = Task.Run(async () =>
                {
                    while (!loadDone.IsCancellationRequested)
                    {
                        _generator.Generate(25);
                        await Task.Delay(25);
                    }
                });

                if (withHandoff)
                {
                    // Two peer commits, not a sleep, guarantee rows in flight.
                    await WaitForCommitsToAdvance(commits, "substream_0", 2);
                    await AwaitBounded(substream1.StopAsync(), "handoff stop");
                    await substream1.DisposeAsync();
                    lock (_streams)
                    {
                        _streams.Remove(substream1);
                    }
                }
                else
                {
                    // Same shape as the handoff run, only the handoff differs.
                    await WaitForCommitsToAdvance(commits, "substream_0", 2);
                }

                int StayingCommits() => commits.Count(x => x.Stream.Contains("substream_0", StringComparison.Ordinal));
                var commitsAtHandoff = StayingCommits();

                if (mode == HandoffFailureMode.AfterHandoffSettled)
                {
                    // Back and past the handoff version before the failure.
                    substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
                    await substream1.StartAsync();
                    await WaitForCommitsToAdvance(commits, "substream_0", 3);
                }

                var commitsAtFailure = StayingCommits();

                await substream0.InjectFailureForTests(new CrashException(InjectedFailureMessage));

                if (mode == HandoffFailureMode.WhilePeerIsAway)
                {
                    substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
                    await substream1.StartAsync();
                }

                loadDone.Cancel();
                await load;

                // Sink publishes on a watermark, nudge the final state out.
                _generator.Generate(50);

                // Nothing below counts unless the injected failure landed.
                bool InjectedFailureSeen() => failures.Any(f => f.Exception != null && f.Exception.ToString().Contains(InjectedFailureMessage, StringComparison.Ordinal));
                await WaitUntil(
                    InjectedFailureSeen,
                    () => $"the injected failure to be reported, so nothing rolled back and the run proves nothing. Reported: {string.Join(" | ", failures.Where(f => f.Exception != null).Select(f => f.Substream + ": " + f.Exception!.Message))}");

                // Only the failed substream rolls back, a rebuilt peer restores.
                await WaitUntil(
                    () => restores.Any(r => r.Stream.Contains("substream_0", StringComparison.Ordinal)),
                    () => $"the staying substream to roll back. Saw: {string.Join(", ", restores.Select(r => r.Stream + "=" + r.Version))}");

                if (mode == HandoffFailureMode.WhilePeerIsAway)
                {
                    // Pinned on the handoff version, a commit voids the run.
                    Assert.True(
                        commitsAtFailure == commitsAtHandoff,
                        $"The staying substream committed {commitsAtFailure - commitsAtHandoff} times while its peer was away, so the rollback did not land on the handoff version and this run proves nothing.");
                }
                else if (mode == HandoffFailureMode.AfterHandoffSettled)
                {
                    // Counterpart, only meaningful past the handoff version.
                    Assert.True(
                        commitsAtFailure > commitsAtHandoff,
                        "The staying substream never committed after the handoff, so the rollback landed on the handoff version and this is not the settled case.");
                }

                // Every row survives the rollback, a shortfall is stranded rows.
                try
                {
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);
                }
                catch (Exception sinkFailure)
                {
                    // Rare and load dependent, dump the failing run's logs.
                    DumpLogBuffers($"rows_in_flight_{mode}");
                    if (latestData.TryGetValue("substream_0", out var actualRows))
                    {
                        using var expectedRows = BatchConverter.ConvertToBatchSorted(GetExpectedJoinResult(), GlobalMemoryManager.Instance);
                        throw new Exception($"{sinkFailure.Message} | {DescribeRowDifference(expectedRows, actualRows)}", sinkFailure);
                    }
                    throw;
                }

                await AwaitBounded(Task.WhenAll(substream0.StopAsync(), substream1.StopAsync()), "coordinated stop");
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
                Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = null;
            }
        }

        // Peer answers late, still inside the drain timeout.
        private static readonly TimeSpan LatePeerInterval = TimeSpan.FromMilliseconds(3200);
        // Long enough that a stop lands on a parked barrier.
        private static readonly TimeSpan ParkedBarrierInterval = TimeSpan.FromSeconds(3);

        private sealed record HandoffObservation(
            ConcurrentDictionary<string, EventBatchData> LatestData,
            ConcurrentBag<(string Substream, Exception? Exception)> Failures,
            List<(string Stream, long Peer, long Local)> PairingsDuringStop,
            TimeSpan StopDuration,
            RingBufferLoggerProvider LeavingLog);

        /// <summary>
        /// Stop never pairs a late barrier at an uncommitted version.
        /// </summary>
        [Fact]
        public async Task StopDrainCycleMustNotPairAtAVersionItNeverCommits()
        {
            var run = await RunHandoffUnderLoad("e2e_drain_attest", LatePeerInterval, null, TimeSpan.FromMilliseconds(100));

            Assert.True(
                run.StopDuration > FastEngineTimings.StopDrainTimeout / 2,
                $"The peer answered within {run.StopDuration}, the late answer was not exercised.");
            Assert.True(run.PairingsDuringStop.Count > 0, "The stop never paired the late peer barrier.");
            var mismatched = run.PairingsDuringStop.Where(p => p.Peer != p.Local).ToList();
            Assert.True(
                mismatched.Count == 0,
                $"A stop drain cycle paired the peer's barrier at a version it never commits and attested it as covered: {string.Join("; ", mismatched.Select(p => $"peer={p.Peer} local={p.Local}"))}");
        }

        /// <summary>
        /// Stop with an unanswered peer fails, commits no unmatched cut.
        /// </summary>
        [Fact]
        public async Task StopWithoutAPeerAnswerMustNotCommitAnUnmatchedCut()
        {
            var testName = "e2e_unanswered_stop";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var commits = new ConcurrentQueue<(string Stream, long Version)>();
            var pairings = new ConcurrentQueue<(string Stream, long Peer, long Local)>();
            var restores = new ConcurrentQueue<(string Stream, long Version)>();
            var peerGate = new FetchGate();

            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    commits.Enqueue((streamName, lastVersion));
                }
                return Task.CompletedTask;
            };
            Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = (streamName, version) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    restores.Enqueue((streamName, version));
                }
            };
            SubstreamReadOperator.PairedCheckpointHookForTests = (streamName, peerVersion, localVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    pairings.Enqueue((streamName, peerVersion, localVersion));
                }
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                    communicationFactory: new GatedCommunicationFactory(hub.CreateFactory("substream_0"), peerGate));
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                // Idle before the gate closes, a cycle in flight would pair.
                await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);
                // Peer's fetch held, it never sees the stop barrier.
                await peerGate.CloseAsync();

                var pairingsBefore = pairings.ToArray().Length;
                var commitsBefore = commits.ToArray().Length;
                var stopwatch = Stopwatch.StartNew();
                await AwaitBounded(substream1.StopAsync(), "stop against a peer that never answers");
                stopwatch.Stop();
                var pairingsDuringStop = pairings.ToArray().Skip(pairingsBefore)
                    .Where(p => p.Stream.Contains("substream_1", StringComparison.Ordinal))
                    .ToList();
                var cyclesDuringStop = commits.ToArray().Skip(commitsBefore)
                    .Where(c => c.Stream.Contains("substream_1", StringComparison.Ordinal))
                    .ToList();
                // Reopen before the asserts, never leave the peer parked.
                peerGate.Open();

                Assert.True(
                    stopwatch.Elapsed >= FastEngineTimings.StopDrainTimeout,
                    $"The stop finished after {stopwatch.Elapsed} without the peer's barrier, before the drain timeout.");
                Assert.True(pairingsDuringStop.Count == 0, "The stop paired a barrier the peer never sent.");
                Assert.True(
                    cyclesDuringStop.Count == 0,
                    $"The stop committed {cyclesDuringStop.Count} cycle(s) without the peer's barrier, a cut the peer never took.");
                Assert.NotEmpty(_logBuffers["substream_1"].LinesContaining("failing the stop so both substreams recover"));

                // Not a clean handoff, both continue from one version.
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }
                pairings.Clear();
                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream1.StartAsync();
                _generator.Generate(250);
                try
                {
                    await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);
                }
                catch
                {
                    DumpLogBuffers("unanswered_stop");
                    throw;
                }

                var rollbackVersions = restores.Select(r => r.Version).Distinct().ToList();
                Assert.True(
                    rollbackVersions.Count <= 1,
                    $"The substreams rolled back to different versions: {string.Join(", ", restores.Select(r => r.Stream + "=" + r.Version))}");
                var afterRestart = pairings.ToArray();
                Assert.True(afterRestart.Length > 0, "The substreams never paired a checkpoint after the recovery.");
                var mismatched = afterRestart.Where(p => p.Peer != p.Local).ToList();
                Assert.True(
                    mismatched.Count == 0,
                    $"The substreams continue on different versions after the failed stop: {string.Join("; ", mismatched.Select(p => $"{p.Stream} peer={p.Peer} local={p.Local}"))}");
            }
            finally
            {
                // Belt and braces if the stop timed out first.
                peerGate.Open();
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
                Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = null;
                SubstreamReadOperator.PairedCheckpointHookForTests = null;
            }
        }

        /// <summary>
        /// Drain polls readiness, mints no cycles, notifies only written versions.
        /// </summary>
        [Fact]
        public async Task StopDrainCyclesWithoutACommitMustNotNotifyCheckpointComplete()
        {
            var testName = "e2e_drain_notify";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var commits = new ConcurrentQueue<(string Stream, long Version)>();
            int notifications = 0;
            var peerGate = new FetchGate();

            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    commits.Enqueue((streamName, lastVersion));
                }
                return Task.CompletedTask;
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                    communicationFactory: new GatedCommunicationFactory(hub.CreateFactory("substream_0"), peerGate));
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                    configure: builder =>
                    {
                        // Parked peer barrier pairs the stop, only the target waits.
                        builder.SetMinimumTimeBetweenCheckpoint(ParkedBarrierInterval);
                        builder.WithCheckpointListener(new NotificationReciever(() => Interlocked.Increment(ref notifications)));
                    });
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                using var loadDone = new CancellationTokenSource();
                var load = Task.Run(async () =>
                {
                    while (!loadDone.IsCancellationRequested)
                    {
                        _generator.Generate(25);
                        await Task.Delay(25);
                    }
                });
                await WaitForCommitsToAdvance(commits, "substream_1", 1);
                await Task.Delay(500);

                // Peer never fetches the stop barrier, drain polls to timeout.
                await peerGate.CloseAsync();
                var commitsBefore = commits.ToArray().Length;
                var notificationsBefore = Volatile.Read(ref notifications);
                var stopwatch = Stopwatch.StartNew();
                await AwaitBounded(substream1.StopAsync(), "stop against a peer that never fetches");
                stopwatch.Stop();
                // Commit hook runs once per stop cycle, committed or not.
                var cyclesDuringStop = commits.ToArray().Skip(commitsBefore)
                    .Where(c => c.Stream.Contains("substream_1", StringComparison.Ordinal))
                    .Select(c => c.Version)
                    .ToList();
                var versionsSeen = cyclesDuringStop.Distinct().Count();
                var notificationsDuringStop = Volatile.Read(ref notifications) - notificationsBefore;
                peerGate.Open();
                loadDone.Cancel();
                await load;

                Assert.True(
                    stopwatch.Elapsed >= FastEngineTimings.StopDrainTimeout,
                    $"The stop finished after {stopwatch.Elapsed}, the drain never had to wait for the peer.");
                Assert.True(
                    cyclesDuringStop.Count == 1,
                    $"The drain ran {cyclesDuringStop.Count} stop checkpoint cycles; after the committing one it must poll readiness without checkpointing.");
                Assert.True(
                    notificationsDuringStop <= versionsSeen,
                    $"The stop raised {notificationsDuringStop} checkpoint complete notifications while the commit hook reported only {versionsSeen} distinct versions, drain cycles that wrote nothing notified as if they had committed.");
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
            }
        }

        /// <summary>
        /// Rows fetched behind a parked barrier never pass the stop.
        /// </summary>
        [Fact]
        public async Task StopMustNotForwardRowsFetchedBehindAParkedPeerBarrier()
        {
            var run = await RunHandoffUnderLoad("e2e_parked_cut", null, ParkedBarrierInterval, TimeSpan.FromMilliseconds(500));

            Assert.Empty(run.LeavingLog.LinesContaining("failing the stop so both substreams recover"));
            Assert.True(run.PairingsDuringStop.Count > 0, "The stop did not pair a parked peer barrier, the window was missed.");
            var leaked = run.LeavingLog.LinesContaining("rows after the stop barrier");
            Assert.True(
                leaked.Count == 0,
                $"Rows fetched behind the barrier the stop paired against were forwarded past the stop barrier and are committed by nobody: {string.Join(" | ", leaked.Take(3))}");
        }

        /// <summary>
        /// Rows behind the paired barrier survive the handoff.
        /// </summary>
        [Fact]
        public async Task RowsBehindTheBarrierAStopPairedAgainstMustSurviveTheHandoff()
        {
            var run = await RunHandoffUnderLoad("e2e_parked_rows", null, ParkedBarrierInterval, TimeSpan.FromMilliseconds(500));

            Assert.True(run.PairingsDuringStop.Count > 0, "The stop did not pair a parked peer barrier, the window was missed.");
            await AssertRowsSurvived(run, "parked_rows");
            Assert.Empty(run.Failures);
        }

        /// <summary>
        /// Stopping substream answers retry, never accepts a clean handoff.
        /// </summary>
        [Fact]
        public async Task StoppingSubstreamMustNotAcceptACleanHandoff()
        {
            var testName = "e2e_handoff_into_drain";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();

            // The returning substreams handoff request must land inside the drain.
            var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                configure: builder => builder.SetStopDrainTimeout(TimeSpan.FromSeconds(15)));
            var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            await substream0.StartAsync();
            await substream1.StartAsync();
            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

            // Idle before the handoff, a cycle started after it parks.
            await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);
            // Clean handoff, peer consumes the stop barrier, nothing pending.
            await AwaitBounded(substream1.StopAsync(), "handoff stop");
            await substream1.DisposeAsync();
            lock (_streams)
            {
                _streams.Remove(substream1);
            }

            // Peer drains with nobody fetching, the handoff returns into it.
            var peerStop = substream0.StopAsync();
            await WaitUntil(
                () => _logBuffers["substream_0"].LinesContaining("Shutdown checkpoint done").Count > 0,
                () => "the peer's committing stop cycle to finish");
            substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
            await substream1.StartAsync();

            // Rows produced during the drain, what a resumed reader dequeues.
            using var loadDone = new CancellationTokenSource();
            var load = Task.Run(async () =>
            {
                while (!loadDone.IsCancellationRequested)
                {
                    _generator.Generate(25);
                    await Task.Delay(25);
                }
            });
            await AwaitBounded(peerStop, "peer stop during the handoff return");
            loadDone.Cancel();
            await load;

            Assert.NotEmpty(_logBuffers["substream_0"].LinesContaining("while this stream is stopping, answering retry"));
            Assert.Empty(_logBuffers["substream_0"].LinesContaining("reconnected from a clean handoff"));

            // Peer returns cleanly too, every row present without a failure.
            await substream0.DisposeAsync();
            lock (_streams)
            {
                _streams.Remove(substream0);
            }
            substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
            await substream0.StartAsync();
            _generator.Generate(50);
            try
            {
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);
            }
            catch (Exception sinkFailure)
            {
                DumpLogBuffers("handoff_into_drain");
                if (latestData.TryGetValue("substream_0", out var actualRows))
                {
                    using var expectedRows = BatchConverter.ConvertToBatchSorted(GetExpectedJoinResult(), GlobalMemoryManager.Instance);
                    throw new Exception($"{sinkFailure.Message} | {DescribeRowDifference(expectedRows, actualRows)}", sinkFailure);
                }
                throw;
            }
        }

        /// <summary>
        /// Returning substream waits out the drain, start budget unspent.
        /// </summary>
        [Fact]
        public async Task ReturningSubstreamWaitsWhileItsPeerDrains()
        {
            var testName = "e2e_wait_for_drain";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            // Start budget in slices: 1+2+3, then 4 slice cap.
            var slice = TimeSpan.FromMilliseconds(SubstreamCommunicationPoint.NotStartedRetrySliceMs);
            var startBudget = slice * (6 + 4 * 29);
            // The drain timeout must outlast the start budget.
            var peerDrainTimeout = startBudget * 3;

            var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                configure: builder => builder.SetStopDrainTimeout(peerDrainTimeout));
            var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            await substream0.StartAsync();
            await substream1.StartAsync();
            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

            // Idle before the handoff, a cycle started after it parks.
            await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);
            // substream_1 hands off cleanly, the peer consumes its stop barrier.
            await AwaitBounded(substream1.StopAsync(), "handoff stop");
            await substream1.DisposeAsync();
            lock (_streams)
            {
                _streams.Remove(substream1);
            }
            await Task.Delay(300);

            // Peer drains with nobody fetching, the handoff waits it out.
            var stopwatch = Stopwatch.StartNew();
            var peerStop = substream0.StopAsync();
            await WaitUntil(
                () => _logBuffers["substream_0"].LinesContaining("Shutdown checkpoint done").Count > 0,
                () => "the peer's committing stop cycle to finish");
            substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
            var returningStart = substream1.StartAsync();
            await AwaitBounded(peerStop, "peer stop");
            stopwatch.Stop();
            Assert.True(
                stopwatch.Elapsed > startBudget,
                $"The peer drained for {stopwatch.Elapsed}, inside the start budget of {startBudget}; the wait was not exercised.");

            // Peer replaced at once, the returning substream finishes starting.
            await substream0.DisposeAsync();
            lock (_streams)
            {
                _streams.Remove(substream0);
            }
            substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            await substream0.StartAsync();
            await AwaitBounded(returningStart, "returning substream start");

            Assert.DoesNotContain(failures, f => f.Substream == "substream_1" && f.Exception != null);
        }

        /// <summary>
        /// Handoff accept resumes every reader or none, never half.
        /// </summary>
        [Fact]
        public async Task HandoffAcceptResumesEveryReaderOrNone()
        {
            var testName = "e2e_half_resume";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            Base.Engine.DataflowStream? staying = null;
            Task? peerStop = null;
            int armed = 1;
            int fired = 0;
            using var stopDispatched = new ManualResetEventSlim();

            Base.Engine.Internal.StateMachine.StreamContext.ScheduledCheckpointFiredHookForTests = streamName =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal) &&
                    streamName.Contains("substream_0", StringComparison.Ordinal) && Volatile.Read(ref armed) == 0)
                {
                    stopDispatched.Set();
                }
            };

            // First reader resumed, a stop lands before the next one.
            SubstreamReadOperator.ResumedHookForTests = (streamName, readOperator) =>
            {
                if (!streamName.Contains(testName, StringComparison.Ordinal) || !streamName.Contains("substream_0", StringComparison.Ordinal))
                {
                    return;
                }
                if (Interlocked.CompareExchange(ref armed, 0, 1) != 1)
                {
                    return;
                }
                peerStop = staying!.StopAsync();
                Volatile.Write(ref fired, 1);
                // The stop timer dispatches while every reader lock is still held.
                // Waiting for IsStopping here cannot succeed: it needs these locks.
                Assert.True(stopDispatched.Wait(TimeSpan.FromSeconds(10)), "The stop checkpoint was not dispatched.");
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                staying = substream0;
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                // Idle before the handoff, a cycle started after it parks.
                await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);
                await AwaitBounded(substream1.StopAsync(), "handoff stop");
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }
                // Two readers on the peer, else no half resume.
                await CheckpointSettle.WaitForCheckpointsToSettle(substream0);
                var readers = _logBuffers["substream_0"].LinesContaining("consumed the other substreams stop barrier").Distinct().Count();
                Assert.True(readers >= 2, $"substream_0 has {readers} reader on substream_1, the scenario needs two.");

                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
                var returningStart = substream1.StartAsync();
                await WaitUntil(() => Volatile.Read(ref fired) == 1, () => "the handoff to resume a reader");
                await AwaitBounded(peerStop!, "peer stop");

                Assert.Empty(_logBuffers["substream_0"].LinesContaining("failing the stop so both substreams recover"));
                Assert.DoesNotContain(failures, f => f.Substream == "substream_0" && f.Exception != null);
            }
            catch
            {
                DumpLogBuffers("half_resume");
                throw;
            }
            finally
            {
                SubstreamReadOperator.ResumedHookForTests = null;
                Base.Engine.Internal.StateMachine.StreamContext.ScheduledCheckpointFiredHookForTests = null;
            }
        }

        /// <summary>
        /// A handoff must not resume after the failure teardown
        /// </summary>
        [Fact]
        public async Task HandoffDecidedBeforeAFailureDoesNotResumeAfterItsTeardown()
        {
            var testName = "e2e_resume_after_teardown";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            Base.Engine.DataflowStream? staying = null;
            int armed = 1;
            int tornDown = 0;
            int resumedAfterTeardown = 0;

            bool IsStaying(string streamName) =>
                streamName.Contains(testName, StringComparison.Ordinal) && streamName.Contains("substream_0", StringComparison.Ordinal);

            // Fail substream_0 and wait for its teardown before the resume
            SubstreamReadOperator.BeforeResumeHookForTests = streamName =>
            {
                if (!IsStaying(streamName) || Interlocked.CompareExchange(ref armed, 0, 1) != 1)
                {
                    return;
                }
                var teardowns = _logBuffers["substream_0"].LinesContaining("Failure handling stop and dispose finished").Count;
                _ = staying!.InjectFailureForTests(new InvalidOperationException("substream_0 fails while a handoff resumes"));
                Assert.True(SpinWait.SpinUntil(
                    () => _logBuffers["substream_0"].LinesContaining("Failure handling stop and dispose finished").Count > teardowns,
                    TimeSpan.FromSeconds(30)), "substream_0's failure teardown did not finish.");
                Volatile.Write(ref tornDown, 1);
            };
            SubstreamReadOperator.ResumedHookForTests = (streamName, readOperator) =>
            {
                if (IsStaying(streamName) && Volatile.Read(ref tornDown) == 1)
                {
                    Interlocked.Increment(ref resumedAfterTeardown);
                }
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                staying = substream0;
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);
                await AwaitBounded(substream1.StopAsync(), "handoff stop");
                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }
                await CheckpointSettle.WaitForCheckpointsToSettle(substream0);

                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true);
                var returningStart = substream1.StartAsync();
                await WaitUntil(() => Volatile.Read(ref tornDown) == 1, () => "the handoff to reach the resume");
                await AwaitBounded(returningStart, "returning start");

                Assert.Equal(0, Volatile.Read(ref resumedAfterTeardown));

                // The group recovers and data flows again
                _generator.Generate(250);
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult(), allowFailures: true);
                Assert.DoesNotContain(failures, f => f.Exception != null && !f.Exception.Message.Contains("fails while a handoff resumes", StringComparison.Ordinal));
            }
            catch
            {
                DumpLogBuffers("resume_after_teardown");
                throw;
            }
            finally
            {
                SubstreamReadOperator.BeforeResumeHookForTests = null;
                SubstreamReadOperator.ResumedHookForTests = null;
            }
        }

        /// <summary>
        /// Peer confirms during the timeout teardown, the stop ends cleanly.
        /// </summary>
        [Fact]
        public async Task DrainConfirmedDuringTheTimeoutTeardownStopsCleanly()
        {
            var testName = "e2e_late_confirm";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var restores = new ConcurrentQueue<(string Stream, long Version)>();
            var ackGate = new FetchGate();
            int confirmed = 0;

            Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = (streamName, version) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    restores.Enqueue((streamName, version));
                }
            };
            // Teardown claimed by timeout, held ack lands before fault.
            Base.Engine.Internal.StateMachine.StreamContext.BeforeFailureDisposeForTests = streamName =>
            {
                if (!streamName.Contains(testName, StringComparison.Ordinal) || !streamName.Contains("substream_1", StringComparison.Ordinal))
                {
                    return;
                }
                if (Interlocked.Exchange(ref confirmed, 1) == 1)
                {
                    return;
                }
                var acked = _logBuffers["substream_1"].LinesContaining("dependencies done from target").Count;
                ackGate.Open();
                var deadline = DateTime.UtcNow.AddSeconds(10);
                while (_logBuffers["substream_1"].LinesContaining("dependencies done from target").Count == acked && DateTime.UtcNow < deadline)
                {
                    Thread.Sleep(10);
                }
            };
            try
            {
                // substream_0 pairs the stop barrier, its acks are held.
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                    communicationFactory: new GatedCommunicationFactory(hub.CreateFactory("substream_0"), new FetchGate(), ackGate));
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                // Idle before the gate closes, a cycle in flight would wait on the held ack.
                await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);

                await ackGate.CloseAsync();
                await AwaitBounded(substream1.StopAsync(), "stop confirmed during its teardown");
                // Lets a rollback notification land before the check.
                await Task.Delay(1500);

                Assert.Equal(1, Volatile.Read(ref confirmed));
                Assert.NotEmpty(_logBuffers["substream_1"].LinesContaining("timed out waiting for other substreams to drain"));
                Assert.DoesNotContain(restores, r => r.Stream.Contains("substream_0", StringComparison.Ordinal));
                Assert.DoesNotContain(failures, f => f.Substream == "substream_0" && f.Exception != null);
            }
            finally
            {
                ackGate.Open();
                Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = null;
                Base.Engine.Internal.StateMachine.StreamContext.BeforeFailureDisposeForTests = null;
            }
        }

        /// <summary>
        /// Rollback of a stopped peer is not a failure.
        /// </summary>
        [Fact]
        public async Task RollbackOfAStoppedPeerIsNotAFailure()
        {
            var testName = "e2e_stopped_rollback";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var rollbackDelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
            var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                communicationFactory: new GatedCommunicationFactory(hub.CreateFactory("substream_1"), new FetchGate(),
                    rollbackDelivered: () => rollbackDelivered.TrySetResult()));
            await substream0.StartAsync();
            await substream1.StartAsync();
            await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
            await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);

            // substream_0 stops first and stays stopped, nobody fetches substream_1's barrier.
            await AwaitBounded(substream0.StopAsync(), "first stop");
            await CheckpointSettle.WaitForCheckpointsToSettle(substream1);
            await AwaitBounded(substream1.StopAsync(), "stop against a stopped peer");
            // Either stop deadline can request recovery. Join the actual notification
            // instead of depending on which deadline won or sleeping for its delivery.
            await AwaitBounded(rollbackDelivered.Task, "rollback delivery to the stopped peer");

            Assert.Equal(Base.Engine.StreamStateValue.NotStarted, substream0.State);
            Assert.DoesNotContain(failures, f => f.Substream == "substream_0");
        }

        /// <summary>
        /// Peer never acks, timed out stop rolls the peer back.
        /// </summary>
        [Fact]
        public async Task StopWhosePeerFetchedButNeverAckedEndsAtTheDrainTimeout()
        {
            var testName = "e2e_unacked_stop";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var restores = new ConcurrentQueue<(string Stream, long Version)>();
            var ackGate = new FetchGate();

            Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = (streamName, version) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    restores.Enqueue((streamName, version));
                }
            };
            try
            {
                // substream_0 pairs the stop barrier, its acks are held.
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                    communicationFactory: new GatedCommunicationFactory(hub.CreateFactory("substream_0"), new FetchGate(), ackGate));
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                // Idle before the gate closes, a cycle in flight would wait on the held ack.
                await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);

                await ackGate.CloseAsync();
                var stopwatch = Stopwatch.StartNew();
                await AwaitBounded(substream1.StopAsync(), "stop against a peer that never acks");
                stopwatch.Stop();

                Assert.True(
                    stopwatch.Elapsed >= FastEngineTimings.StopDrainTimeout,
                    $"The stop finished after {stopwatch.Elapsed} without the peer's confirmation, before the drain timeout.");
                Assert.NotEmpty(_logBuffers["substream_1"].LinesContaining("timed out waiting for other substreams to drain"));
                await WaitUntil(
                    () => restores.Any(r => r.Stream.Contains("substream_0", StringComparison.Ordinal)),
                    () => "the peer to be rolled back by the timed out stop");
            }
            finally
            {
                ackGate.Open();
                Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = null;
            }
        }

        /// <summary>
        /// Dispose mid drain ends the drain, no timeout rollback afterwards.
        /// </summary>
        [Fact]
        public async Task DisposingAStoppingSubstreamEndsItsDrain()
        {
            var testName = "e2e_dispose_drain";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var restores = new ConcurrentQueue<(string Stream, long Version)>();
            var ackGate = new FetchGate();
            const string polling = "the drain keeps polling";

            Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = (streamName, version) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    restores.Enqueue((streamName, version));
                }
            };
            try
            {
                // substream_0 pairs the stop barrier, its acks are held.
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                    communicationFactory: new GatedCommunicationFactory(hub.CreateFactory("substream_0"), new FetchGate(), ackGate));
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                // Idle before the gate closes, a cycle in flight would wait on the held ack.
                await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);

                await ackGate.CloseAsync();
                var stop = substream1.StopAsync();
                // Committing cycle done, drain polling for the held ack.
                await WaitUntil(
                    () => _logBuffers["substream_1"].LinesContaining(polling).Count >= 3,
                    () => "the stop drain to poll for the peer's ack");

                await substream1.DisposeAsync();
                await Assert.ThrowsAsync<ObjectDisposedException>(() => stop.WaitAsync(TimeSpan.FromSeconds(60)));
                var pollsAtDispose = _logBuffers["substream_1"].LinesContaining(polling).Count;

                await Task.Delay(FastEngineTimings.StopDrainTimeout + TimeSpan.FromSeconds(1));

                var pollsAfterDispose = _logBuffers["substream_1"].LinesContaining(polling).Count - pollsAtDispose;
                Assert.True(pollsAfterDispose <= 2, $"The drain polled {pollsAfterDispose} more times after the dispose.");
                Assert.Empty(_logBuffers["substream_1"].LinesContaining("timed out waiting for other substreams to drain"));
                Assert.Empty(_logBuffers["substream_1"].LinesContaining("stop drain poll on stream"));
                Assert.DoesNotContain(restores, r => r.Stream.Contains("substream_0", StringComparison.Ordinal));
                Assert.DoesNotContain(failures, f => f.Substream == "substream_0" && f.Exception != null);
            }
            finally
            {
                ackGate.Open();
                Base.Engine.Internal.StateMachine.StreamContext.RestoreVersionForTests = null;
            }
        }

        /// <summary>
        /// Cycle minted during teardown leaves no checkpoint state behind.
        /// </summary>
        [Fact]
        public async Task ACycleMintedDuringTheStopTeardownLeavesNoCheckpointState()
        {
            var testName = "e2e_teardown_cycle";
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var ackGate = new FetchGate();
            Base.Engine.DataflowStream? stopping = null;
            int minted = 0;

            // Fires after teardown claims the stop, before blocks fault.
            Base.Engine.Internal.StateMachine.StreamContext.BeforeFailureDisposeForTests = streamName =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal) && streamName.Contains("substream_1", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref minted);
                    _ = stopping!.TriggerCheckpoint();
                }
            };
            try
            {
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false,
                    communicationFactory: new GatedCommunicationFactory(hub.CreateFactory("substream_0"), new FetchGate(), ackGate));
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false);
                stopping = substream1;
                await substream0.StartAsync();
                await substream1.StartAsync();
                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());
                // Idle before the gate closes, a cycle in flight would wait on the held ack.
                await CheckpointSettle.WaitForCheckpointsToSettle(substream0, substream1);

                // Peer never acks, drain times out, teardown runs the hook.
                await ackGate.CloseAsync();
                await AwaitBounded(substream1.StopAsync(), "stop against a peer that never acks");

                Assert.Equal(1, Volatile.Read(ref minted));
                Assert.Equal(Base.Engine.StreamStateValue.NotStarted, substream1.State);
                Assert.True(substream1.CheckpointSchedulingIdleForTests, "The stop left a checkpoint cycle or schedule behind.");
            }
            finally
            {
                ackGate.Open();
                Base.Engine.Internal.StateMachine.StreamContext.BeforeFailureDisposeForTests = null;
            }
        }

        /// <summary>
        /// Handoff under load after a clamped commit, records the stop.
        /// </summary>
        private async Task<HandoffObservation> RunHandoffUnderLoad(
            string testName,
            TimeSpan? stayingInterval,
            TimeSpan? leavingInterval,
            TimeSpan settleBeforeStop)
        {
            _generator.Generate(500);

            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();
            var fileProviders = new ConcurrentDictionary<string, KeepAliveMemoryFileProvider>();
            var hub = new LocalSubstreamCommunicationHub();
            var commits = new ConcurrentQueue<(string Stream, long Version)>();
            var pairings = new ConcurrentQueue<(string Stream, long Peer, long Local)>();

            Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = (streamName, lastVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    commits.Enqueue((streamName, lastVersion));
                }
                return Task.CompletedTask;
            };
            SubstreamReadOperator.PairedCheckpointHookForTests = (streamName, peerVersion, localVersion) =>
            {
                if (streamName.Contains(testName, StringComparison.Ordinal))
                {
                    pairings.Enqueue((streamName, peerVersion, localVersion));
                }
            };
            try
            {
                Action<FlowtideBuilder> configureStaying = builder =>
                {
                    if (stayingInterval.HasValue)
                    {
                        builder.SetMinimumTimeBetweenCheckpoint(stayingInterval.Value);
                    }
                };
                Action<FlowtideBuilder> configureLeaving = builder =>
                {
                    if (leavingInterval.HasValue)
                    {
                        builder.SetMinimumTimeBetweenCheckpoint(leavingInterval.Value);
                    }
                };
                var substream0 = BuildSubstream(testName, "substream_0", hub, fileProviders, latestData, failures, announceCleanHandoff: false, configure: configureStaying);
                var substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: false, configure: configureLeaving);
                await substream0.StartAsync();
                await substream1.StartAsync();

                await WaitForSinkData(latestData, failures, "substream_0", GetExpectedJoinResult());

                using var loadDone = new CancellationTokenSource();
                var load = Task.Run(async () =>
                {
                    while (!loadDone.IsCancellationRequested)
                    {
                        _generator.Generate(25);
                        await Task.Delay(25);
                    }
                });

                // After a clamped commit, next cycle is an interval away.
                var clampedSide = stayingInterval.HasValue ? "substream_0" : "substream_1";
                await WaitForCommitsToAdvance(commits, clampedSide, 1);
                await Task.Delay(settleBeforeStop);

                var pairingsBefore = pairings.ToArray().Length;

                var stopwatch = Stopwatch.StartNew();
                await AwaitBounded(substream1.StopAsync(), "handoff stop");
                stopwatch.Stop();

                var pairingsDuringStop = pairings.ToArray().Skip(pairingsBefore)
                    .Where(p => p.Stream.Contains("substream_1", StringComparison.Ordinal))
                    .ToList();

                await substream1.DisposeAsync();
                lock (_streams)
                {
                    _streams.Remove(substream1);
                }

                substream1 = BuildSubstream(testName, "substream_1", hub, fileProviders, latestData, failures, announceCleanHandoff: true, configure: configureLeaving);
                await substream1.StartAsync();

                loadDone.Cancel();
                await load;
                // Sink publishes on a watermark, nudge the final state out.
                _generator.Generate(50);

                return new HandoffObservation(latestData, failures, pairingsDuringStop, stopwatch.Elapsed, _logBuffers["substream_1"]);
            }
            finally
            {
                Base.Engine.Internal.StateMachine.StreamContext.CheckpointCommitHookForTests = null;
                SubstreamReadOperator.PairedCheckpointHookForTests = null;
            }
        }

        /// <summary>
        /// Every generated row reaches the sink, nothing failed.
        /// </summary>
        private async Task AssertRowsSurvived(HandoffObservation run, string phase)
        {
            try
            {
                await WaitForSinkData(run.LatestData, run.Failures, "substream_0", GetExpectedJoinResult());
            }
            catch (Exception sinkFailure)
            {
                DumpLogBuffers(phase);
                if (run.LatestData.TryGetValue("substream_0", out var actualRows))
                {
                    using var expectedRows = BatchConverter.ConvertToBatchSorted(GetExpectedJoinResult(), GlobalMemoryManager.Instance);
                    throw new Exception($"{sinkFailure.Message} | {DescribeRowDifference(expectedRows, actualRows)}", sinkFailure);
                }
                throw;
            }
        }

        /// <summary>
        /// Holds a substream's calls while closed, closing waits for the calls already past it.
        /// </summary>
        private sealed class FetchGate
        {
            private TaskCompletionSource _open = Completed();
            private int _inFlight;

            private static TaskCompletionSource Completed()
            {
                var source = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                source.SetResult();
                return source;
            }

            public async Task CloseAsync()
            {
                // A full fence, an entering call counts itself before it re-checks the gate.
                Interlocked.Exchange(ref _open, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
                var started = Stopwatch.GetTimestamp();
                while (Volatile.Read(ref _inFlight) > 0)
                {
                    if (Stopwatch.GetElapsedTime(started) > TimeSpan.FromSeconds(30))
                    {
                        throw new TimeoutException("A call that passed the gate before it closed never finished.");
                    }
                    await Task.Delay(1);
                }
            }

            public void Open()
            {
                Volatile.Read(ref _open).TrySetResult();
            }

            public async Task EnterAsync(CancellationToken cancellationToken)
            {
                while (true)
                {
                    var open = Volatile.Read(ref _open);
                    await open.Task.WaitAsync(cancellationToken);
                    Interlocked.Increment(ref _inFlight);
                    if (ReferenceEquals(open, Volatile.Read(ref _open)))
                    {
                        return;
                    }
                    // Closed meanwhile, wait for the next opening.
                    Interlocked.Decrement(ref _inFlight);
                }
            }

            public void Exit()
            {
                Interlocked.Decrement(ref _inFlight);
            }
        }

        private sealed class EpochAheadCommunicationFactory(ISubstreamCommunicationHandlerFactory inner, TimeSpan ahead) : ISubstreamCommunicationHandlerFactory
        {
            public ISubstreamCommunicationHandler GetCommunicationHandler(string targetSubstreamName, string selfSubstreamName)
            {
                return new EpochAheadHandler(inner.GetCommunicationHandler(targetSubstreamName, selfSubstreamName), ahead);
            }
        }

        // Sets the owning point's checkpoint epoch ahead of the clock, as a skewed silo would.
        private sealed class EpochAheadHandler(ISubstreamCommunicationHandler inner, TimeSpan ahead) : ISubstreamCommunicationHandler
        {
            public void SetReceiveAllocatorResolver(Func<int, IMemoryAllocator> allocatorResolver) => inner.SetReceiveAllocatorResolver(allocatorResolver);

            public void OnStreamFailure() => inner.OnStreamFailure();

            public void Initialize(
                Func<IReadOnlySet<int>, int, CancellationToken, Task<IReadOnlyList<SubstreamEventData>>> getDataFunction,
                Func<RecoveryWave, Task> callFailAndRecover,
                Func<long, long, bool, RecoveryWave, Task<SubstreamInitializeResponse>> initializeFromTarget,
                Func<long, long, bool, Task> callRecieveCheckpointDone)
            {
                inner.Initialize(getDataFunction, callFailAndRecover, initializeFromTarget, callRecieveCheckpointDone);
                var point = initializeFromTarget.Target!;
                var epoch = point.GetType().GetField("_selfCheckpointEpoch", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
                epoch.SetValue(point, DateTime.UtcNow.Ticks + ahead.Ticks);
            }

            public Task<IReadOnlyList<SubstreamEventData>> FetchData(IReadOnlySet<int> targetIds, int numberOfEvents, CancellationToken cancellationToken) => inner.FetchData(targetIds, numberOfEvents, cancellationToken);

            public Task SendFailAndRecover(RecoveryWave wave) => inner.SendFailAndRecover(wave);

            public Task<SubstreamInitializeResponse> SendInitializeRequest(long restoreVersion, long checkpointEpoch, bool cleanHandoff, RecoveryWave wave, CancellationToken cancellationToken) =>
                inner.SendInitializeRequest(restoreVersion, checkpointEpoch, cleanHandoff, wave, cancellationToken);

            public Task SendCheckpointDone(long checkpointVersion, long targetCheckpointEpoch, bool coversPeerStopBarrier) => inner.SendCheckpointDone(checkpointVersion, targetCheckpointEpoch, coversPeerStopBarrier);

            public void InitializeDurabilityClaims(Func<long, int, long, RecoveryWave, long, long, bool, Task> callReceiveDurabilityClaim) => inner.InitializeDurabilityClaims(callReceiveDurabilityClaim);

            public Task SendDurabilityClaim(long version, int radius, long initVersion, RecoveryWave wave, long senderCheckpointEpoch, long targetCheckpointEpoch, bool requestReply, CancellationToken cancellationToken) =>
                inner.SendDurabilityClaim(version, radius, initVersion, wave, senderCheckpointEpoch, targetCheckpointEpoch, requestReply, cancellationToken);
        }

        private sealed class GatedCommunicationFactory : ISubstreamCommunicationHandlerFactory
        {
            private readonly ISubstreamCommunicationHandlerFactory _inner;
            private readonly FetchGate _gate;
            private readonly FetchGate? _ackGate;
            private readonly Action? _rollbackDelivered;

            public GatedCommunicationFactory(ISubstreamCommunicationHandlerFactory inner, FetchGate gate, FetchGate? ackGate = null, Action? rollbackDelivered = null)
            {
                _inner = inner;
                _gate = gate;
                _ackGate = ackGate;
                _rollbackDelivered = rollbackDelivered;
            }

            public ISubstreamCommunicationHandler GetCommunicationHandler(string targetSubstreamName, string selfSubstreamName)
            {
                return new GatedHandler(_inner.GetCommunicationHandler(targetSubstreamName, selfSubstreamName), _gate, _ackGate, _rollbackDelivered);
            }
        }

        private sealed class GatedHandler : ISubstreamCommunicationHandler
        {
            private readonly ISubstreamCommunicationHandler _inner;
            private readonly FetchGate _gate;
            // Holds this substream's checkpoint done acks while closed.
            private readonly FetchGate? _ackGate;
            private readonly Action? _rollbackDelivered;

            public GatedHandler(ISubstreamCommunicationHandler inner, FetchGate gate, FetchGate? ackGate, Action? rollbackDelivered)
            {
                _inner = inner;
                _gate = gate;
                _ackGate = ackGate;
                _rollbackDelivered = rollbackDelivered;
            }

            public void SetReceiveAllocatorResolver(Func<int, IMemoryAllocator> allocatorResolver)
            {
                _inner.SetReceiveAllocatorResolver(allocatorResolver);
            }

            public void OnStreamFailure()
            {
                _inner.OnStreamFailure();
            }

            public void Initialize(
                Func<IReadOnlySet<int>, int, CancellationToken, Task<IReadOnlyList<SubstreamEventData>>> getDataFunction,
                Func<RecoveryWave, Task> callFailAndRecover,
                Func<long, long, bool, RecoveryWave, Task<SubstreamInitializeResponse>> initializeFromTarget,
                Func<long, long, bool, Task> callRecieveCheckpointDone)
            {
                _inner.Initialize(getDataFunction, callFailAndRecover, initializeFromTarget, callRecieveCheckpointDone);
            }

            public async Task<IReadOnlyList<SubstreamEventData>> FetchData(IReadOnlySet<int> targetIds, int numberOfEvents, CancellationToken cancellationToken)
            {
                await _gate.EnterAsync(cancellationToken);
                try
                {
                    return await _inner.FetchData(targetIds, numberOfEvents, cancellationToken);
                }
                finally
                {
                    _gate.Exit();
                }
            }

            public async Task SendFailAndRecover(RecoveryWave wave)
            {
                await _inner.SendFailAndRecover(wave);
                _rollbackDelivered?.Invoke();
            }

            public Task<SubstreamInitializeResponse> SendInitializeRequest(long restoreVersion, long checkpointEpoch, bool cleanHandoff, RecoveryWave wave, CancellationToken cancellationToken)
            {
                return _inner.SendInitializeRequest(restoreVersion, checkpointEpoch, cleanHandoff, wave, cancellationToken);
            }

            public async Task SendCheckpointDone(long checkpointVersion, long targetCheckpointEpoch, bool coversPeerStopBarrier)
            {
                if (_ackGate == null)
                {
                    await _inner.SendCheckpointDone(checkpointVersion, targetCheckpointEpoch, coversPeerStopBarrier);
                    return;
                }
                await _ackGate.EnterAsync(default);
                try
                {
                    await _inner.SendCheckpointDone(checkpointVersion, targetCheckpointEpoch, coversPeerStopBarrier);
                }
                finally
                {
                    _ackGate.Exit();
                }
            }

            public void InitializeDurabilityClaims(Func<long, int, long, RecoveryWave, long, long, bool, Task> callReceiveDurabilityClaim)
            {
                _inner.InitializeDurabilityClaims(callReceiveDurabilityClaim);
            }

            public Task SendDurabilityClaim(long version, int radius, long initVersion, RecoveryWave wave, long senderCheckpointEpoch, long targetCheckpointEpoch, bool requestReply, CancellationToken cancellationToken)
            {
                return _inner.SendDurabilityClaim(version, radius, initVersion, wave, senderCheckpointEpoch, targetCheckpointEpoch, requestReply, cancellationToken);
            }
        }

        /// <summary>
        /// Waits for a substream to commit count more cycles.
        /// </summary>
        private static Task WaitForCommitsToAdvance(ConcurrentQueue<(string Stream, long Version)> commits, string substreamName, int count)
        {
            int Seen() => commits.Count(x => x.Stream.Contains(substreamName, StringComparison.Ordinal));
            var target = Seen() + count;
            return WaitUntil(() => Seen() >= target, () => $"{substreamName} to commit {count} more cycles, it committed {Seen() - (target - count)}");
        }

        /// <summary>
        /// Waits for a condition; deadline is only a hang guard.
        /// </summary>
        private static async Task WaitUntil(Func<bool> condition, Func<string> describeWhat)
        {
            var hangGuard = DateTime.UtcNow.AddSeconds(60);
            while (!condition())
            {
                if (DateTime.UtcNow >= hangGuard)
                {
                    Assert.Fail($"Hung waiting for {describeWhat()}.");
                }
                await Task.Delay(25);
            }
        }

        /// <summary>
        /// Names missing and extra rows, one merge walk, sorted batches.
        /// </summary>
        private string DescribeRowDifference(EventBatchData expected, EventBatchData actual)
        {
            var comparer = new FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer();
            var missing = new List<string>();
            var extra = new List<string>();
            int i = 0;
            int j = 0;
            while (i < expected.Count && j < actual.Count)
            {
                var order = comparer.Compare(expected.Columns[0].GetValueAt(i, default), actual.Columns[0].GetValueAt(j, default));
                if (order == 0)
                {
                    i++;
                    j++;
                }
                else if (order < 0)
                {
                    missing.Add(expected.Columns[0].GetValueAt(i, default).ToString() ?? "?");
                    i++;
                }
                else
                {
                    extra.Add(actual.Columns[0].GetValueAt(j, default).ToString() ?? "?");
                    j++;
                }
            }
            for (; i < expected.Count; i++)
            {
                missing.Add(expected.Columns[0].GetValueAt(i, default).ToString() ?? "?");
            }
            for (; j < actual.Count; j++)
            {
                extra.Add(actual.Columns[0].GetValueAt(j, default).ToString() ?? "?");
            }
            // Generated position names the fetch window that lost the row.
            var origins = missing.Distinct().Select(k => $"{k}@{_generator.Users.FindIndex(u => u.UserKey.ToString() == k)}");
            return $"missing {missing.Count} [{string.Join(",", missing.Take(25))}] gen [{string.Join(",", origins.Take(25))}] extra {extra.Count} [{string.Join(",", extra.Take(25))}]";
        }

        private void DumpLogBuffers(string phase)
        {
            foreach (var buffer in _logBuffers)
            {
                buffer.Value.WriteToFile($"./debugwrite/clean_handoff_{phase}_{buffer.Key}.log");
            }
        }

        private Base.Engine.DataflowStream BuildSubstream(
            string testName,
            string substreamName,
            LocalSubstreamCommunicationHub hub,
            ConcurrentDictionary<string, KeepAliveMemoryFileProvider> fileProviders,
            ConcurrentDictionary<string, EventBatchData> latestData,
            ConcurrentBag<(string Substream, Exception? Exception)> failures,
            bool announceCleanHandoff,
            int egressCrashOnCheckpointCount = 0,
            int substreamCount = 2,
            Action<FlowtideBuilder>? configure = null,
            ISubstreamCommunicationHandlerFactory? communicationFactory = null)
        {
            var connectorManager = new ConnectorManager();
            connectorManager.AddSource(new MockSourceFactory("*", _db, false));
            connectorManager.AddSink(new MockSinkFactory(
                "*",
                data => latestData[substreamName] = data,
                egressCrashOnCheckpointCount,
                _ => { }));

            var logProvider = _logBuffers.GetOrAdd(substreamName, _ => new RingBufferLoggerProvider());
            var builder = new FlowtideBuilder($"{testName.Length}_{testName}_{substreamName}")
                .AddPlan(CreateDistributedPlan(JoinSql, substreamCount), false)
                // After the plan, a plan added later resets the settings
                .WithSuiteLateMaterialization()
                .WithStateOptions(CreateStateOptions(testName, substreamName, fileProviders))
                .AddConnectorManager(connectorManager);
            builder.WithLoggerFactory(Microsoft.Extensions.Logging.LoggerFactory.Create(b =>
            {
                b.SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Debug);
                b.AddProvider(logProvider);
            }));
            builder.WithFailureListener(e => failures.Add((substreamName, e)));
            builder.SetDistributedOptions(new DistributedOptions(
                substreamName,
                default,
                communicationFactory ?? hub.CreateFactory(substreamName))
            {
                AnnounceCleanHandoff = announceCleanHandoff
            });
            // Test drain timeout, a test's configure may override.
            builder.SetStopDrainTimeout(FastEngineTimings.StopDrainTimeout);
            configure?.Invoke(builder);

            var stream = builder.Build();
            lock (_streams)
            {
                _streams.Add(stream);
            }
            return stream;
        }

        /// <summary>
        /// Builds the distributed plan the same way for every substream instance; building a
        /// stream mutates the plan in place, so each build needs its own identical instance.
        /// </summary>
        private Plan CreateDistributedPlan(string sql, int substreamCount = 2)
        {
            var sqlPlanBuilder = new SqlPlanBuilder();
            sqlPlanBuilder.AddTableProvider(new DatasetTableProvider(_db));
            sqlPlanBuilder.Sql(sql);
            return PlanOptimizer.Optimize(sqlPlanBuilder.GetPlan(), new PlanOptimizerSettings()
            {
                DistributedPlanOptions = new DistributedPlanOptions()
                {
                    SubstreamCount = substreamCount
                }
            });
        }

        private static Storage.StateManager.StateManagerOptions CreateStateOptions(
            string testName,
            string substreamName,
            ConcurrentDictionary<string, KeepAliveMemoryFileProvider> fileProviders)
        {
            return new Storage.StateManager.StateManagerOptions()
            {
                CachePageCount = 100_000,
                PersistentStorage = new ReservoirPersistentStorage(new Storage.Persistence.Reservoir.ReservoirStorageOptions()
                {
                    // Shared between the instances of a substream so a rebuilt instance
                    // restores the state its predecessor persisted, like durable storage.
                    FileProvider = fileProviders.GetOrAdd(substreamName, _ => new KeepAliveMemoryFileProvider())
                }),
                DefaultBPlusTreePageSize = 1024,
                DefaultBPlusTreePageSizeBytes = 32 * 1024,
                TemporaryStorageOptions = new Storage.FileCacheOptions()
                {
                    DirectoryPath = $"./data/tempFiles/{testName}/{substreamName}/tmp/{Guid.NewGuid():N}"
                }
            };
        }

        private List<UserKeyRow> GetExpectedJoinResult()
        {
            return _generator.Orders
                .Join(_generator.Users, o => o.UserKey, u => u.UserKey, (o, u) => new UserKeyRow(u.UserKey))
                .ToList();
        }

        private static async Task AwaitBounded(Task task, string operation)
        {
            var finished = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == task, $"The {operation} timed out");
            await task;
        }

        private static async Task WaitForSinkData<T>(
            ConcurrentDictionary<string, EventBatchData> latestData,
            ConcurrentBag<(string Substream, Exception? Exception)> failures,
            string substreamName,
            List<T> expected,
            bool allowFailures = false)
        {
            var expectedBatch = BatchConverter.ConvertToBatchSorted(expected, GlobalMemoryManager.Instance);

            var stopwatch = Stopwatch.StartNew();
            while (true)
            {
                if (!allowFailures)
                {
                    var failure = failures.FirstOrDefault(x => x.Exception != null);
                    if (failure.Exception != null)
                    {
                        throw new Exception($"Substream {failure.Substream} failed", failure.Exception);
                    }
                }

                if (latestData.TryGetValue(substreamName, out var actual))
                {
                    try
                    {
                        EventBatchAssertion.Equal(expectedBatch, actual);
                        return;
                    }
                    catch when (stopwatch.Elapsed < TimeSpan.FromSeconds(60))
                    {
                        // Not the expected data yet, retry until the deadline.
                    }
                }
                if (stopwatch.Elapsed >= TimeSpan.FromSeconds(60))
                {
                    Assert.Fail($"Substream {substreamName} did not produce the expected data within the deadline.");
                }
                await Task.Delay(100);
            }
        }
    }
}
