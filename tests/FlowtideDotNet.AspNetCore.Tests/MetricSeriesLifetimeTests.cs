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

using FlowtideDotNet.AspNetCore.Extensions;
using FlowtideDotNet.AspNetCore.TimeSeries;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Diagnostics.Metrics;
using System.Reflection;
using Xunit;

namespace FlowtideDotNet.AspNetCore.Tests
{
    [CollectionDefinition("MetricSeries lifetime", DisableParallelization = true)]
    public class MetricSeriesLifetimeCollection
    {
    }

    [Collection("MetricSeries lifetime")]
    public class MetricSeriesLifetimeTests
    {
        private sealed class TestApplicationLifetime : IHostApplicationLifetime, IDisposable
        {
            private readonly CancellationTokenSource _started = new();
            private readonly CancellationTokenSource _stopping = new();
            private readonly CancellationTokenSource _stopped = new();

            public CancellationToken ApplicationStarted => _started.Token;
            public CancellationToken ApplicationStopping => _stopping.Token;
            public CancellationToken ApplicationStopped => _stopped.Token;

            public void StopApplication() => _stopping.Cancel();
            public void TriggerStopping() => _stopping.Cancel();
            public void TriggerStopped() => _stopped.Cancel();

            public void Dispose()
            {
                _started.Dispose();
                _stopping.Dispose();
                _stopped.Dispose();
            }
        }

        [Fact]
        public async Task DisposeReturnsTheRetainedRightLeaf()
        {
            var series = new MetricSeries(new MetricOptions());
            ICacheObject? rightNode = null;
            try
            {
                await series.Initialize();
                await series.SetValueToSerie("flowtide_lifetime", new Dictionary<string, string>(), 1000, 1);
                var serie = Assert.Single(series.GetSeries("flowtide_lifetime"));
                var tree = Field<object>(serie, "tree");
                rightNode = Field<ICacheObject>(tree, "m_rightNode");
                Assert.Equal(2, rightNode.RentCount);

                series.Dispose();
                // Double dispose must be idempotent.
                series.Dispose();

                Assert.Equal(0, rightNode.RentCount);
                Assert.Null(NullableField(series, "_stateManager"));
                Assert.Null(NullableField(series, "_persistentStorage"));
                await Assert.ThrowsAsync<ObjectDisposedException>(() => series.Lock());
                GC.KeepAlive(series);
            }
            finally
            {
                series.Dispose();
                if (rightNode is not null && rightNode.RentCount > 0)
                {
                    rightNode.Return();
                }
            }
        }

        [Fact]
        public async Task FailedInitializationStopsTheCacheCleanupLoop()
        {
            var originalDirectory = Directory.GetCurrentDirectory();
            var isolatedDirectory = Path.Combine(AppContext.BaseDirectory, $"metric_series_failure_{Guid.NewGuid():N}");
            Directory.CreateDirectory(Path.Combine(isolatedDirectory, "data", "fileCachePersistence"));
            File.WriteAllText(Path.Combine(isolatedDirectory, "data", "tempFiles"), "blocks the spill directory");
            using var series = new MetricSeries(new MetricOptions());
            StateManagerSync<object>? createdManager = null;
            series.OnStateManagerCreatedForTests = manager => createdManager = manager;
            try
            {
                Directory.SetCurrentDirectory(isolatedDirectory);
                await Assert.ThrowsAnyAsync<IOException>(() => series.Initialize());

                Assert.Null(NullableField(series, "_stateManager"));
                Assert.Null(NullableField(series, "_persistentStorage"));
                Assert.NotNull(createdManager);
                Assert.True((bool)NullableField(createdManager!, "disposedValue")!);
                Assert.Null(NullableField(createdManager!, "m_cacheTable"));
            }
            finally
            {
                series.Dispose();
                Directory.SetCurrentDirectory(originalDirectory);
                Directory.Delete(isolatedDirectory, recursive: true);
            }
        }

        [Fact]
        public async Task StartFlowtideMetricsHostShutdownStopsGatheringAndDisposesSeries()
        {
            using var lifetime = new TestApplicationLifetime();
            var services = new ServiceCollection();
            services.AddSingleton<IHostApplicationLifetime>(lifetime);
            using var provider = services.BuildServiceProvider();
            var app = new ApplicationBuilder(provider);

            using var gatherInProgress = new ManualResetEventSlim(false);
            using var releaseGather = new ManualResetEventSlim(false);
            using var testMeter = new Meter($"flowtide.shutdown.{Guid.NewGuid():N}");
            string gaugeName = $"flowtide_shutdown_gate_{Guid.NewGuid():N}";
            int calls = 0;
            testMeter.CreateObservableGauge(gaugeName, () =>
            {
                // The first pass stores the series; the second pass parks inside RecordObservableInstruments.
                if (Interlocked.Increment(ref calls) == 2)
                {
                    gatherInProgress.Set();
                    releaseGather.Wait(TimeSpan.FromSeconds(10));
                }
                return 42L;
            });

            var options = new MetricOptions()
            {
                CaptureRate = TimeSpan.FromMilliseconds(50),
                Prefixes = new List<string>() { gaugeName }
            };

            var (gatherer, series) = UIApplicationBuilderExtensions.StartFlowtideMetricsCore(app, "/ui/stream", options);
            ICacheObject? rightNode = null;
            try
            {
                Assert.True(gatherInProgress.Wait(TimeSpan.FromSeconds(10)), "Expected gathering loop to enter active pass.");

                var cancellationObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var cancellationRegistration = Field<CancellationTokenSource>(gatherer, "_cancellationTokenSource")
                    .Token.Register(() => cancellationObserved.TrySetResult());

                var stoppingTask = Task.Run(() => lifetime.TriggerStopping());
                await cancellationObserved.Task.WaitAsync(TimeSpan.FromSeconds(10));
                // Stopping must wait for the parked pass to drain before returning.
                Assert.False(stoppingTask.IsCompleted);
                Assert.False(gatherer.GatheringTaskForTests.IsCompleted);

                releaseGather.Set();
                await stoppingTask.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.True(gatherer.GatheringTaskForTests.IsCompletedSuccessfully);
                Assert.False(series.IsDisposedForTests);

                var serie = Assert.Single(series.GetSeries(gaugeName));
                var tree = Field<object>(serie, "tree");
                rightNode = Field<ICacheObject>(tree, "m_rightNode");
                Assert.Equal(2, rightNode.RentCount);

                lifetime.TriggerStopped();

                Assert.True(series.IsDisposedForTests);
                Assert.Equal(0, rightNode.RentCount);
            }
            finally
            {
                releaseGather.Set();
                gatherer.Dispose();
                series.Dispose();
            }
        }

        [Fact]
        public async Task StoppingBeforeAParkedFirstPassTakesTheLockStoresNothing()
        {
            using var lifetime = new TestApplicationLifetime();
            var services = new ServiceCollection();
            services.AddSingleton<IHostApplicationLifetime>(lifetime);
            using var provider = services.BuildServiceProvider();
            var app = new ApplicationBuilder(provider);

            using var gatherInProgress = new ManualResetEventSlim(false);
            using var releaseGather = new ManualResetEventSlim(false);
            using var testMeter = new Meter($"flowtide.shutdown.{Guid.NewGuid():N}");
            string gaugeName = $"flowtide_shutdown_first_{Guid.NewGuid():N}";
            int gateTriggered = 0;
            testMeter.CreateObservableGauge(gaugeName, () =>
            {
                if (Interlocked.Exchange(ref gateTriggered, 1) == 0)
                {
                    gatherInProgress.Set();
                    releaseGather.Wait(TimeSpan.FromSeconds(10));
                }
                return 42L;
            });

            var options = new MetricOptions()
            {
                CaptureRate = TimeSpan.FromMilliseconds(50),
                Prefixes = new List<string>() { gaugeName }
            };

            var (gatherer, series) = UIApplicationBuilderExtensions.StartFlowtideMetricsCore(app, "/ui/stream", options);
            try
            {
                Assert.True(gatherInProgress.Wait(TimeSpan.FromSeconds(10)));
                var cancellationObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var cancellationRegistration = Field<CancellationTokenSource>(gatherer, "_cancellationTokenSource")
                    .Token.Register(() => cancellationObserved.TrySetResult());

                var stoppingTask = Task.Run(() => lifetime.TriggerStopping());
                // Ensure stop cancels the token before the parked first pass reaches the series lock.
                await cancellationObserved.Task.WaitAsync(TimeSpan.FromSeconds(10));
                releaseGather.Set();
                await stoppingTask.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.True(gatherer.GatheringTaskForTests.IsCompletedSuccessfully);
                Assert.Empty(series.GetSeries(gaugeName));
            }
            finally
            {
                releaseGather.Set();
                gatherer.Dispose();
                series.Dispose();
            }
        }

        [Fact]
        public async Task DisposeWhileLockHeldDrainsActiveCallerWithoutObjectDisposedException()
        {
            var series = new MetricSeries(new MetricOptions());
            await series.Initialize();
            ICacheObject? rightNode = null;
            try
            {
                await series.Lock();
                var disposeTask = Task.Run(() => series.Dispose());
                try
                {
                    // Wait until Dispose has entered and is waiting on the held lock.
                    await WaitUntil(() => series.IsDisposedForTests);
                    await series.SetValueToSerie("flowtide_drain", new Dictionary<string, string>(), 1000, 1);
                    var serie = Assert.Single(series.GetSeries("flowtide_drain"));
                    var tree = Field<object>(serie, "tree");
                    rightNode = Field<ICacheObject>(tree, "m_rightNode");
                    Assert.False(disposeTask.IsCompleted);
                }
                finally
                {
                    series.Unlock();
                }

                await disposeTask.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(series.IsDisposedForTests);
                Assert.NotNull(rightNode);
                Assert.Equal(0, rightNode!.RentCount);
                await Assert.ThrowsAsync<ObjectDisposedException>(() => series.Lock());
            }
            finally
            {
                series.Dispose();
            }
        }

        private static async Task WaitUntil(Func<bool> condition)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (!condition())
            {
                Assert.True(DateTime.UtcNow < deadline, "The condition was never reached.");
                await Task.Delay(1);
            }
        }

        private static T Field<T>(object instance, string name) where T : class
        {
            return Assert.IsAssignableFrom<T>(NullableField(instance, name));
        }

        private static object? NullableField(object instance, string name)
        {
            for (Type? type = instance.GetType(); type is not null; type = type.BaseType)
            {
                var field = type.GetField(name, BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.DeclaredOnly);
                if (field is not null)
                {
                    return field.GetValue(instance);
                }
            }
            throw new InvalidOperationException($"Missing field {name}.");
        }
    }
}
