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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Spill;
using Microsoft.Extensions.Logging;

namespace FlowtideDotNet.Storage.Tests.Spill;

public sealed class SpillTerminalFailureLoggingTests
{
    private sealed class ThrowingErrorLogger : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Error)
            {
                throw new IOException("Injected log provider failure.");
            }
        }
    }

    [Fact]
    public async Task AsyncFailureCallback_ThrowingErrorLogger_DoesNotStallLaterRecovery()
    {
        using var memory = new StreamMemoryManager("spill_async_callback_throwing_logger");
        using (var store = new SpillStore(
            memory.CreateOperatorMemoryManager("spill"),
            new SpillStoreOptions(),
            spillFilePath: null,
            onTerminalFailure: _ => { },
            logger: new ThrowingErrorLogger(),
            transportOverride: new InMemoryFaultRawFileTransport(4096)))
        {
            try
            {
                store.TriggerTerminalFailure(new InvalidDataException("Simulated worker fault."), expectedEpoch: 0, dispatchCallbackAsync: true);
            }
            catch (IOException)
            {
                // A failing log provider may surface here.
            }
            Assert.NotNull(store.TerminalFailure);

            // Recovery must not wait on a failure callback that was never queued.
            var recoveryTask = Task.Run(store.ResetAfterRecovery);
            await recoveryTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Null(store.TerminalFailure);
        }
        Assert.Equal(0L, memory.GetAllocatedMemory());
    }

    [Fact]
    public async Task AsyncFailureCallback_ThrowingErrorLogger_StillDispatchesCallback()
    {
        using var memory = new StreamMemoryManager("spill_async_callback_throwing_logger_dispatch");
        var callbackInvoked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using (var store = new SpillStore(
            memory.CreateOperatorMemoryManager("spill"),
            new SpillStoreOptions(),
            spillFilePath: null,
            onTerminalFailure: _ => callbackInvoked.TrySetResult(),
            logger: new ThrowingErrorLogger(),
            transportOverride: new InMemoryFaultRawFileTransport(4096)))
        {
            var thrown = Record.Exception(() =>
                store.TriggerTerminalFailure(new InvalidDataException("Simulated worker fault."), expectedEpoch: 0, dispatchCallbackAsync: true));
            Assert.Null(thrown);
            await callbackInvoked.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(store.TerminalFailure);
        }
        Assert.Equal(0L, memory.GetAllocatedMemory());
    }
}
