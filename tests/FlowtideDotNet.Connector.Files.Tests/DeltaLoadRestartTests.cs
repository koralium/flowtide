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
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Substrait.Type;
using Stowage;

namespace FlowtideDotNet.Connector.Files.Tests;

public class DeltaLoadRestartTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    public enum Restart
    {
        StopAndStart,
        Crash,
        CrashDuringLoad
    }

    [Theory]
    [InlineData(false, Restart.StopAndStart)]
    [InlineData(false, Restart.Crash)]
    [InlineData(false, Restart.CrashDuringLoad)]
    [InlineData(true, Restart.StopAndStart)]
    [InlineData(true, Restart.Crash)]
    [InlineData(true, Restart.CrashDuringLoad)]
    public async Task DeltaFilesAreLoadedOnceAfterARestart(bool xml, Restart restart)
    {
        long batches = 1;
        TaskCompletionSource? loading = null;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task<IEnumerable<string>> NextFiles(IFileStorage storage, long batch, Dictionary<string, string> state)
        {
            if (Interlocked.Exchange(ref loading, null) is { } started)
            {
                started.SetResult();
                await release.Task.WaitAsync(Limit);
            }
            return batch < Volatile.Read(ref batches) ? [xml ? "test.xml" : "test.csv"] : [];
        }

        await using var stream = CreateStream($"{nameof(DeltaFilesAreLoadedOnceAfterARestart)}{xml}{restart}", xml, NextFiles);
        await stream.StartStream($"INSERT INTO output SELECT batchId, {(xml ? "orderid" : "value")} AS value FROM test");
        await stream.WaitForUpdate().WaitAsync(Limit);
        AssertBatches(stream, xml, 1);

        // The second restart starts from a checkpoint made after the first one
        for (int batch = 2; batch <= 3; batch++)
        {
            await stream.WaitForCheckpointsToSettle().WaitAsync(Limit);
            if (restart == Restart.StopAndStart)
            {
                await stream.StopStream().WaitAsync(Limit);
                Volatile.Write(ref batches, batch);
                await stream.StartStream().WaitAsync(Limit);
            }
            else if (restart == Restart.Crash)
            {
                await stream.InjectFailure(new CrashException("crash between loads")).WaitAsync(Limit);
                Volatile.Write(ref batches, batch);
            }
            else
            {
                release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                Volatile.Write(ref loading, started);
                using var timeout = new CancellationTokenSource(Limit);
                while (!started.Task.IsCompleted)
                {
                    await stream.SchedulerTick();
                    await Task.Delay(10, timeout.Token);
                }
                Volatile.Write(ref batches, batch);

                var failure = stream.InjectFailure(new CrashException("crash during a load"));
                release.SetResult();
                await failure.WaitAsync(Limit);
            }

            await stream.WaitForUpdate().WaitAsync(Limit);
            AssertBatches(stream, xml, batch);
        }
    }

    private static void AssertBatches(FlowtideTestStream stream, bool xml, int batches)
    {
        string[] values = xml ? ["889923", "889924"] : ["hello,world,123", "world,hello,321"];
        stream.AssertCurrentDataEqual(Enumerable.Range(1, batches).SelectMany(batchId => values.Select(value => new { batchId, value })));
    }

    private static FlowtideTestStream CreateStream(string name, bool xml, Func<IFileStorage, long, Dictionary<string, string>, Task<IEnumerable<string>>> nextFiles)
    {
        var storage = Stowage.Files.Of.LocalDisk("./");
        var interval = TimeSpan.FromMilliseconds(10);
        List<FileExtraColumn> extraColumns = [new FileExtraColumn("batchId", new Int64Type(), (fileName, batchNumber, state) => new Int64Value(batchNumber))];
        return xml
            ? new XmlTestStream(name, new XmlFileOptions
            {
                ElementName = "shiporder",
                XmlSchema = File.ReadAllText("testschema.xsd"),
                FileStorage = storage,
                GetInitialFiles = (_, _) => Task.FromResult<IEnumerable<string>>(["test.xml"]),
                DeltaGetNextFiles = nextFiles,
                DeltaInterval = interval,
                ExtraColumns = extraColumns
            })
            : new TextLineTestStream(name, new TextLinesFileOptions
            {
                FileStorage = storage,
                GetInitialFiles = (_, _) => Task.FromResult<IEnumerable<string>>(["test.csv"]),
                DeltaGetNextFiles = nextFiles,
                DeltaInterval = interval,
                ExtraColumns = extraColumns
            });
    }
}
