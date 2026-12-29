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
using Stowage;

namespace FlowtideDotNet.Connector.Files.Tests;

public class EmptyDeltaPollTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EmptyDeltaPollAllowsTheStopCheckpoint(bool xml)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var limit = TimeSpan.FromSeconds(15);
        var name = nameof(EmptyDeltaPollAllowsTheStopCheckpoint) + xml;

        async Task<IEnumerable<string>> Poll(IFileStorage storage, long batch, Dictionary<string, string> state)
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(limit);
            return [];
        }

        await using FlowtideTestStream stream = xml
            ? new XmlTestStream(name, new XmlFileOptions
            {
                ElementName = "shiporder",
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (_, _) => Task.FromResult<IEnumerable<string>>(["test.xml"]),
                XmlSchema = File.ReadAllText("testschema.xsd"),
                DeltaGetNextFiles = Poll
            })
            : new TextLineTestStream(name, new TextLinesFileOptions
            {
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (_, _) => Task.FromResult<IEnumerable<string>>(["test.csv"]),
                DeltaGetNextFiles = Poll
            });

        try
        {
            await stream.StartStream("INSERT INTO output SELECT count(*) AS c FROM test").WaitAsync(limit);
            await stream.WaitForUpdate().WaitAsync(limit);
            stream.AssertCurrentDataEqual(new[] { new { c = 2 } });
            await stream.WaitForCheckpointsToSettle().WaitAsync(limit);
            var previousCheckpoint = stream.SinkLastCheckpointDoneVersion;

            await stream.Trigger("delta_load").WaitAsync(limit);
            await entered.Task.WaitAsync(limit);
            var stop = stream.StopStream();
            release.TrySetResult();
            await stop.WaitAsync(limit);

            Assert.True(stream.SinkLastCheckpointDoneVersion > previousCheckpoint);
        }
        finally
        {
            release.TrySetResult();
        }
    }
}
