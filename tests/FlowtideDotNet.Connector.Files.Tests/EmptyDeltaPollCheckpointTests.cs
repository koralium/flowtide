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
using FlowtideDotNet.Substrait.Type;
using Stowage;

namespace FlowtideDotNet.Connector.Files.Tests
{
    public class EmptyDeltaPollCheckpointTests
    {
        [Fact]
        public async Task XmlAnEmptyDeltaPollLetsTheNextCheckpointRun()
        {
            var polled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var stream = new XmlTestStream("EmptyPoll_" + nameof(XmlAnEmptyDeltaPollLetsTheNextCheckpointRun), new XmlFileOptions()
            {
                ElementName = "shiporder",
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, state) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.xml" }),
                XmlSchema = File.ReadAllText("testschema.xsd"),
                DeltaGetNextFiles = (storage, batch, state) =>
                {
                    polled.TrySetResult();
                    return Task.FromResult<IEnumerable<string>>(new List<string>());
                }
            });

            await stream.StartStream(@"
                INSERT INTO output
                SELECT orderid FROM test
            ");
            await stream.WaitForUpdate();
            await stream.Trigger("delta_load");
            await polled.Task.WaitAsync(TimeSpan.FromSeconds(30));
            stream.WaitForUpdateDoesNotRequireDataChange();
            stream.TryScheduleCheckpoint(TimeSpan.Zero);
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));

            stream.AssertCurrentDataEqual(new[] { new { orderid = "889923" }, new { orderid = "889924" } });
        }

        [Fact]
        public async Task TextLinesAnEmptyDeltaPollLetsTheNextCheckpointRun()
        {
            var polled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var stream = new TextLineTestStream("EmptyPoll_" + nameof(TextLinesAnEmptyDeltaPollLetsTheNextCheckpointRun), new TextLinesFileOptions()
            {
                FileStorage = Stowage.Files.Of.LocalDisk("./"),
                GetInitialFiles = (storage, state) => Task.FromResult<IEnumerable<string>>(new List<string>() { "test.csv" }),
                DeltaGetNextFiles = (storage, batch, state) =>
                {
                    polled.TrySetResult();
                    return Task.FromResult<IEnumerable<string>>(new List<string>());
                }
            });

            await stream.StartStream(@"
                INSERT INTO output
                SELECT value FROM test
            ");
            await stream.WaitForUpdate();
            await stream.Trigger("delta_load");
            await polled.Task.WaitAsync(TimeSpan.FromSeconds(30));
            stream.WaitForUpdateDoesNotRequireDataChange();
            stream.TryScheduleCheckpoint(TimeSpan.Zero);
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));

            stream.AssertCurrentDataEqual(new[] { new { value = "hello,world,123" }, new { value = "world,hello,321" } });
        }
    }
}
