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
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillJournalCapacityTests
    {
        [Fact]
        public async Task PersistentJournalAppendFailure_EscalatesHardLocalCapacityWait()
        {
            string localDirectory = Path.Combine(Path.GetTempPath(), $"ft_spill_journal_capacity_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDirectory);
            try
            {
                using var streamMemory = new StreamMemoryManager("spill_journal_capacity");
                using var provider = new MemoryFileProvider();
                var serializer = new SpillTestPayloadSerializer();
                var options = new SpillStoreOptions
                {
                    LocalDirectory = localDirectory,
                    MaxLocalDiskBytes = 3L * 1024 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteMaxConsecutiveFailuresForTests = 2,
                    RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10),
                    DisableProactiveRemoteOffloadForTests = true
                };

                using (var store = new SpillStore(streamMemory.CreateOperatorMemoryManager("spill"), options,
                    spillFilePath: Path.Combine(localDirectory, "spill.bin"),
                    transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    await store.InitializeRemoteAsync();
                    Directory.CreateDirectory(store.RemoteTier!.OwnJournalPathForTests! + ".ids");
                    for (long key = 1; key <= 14; key++)
                    {
                        var payload = SpillStoreTestHelpers.MakeKeyStampedPayload(key, 1, 120 * 1024);
                        tree.Write(key, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                    }

                    var error = await Assert.ThrowsAsync<SpillCapacityException>(
                        () => store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.NotNull(error.InnerException);
                    Assert.Equal(0, store.RemoteTier.OffloadBlobsTotal);
                    Assert.Equal(0L, store.RemoteTier.FailuresTotal);
                    Assert.Equal(0L, store.RemoteTier.DeleteBlobsTotal);
                }

                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(localDirectory))
                {
                    Directory.Delete(localDirectory, recursive: true);
                }
            }
        }
    }
}
