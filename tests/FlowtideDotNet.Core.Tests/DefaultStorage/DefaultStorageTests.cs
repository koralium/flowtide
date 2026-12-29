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
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.DefaultStorage
{
    public class DefaultStorageTests
    {
        private static async Task<StateManagerSync<object>> Manager(string name)
        {
            var manager = new StateManagerSync<object>(new StateManagerOptions(), NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            return manager;
        }

        private static ValueTask<IBPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>> Tree(StateManagerSync manager)
        {
            return manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                {
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
        }

        private static async Task WriteAndCheckpoint(StateManagerSync manager, long value)
        {
            var tree = await Tree(manager);
            await tree.Upsert(1, value);
            await tree.Commit();
            await manager.CheckpointAsync();
        }

        [Fact]
        public async Task TwoStreamsOfOneNameOnTheDefaultStorageBothCheckpoint()
        {
            // Operator tests all use the name "stream" and run in parallel
            var name = "same-name-" + Guid.NewGuid().ToString("N");
            using var first = await Manager(name);
            using var second = await Manager(name);

            await WriteAndCheckpoint(first, 1);
            await WriteAndCheckpoint(second, 2);
        }

        [Fact]
        public async Task ADefaultStorageStreamRestoresItsLastCheckpointInProcess()
        {
            using var manager = await Manager("restore-" + Guid.NewGuid().ToString("N"));
            await WriteAndCheckpoint(manager, 1);
            var tree = await Tree(manager);
            await tree.Upsert(1, 2);
            await tree.Commit();

            // A stream failure recovers to the last checkpoint
            await manager.InitializeAsync();
            tree = await Tree(manager);
            var (found, value) = await tree.GetValue(1);
            Assert.True(found);
            Assert.Equal(1, value);
        }

        private static async Task Within(Task task, string step)
        {
            // Not disposed on a hang, dispose would wait too
            var finished = await Task.WhenAny(task, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == task, step + " did not finish in 60 seconds");
            await task;
        }

        [Fact]
        public async Task ADefaultStorageStreamRestoresALargeCheckpointInProcess()
        {
            var manager = await Manager("large-restore-" + Guid.NewGuid().ToString("N"));
            var tree = await Tree(manager);
            // Well over the 64 KB a pipe holds without a reader
            for (long i = 0; i < 200_000; i++)
            {
                await tree.Upsert(i, i);
            }
            await Within(tree.Commit().AsTask(), "Commit");
            await Within(manager.CheckpointAsync().AsTask(), "Checkpoint");
            await tree.Upsert(1, -1);
            await Within(tree.Commit().AsTask(), "Second commit");

            // A stream failure recovers to the last checkpoint
            await Within(manager.InitializeAsync(), "In-process recovery");
            tree = await Tree(manager);
            var (found, value) = await tree.GetValue(199_999);
            Assert.True(found);
            Assert.Equal(199_999, value);
            manager.Dispose();
        }

        [Fact]
        public async Task ADefaultStorageStreamCompactsAfterItsFirstSnapshot()
        {
            var manager = await Manager("compact-" + Guid.NewGuid().ToString("N"));
            var tree = await Tree(manager);
            // Each checkpoint leaves a bundle over 64 KB with live pages
            for (int checkpoint = 0; checkpoint < 30; checkpoint++)
            {
                for (long i = checkpoint * 10_000L; i < (checkpoint + 1) * 10_000L; i++)
                {
                    await tree.Upsert(i, i);
                }
                await Within(tree.Commit().AsTask(), "Commit " + checkpoint);
                await Within(manager.CheckpointAsync().AsTask(), "Checkpoint " + checkpoint);
            }
            manager.Dispose();
        }

        [Fact]
        public async Task ADefaultStorageStreamStartsAgainAfterAStop()
        {
            var name = "stop-start-" + Guid.NewGuid().ToString("N");
            var manager = await Manager(name);
            await WriteAndCheckpoint(manager, 1);
            manager.Dispose();

            await manager.InitializeAsync();
            await WriteAndCheckpoint(manager, 2);
            manager.Dispose();
        }

        [Fact]
        public async Task ADefaultStorageStreamStartsAfterAFailureAndAStop()
        {
            var name = "failure-stop-start-" + Guid.NewGuid().ToString("N");
            var manager = await Manager(name);
            await WriteAndCheckpoint(manager, 1);
            // The failure state keeps this version to restore
            var restoreVersion = manager.LastCompletedCheckpointVersion;
            // A stop during the failure disposes the manager
            manager.Dispose();

            // The next start passes the kept version, as StartStreamState does
            await manager.InitializeAsync(null, restoreVersion);
            await WriteAndCheckpoint(manager, 2);
            manager.Dispose();
        }

        // The folder the default storage keeps its files in
        private static string RootOf(StateManagerSync manager)
        {
            const BindingFlags fields = BindingFlags.Instance | BindingFlags.NonPublic;
            var storage = typeof(StateManagerSync).GetField("m_persistentStorage", fields)!.GetValue(manager)!;
            var provider = storage.GetType().GetField("_fileProvider", fields)!.GetValue(storage)!;
            var temporary = provider as TemporaryDiskProvider
                ?? (TemporaryDiskProvider)provider.GetType().GetField("_internalProvider", fields)!.GetValue(provider)!;
            return temporary.RootDirectory;
        }

        [Fact]
        public async Task ADefaultStorageStreamLeavesNoDirectoryBehind()
        {
            var manager = await Manager("leftover-" + Guid.NewGuid().ToString("N"));
            await WriteAndCheckpoint(manager, 1);
            var root = RootOf(manager);
            Assert.True(Directory.Exists(root));
            manager.Dispose();

            Assert.False(Directory.Exists(root));
        }
    }
}
