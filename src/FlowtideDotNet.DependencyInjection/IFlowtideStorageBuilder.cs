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

using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Spill;
using Microsoft.Extensions.DependencyInjection;

namespace FlowtideDotNet.DependencyInjection
{
    public interface IFlowtideStorageBuilder
    {
        /// <summary>
        /// The max amount of memory (in bytes) the process should use, default: 80% of the total memory
        /// </summary>
        long? MaxProcessMemory { get; set; }

        /// <summary>
        /// Only in use if MaxProcessMemory is not set.
        /// </summary>
        int? MaxPageCount { get; set; }

        int MinPageCount { get; set; }

        /// <summary>
        /// Hold the cache's small queue at its share even below the eviction threshold, trading
        /// resident pages for memory. Default: true
        /// </summary>
        bool DrainSmallQueueEarly { get; set; }

        /// <summary>
        /// Let the small queue's share follow what the ghost queue observes instead of a fixed 10%.
        /// Default: true
        /// </summary>
        bool AdaptiveSmallQueueSize { get; set; }

        /// <summary>
        /// Write committed pages on a background task while the operator keeps running.
        /// Default: on, unless the <c>FlowtideDotNet.DisableBackgroundCommit</c> AppContext switch is set
        /// </summary>
        bool? BackgroundCommit { get; set; }

        /// <summary>
        /// How long a recovery waits for a commit still writing before it fails.
        /// Default: 10 seconds
        /// </summary>
        TimeSpan? RecoveryCommitWaitTimeout { get; set; }

        IFlowtideStorageBuilder SetPersistentStorage(IPersistentStorage persistentStorage);

        IFlowtideStorageBuilder SetPersistentStorage<TStorage>() where TStorage : class, IPersistentStorage;

        IFlowtideStorageBuilder SetPersistentStorage(Func<IServiceProvider, IPersistentStorage> func);

        IFlowtideStorageBuilder SetCompression(StateSerializeOptions serializeOptions);

        /// <summary>
        /// Configures options for the per-stream native spill store.
        /// </summary>
        IFlowtideStorageBuilder ConfigureSpillStore(Action<SpillStoreOptions> configure);

        IServiceCollection ServiceCollection { get; }

        string Name { get; }
    }
}
