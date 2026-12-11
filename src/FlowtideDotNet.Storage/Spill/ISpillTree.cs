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

using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.StateManager.Internal;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Owned copy of spilled page bytes returned to commit writers with no store pins or chunk references.
    /// </summary>
    internal readonly struct OwnedSpillBytes : IDisposable
    {
        private readonly IDisposable? _owner;

        public ReadOnlyMemory<byte> Memory { get; }
        public int Length => Memory.Length;

        public OwnedSpillBytes(ReadOnlyMemory<byte> memory, IDisposable? owner = null)
        {
            Memory = memory;
            _owner = owner;
        }

        public void Dispose()
        {
            _owner?.Dispose();
        }
    }

    /// <summary>
    /// Storage-ordered commit walk scope over a commit generation's keys.
    /// </summary>
    internal interface ISpillCommitWalk : IDisposable
    {
        ReadOnlyMemory<long> OrderedKeys { get; }
        ValueTask<OwnedSpillBytes> ReadOwnedAsync(long key, long expectedVersion);
    }

    /// <summary>
    /// Internal test diagnostics exposed by both legacy <see cref="FileCacheSpillTree"/> and the spill store handle.
    /// </summary>
    internal interface ISpillTreeDiagnostics
    {
        bool HasSpilledPages { get; }
        List<long> SpillVersionKeysForTests { get; }
        bool HasSpillVersionForTests(long key);
        IFileCache? FileCacheForTests { get; }
        bool UsesOverlappedReadsForTests => false;
    }

    /// <summary>
    /// Per-tree temporary spill interface separating state clients from the underlying spill backend.
    /// </summary>
    internal interface ISpillTree : ISpillTreeDiagnostics, IDisposable
    {
        bool ContainsKey(long key);
        bool TryGetVersion(long key, out long version);
        bool HasVersion(long key, long version);
        void Write(long key, long version, SerializableObject value);
        ValueTask<T> ReadAsync<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject;
        bool TryReadAsync<T>(long key, IStateSerializer<T> serializer, out ValueTask<T> readTask) where T : ICacheObject;
        ValueTask<OwnedSpillBytes> ReadOwnedAsync(long key, long expectedVersion);
        void ReleaseCurrent(long key);
        void Free(long key);
        void Free(long key, long writtenVersion);
        ISpillCommitWalk BeginCommitWalk(ReadOnlyMemory<long> keys);

        // Direct B-epsilon staging buffer page path (bypasses S3-FIFO / m_modified)
        void WriteDirect(long key, SerializableObject value);
        ValueTask<T> ReadAndFreeDirectAsync<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject;
        void FreeDirect(long key);

        // Lifecycle
        void ResetTree();
        void OnEvictionPassEnded(bool wroteAny);
        void ClearTemporaryAllocations();
    }
}
