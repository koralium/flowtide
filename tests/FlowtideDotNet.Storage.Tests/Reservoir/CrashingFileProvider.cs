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

using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager.Internal;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Tests.Reservoir
{
    // The files outlive the provider, like a disk outlives a process
    internal class CrashingFileProvider : IReservoirStorageProvider
    {
        private readonly IReservoirStorageProvider _files;
        private readonly bool _blobNames;
        private readonly bool _newestFirst;
        private bool _dead;

        public CrashingFileProvider(IReservoirStorageProvider files, bool blobNames = false, bool newestFirst = false)
        {
            _files = files;
            _blobNames = blobNames;
            _newestFirst = newestFirst;
        }

        // Writes and deletes that go through before the crash
        public int? ChangesUntilCrash { get; set; }

        // Only that change fails, the provider lives on
        public bool FailNextChange { get; set; }

        public int Changes { get; private set; }

        public bool HasCrashed => _dead;

        public List<string> Log { get; } = new List<string>();

        public bool SupportsFileListing { get; init; } = true;

        // Bytes of a checkpoint file that are written before the crash
        public int? CheckpointBytesUntilCrash { get; set; }

        public int LastCheckpointFileSize { get; private set; }

        // Awaited before a data file is read
        public Func<Task>? BeforeReadDataFile { get; set; }

        private void Change(string name)
        {
            if (_dead || ChangesUntilCrash == Changes)
            {
                _dead = true;
                throw new IOException("The process is gone.");
            }
            if (FailNextChange)
            {
                FailNextChange = false;
                throw new IOException("The change failed.");
            }
            Changes++;
            Log.Add(name);
        }

        // Azure does not keep the snapshot mark in the name
        private CheckpointId Name(CheckpointId id)
        {
            return _blobNames ? new CheckpointId(id.Version, false) : id;
        }

        private IEnumerable<ulong> Order(IEnumerable<ulong> ids)
        {
            return _newestFirst ? ids.OrderByDescending(x => x).ToList() : ids.OrderBy(x => x).ToList();
        }

        public Task DeleteCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken cancellationToken = default)
        {
            Change($"delete checkpoint {checkpointVersion.Version}");
            return _files.DeleteCheckpointFileAsync(Name(checkpointVersion), cancellationToken);
        }

        public Task DeleteDataFileAsync(ulong fileId, CancellationToken cancellationToken = default)
        {
            Change((fileId >> 63) == 1 ? $"delete bundle {fileId & ~(1UL << 63)}" : $"delete data {fileId}");
            return _files.DeleteDataFileAsync(fileId, cancellationToken);
        }

        public async Task WriteCheckpointFileAsync(CheckpointId checkpointVersion, PipeReader data, CancellationToken cancellationToken = default)
        {
            Change($"write checkpoint {checkpointVersion.Version}");
            using var stream = new MemoryStream();
            await data.CopyToAsync(stream, cancellationToken);
            LastCheckpointFileSize = (int)stream.Length;
            if (CheckpointBytesUntilCrash.HasValue)
            {
                stream.SetLength(CheckpointBytesUntilCrash.Value);
                _dead = true;
            }
            stream.Position = 0;
            await _files.WriteCheckpointFileAsync(Name(checkpointVersion), PipeReader.Create(stream), cancellationToken);
            if (_dead)
            {
                throw new IOException("The process is gone.");
            }
        }

        public Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken cancellationToken = default)
        {
            Change((fileId >> 63) == 1 ? $"write bundle {fileId & ~(1UL << 63)}" : $"write data {fileId}");
            return _files.WriteDataFileAsync(fileId, crc64, size, isBundled, data, cancellationToken);
        }

        public Task WriteCheckpointRegistryFile(PipeReader data, CancellationToken cancellationToken = default)
        {
            Change("write registry");
            return _files.WriteCheckpointRegistryFile(data, cancellationToken);
        }

        public async Task<IEnumerable<CheckpointId>> ListCheckpointFilesAsync(CancellationToken cancellationToken = default)
        {
            var ids = await _files.ListCheckpointFilesAsync(cancellationToken);
            return _newestFirst ? ids.OrderByDescending(x => x.Version).ToList() : ids.OrderBy(x => x.Version).ToList();
        }

        public async Task<IEnumerable<ulong>> GetStoredDataFileIdsAsync(CancellationToken cancellationToken = default)
        {
            return Order(await _files.GetStoredDataFileIdsAsync(cancellationToken));
        }

        public async Task<IEnumerable<ulong>> ListDataFilesAboveVersionAsync(ulong minVersion, CancellationToken cancellationToken = default)
        {
            return Order(await _files.ListDataFilesAboveVersionAsync(minVersion, cancellationToken));
        }

        public Task<PipeReader> ReadCheckpointFileAsync(CheckpointId checkpointVersion, CancellationToken cancellationToken = default)
        {
            return _files.ReadCheckpointFileAsync(Name(checkpointVersion), cancellationToken);
        }

        public Task<PipeReader?> ReadCheckpointRegistryFileAsync(CancellationToken cancellationToken = default)
        {
            return _files.ReadCheckpointRegistryFileAsync(cancellationToken);
        }

        public async Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken cancellationToken = default)
        {
            if (BeforeReadDataFile != null)
            {
                await BeforeReadDataFile();
            }
            return await _files.ReadDataFileAsync(fileId, fileSize, cancellationToken);
        }

        public ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken cancellationToken = default) where T : ICacheObject
        {
            return _files.ReadAsync(fileId, offset, length, crc32, stateSerializer, cancellationToken);
        }

        public ValueTask<ReadOnlyMemory<byte>> GetMemoryAsync(ulong fileId, int offset, int length, uint crc32, CancellationToken cancellationToken = default)
        {
            return _files.GetMemoryAsync(fileId, offset, length, crc32, cancellationToken);
        }

        public Task<PipeReader?> ReadStreamsMetadataFileAsync(string streamName, CancellationToken cancellationToken = default)
        {
            return _files.ReadStreamsMetadataFileAsync(streamName, cancellationToken);
        }

        public Task WriteStreamsMetadataFileAsync(string streamName, PipeReader data, CancellationToken cancellationToken = default)
        {
            return _files.WriteStreamsMetadataFileAsync(streamName, data, cancellationToken);
        }

        public Task DeleteStreamVersionAsync(string streamName, string streamVersion, CancellationToken cancellationToken = default)
        {
            return _files.DeleteStreamVersionAsync(streamName, streamVersion, cancellationToken);
        }

        public Task InitializeAsync(StorageProviderContext providerContext, CancellationToken cancellationToken = default)
        {
            return _files.InitializeAsync(providerContext, cancellationToken);
        }

        public void Dispose()
        {
            // The memory provider is the disk, it stays
            if (_files is not MemoryFileProvider)
            {
                _files.Dispose();
            }
        }
    }
}
