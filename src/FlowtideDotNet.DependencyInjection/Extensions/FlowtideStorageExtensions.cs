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
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.DependencyInjection;

namespace FlowtideDotNet.DependencyInjection
{
    internal sealed class DefaultRemoteSpillFactoryRegistration
    {
        public Func<IReservoirStorageProvider> Factory { get; }

        public DefaultRemoteSpillFactoryRegistration(Func<IReservoirStorageProvider> factory)
        {
            Factory = factory;
        }
    }

    public static class FlowtideStorageExtensions
    {
        /// <summary>
        /// Adds temporary Reservoir storage for development, removed when the application closes.
        /// </summary>
        /// <param name="storageBuilder"></param>
        /// <param name="options">Only the directory is read, for the temporary files.</param>
        /// <returns></returns>
        public static IFlowtideStorageBuilder AddTemporaryDevelopmentStorage(this IFlowtideStorageBuilder storageBuilder, Action<FileCacheOptions>? options = null)
        {
            string? directory = null;
            if (options != null)
            {
                FileCacheOptions fileCacheOptions = new FileCacheOptions();
                string unset = fileCacheOptions.DirectoryPath;
                options.Invoke(fileCacheOptions);
                if (fileCacheOptions.DirectoryPath != unset)
                {
                    // Only a directory the caller chose replaces the default
                    directory = fileCacheOptions.DirectoryPath;
                }
            }
            // Reservoir, so the stream can hold row stores
            storageBuilder.AddTemporaryStorage(directory);
            return storageBuilder;
        }

        public static IFlowtideStorageBuilder ZstdPageCompression(this IFlowtideStorageBuilder storageBuilder, int compressionLevel = 3)
        {
            return storageBuilder.SetCompression(new StateSerializeOptions()
            {
                CompressionMethod = CompressionMethod.Page,
                CompressionType = CompressionType.Zstd,
                CompressionLevel = compressionLevel
            });
        }

        public static IFlowtideStorageBuilder NoCompression(this IFlowtideStorageBuilder storageBuilder)
        {
            return storageBuilder.SetCompression(new FlowtideDotNet.Storage.StateSerializeOptions());
        }

        public static IReservoirBuilder AddFileStorage(this IFlowtideStorageBuilder storageBuilder, string directory)
        {
            ReservoirBuilder reservoirBuilder = new ReservoirBuilder();
            reservoirBuilder.SetStorage(new LocalDiskProvider(directory));
            storageBuilder.SetPersistentStorage((provider) =>
            {
                return new ReservoirPersistentStorage(reservoirBuilder);
            });

            storageBuilder.ZstdPageCompression();
            return reservoirBuilder;
        }

        /// <summary>
        /// Add temporary storage that uses the local disk for development and testing purposes. 
        /// It will store the data in the system's temporary directory and automatically clean up all files when the application closes. 
        /// This is not recommended for production use.
        /// </summary>
        /// <remarks>
        /// The temporary storage is designed for ease of use during development and testing, providing a simple way to run a state without persisting the data.
        /// </remarks>
        /// <param name="storageBuilder">
        /// </param>
        /// <param name="directory">
        /// Optional directory name for the temporary storage. If not provided, it will default to a "flowtide-state" folder within the system's temporary directory.
        /// </param>
        /// <returns></returns>
        public static IReservoirBuilder AddTemporaryStorage(this IFlowtideStorageBuilder storageBuilder, string? directory = default)
        {
            ReservoirBuilder reservoirBuilder = new ReservoirBuilder();

            if (string.IsNullOrWhiteSpace(directory))
            {
                directory = Path.Combine(Path.GetTempPath(), "flowtide-state");
            }

            reservoirBuilder.SetStorage(new TemporaryDiskProvider(directory));
            storageBuilder.SetPersistentStorage((provider) =>
            {
                return new ReservoirPersistentStorage(reservoirBuilder);
            });

            storageBuilder.ZstdPageCompression();
            return reservoirBuilder;
        }

        /// <summary>
        /// Registers a default factory creating an isolated remote spill provider unless disabled or overridden via ConfigureSpillStore.
        /// </summary>
        public static IFlowtideStorageBuilder SetDefaultRemoteSpillStorageProviderFactory(
            this IFlowtideStorageBuilder storageBuilder,
            Func<IReservoirStorageProvider> factory)
        {
            ArgumentNullException.ThrowIfNull(storageBuilder);
            ArgumentNullException.ThrowIfNull(factory);
            storageBuilder.ServiceCollection.AddKeyedSingleton(storageBuilder.Name, new DefaultRemoteSpillFactoryRegistration(factory));
            return storageBuilder;
        }
    }
}
