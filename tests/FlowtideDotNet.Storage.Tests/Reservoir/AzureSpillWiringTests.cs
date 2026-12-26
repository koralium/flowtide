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

using Azure;
using Azure.Core;
using Azure.Storage;
using Azure.Storage.Blobs;
using FlowtideDotNet.DependencyInjection;
using FlowtideDotNet.Storage.AzureBlobs;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.DependencyInjection;
using System.Reflection;

namespace FlowtideDotNet.Storage.Tests.Reservoir
{
    public sealed class AzureSpillWiringTests
    {
        private sealed class DummyTokenCredential : TokenCredential
        {
            public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken)
                => new("tok", DateTimeOffset.UtcNow.AddHours(1));

            public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken)
                => ValueTask.FromResult(new AccessToken("tok", DateTimeOffset.UtcNow.AddHours(1)));
        }

        [Fact]
        public void FlowtideAzureBlobOptions_CloneForSpill_CopiesEverySettablePropertyExceptDirectoryPaths()
        {
            var tokenCred = new DummyTokenCredential();
            var sasCred = new AzureSasCredential("sv=2024-01-01&sig=test");
            var sharedKeyCred = new StorageSharedKeyCredential("acct", Convert.ToBase64String(new byte[32]));
            Func<BlobContainerClient> clientFactory = () => new BlobContainerClient(new Uri("https://example.blob.core.windows.net/test"));

            var original = new FlowtideAzureBlobOptions
            {
                ContainerName = "my-container",
                ConnectionString = "UseDevelopmentStorage=true",
                ServiceUri = new Uri("https://example.blob.core.windows.net"),
                TokenCredential = tokenCred,
                SasCredential = sasCred,
                SharedKeyCredential = sharedKeyCred,
                ClientFactory = clientFactory,
                DirectoryPath = "prod/state",
                SpillDirectoryPath = "custom-spill",
                LocalCacheDirectory = Path.Combine(Path.GetTempPath(), "ft_clone_cache")
            };

            var cloned = original.CloneForSpill("prod/state-spill");

            Assert.Equal("prod/state-spill", cloned.DirectoryPath);
            Assert.Null(cloned.SpillDirectoryPath);

            var props = typeof(FlowtideAzureBlobOptions)
                .GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Where(p => p.CanRead && p.CanWrite && p.Name != nameof(FlowtideAzureBlobOptions.DirectoryPath) && p.Name != nameof(FlowtideAzureBlobOptions.SpillDirectoryPath))
                .ToArray();

            Assert.True(props.Length >= 8);
            foreach (var prop in props)
            {
                object? expected = prop.GetValue(original);
                object? actual = prop.GetValue(cloned);
                Assert.NotNull(expected);
                Assert.Equal(expected, actual);
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void AddAzureBlobStorage_AndConfigureSpillStore_DefaultFactoryOverrideAndDisableWorkInBothCallOrders(bool configureBeforeAzure)
        {
            var containerUri = new Uri("https://example.blob.core.windows.net/ftcontainer");
            int clientFactoryCalls = 0;
            Func<BlobContainerClient> fakeClientFactory = () =>
            {
                Interlocked.Increment(ref clientFactoryCalls);
                return new BlobContainerClient(containerUri);
            };

            // 1. Default isolated sibling-prefix AzureFileProvider factory (DirectoryPath -> "{dir}-spill").
            {
                var services = new ServiceCollection();
                services.AddFlowtideStream("s1").AddStorage(storage =>
                {
                    if (configureBeforeAzure)
                    {
                        storage.ConfigureSpillStore(s => s.MaxRemoteBytes = 64L * 1024 * 1024);
                    }
                    storage.AddAzureBlobStorage(opt =>
                    {
                        opt.ClientFactory = fakeClientFactory;
                        opt.DirectoryPath = "team/main/";
                    });
                    if (!configureBeforeAzure)
                    {
                        storage.ConfigureSpillStore(s => s.MaxRemoteBytes = 64L * 1024 * 1024);
                    }
                });

                using var sp = services.BuildServiceProvider();
                var opts = sp.GetRequiredKeyedService<StateManagerOptions>("s1");
                Assert.NotNull(opts.SpillStoreOptions);
                Assert.Equal(64L * 1024 * 1024, opts.SpillStoreOptions!.MaxRemoteBytes);
                Assert.Null(opts.SpillStoreOptions.RemoteStorageProvider);
                Assert.NotNull(opts.SpillStoreOptions.RemoteStorageProviderFactory);

                var p1 = opts.SpillStoreOptions.RemoteStorageProviderFactory!();
                var p2 = opts.SpillStoreOptions.RemoteStorageProviderFactory!();
                try
                {
                    Assert.IsType<AzureFileProvider>(p1);
                    Assert.IsType<AzureFileProvider>(p2);
                    Assert.NotSame(p1, p2);
                    var reservoir = Assert.IsType<ReservoirPersistentStorage>(opts.PersistentStorage);
                    Assert.NotSame(reservoir.FileProvider, p1);
                    Assert.EndsWith("|team/main-spill", ((AzureFileProvider)p1).BackendHint, StringComparison.Ordinal);
                }
                finally
                {
                    p1.Dispose();
                    p2.Dispose();
                }
            }

            // 2. Unset DirectoryPath defaults to "flowtide-spill"; explicit SpillDirectoryPath overrides sibling prefix.
            {
                var services = new ServiceCollection();
                services.AddFlowtideStream("s2").AddStorage(storage =>
                {
                    storage.AddAzureBlobStorage(opt => opt.ClientFactory = fakeClientFactory);
                });
                services.AddFlowtideStream("s2_custom").AddStorage(storage =>
                {
                    storage.AddAzureBlobStorage(opt =>
                    {
                        opt.ClientFactory = fakeClientFactory;
                        opt.DirectoryPath = "main";
                        opt.SpillDirectoryPath = "/custom/spill-prefix/";
                    });
                });

                using var sp = services.BuildServiceProvider();
                var optsDefault = sp.GetRequiredKeyedService<StateManagerOptions>("s2");
                using var pDefault = optsDefault.SpillStoreOptions!.RemoteStorageProviderFactory!();
                Assert.EndsWith("|flowtide-spill", ((AzureFileProvider)pDefault).BackendHint, StringComparison.Ordinal);

                var optsCustom = sp.GetRequiredKeyedService<StateManagerOptions>("s2_custom");
                using var pCustom = optsCustom.SpillStoreOptions!.RemoteStorageProviderFactory!();
                Assert.EndsWith("|custom/spill-prefix", ((AzureFileProvider)pCustom).BackendHint, StringComparison.Ordinal);
            }

            // 3. Explicit RemoteStorageProviderFactory or RemoteStorageProvider wins in both call orders.
            {
                using var customInstance = new MemoryFileProvider();
                int customFactoryCalls = 0;
                Func<IReservoirStorageProvider> customFactory = () =>
                {
                    Interlocked.Increment(ref customFactoryCalls);
                    return new MemoryFileProvider();
                };

                var services = new ServiceCollection();
                services.AddFlowtideStream("s3_factory").AddStorage(storage =>
                {
                    if (configureBeforeAzure)
                    {
                        storage.ConfigureSpillStore(s => s.RemoteStorageProviderFactory = customFactory);
                    }
                    storage.AddAzureBlobStorage(opt => opt.ClientFactory = fakeClientFactory);
                    if (!configureBeforeAzure)
                    {
                        storage.ConfigureSpillStore(s => s.RemoteStorageProviderFactory = customFactory);
                    }
                });
                services.AddFlowtideStream("s3_instance").AddStorage(storage =>
                {
                    if (configureBeforeAzure)
                    {
                        storage.ConfigureSpillStore(s => s.RemoteStorageProvider = customInstance);
                    }
                    storage.AddAzureBlobStorage(opt => opt.ClientFactory = fakeClientFactory);
                    if (!configureBeforeAzure)
                    {
                        storage.ConfigureSpillStore(s => s.RemoteStorageProvider = customInstance);
                    }
                });

                using var sp = services.BuildServiceProvider();
                var optsFactory = sp.GetRequiredKeyedService<StateManagerOptions>("s3_factory");
                Assert.Same(customFactory, optsFactory.SpillStoreOptions!.RemoteStorageProviderFactory);
                using (var created = optsFactory.SpillStoreOptions.RemoteStorageProviderFactory!())
                {
                    Assert.IsType<MemoryFileProvider>(created);
                }
                Assert.Equal(1, customFactoryCalls);

                var optsInstance = sp.GetRequiredKeyedService<StateManagerOptions>("s3_instance");
                Assert.Same(customInstance, optsInstance.SpillStoreOptions!.RemoteStorageProvider);
                Assert.Null(optsInstance.SpillStoreOptions.RemoteStorageProviderFactory);
            }

            // 4. DisableRemoteSpill = true leaves RemoteStorageProviderFactory null and never invokes Azure spill factory.
            {
                int callsBefore = Volatile.Read(ref clientFactoryCalls);
                var services = new ServiceCollection();
                services.AddFlowtideStream("s4_disabled").AddStorage(storage =>
                {
                    if (configureBeforeAzure)
                    {
                        storage.ConfigureSpillStore(s => s.DisableRemoteSpill = true);
                    }
                    storage.AddAzureBlobStorage(opt => opt.ClientFactory = fakeClientFactory);
                    if (!configureBeforeAzure)
                    {
                        storage.ConfigureSpillStore(s => s.DisableRemoteSpill = true);
                    }
                });

                using var sp = services.BuildServiceProvider();
                var optsDisabled = sp.GetRequiredKeyedService<StateManagerOptions>("s4_disabled");
                Assert.True(optsDisabled.SpillStoreOptions!.DisableRemoteSpill);
                Assert.Null(optsDisabled.SpillStoreOptions.RemoteStorageProviderFactory);
                Assert.Null(optsDisabled.SpillStoreOptions.RemoteStorageProvider);
                // Only Reservoir's own AzureFileProvider called ClientFactory once; zero spill AzureFileProvider created.
                Assert.Equal(callsBefore + 1, Volatile.Read(ref clientFactoryCalls));
            }
        }
    }
}
