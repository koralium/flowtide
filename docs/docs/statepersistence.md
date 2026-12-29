---
sidebar_position: 2
---

# State Persistence

All Flowtide streams require a persistent storage solution to function.
It is responsible for persisting the data at checkpoint intervals to ensure the stream can continue to operate in case of a failure.

The recommended storage backend is the **Reservoir** storage system. It is designed for cloud-native deployments and provides a multi-tier architecture with an in-flight buffer, local disk cache, and persistent object storage (such as Azure Blob Storage). For details on the internal architecture, see [Reservoir Storage System](./internal/reservoir/index.md).

Legacy storage backends (FasterKV, temporary file cache, SQL Server) are still available but are not recommended for new deployments.

## Reservoir Storage

Reservoir storage packs pages into large immutable files (default 64 MB), uses CRC32/CRC64 checksums for data integrity, and maintains a local disk cache for near-SSD read latency while the authoritative state lives in cloud object storage.

### Azure Blob Storage

Store persistent state in Azure Blob Storage. This is the recommended configuration for production deployments.

Install the `FlowtideDotNet.Storage.AzureBlobs` NuGet package and use one of the `AddAzureBlobStorage` extension methods.

**Connection string:**

```csharp
builder.Services.AddFlowtideStream("yourstream")
    // ...
    .AddStorage(s =>
    {
        s.AddAzureBlobStorage(
            connectionString: "DefaultEndpointsProtocol=https;AccountName=...;AccountKey=...;EndpointSuffix=core.windows.net",
            containerName: "flowtide-state",
            directoryPath: "mystream",
            localCacheDirectory: "/cache/flowtide"
        );
    });
```

**Token credential (e.g. Managed Identity / DefaultAzureCredential):**

```csharp
s.AddAzureBlobStorage(
    storageUri: new Uri("https://myaccount.blob.core.windows.net"),
    containerName: "flowtide-state",
    tokenCredential: new DefaultAzureCredential(),
    directoryPath: "mystream"
);
```

**SAS credential:**

```csharp
s.AddAzureBlobStorage(
    storageUri: new Uri("https://myaccount.blob.core.windows.net"),
    containerName: "flowtide-state",
    sasCredential: new AzureSasCredential("sv=..."),
    directoryPath: "mystream"
);
```

**Shared key credential:**

```csharp
s.AddAzureBlobStorage(
    storageUri: new Uri("https://myaccount.blob.core.windows.net"),
    containerName: "flowtide-state",
    sharedKeyCredential: new StorageSharedKeyCredential("myaccount", "key"),
    directoryPath: "mystream"
);
```

**Options delegate (full control):**

For advanced scenarios — including supplying a custom `BlobContainerClient` via `ClientFactory` — use the options delegate overload:

```csharp
s.AddAzureBlobStorage(opt =>
{
    opt.ConnectionString = "...";
    opt.ContainerName = "flowtide-state";
    opt.DirectoryPath = "mystream";
    opt.LocalCacheDirectory = "/cache/flowtide";

    // Or provide a fully custom client:
    // opt.ClientFactory = () => new BlobContainerClient(...);
});
```

#### Azure Blob Storage Options

| Property              | Default            | Description |
| --------------------- | ------------------ | ----------- |
| `ConnectionString`    | —                  | Azure Storage connection string. |
| `ServiceUri`          | —                  | Blob service endpoint URI (used with credential options). |
| `ContainerName`       | —                  | Name of the blob container. |
| `DirectoryPath`       | `null`                                     | Sub-directory within the container. |
| `SpillDirectoryPath`  | `{DirectoryPath}-spill` or `flowtide-spill` | Optional isolated blob prefix for remote spill files. |
| `LocalCacheDirectory` | System temp folder                         | Local directory for the disk cache. |
| `TokenCredential`     | —                  | Azure token credential (e.g. `DefaultAzureCredential`). |
| `SasCredential`       | —                  | SAS credential for authentication. |
| `SharedKeyCredential` | —                  | Shared key credential for authentication. |
| `ClientFactory`       | —                  | Factory function that returns a custom `BlobContainerClient`. Takes priority over all other authentication options. |

`AddAzureBlobStorage` returns an `IReservoirBuilder` for further tuning — see [Reservoir Builder Options](#reservoir-builder-options) below. It also automatically configures Azure Blob Storage as the default remote spill tier under `SpillDirectoryPath` (or `{DirectoryPath}-spill` / `flowtide-spill`) — see [Spill Store](#spill-store).

### Local File Storage

Store persistent state to a local directory. Useful for single-node deployments or when cloud storage is not needed.

```csharp
builder.Services.AddFlowtideStream("yourstream")
    // ...
    .AddStorage(s =>
    {
        s.AddFileStorage("/persistence/flowtide");
    });
```

`AddFileStorage` returns an `IReservoirBuilder` for further tuning — see [Reservoir Builder Options](#reservoir-builder-options) below.

### Temporary Development Storage

For development and testing, use temporary storage that is automatically cleaned up when the application exits.

```csharp
builder.Services.AddFlowtideStream("yourstream")
    // ...
    .AddStorage(s =>
    {
        s.AddTemporaryStorage();

        // Or specify a custom directory
        // s.AddTemporaryStorage("/tmp/flowtide-dev");
    });
```

> [!WARNING]
> Temporary storage is not suitable for production. All data is deleted when the application exits.

`AddTemporaryDevelopmentStorage` gives the same storage. It used to give the legacy file cache storage; it is Reservoir now, so a stream that uses it can hold [row stores](internal/latematerialization.md).

A stream that is built without any persistent storage, with `StateManagerOptions.PersistentStorage` left unset, also gets temporary Reservoir storage. Its files go under `./data/temporaryState` and are removed when the stream closes.


### Reservoir Builder Options

All reservoir storage providers (`AddAzureBlobStorage`, `AddFileStorage`, `AddTemporaryStorage`) return an `IReservoirBuilder` that exposes shared tuning options:

```csharp
builder.Services.AddFlowtideStream("yourstream")
    // ...
    .AddStorage(s =>
    {
        var reservoir = s.AddAzureBlobStorage(
            connectionString: "...",
            containerName: "flowtide-state"
        );

        reservoir.SetMaxDataFileSize(64 * 1024 * 1024);
        reservoir.SetCacheSize(10L * 1024 * 1024 * 1024);
        reservoir.SetSnapshotCheckpointInterval(20);
        reservoir.OldStreamVersionsRetention(-1);
    });
```

| Method                          | Default       | Description |
| ------------------------------- | ------------- | ----------- |
| `SetMaxDataFileSize(int)`       | 64 MB         | Maximum size, in bytes, of each data file uploaded to storage. Larger values reduce API call count at the cost of larger individual uploads. |
| `SetCacheSize(long)`            | 10 GB         | Maximum total size, in bytes, of the local disk cache. LRU eviction kicks in at 80% capacity. |
| `SetSnapshotCheckpointInterval(int)` | 20       | Number of incremental checkpoints between full snapshot checkpoints. Lower values speed up recovery at the cost of more writes. |
| `OldStreamVersionsRetention(int)` | -1 (keep all) | Number of previous stream versions to retain. Only applies when versioning is explicitly configured on the stream builder via `AddVersioningFromPlanHash()`, `AddVersioningFromString()`, or `AddVersioningFromAssembly()`. Without versioning, the stream uses a single default version and this setting has no effect. The current version is always preserved; this setting controls how many *previous* versions are kept alongside it. A value of 0 deletes all old versions immediately, 1 keeps one previous version, and -1 retains all versions indefinitely. |
| `SetCache(IReservoirStorageProvider)` | Provider-specific | Set a custom cache storage provider. |
| `DisableCache()`                | Cache enabled | Disable the local disk cache entirely. Not recommended for cloud storage providers. |

### Using FlowtideBuilder (without Dependency Injection)

When configuring a stream directly with `FlowtideBuilder`, create a `ReservoirPersistentStorage` instance and pass it through `StateManagerOptions`:

```csharp
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;

var reservoirBuilder = new ReservoirBuilder();
reservoirBuilder.SetStorage(new LocalDiskProvider("/persistence/flowtide"));
// Optionally set cache, snapshot interval, max file size, etc.
// reservoirBuilder.SetSnapshotCheckpointInterval(10);

builder.WithStateOptions(new StateManagerOptions()
{
    PersistentStorage = new ReservoirPersistentStorage(reservoirBuilder),
    TemporaryStorageOptions = new FileCacheOptions()
    {
        DirectoryPath = "./temp"
    }
});
```

## Spill Store

When active stream state exceeds available RAM, Flowtide evicts pages to the per-stream **Spill Store** (`SpillStore`). It is enabled by default whenever no custom `IFileCacheFactory` is configured (overridable via `SpillStoreOptions.UseSpillStore` or the `Flowtide.UseSpillStore` `AppContext` switch).

When using `AddAzureBlobStorage`, a remote spill tier is automatically wired using the same container under an isolated blob prefix (`SpillDirectoryPath`, defaulting to `{DirectoryPath}-spill` or `flowtide-spill`). Once local spill usage exceeds `LocalOffloadTargetBytes` (default 16 GiB), cold pages are packed and offloaded to remote storage and fetched back with range reads. Remote spill objects are scoped per stream and run, and deleted automatically on clean shutdown or stream reset.

> [!NOTE]
> Post-crash cleanup of abandoned remote spill blobs is **best-effort**: on startup, Flowtide scans run journals in `LocalDirectory` to delete remote blobs from previous dead runs. For automatic crash cleanup to work, keep `LocalDirectory` on storage that survives restarts with OS exclusive file locking enabled, and ensure the restarted stream uses the same stream name and remote storage configuration.
>
> If `LocalDirectory` must live on ephemeral local storage (such as container-local disk or Kubernetes `emptyDir`), any object-storage lifecycle expiration rule on the spill prefix **must use an age longer than the maximum uptime of a running stream process** and **must include a trailing slash** (for example `mystream-spill/`, so a `mystream` prefix does not match live Reservoir state). A live run can hold cold spill blobs (such as ephemeral-tree pages) for its entire uptime; deleting a blob still referenced by a live run causes a terminal storage failure and restarts the stream from its last checkpoint.

Configure spill limits and directories through `ConfigureSpillStore`:

```csharp
builder.Services.AddFlowtideStream("yourstream")
    // ...
    .AddStorage(s =>
    {
        s.AddAzureBlobStorage(opt =>
        {
            opt.ConnectionString = "...";
            opt.ContainerName = "flowtide-state";
            opt.DirectoryPath = "mystream";
            // Optional: override the default "{DirectoryPath}-spill" blob prefix
            opt.SpillDirectoryPath = "custom-spill";
        });

        s.ConfigureSpillStore(spill =>
        {
            spill.LocalDirectory = "/mnt/nvme/flowtide-spill";
            spill.LocalOffloadTargetBytes = 16L * 1024 * 1024 * 1024;
            spill.MaxLocalDiskBytes = 32L * 1024 * 1024 * 1024;
            // Optional: force local-disk-only spilling even with Azure Blob Storage
            // spill.DisableRemoteSpill = true;
        });
    });
```

### Spill Store Options

| Property | Default | Description |
| -------- | ------- | ----------- |
| `LocalDirectory` | `<TemporaryStorageOptions.DirectoryPath>/spill` (`./data/tempFiles/spill` by default with DI) | Directory for local spill files and remote run journals. Keep on storage that survives restarts if you rely on automatic post-crash remote spill cleanup. |
| `LocalOffloadTargetBytes` | `16 GiB` | Soft local disk target used when a remote spill store is configured; excess spill data is offloaded to remote storage. Automatically capped at 75% of the effective local spill budget (`MaxLocalDiskBytes` minus `RemoteReadCacheBytes`) when `MaxLocalDiskBytes` is set. |
| `RemoteReadCacheBytes` | `auto` (up to `4 GiB`) | Local-disk LRU read-through cache budget for immutable remote spill blobs. Auto-sizes to 25% of `LocalOffloadTargetBytes` (capped at `4 GiB`, carved out of `MaxLocalDiskBytes` when set, and auto-disabled on tight caps); set `0` to disable. |
| `MaxLocalDiskBytes` | `-1` (unbounded) | Optional hard cap on local spill bytes. |
| `MaxRemoteBytes` | `-1` (unbounded) | Optional hard cap on remote spill bytes. |
| `DisableRemoteSpill` | `false` | Forces local-disk-only spill mode even when a default remote spill provider is registered. |
| `RemoteStorageProvider` / `RemoteStorageProviderFactory` | `null` (`AddAzureBlobStorage` registers a default factory) | Custom `IReservoirStorageProvider` (or factory) for remote spill. Must use a dedicated container or prefix separate from `ReservoirPersistentStorage`. |
| `BufferBytes` | `8 MiB` | Memory budget for in-flight spill write buffers. |
| `ScratchBytes` | `32 MiB` | Memory budget for temporary spill read/write buffers. |
| `CodecPoolBytes` | `64 MiB` | Memory budget for shared compression workspaces across trees (capped at 2% of `MaxProcessMemory` when smaller, subject to a floor of at least one retained workspace). |
| `MaxRecordBytes` | `256 MiB` | Maximum serialized record and uncompressed page size. |
| `UseSpillStore` | `null` (effective `true`) | Enables `SpillStore` when no custom `IFileCacheFactory` is set. When `null`, falls back to the `Flowtide.UseSpillStore` `AppContext` switch and defaults to `true`. |

---

## FasterKV storage (Legacy)

> [!WARNING]
> FasterKV storage is a legacy option. Consider using [Reservoir Storage](#reservoir-storage) for new deployments.


FasterKV is a persistent key value store built by Microsoft.
FasterKV is highly configurable, and how you configure it will affect the performance of your stream.

To configure your stream to use FasterKV storage, add the following to the builder:

```csharp
builder
.WithStateOptions(() => new StateManagerOptions()
{
    PersistentStorage = new FasterKvPersistentStorage(new FasterKVSettings<long, SpanByte>()
    {
        // Set the fasterKV configuration here
        ...
    })
});
```

### Useful configuration options

| Property          | Description                                           |
| ----------------- | ----------------------------------------------------- |
| LogDevice         | The log device that will write to storage             |
| MemorySize        | How much memory FasterKV can use                      |
| PageSize          | how large a page is                                   |
| CheckpointDir     | Where checkpoints should be stored                    |
| CheckpointManager | Checkpoint manager, useful if using Azure Storage.    |

### Storing to disk

This is an example of a configuration to store to a disk.

```csharp
var baseDirectory = "/persistence/"
builder.WithStateOptions(() => new StateManagerOptions()
{
    // Set cache page count to reduce the memory usage
    CachePageCount = 10000,
    PersistentStorage = new FasterKvPersistentStorage(new FasterKVSettings<long, SpanByte>()
    {
        // Checkpoint directory
        CheckpointDir = $"{baseDirectory}/checkpoints",
        // A local file log device
        LogDevice = Devices.CreateLogDevice($"{baseDirectory}/log"),
        // Redice memory usage of fasterKV, to limit memory usage
        MemorySize =  1024L * 1024L * 64,
        // Page size
        PageSize = 1024 * 1024 * 16,
    }),
    TemporaryStorageOptions = new FileCacheOptions()
    {
        // Path where the temporary cache is stored
        DirectoryPath = $"./temp"
    }
})
```

### Storing to Azure Storage

Storing the data in an Azure Storage requires a bit more configuration, especially a checkpoint manager.

```csharp
// Create azure storage device
var log = new AzureStorageDevice(STORAGE_STRING, BASE_CONTAINER, "", "hlog.log");

// Create azure storage backed checkpoint manager
var checkpointManager = new DeviceLogCommitCheckpointManager(
                new AzureStorageNamedDeviceFactory(STORAGE_STRING),
                new DefaultCheckpointNamingScheme($"{BASE_CONTAINER}/checkpoints/"));

builder.WithStateOptions(() => new StateManagerOptions()
{
    // Set cache page count to reduce the memory usage
    CachePageCount = 10000,
    PersistentStorage = new FasterKvPersistentStorage(new FasterKVSettings<long, SpanByte>()
    {
        CheckpointManager = checkpointManager,
        LogDevice = log,
        // Redice memory usage of fasterKV, to limit memory usage
        MemorySize =  1024L * 1024L * 64,
        // Page size
        PageSize = 1024 * 1024 * 16,
    }),
    TemporaryStorageOptions = new FileCacheOptions()
    {
        // Path where the temporary cache is stored
        DirectoryPath = $"./temp"
    }
})
```

## Temporary file cache storage (Legacy)

> [!WARNING]
> This is a legacy option. Consider using [Temporary Development Storage](#temporary-development-storage) for new projects.


This storage solution is useful when developing or running unit tests on a stream.
All data will be cleared between each run, but it will be persisted to local disk to reduce RAM usage and allow you to run streams with alot of data.

The implementation of this is using the same solution as the intermediate file cache solution where modified pages are stored between checkpoints.

To configure your stream to use this storage solution, add the following to the stream builder:

```csharp
builder
.WithStateOptions(() => new StateManagerOptions()
{
    // This is non persistent storage, use FasterKV persistence storage instead if you want persistent storage
    PersistentStorage = new FileCachePersistentStorage(new FlowtideDotNet.Storage.FileCacheOptions()
    {
        DirectoryPath = "./tmp"
    })
});
```

### Configuration

| Property      | Default value         | Description                         | 
| ------------- | --------------------- | ----------------------------------- |
| DirectoryPath | ./data/tempFiles      | Path where the files will be stored |


## SQL Server storage (Experimental)

> [!WARNING]
> SQL Server storage support is still experimental.


Store persistent data to sql server. 

Before using this storage solution you must manually create required tables using this creation script: [Sql tables creation script](https://github.com/koralium/flowtide/blob/main/src/FlowtideDotNet.Storage.SqlServer/Script/create_tables.sql).

The sql user running the system requires the following specific permissions:
* `SELECT`
* `INSERT`
* `DELETE`
* `UPDATE`

```csharp
builder.Services.AddFlowtideStream("yourstream")
    [...]
    .AddStorage(s =>
    {
        // register sql server storage using default settings
        s.AddSqlServerStorage("[connectionstring]");
        // register sql server storge using function to retrieve the connection string.
        s.AddSqlServerStorage(() => "[connectionstring]");
        // or use the overload to specify more settings
        s.AddSqlServerStorage(new SqlServerPersistentStorageSettings()
        {
            ConnectionStringFunc = () => builder.Configuration.GetConnectionString("[connectionstring]"),
            // if you created the tables on a non default schema (or with another name) you can specify the full name for the tables used here.
            // it's also possible to specify the database name as part of table name.
            StreamTableName = "[MySchema].[Streams]",
            StreamPageTableName = "[MyDatabase].[MySchema].[StreamPages2]"
        });
    });
```

## Storage Architecture

When using **FasterKV** or **file cache** storage, the stream storage is built on a three-tier architecture: the in-memory cache, the local disk modified page cache, and the persistent data.

When using **Reservoir** storage, the architecture expands to five tiers: RAM pages (LRU), disk spillover, an in-flight buffer, a local disk cache, and persistent cloud storage. See [Reservoir Storage System](./internal/reservoir/index.md) for details.

A data page is fetched using the following logic:

```mermaid
flowchart TD
    IsInMemory{"Page is in memory"} -->|Yes| FetchFromMemory["Fetch from memory"]
    IsInMemory -->|No| IsInModifiedCache{"Page in modified cache"}
    IsInModifiedCache -->|Yes| FetchFromModifiedCache["Fetch from modified cache"]
    IsInModifiedCache -->|No| FetchFrompersistentStorage["Fetch from persistent storage"]
```

## Compression

It is possible to compress pages in the state.
The option that exist today is to compress pages with Zstd. Most storage backends add zstd compression by default to save on network throughput and storage size.

To set compression, it is set under add storage:

```csharp
builder.AddStorage(b => {
    ...
    
    // Use zstd page compression
    b.ZstdPageCompression();
    
    // Use no compression even if the storage medium added compression
    b.NoCompression();
});
```