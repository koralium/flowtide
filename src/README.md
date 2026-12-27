# Flowtide.NET

**Flowtide.NET** is a high-performance streaming SQL query and real-time data integration engine for .NET (targeting .NET 8 and .NET 10; `FlowtideDotNet.Cluster.Orleans` targets .NET 8 for Orleans 8.x compatibility). Write continuous joins, aggregations, filters, windowing, and recursive queries in SQL and materialize results in real time across databases, message brokers, and authorization stores.

See each package's NuGet description and the documentation below for component-specific APIs (storage providers, connectors, Zanzibar, testing, and memory allocator packages).

- **Documentation:** [koralium.github.io/flowtide](https://koralium.github.io/flowtide/)
- **Source & Releases:** [github.com/koralium/flowtide](https://github.com/koralium/flowtide)
- **License:** Apache-2.0 (.NET Foundation; packages incorporating MIT-licensed components declare `Apache-2.0 AND MIT`, see bundled `NOTICE.md`)

## Key Capabilities

- **Streaming SQL & Substrait:** Author streaming pipelines in SQL with incremental view maintenance.
- **Built-in Connectors:** SQL Server, Kafka, MongoDB, Cosmos DB, Elasticsearch, Delta Lake, Qdrant, StarRocks, SharePoint, OpenFGA, and SpiceDB — plus extensibility for custom connectors.
- **Larger-than-RAM State & Checkpointing:** Native B+Tree / B-epsilon state engine with tiered local and remote spilling (`SpillStore`) and cloud-native **Reservoir** checkpoint persistence (`FlowtideDotNet.Storage.AzureBlobs` or local file storage).
- **Observability:** Built-in ASP.NET Core monitoring UI (`FlowtideDotNet.AspNetCore`), OpenTelemetry / .NET `Meter` metrics, OpenLineage (`FlowtideDotNet.DependencyInjection`), and native DataHub lineage (`FlowtideDotNet.Lineage.DataHub`).

## Quick Start

Install `FlowtideDotNet.AspNetCore` along with your connectors (for example `FlowtideDotNet.Connector.SqlServer`) and storage provider (`FlowtideDotNet.Storage.AzureBlobs` for production):

```csharp
using FlowtideDotNet.AspNetCore.Extensions;
using FlowtideDotNet.Core;
using FlowtideDotNet.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);

var sqlText = @"
INSERT INTO dest_db.dbo.destination_table
SELECT t.val
FROM src_db.dbo.source_table t
LEFT JOIN src_db.dbo.other_table o
  ON t.val = o.val
WHERE t.val = 123;
";

builder.Services.AddFlowtideStream("myStream")
    .AddSqlTextAsPlan(sqlText)
    .AddConnectors(connectors =>
    {
        connectors.AddSqlServerSource(() => "Server=...;Database=src_db;...");
        connectors.AddSqlServerSink(() => "Server=...;Database=dest_db;...");
    })
    .AddStorage(storage =>
    {
        // Development (cleared on exit):
        storage.AddTemporaryStorage();

        // Production (Azure Blob Storage + automatic remote spill tier):
        // storage.AddAzureBlobStorage(connectionString, containerName: "flowtide-state", directoryPath: "myStream");
    });

var app = builder.Build();
app.UseFlowtideUI("/stream");
app.Run();
```

See the [State Persistence documentation](https://koralium.github.io/flowtide/docs/statepersistence.html) and [Flowtide.NET documentation](https://koralium.github.io/flowtide/) for full connector and production configuration guides.
