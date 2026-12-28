# Release 0.16.0

*Released YYYY-MM-DD*

## Breaking changes

* All streams must start from new state. The plan hash has changed for every stream, also when the new optimizations are turned off. On Reservoir storage a stream reads its sources again from the start. If its version is set with `AddVersioningFromString`, it does not start until it gets a new version. On other storages the old state must be removed first, except on SQL Server storage with `UseFlowtideVersioning`, where a new version is enough. Sinks that only append, such as Delta Lake with `INSERT INTO`, get all rows again, so empty their tables first.
* Late materialization is on by default and needs Reservoir storage and a large enough memory cache. Without them, a stream that would use it fails when it is built, with a message that says what to change. It can be turned off with `LateMaterialization` in `PlanOptimizerSettings`.
* Timestamps with an offset are now stored and compared in UTC. Text without an offset is read as UTC when it is cast to a timestamp, before this the time zone of the machine was used.
* Substrait plans now use URNs for extensions. Serialized plans that use the old URIs are rejected and must be created again, and custom functions must be registered with a URN, such as `extension:my.company:my_functions`.
* The deprecated `ReadWriteFactory` has been removed. Use `ConnectorManager` instead. `AddFlowtideStream` has moved to the namespace `Microsoft.Extensions.DependencyInjection`.
* The message of a check function must now be a string literal, and `ICheckFailureListener` has two new methods, `OnCheckResolved` and `OnCheckReset`, which custom listeners must implement.
* The Delta Lake sink now fails the checkpoint if it deletes a row that is not in the table. It skipped the delete before. Set `IgnoreUnmatchedDeletes` to skip them again.
* The SQL Server sink hooks, such as `ModifyRow` and `OnDataUploaded`, now also receive the table names and must be updated.
* `xxhash64` and `xxhash128_guid_string` return new values for lists, maps and timestamps with an offset. The values for numbers and text are the same as before.
* Modulus between two integers now returns null when the divisor is 0. It returned NaN before.

## Major changes

### Distributed Mode

A stream can now be split into multiple substreams that run in different processes or on different machines. The plan is split automatically based on a substream count, and joins, aggregates and window functions run partitioned over all of the substreams. Checkpoints are coordinated, so if one substream fails, the substreams it exchanges data with roll back to a common checkpoint.

The substreams can be hosted in an Orleans cluster with the new `FlowtideDotNet.Cluster.Orleans` package.

Distributed mode is still experimental and any feedback would be highly appreciated. It requires Reservoir storage that every machine can reach. Recursive queries are not split, they always run in one substream.

To learn more, visit [Distributed Mode docs](https://koralium.github.io/flowtide/docs/distributed).

### Multi Join

Previously, a query that joined several tables ran as a chain of joins, where each join also stored the joined rows from the join before it. The more tables a query joined, the more copies of the same data were kept in the state.

Now, a chain of three or more tables runs as one operator that stores each table once. In our measurements the state was between 60% and 80% of its earlier size with three tables, and between 32% and 49% with eleven tables. Joins of five and nine tables were between 1.5 and 7 times faster, measured with tables that fit in memory. When changes arrive one at a time with pauses between them it can be somewhat slower than before.

Multi join can be turned off with `MultiJoin` in `PlanOptimizerSettings`. To learn more, visit [Multi Join docs](https://koralium.github.io/flowtide/docs/internal/multijoin).

### Late Materialization

Wide columns, such as long texts, were stored in every join and sink they passed through, even if nothing read them there. These columns are now stored once, and the operators keep a reference of 8 bytes instead. The value is read back where it is needed, usually at the sink.

In a benchmark that joined five tables, peak memory went from 4.6 GB to 0.6 GB and the state on storage from 272 MB to 15 MB. The tables and the state were kept in memory in this test, so it does not show the effect of a disk.

Flowtide decides per plan if it is worth using. It requires Reservoir storage and can be turned off with `LateMaterialization` in `PlanOptimizerSettings`.

To learn more, visit [Late Materialization docs](https://koralium.github.io/flowtide/docs/internal/latematerialization).

### Joins, Aggregates and Window Functions Process Data in Bulk

The merge join, aggregate, window and set operators have been rebuilt to search and update their B+ trees a batch at a time instead of one row at a time.

When the state no longer fits in the memory cache, these operators can now also stage changes on temporary disk and write them to the tree in sorted order. This reduces the random reads that slow down a stream with a large state.

To learn more, visit [B-Epsilon Staging docs](https://koralium.github.io/flowtide/docs/internal/bepsilonstaging).

### Tumbling, Hopping and Session Windows

Rows can now be grouped by time with `tumbling_window`, `hopping_window` and `session_window`.

```sql
SELECT
  window_start,
  count(*) as order_count
FROM orders o
INNER JOIN hopping_window(o.order_time, 5, 'MINUTE', 10, 'MINUTE')
GROUP BY window_start
```

To learn more, visit the docs for [tumbling and hopping windows](https://koralium.github.io/flowtide/docs/expressions/tablefunctions/datetime) and [session windows](https://koralium.github.io/flowtide/docs/expressions/windowfunctions/datetime).

### EXISTS and IN with Subqueries

Flowtide now supports `EXISTS`, `NOT EXISTS`, `IN` and `NOT IN` with a subquery in the `WHERE` clause. It is also possible to list multiple tables in `FROM` and write the join condition in `WHERE`.

To learn more, visit [Select docs](https://koralium.github.io/flowtide/docs/sql/select).

### DataHub Lineage

A new package, `FlowtideDotNet.Lineage.DataHub`, allows DataHub to pull lineage from Flowtide with its built-in `datahub` source. It includes the tables a stream reads and writes, column lineage, the status of checks and the current state of the stream.

To learn more, visit [DataHub docs](https://koralium.github.io/flowtide/docs/monitoring/datahub).

### Delta Lake Checkpoints and History Retention

The Delta Lake sink now writes delta checkpoints, by default every 20 versions, so readers do not have to read the entire delta log.

Old versions can also be deleted by setting `HistoryRetention`. Previously, the log and the old data files kept growing. Files left behind by an interrupted write can then be removed with `OrphanFileSweepInterval`. Both are off by default and work on Azure Blob Storage, S3 and local disk. The sink should be the only writer to the table when they are used, and an older version of Flowtide should not be used on the table after a cleanup has run.

Files are now compressed with Zstd by default, which can be changed with `CompressionCodec`. They were not compressed before.

To learn more, visit [Delta Lake docs](https://koralium.github.io/flowtide/docs/connectors/deltalake).

## Minor changes

### One Read Per Table

A table that is used in several places in a query is now read once from the source and stored once in the state, if the source allows it. This can be turned off with `OneReadPerTable` in `PlanOptimizerSettings`.

### Reservoir Is the Default Storage

A stream that does not choose a storage now gets a temporary Reservoir storage. Before this it used the temporary file cache.

### Cold Pages Can Move to Blob Storage

Pages that do not fit in memory are now written to a new spill store on local disk. With `AddAzureBlobStorage`, the coldest pages are moved to blob storage when the spill store uses more than 16 GiB of disk. The limit can be changed with `ConfigureSpillStore`.

### New Memory Cache and Allocator

The memory cache is now based on S3-FIFO to improve the cache hit rate. Memory is allocated with a .NET port of mimalloc, so no native library is needed.

### Average as an Aggregate Function

`avg` can now be used as an aggregate function. Before this it only worked as a window function.

### Primary Keys in INSERT INTO

The columns used as primary key can now be declared in the statement. SQL Server is the first connector that supports it, and it replaces the `CustomPrimaryKeys` option, which is now obsolete.

```sql
INSERT INTO outputtable PRIMARY KEY (column1)
SELECT column1, column2 FROM inputtable
```

### Checks Can Be Resolved

Check functions now keep track of their issues in the state, and report when an issue has been resolved. A new listener, `ICheckStatusListener`, receives the status of each check.

### Delta Lake Change History

The Delta Lake source can now send a table as a change log by setting `IncludeChangeHistory`. This adds the columns `__weight`, `__modificationDate` and `__version`, where a deleted row is sent as an insert with the weight -1.

### Connector Improvements

* StarRocks: failed requests are now retried, 5 times by default, instead of restarting the stream. Data is sent in the background in `OnWatermark` mode.
* SQL Server: the new sink hooks `OnInitialize` and `OnCheckpointComplete` make it possible to commit data only after the checkpoint is durable.
* Elasticsearch: `OnIndexCreation` allows settings, aliases and mappings to be set before the sink creates an index.
* Custom data source: a source can now push data to the stream instead of being polled.

### Bug Fixes

* A timeout inside an operator, such as an HTTP request in a sink, could drop rows or a checkpoint without any error. The stream now fails and restarts.
* A row that stopped passing a filter could stay in the result if the filter used a column that was not selected.
* Null values inserted as a range into a union column could make later values read back as null.
* The sort order could be wrong for columns that mix nulls or different types, and for maps.
* A crash during a reset or rollback on Reservoir storage could stop the stream from starting again.
* A damaged file in the local Reservoir cache could stop checkpoint data from loading, or make the stream go back to an older checkpoint.
* SQL Server: a change on a partitioned table could be read as a delete even though the row still existed.
* SQL Server: tables without change tracking and without a primary key can now be read.
* StarRocks: rows can now be deleted from tables that have `NOT NULL` columns outside of the primary key.
* SpiceDB: multiple permission calculations in the same stream no longer give errors.
* Delta Lake: fixed reading specific rows from parquet files with multiple batches.
* Delta Lake: columns are now written by name. They were written by position before, which could put values in the wrong columns of an existing table.
