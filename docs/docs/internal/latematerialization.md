---
sidebar_position: 5
---


# Late Materialization

A stream that joins tables stores the rows of its inputs. A [multi join](multijoin.md) stores every table once, a chain of ordinary joins also stores the joined rows between them, and a sink that keeps the rows it has written stores them once more. A wide column, such as a long text, is stored in each of those places, although most of them never read it.

With late materialization, which is on by default, such a column is stored once in a row store. The operators it passes through hold a reference of 8 bytes in its place. The value is read back where it is needed, which for most columns is at the sink. The result of the query is the same.

## When it is used

The stream decides per plan. For every table it adds up the bytes a row store would save in the operators that hold the row, takes off what the references and the reads cost, and places a store only when the estimate saves at least 128 bytes per row (the default, see below). The estimate goes by the column types, so it does not know how long your texts are.

A store pays off when:

- The columns are wide: texts, binaries, lists, maps and structs. A whole or floating point number, a boolean or a timestamp counts as 8 bytes, the size of a reference, and a decimal as 16. The stored columns of a table share one reference, so several such columns that pass through a few joins can be enough for a store, also without a wide column.
- The columns pass through operators that keep rows without being read there. Joins keep rows, and so does a sink that reads the values back itself. The more of those, the larger the saving.

It saves little, and is usually not used, when:

- Few operators keep the row, for example a query with only filters and projections in front of its sink.
- A column is read right after the source, for example as a join key or in a filter. A column that is read later is stored up to that point and read back in front of it, when that still saves enough.
- Parallelization has split a join into partitions in a way that makes it read whole rows. The values are then read back in front of it.

### What we measured

Joins of a fact table with 4 and 6 dimension tables, about 200 bytes of text per fact row and 1 kB per dimension row. Tables and state were kept in memory, so the numbers show memory and CPU, not what a disk adds, and the peak memory includes the state itself.

| Query | Peak memory | State on storage | Time per changed row | Time per checkpoint |
| --- | --- | --- | --- | --- |
| 5 tables | 4.6 GB to 0.6 GB | 272 MB to 15 MB | 240 µs to 109 µs | 1.8 s to 0.1 s |
| 7 tables | 3.7 GB to 0.35 GB | 534 MB to 19 MB | 451 µs to 153 µs | 1.2 s to 0.1 s |
| 5 tables, a source that cannot hold the store | 4.6 GB to 1.4 GB | 272 MB to 54 MB | 240 µs to 152 µs | 1.8 s to 0.9 s |
| 7 tables with computed columns | 5.2 GB to 0.9 GB | 780 MB to 53 MB | 545 µs to 356 µs | 1.6 s to 0.1 s |

The initial load was between 1.2 and 1.4 times faster. With a cache much smaller than the state, the time per changed row went from between 1.1 and 2.3 ms to between 0.13 and 0.43 ms. State sizes were measured at a smaller scale than the other columns.

With texts of only 4 bytes the 5 table query still used about half the memory and a quarter of the state. We did not find a column width where a store that was placed made the stream slower or larger.

The runs with a small cache had a cache of 2,000 pages. For the query whose source cannot hold the store we also ran with 1,000 and 600 pages, where the row stores are about 8 and 14 times the cache: the time per changed row went from 1.2 and 1.4 ms to 0.5 ms, and a checkpoint from between 1.4 and 2.2 s to about 0.6 s. These were single runs. We have not measured on real storage. Reading a value back is a read of one page of the row store, so when the row stores do not fit in the cache, a change that touches many old rows reads many pages.

## What it needs

- The column store, which is on by default.
- Reservoir storage, which is also what a stream gets when no storage is set and what the temporary development storage is. A stream that gets row stores on another state storage fails when it is built, with a message that says so. Use Reservoir storage or turn late materialization off.
- Enough cache. A row store holds two pages and a write queue, and every place that reads values back holds one page per store it reads from. The cache must hold 20 times three pages per store plus one per reader, which is 400 pages for five stores and five readers. With a smaller cache the stream fails when it is built, and the message gives the `CachePageCount` it needs.

Where the stores go is decided from the query, the settings below and the connectors' key columns. The cache size and the other state options do not change it, so changing them never changes the plan or its version.

### Where the store sits

The best place for a row store is the source, because the source already stores the rows it has read. A source can hold the store when its connector tells the stream which columns are its key. These do: SQL Server, MongoDB, SharePoint and the generic source. Sources whose rows pass a normalization step first, such as Kafka (unless it is read as immutable), SpiceDB, OpenFGA and Permify, hold the store in that step.

The best place to read the values back is the sink. A sink does that itself when its connector tells the stream its key columns. These do: SQL Server, MongoDB, Elasticsearch, Kafka, Qdrant and StarRocks. In front of any other sink an operator reads the values back before the rows reach it.

When a source cannot hold the store, or the wide values are computed in the query, for example by a projection or by `list_agg`, the stream places a row store of its own at that point in the plan. It saves less than a store at the source, since it has to keep track of which rows it has seen.

The stream also tries a row store of its own behind every point where rows are kept: the inputs of joins and the rows a sink holds. For each such point it compares three plans by what they save in total: no store there, a store that keeps the references of the row stores under it, so a row carries one reference in place of several, or a store that keeps the joined values while the sources under it get no store. It takes the best and tries again, up to eight stores for one stream. A store that keeps references costs one more read for each level when a value is read back, and the estimate counts that. This is how several small tables that are joined first, each too small for a store of its own, can get one store behind their join. The log line says where a store was placed this way, and which sources were left without one for it.

You can also ask for a row store behind a view with `CREATE VIEW ... WITH (ROW_STORE = true)`, see [create view](../sql/createview.md#row-store-view). The stream then places one there whatever its estimate says.

### Tables that grow

The estimate counts bytes per row of the table that would hold the store. It cannot know that one table of a join gets millions of rows while the tables joined to it stay small, and that each row of a small table is therefore kept many times in the join's result and in the sink. You can tell it:

```sql
SELECT t.Id, a.AccountName
FROM transactions t WITH (FAST_GROWING = true)
LEFT JOIN accounts a ON a.AccountId = t.AccountId
```

A column of a table that is not marked, kept in rows that come from a marked table, is then counted as kept many times, so a small lookup gets its row store without an option on a view. The marked table's own columns are counted as before, and a query without the option is estimated as before. Several tables can be marked. The stream's log names the marked tables in its late materialization line.

What to know about the option:

- A table joined with `=` on the marked table's own key is not counted as repeated, since each of its rows meets one row of the marked table: refunds joined on the transaction's key, or a grouped subquery joined on the key it groups by. The stream knows a key from the connector's key columns, from a `GROUP BY`, and through joins that keep one row per row. Where it cannot know the key, for example a source whose connector gives none, mark that table too if it grows with the marked one.
- The effect follows the marked table's rows through filters, projections, joins, window functions, table functions, sorts, checks, buffered views, exchanges and `UNION ALL`. It ends where the number of rows no longer follows the table: an aggregate, a top N, a limit, another set operation or an iteration. It also ends where rows come from another substream, since the estimate is made per substream. Such rows count neither as growing nor as repeated. A join that only checks for a match (`EXISTS`, `IN`) follows its left side.
- Only columns that are still in the rows count as repeated. A column joined to a marked table and then dropped is not, and in a `UNION ALL` a branch that was never joined to a marked table counts once.
- With the option a store is placed as soon as it saves anything per joined row. The default bar of 128 bytes is for a single copy and is passed many times over here.

## How to turn it off

It is on by default. Turn it off in the optimizer settings of the stream:

```csharp
builder.Services.AddFlowtideStream("stream")
    .AddSqlFileAsPlan("query.sql")
    .SetOptimizerSettings(new PlanOptimizerSettings()
    {
        LateMaterialization = LateMaterializationMode.Off
    })
    // connectors, storage and the rest as before
```

Or with the plan, when you build the stream yourself:

```csharp
flowtideBuilder.AddPlan(plan, planOptimizerSettings: new PlanOptimizerSettings()
{
    LateMaterialization = LateMaterializationMode.Off
});
```

The stores are placed when the stream is built, after the connectors have had their say about the plan. The settings given with the plan are used then, also for a plan added with `optimize: false`. A plan added without settings gets the defaults.

A distributed stream gives the settings of its plan to every substream. Where you are handed a builder that already has its plan, as in `ConfigureSubstream` or the Orleans `ConfigureBuilder` callback, set them on it:

```csharp
flowtideBuilder.SetOptimizerSettings(new PlanOptimizerSettings()
{
    LateMaterialization = LateMaterializationMode.Off
});
```

Only the late materialization settings are read at that point; the plan itself was optimized when it was added. In a distributed stream each substream needs Reservoir storage and cache only for the row stores it builds itself.

## Settings

| Mode | What it does |
| --- | --- |
| `Auto` | The default. Places row stores where the estimate says they save enough. |
| `Off` | Places no row store. |
| `ForceOn` | Places a row store wherever the plan allows it, whatever it saves. For testing. |
| `Placebo` | Makes the decision and writes it to the log, and leaves the plan as it is. |

`Auto` places a row store when the estimate says it saves at least 128 bytes for each row. That bar is the default and can be set in the optimizer settings:

```csharp
new PlanOptimizerSettings()
{
    LateMaterializationMinimumSaving = 40
};
```

The value is in bytes for each row and is 1 or more; 1 places every store the estimate says saves anything. A lower value lets stores in that save less, a higher value only those that save more. Every row store costs a read when its values are needed again, so a very low bar trades time at the readers for the bytes. When the plan with its stores turns out not to be valid, or cannot be written for its version, the stream runs without row stores and its log line says why.

The log line of a stream gives the net saving of each candidate, at a source or in the middle of the plan (there, each whose saving before costs reaches the bar), and whether it was admitted; that is the number to look at before changing the bar, and the `Placebo` mode writes it without changing the plan. A view with `ROW_STORE` gets its store whatever the bar, and the `ForceOn` mode does not use the bar. Changing the bar can change where stores are placed, which changes the plan's version as changing the mode does.

Trying a row store of the stream's own means analysing the whole plan again with the store in it, so the stream spends a fixed amount of work on such tries when it is built, in `Auto` and in `Placebo`. The amount is counted in columns the analyses pass, not in time, so the same plan gets the same stores on every machine, and a larger plan gets fewer tries out of it. The default is 1 million; on a plan of some fifty relations 200,000 is about six analyses. It can be raised for a very large plan when a store that should pay is not placed:

```csharp
new PlanOptimizerSettings()
{
    LateMaterializationTrialBudget = 5_000_000
};
```

At most 16 points are tried and at most 8 such stores are placed, whatever the budget. With 0 no such store is tried; the stores at the sources, the stores for values computed in the query and the views with `ROW_STORE` are placed as before. The work is done once for each substream when the stream is built. More tries can place more stores, and every store needs room in the cache: a stream whose `CachePageCount` is too small for its stores fails when it is built, with the value it needs. Like the bar, another budget can give another plan, and with it another version of the stream.

## Changing the setting on an existing stream

A plan with row stores stores its rows differently from the same plan without them. A stream cannot continue on the state it had before, in either direction.

- If the stream takes its version from the plan (`AddVersioningFromPlanHash()`) or has no version set, and keeps its state in Reservoir storage, it gets a new version and reads its sources again from the start. Reservoir storage keeps the state of every version apart, so a stream that is set back to its earlier mode continues from the state that version had, for as long as that state is kept.
- If the stream has a version you set yourself (`AddVersioningFromString("v1")`), it fails to start, reports that the stored plan hash is different, and tries again. Give the stream a new version to start it.

The same happens the first time a stream is started with a version of Flowtide that has late materialization, when `Auto` places a store in its plan. Plan the upgrade as you would plan a change of the query, or set the mode to `Off` first.

## How it works

A row store is a file of pages that rows are added to. A row gets a reference, a number that says where it is, and the reference is what travels through the plan in place of the stored columns.

- A source that holds a store knows its rows by their key. When a row changes, the new values get a new reference and the old row is freed. An update that changes none of the stored columns keeps its reference.
- A row store of its own knows rows by the values it stores alone: it finds them by a hash and compares the stored copy. Rows with equal stored values share one stored copy and one reference, whatever their other columns hold; they are counted, and the copy is freed when the last of them is removed. A change in a column the store does not hold gives no new reference. A row whose stored values are all null gets the null reference and is not told apart from a row that an outer join or a `UNION ALL` filled with nulls. Values that compare equal are one stored copy, so a reader gets the first of them back: the same instant with another offset, `1.0` for `1.00`, or `0.0` for `-0.0`. The store counts on every row being taken back with the values it came with.
- A row store of its own can keep the references of other row stores among its values. A value behind such a reference is read back in steps: the reference from the outer store, then the value from the store it points into, and so on when stores are nested deeper.
- A source can keep columns in a content store of its own, beside its row store or without one. A content store knows rows by their values, as a row store of the stream's own does: rows of the table with equal values in those columns share one stored copy and one reference, which stands before the row store's reference in the source's output. The source keeps that reference for each key. When a row comes again with the same values in those columns the reference stays and nothing is looked up; only a new key or changed values go to the store, and a key that is removed, or whose values changed, gives its copy back. The store is written in a plan as the `ReadRowStores` enhancement of the read, and `Auto` places one for the columns an aggregate groups by, see below. An append-only source takes one too, with or without a row store and with or without keys: its rows are never removed, so nothing is kept by key for it. As with a row store, an append-only source that hosts a store is loaded once and takes no deletes: a second full load fails the stream. A column is either stored or sent.
- A freed row is kept until the next checkpoint is done, sinks included, so nothing that is still on its way through the plan reads a row that is gone.
- A page with few rows left is rewritten together with others, so the file does not keep growing when rows change.

Operators that only pass columns on, such as joins, the exchanges that split and spread rows, and filters on other columns, pass the references on untouched. An operator that reads a stored column gets it read back in front of it.

An aggregate reads only the columns it groups by and the ones its measures use. Stored columns in its `GROUP BY` are not read back when a row store of the stream's own holds exactly those columns: such a store gives rows with equal values the same reference, so grouping on the reference gives the same groups as grouping on the values. The aggregate then groups on the reference and gives it on, so a `UNION ALL` beside the other rows and a sink behind it can hold it.

For this the stream tries, within its trial budget (see the settings above), a row store on the rows of each table an aggregate groups by, holding the table's columns that every such aggregate groups by, wide or narrow. As in `GROUP BY o.customerkey, c.region, c.segment` after `JOIN customers c ON c.customerkey = o.customerkey`: a store on `customers` holds `region` and `segment`, and every join and `UNION ALL` branch that reads `customers` carries its reference. When the table's source can hold stores, the source hosts this store itself as its content store, and keeps its row store for the table's other wide columns, so a row of the table carries two references. A source of rows that are only added hosts it too, its values are then stored and never released. A source that cannot hold stores gets a row store of the stream's own behind it, and its other columns travel as values. Each store is taken when the estimate says it pays, as any store. The choice follows the plan and its connectors only, never the cache size, so a stream keeps its version when the cache setting changes; a table that hosts both stores counts as two in the cache check at build. An aggregate that groups by only some of a store's columns reads them back in front of it as before. The same holds for several grouping sets, for a grouping column that is computed, and for a stream with parallelism set on the builder.

Such an aggregate sends its changes at every watermark, as any aggregate does, and also at a checkpoint when a source sent rows without a watermark after them, so what has gone into a checkpoint has also gone out. A group whose last row is removed is taken back at once in either case, so no group outlives the stored row its reference names.

A `UNION ALL` passes a reference on when every input carries the same stored columns. An input that has null in those columns, such as helper rows added to a wide table, also passes: it gives a null reference, which reads back as null in every stored column. A column that has other values in another input is read back before the union. This holds for every row store: one at a source, one of the stream's own, such as a view with `ROW_STORE`, and one that keeps other stores' references.

The estimate has no row counts. For a `UNION ALL` it takes the rows with null in a column to be few beside the rows with a value, as helper rows beside a wide table are, unless the plan itself says otherwise: an input that is one partition of a scattered stream counts for its part of the rows. A value is counted only for the rows that hold one, also after the union: a column joined on a key that is null in the helper rows is null there too, and a column computed from such a column is counted as if it were, which is the careful guess where the expression is not followed. When the null inputs are in fact as large as the wide one, a store of a narrow column behind the union can cost slightly more than it saves.

## What to watch

When a stream in `Auto` or `Placebo` has a place for a row store, on any state storage, it writes one line to the log at `Trace` level when it starts, under `FlowtideDotNet.Core.LateMaterialization`, with what it decided: how many row stores it placed, and per source table the number of columns, the estimated saving and, when a store was declined, the reason. Each row store of its own is in the line too, with its number of columns, its net saving and whether it was admitted. When the stream placed no store for another reason than the estimate, for example a plan it could not analyse, the line gives that reason.

In the stream graph a row store of its own shows as `Store data columns` and a read in front of an operator as `Fetch required columns`. A source or a sink that holds a store looks as before.

A sink that reads values back reports two gauges next to the ones every operator has:

| Metric | What it tells you |
| --- | --- |
| `flowtide_fetched_rows` | Rows whose values were read back from a row store. |
| `flowtide_fetch_cold_loads` | Pages of a row store that were read from storage for those rows. When it grows as fast as the fetched rows, the row stores do not fit in the cache. |

When a stream gets row stores, compare its memory, its state size and the time between checkpoints with what it had before.
