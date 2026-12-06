---
sidebar_position: 6
---


# One Read Per Table

A query often reads the same table in several places: a self join, a table joined in under two names, or the same lookup table in every branch of a union. Without this step each place gets its own read. Each read asks the source for its rows and keeps them in its own state.

With one read per table, which is on by default, the places share a single read of the table. The result of the query is the same.

The step runs when the stream is built, after the optimizer, because it asks the source of each table whether a shared read suits it.

## What the plan looks like

- The one read takes every column that any of the places takes.
- Its filter is the filters of the places joined with `OR`, so the source is asked for the rows that at least one place wants. If one place has no filter, the one read has none either: that place already read the whole table.
- Each place keeps its own filter and its own columns, applied on the rows of the one read.

A source that can turn the `OR` into its own filter is asked for the same rows as the separate reads were, once. A source that cannot may refuse, and its reads then stay as they are.

## When it helps

- The source is read once: one initial load and one change feed per table instead of one per place.
- The table is kept once in the stream's state.
- With [late materialization](latematerialization), the places share one row store, so a union whose branches all take a column from the same table can pass a reference to it on.

## What it costs

- Each place that has a filter applies it in the stream, on rows the source already sent.
- A filter is sent to the source as one `OR`:
  - The SQL Server source sends the `OR` to the database. If it cannot translate one of the filters, it sends none, as it does for a single read. The database compares text by its collation and the stream compares it exactly, so with a filter on text a place can get a row that the database only let through for another place's filter. The place's own exact filter still decides.
  - The SpiceDB source shares reads only when the one read asks its server for exactly what each place asked: the same resource type, relation and subject type, or none of them. Reads of different types or relations keep their own reads.
  - The OpenFGA source shares reads only when they ask for the same object type, or when one of them reads every type already.
- The places read from the same read, so the slowest of them sets the pace for the others.

## What is left alone

- Tables read in one place only.
- Reads with different hints, for example one marked `FAST_GROWING` and one not.
- Reads whose table names differ in any way, also only in upper and lower case.
- A read whose filter is not a comparison or a boolean expression, for example a bare column.
- A read whose filter calls `gettimestamp`. A function of your own that gives different answers for the same row is not known to the step: turn the step off for such a stream.
- Reads inside a recursive loop.
- Distributed plans, written with substreams by hand or split automatically.
- Reads whose source refuses, see above.

## For a source of your own

A source factory can override `CanShareRead(shared, places)`. It gets the shared read and the reads it would replace, and answers false when the shared read would make the source fetch more than the places did. The default answers true, which fits a source that does not use the filter or that can use an `OR`.

## How to turn it off

It is on by default. Turn it off on the optimizer settings of the stream:

```csharp
builder.Services.AddFlowtideStream("stream")
    .AddSqlFileAsPlan("query.sql")
    .SetOptimizerSettings(new PlanOptimizerSettings()
    {
        OneReadPerTable = false
    });
```

Changing the setting changes the plan, so a stream that changes it starts from the beginning.
