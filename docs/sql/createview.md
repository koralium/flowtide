---
sidebar_position: 3
---

# Create View

The *create view* command allows you to define a reusable sub-plan.
When the SQL is converted into substrait, the view plan is added as a relation, and any usage of the view results in a [Reference Relation](https://substrait.io/relations/logical_relations/#reference-operator).

If the same data should be accessable in multiple parts in a stream, creating a view is helpful to reduce having to redo the computation.

Example:

```sql
CREATE VIEW testview AS
SELECT c1 + 1 as column FROM testtable;

INSERT INTO outputtable
SELECT column FROM testview;
```

## Buffered view

It is possible to create a buffered view.
It is a view that collects all the output from the view in to temporary storage and waits for a watermark.

This can reduce the output from the view in situations where data is updated regularly but gives the same output value.
One example is when a column value is based on *gettimestamp* such as *gettimestamp() > date* which will give the same output
the majority of the time. The buffered view will then only give out the changed rows, and can reduce computational load in the result of the stream.

It adds a [buffer operator](../operators/buffer.md) at the end of the view.

Example:

```sql
CREATE VIEW buffered WITH (BUFFERED = true) AS
SELECT
    CASE WHEN orderdate < gettimestamp() THEN true ELSE false END as active
FROM orders;
```

## Row store view

A view can be marked as a place for a [row store](../internal/latematerialization.md):

```sql
CREATE VIEW account_lookup WITH (ROW_STORE = true) AS
SELECT a.AccountKey, a.AccountName, g.GroupName
FROM accounts a
LEFT JOIN account_groups g ON g.GroupKey = a.GroupKey;
```

The rows of the view are then stored once, and the operators after it hold a reference of 8 bytes in their place. This is useful for a lookup that is joined to a large table: every joined row carries one reference in place of the lookup's columns.

Where the rows are stored depends on where the columns come from:

- A column that comes straight from a table whose source can hold a row store is stored at that source.
- A column the view computes, or one from a source that cannot hold a store, is stored in a row store right behind the view.
- When references of two or more sources pass the view, the store behind the view keeps those references too. The row after the view then holds one reference in place of several, and a value is read back in steps, one per store.

A column that is read right after the view, such as the key of the next join or a column in a filter, stays as it is. The values are read back where they are needed.

A stream places these stores on its own when its estimate says they save enough. The option places them whatever the estimate says, which helps where the estimate cannot know that the lookup is repeated many times. It has no effect when late materialization is `Off` or `Placebo`, or, in `Auto`, when the stream's storage or cache cannot hold row stores. `ForceOn`, which is for testing, places the store anyway and fails the build when the cache is too small.

`ROW_STORE` can be combined with `BUFFERED`; the store then sits behind the buffer. It cannot be combined with `DISTRIBUTED`: put it on a view that reads one partition of the distributed view.

The option places nothing when the view's reader takes whole rows right away, since there is then nothing to save between the view and its reader. That is so for an aggregate, a subquery or a recursive query that reads the view directly, and for a `UNION ALL` whose other inputs have values in the view's columns. Put the option on the view that is joined instead. A `UNION ALL` whose other inputs have null in those columns passes the view's reference on, see [late materialization](../internal/latematerialization.md).
