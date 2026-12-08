---
sidebar_position: 7
---

# B-Epsilon Staging

Operators that keep a large B+ tree in state, such as joins, aggregates, windows and grouped sinks, can run into heavy random I/O when their tree no longer fits in the [memory cache](storage/cache.md). If incoming keys are spread across many cold leaves, writing them straight into the primary B+ tree pulls in a large number of leaf pages for only a few rows each.

To avoid this, bulk operators put three tiers in front of the primary B+ tree:

* **Tier 1 (direct bulk insert)** — small or dense batches go straight into the primary B+ tree with no extra work.
* **Tier 2 (deferred buffer)** — batches are buffered in memory up to a byte limit and flushed together in sorted order.
* **Tier 3 (B-epsilon staging)** — when Tier 2 flushes start hitting many cache misses or touching too many leaves per row, B-epsilon staging turns on. Incoming batches are buffered, routed into key ranges, spilled to temporary disk pages outside the memory cache, and later merged and applied to the primary tree in sorted runs.

When Tier 3 is not active, operators run their normal path and pay none of the staging cost.

## Escalation

After each Tier 2 flush, the operator checks how many rows were written, how many primary leaves were touched, and how many cache misses occurred. If a flush has heavy cache misses, or hits its byte limit while averaging too few rows per touched leaf, it escalates to Tier 3. Once escalated, incoming batches go into the staging buffer instead of the primary tree.

## Root buffer and routing

Incoming batches are added to the staging root buffer without copying their data. Each batch is sorted by key and duplicate keys have their weights folded together. If a batch holds sliced views that only select a small part of a much larger backing column, those selected rows are compacted first so the buffer does not pin unused memory.

When the root buffer reaches its flush size (or when a watermark or checkpoint arrives), the stage does not build a second B+ tree. Instead, it routes the sorted slices top-down using the upper internal nodes of the primary B+ tree:

* Pages are grouped into sibling buckets under the primary tree's internal nodes. Because buckets follow parent key ranges rather than individual leaves, leaf splits in the primary tree do not invalidate buffered pages.
* If an internal node or the root splits, buffered pages stay valid because buckets are only a locality grouping—when drained, chunks are applied through normal bulk insert against the current tree. The next root flush starts from the current root, attaches any new right sibling into an adjacent bucket (or starts a new one), refreshes the left-to-right sweep order, and keeps any older buckets with pending pages until they drain.
* If the primary tree is empty or too shallow to route, pages go straight to a direct queue instead.
* Spill pages are written to temporary files directly on disk, bypassing the memory cache so large spills never evict hot pages from the primary tree.

## Merging and spill page sizing

Buffered slices and disk pages are merged in sorted order using a K-way merge that folds weights for equal keys and drops cancelled rows when tombstones are not needed.

* **Bounded memory:** When a bucket has only a small number of pages, they are merged in a single pass. If a bucket grows larger, it switches to a streaming multi-pass merge that keeps only a small window of pages in memory at a time and frees pages as soon as they are consumed.
* **Page sizing:** Spill pages target a fixed byte size (240 KB by default). Because combining rows from different batches into one columnar page can widen integer storage, materialize null columns, promote mixed types into a union, or widen nested struct, list and map children, the merger projects the destination column sizes up front so output pages stay close to the byte target.

## Draining into the primary tree

Draining runs in the background while new batches continue to arrive:

* **Elevator sweep:** Buckets are drained left-to-right across the key range once they reach their flush threshold (4 MB by default) or when draining for a watermark or checkpoint. Moving left-to-right keeps leaf access in the primary B+ tree mostly sequential.
* **Backpressure:** The total buffered and in-flight bytes are capped (6 GB by default). If the staging buffer reaches that limit, ingest pauses until draining frees space.
* **Key-aligned chunks:** For operators that require all rows of a group together (such as aggregates), output chunks never split rows that share the same key prefix.
* **Leaf prefetching:** Because drained chunks arrive in sorted key order, applying them to the primary B+ tree prefetches upcoming cold leaves in batches while leaving normal non-staged tree writes untouched.

## Checkpoints and recovery

Temporary spill pages are never persisted. Before a checkpoint completes, all staged data is flushed and applied to the primary B+ tree, and any failure or cancellation during spilling or draining fails the checkpoint rather than allowing partial state through. On startup or recovery, any leftover temporary spill stores are cleared before processing begins.
