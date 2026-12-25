package com.zilliz.spark.connector

/** DataSource batch planning and Arrow-backed partition readers for fixed
  * snapshots. The scan builder applies partition and segment ID predicates
  * before planning segment reads. MilvusScan applies deletes for live reads and
  * includes rows marked deleted in physical reads. Both modes support
  * projection, predicates and runtime pruning. SegmentScan exposes immutable
  * segment metadata and planned partitions to downstream consumers without
  * owning their computation. ColumnBinding maps logical fields onto physical
  * columns. The snapshot reader applies deletes and predicates to Arrow batches
  * and returns Spark columnar batches. Each segment task receives the field IDs
  * required by Spark projection and predicates. MetadataColumns binds the
  * hidden timestamp to stored field 1 and supplies partition, segment and row
  * position from each task. When Spark projects `_milvus_row_id` on a physical
  * read, planning requires a positive snapshot ID and the reader combines it
  * with the stored position. Operational read metrics distinguish decoded rows,
  * mutually exclusive deletion and predicate exclusions, and rows handed to
  * Spark after a pushed limit. Reader state records exhaustion, early stops and
  * failures once; planning reports the current segment count without
  * accumulating replans.
  *
  * The scan builder checks requested struct shapes against the table.
  * NestedProjection validates field shapes and unique parent requests before
  * pruning. ColumnBinding supplies ordered top-level IDs.
  */
package object read
