package com.zilliz.spark.connector

/** The single Milvus-to-Spark type contract and its Arrow value conversion.
  * `SparkTypes.toStructField` owns type, nullability and Milvus field metadata.
  * Struct arrays validate all member shapes before nested pruning. Unsupported
  * Milvus or Spark types fail instead of becoming binary or null. ColumnVector
  * implementations expose Arrow batch values to Spark. LogicalColumn borrows
  * list and struct children from the batch and decodes vector leaves.
  * ArrowValueTypes supplies the type metadata and layout checks for writers.
  * MilvusArrayColumn and Utf8FromBinaryColumn cover the supported fields whose
  * stored Arrow type differs from their Spark type. `ArrowAllocator` keeps the
  * process root alive and creates a bounded child for each read task; the final
  * partition reader owns that child. `ConstantColumn` supplies one value for
  * every row, `RowOffsetColumn` supplies consecutive row positions, and
  * `SelectedRowsColumn` presents selected rows of another column, children
  * included, without copying its buffers. `RowIdentity` defines the hidden
  * `_milvus_row_id` column and its struct that binds a physical row to its
  * snapshot and stored position; `RowIdColumn` produces it for a batch.
  *
  * SparkTypes validates supplied Milvus metadata against the snapshot before
  * table resolution and nested projection. Each vector array view addresses
  * elements relative to its own row in the Arrow buffer.
  */
package object types
