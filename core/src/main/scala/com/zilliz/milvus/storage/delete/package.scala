package com.zilliz.milvus.storage

/** Decodes delete files into a bitset indexed by row number.
  * `DeltaLogReader.decodeParquet` accepts bare primary-key/timestamp Parquet
  * bytes. A delete file listed by an Avro-only L0 can also hold a Milvus event
  * envelope. Both formats contribute primary keys and timestamps to
  * `DeletePlan`.
  *
  * Main types: DeletePlan, DeltaLogReader; DeleteBitset and DeltaLogDecoder are
  * the designed names they grow into.
  */
package object delete
