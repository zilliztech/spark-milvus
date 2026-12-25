package io.milvus.storage

object LogicalReaderMetrics {
  def snapshot(reader: MilvusLogicalReader): Array[Long] = reader.stats
}
