package com.zilliz.milvus.storage.read

/** Segment batch reading through upstream milvus-storage. SegmentReader owns
  * native readers and transfers owned Arrow batches to callers, including
  * selected physical rows through take. It opens manifests with the same
  * backend-relative key as the store and column writer. PhysicalColumnGroup
  * describes resolved physical input. DeletePlans resolves segment deletion
  * descriptions and ReadMetrics records read costs.
  *
  * Manifest scans use logical IDs. Physical reads retain column groups and
  * take.
  */
package object exec
