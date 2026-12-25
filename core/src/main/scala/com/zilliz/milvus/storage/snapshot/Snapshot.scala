package com.zilliz.milvus.storage.snapshot

import io.milvus.grpc.schema.{CollectionSchema => ProtoSchema, FieldSchema}

/** One fixed view of a collection: what a read plans against. Every read entry
  * point produces one of these and nothing downstream looks at the entry
  * point's own format again. It stays on the driver; the per-partition
  * projection that reaches executors is `core.read.plan.SegmentReadTask`.
  *
  * Fields a source cannot supply are `Option` or carry an explicit state, so a
  * missing value is visible to the planner instead of defaulting to "none".
  *
  * @param bucket
  *   the bucket every path in `segments` is a key of; the native reader is
  *   rooted at it. Empty when the segments live on a local filesystem.
  * @param createdAt
  *   the raw Milvus HybridTS from `snapshot_info.create_ts`; its physical part
  *   is an epoch millisecond and its low 18 bits are the logical clock.
  * @param id
  *   the positive `snapshot_info.id` Milvus allocated for this snapshot. It
  *   tells two snapshots of one collection apart, which a row identity bound to
  *   its snapshot relies on. A source without one leaves it empty.
  */
final case class Snapshot(
    name: String,
    collectionId: Long,
    createdAt: Option[Long],
    schema: ProtoSchema,
    partitionIds: Seq[Long],
    segments: Seq[Segment],
    origin: SnapshotOrigin,
    bucket: String,
    indexes: Option[Vector[CollectionIndex]] = None,
    buildIds: Option[Vector[Long]] = None,
    id: Option[Long] = None,
    layout: Option[SnapshotLayout] = None,
    catalogHasExternalMapping: Boolean = false
) {

  /** Existing Java callers construct snapshots with the twelve-argument
    * constructor.
    */
  def this(
      name: String,
      collectionId: Long,
      createdAt: Option[Long],
      schema: ProtoSchema,
      partitionIds: Seq[Long],
      segments: Seq[Segment],
      origin: SnapshotOrigin,
      bucket: String,
      indexes: Option[Vector[CollectionIndex]],
      buildIds: Option[Vector[Long]],
      id: Option[Long],
      layout: Option[SnapshotLayout]
  ) = this(
    name,
    collectionId,
    createdAt,
    schema,
    partitionIds,
    segments,
    origin,
    bucket,
    indexes,
    buildIds,
    id,
    layout,
    false
  )

  require(
    id.forall(_ > 0L),
    s"snapshot id must be positive, got ${id.getOrElse(0L)}"
  )
  schema.fields.groupBy(_.fieldID).foreach { case (fieldId, fields) =>
    require(
      fields.size == 1,
      s"Snapshot '$name' schema contains duplicate field id $fieldId: ${fields.map(_.name).mkString(", ")}"
    )
  }

  /** Catalog JSON can describe an external mapping without sending its
    * connection settings to executors. Explicit schema bytes keep their
    * protobuf metadata.
    */
  def isExternalCollection: Boolean =
    catalogHasExternalMapping || schema.externalSource.nonEmpty || schema.externalSpec.nonEmpty ||
      schema.fields.exists(_.externalField.nonEmpty) ||
      schema.structArrayFields.exists(parent =>
        parent.externalField.nonEmpty || parent.fields.exists(
          _.externalField.nonEmpty
        )
      )

  /** The schema as the bytes every `SegmentReadTask` carries. */
  def schemaBytes: Array[Byte] = schema.toByteArray

  def primaryKeyField: Option[FieldSchema] = schema.fields.find(_.isPrimaryKey)

  /** Segments that hold rows and become partitions. */
  def dataSegments: Seq[Segment] = segments.filter(_.hasData)

  /** Segments that carry only deletes (Milvus L0 segments): their delete files
    * apply to data segments in the same source channel and partition (partition
    * -1 applies across that channel's partitions).
    */
  def deleteOnlySegments: Seq[Segment] =
    segments.filter(s => !s.hasData && s.deletes != DeleteFiles.Empty)

  def v3Segments: Seq[Segment] = segments.filter(_.storageVersion == 3)

  /** Retains the data segments selected during scan planning. Delete-only
    * segments are not candidates for data pruning: partition L0 sources remain
    * for retained data in that partition, and collection-wide L0 sources remain
    * whenever any data segment remains.
    */
  def retainDataSegments(segmentIds: Set[Long]): Snapshot = {
    val retainedData = dataSegments.filter(segment => segmentIds(segment.id))
    val retainedPartitions = retainedData.iterator.map(_.partitionId).toSet
    val keepGlobalDeletes = retainedData.nonEmpty
    val retainedSegments = segments.filter { segment =>
      if (segment.hasData) segmentIds(segment.id)
      else
        segment.deletes != DeleteFiles.Empty &&
        ((segment.partitionId == -1L && keepGlobalDeletes) ||
          retainedPartitions(segment.partitionId))
    }
    val orderedPartitions =
      (partitionIds ++ retainedData.map(_.partitionId)).distinct.filter(
        retainedPartitions
      )
    copy(partitionIds = orderedPartitions, segments = retainedSegments)
  }
}

/** DataCoord's persisted placement of the snapshot's segment files. */
sealed trait SnapshotLayout
object SnapshotLayout {
  case object Referenced extends SnapshotLayout
  case object SelfContained extends SnapshotLayout
  final case class Unsupported(value: String) extends SnapshotLayout
}

/** Which entry point produced a `Snapshot`; for errors and logs. */
sealed trait SnapshotOrigin

object SnapshotOrigin {

  /** Read from a snapshot JSON at `location` in the snapshot directory. */
  final case class Catalog(location: String) extends SnapshotOrigin

  /** Constructed from explicit snapshot file metadata. */
  case object Options extends SnapshotOrigin
}
