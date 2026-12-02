package com.zilliz.milvus.storage.read.plan

import com.zilliz.milvus.storage.credential.StorageProperties
import com.zilliz.milvus.storage.delete.{DeletePlan, DeltaLogReader}
import com.zilliz.milvus.storage.io.{NativeObjectStore, ObjectStore}
import com.zilliz.milvus.storage.snapshot.{
  DeleteFiles,
  DeltaLogFile,
  SegmentLayout,
  Snapshot,
  SnapshotCatalog
}
import com.zilliz.milvus.storage.Logging
import io.milvus.grpc.schema.FieldSchema

/** A whole read: one [[SegmentReadTask]] per partition, plus what planning
  * already knows about the total.
  *
  * The totals are what a Spark `Statistics` reports. They are options because
  * some sources provide neither snapshot Avro row counts nor materialized
  * column groups. A missing count must not be guessed.
  */
final case class ReadPlan(specs: Seq[SegmentReadTask]) extends Serializable {

  def isEmpty: Boolean = specs.isEmpty

  /** Sum of the per-partition expectations, or nothing when any partition
    * cannot state one. A partial sum would read as the table's size.
    */
  def totalRows: Option[Long] =
    if (specs.isEmpty) Some(0L)
    else {
      val counts = specs.map(_.expectedRows)
      if (counts.forall(_.isDefined)) Some(counts.flatten.sum) else scala.None
    }

  def partitionsApplyingDeletes: Int = specs.count(_.appliesDeletes)
}

/** How a snapshot becomes a plan: one task per data segment beyond the initial
  * empty state, in snapshot order. This is the driver's part of a read; the
  * task is what an executor opens.
  */
object ReadPlan extends Logging {

  private final case class L0DeleteReader(
      binlogs: Seq[DeltaLogFile],
      parquet: Seq[DeltaLogFile],
      root: String
  ) extends DeleteSource.Reader {
    override def read(
        pk: FieldSchema,
        bucket: String,
        store: ObjectStore
    ): DeletePlan = {
      val manifestDeletes = DeltaLogReader
        .loadDeletePlan(parquet, pk, bucket, store)
        .fold(throw _, identity)
      val l0 = binlogs.map { file =>
        store match {
          case native: NativeObjectStore =>
            native.checkLocalReadRoot(file.logPath, root)
          case _ => ()
        }
        DeltaLogReader
          .decodeL0Binlog(store.readAll(file.logPath), pk, file.logPath)
          .fold(throw _, identity)
      }
      DeletePlan.union(manifestDeletes +: l0)
    }
  }

  /** Plans V3 data and carries the fixed manifest versions and delete files
    * resolved on the driver. Properties are requested once for Storage V3.
    */
  def of(
      snapshot: Snapshot,
      properties: Int => Map[String, String],
      applyDeletes: Boolean,
      deletes: DeleteFileListing = DeleteFileListing.empty,
      neededFieldIds: Seq[Long] = Seq.empty,
      limits: ReadLimits = ReadLimits.Default
  ): ReadPlan = {
    require(
      snapshot.segments.forall(s => s.storageVersion == 3 || s.isAvroL0),
      "public reads require Storage V3 segments"
    )
    val propertiesByVersion =
      collection.mutable.Map.empty[Int, Map[String, String]]
    def propertiesFor(version: Int): Map[String, String] =
      propertiesByVersion.getOrElseUpdate(version, properties(version))
    val binlogs = snapshot.deleteOnlySegments.iterator
      .flatMap(_.deletes match {
        case DeleteFiles.AvroBinlogs(files) => files
        case _                              => Seq.empty
      })
      .toSet
    lazy val deleteRoot = SnapshotCatalog.deleteLogRoot(
      snapshot,
      propertiesFor(3).getOrElse(StorageProperties.Address, "")
    )
    def deleteSourceFor(segmentId: Long): DeleteSource = {
      val files =
        if (applyDeletes) deletes.filesFor(segmentId)
        else Seq.empty
      if (files.isEmpty) DeleteSource.None
      else if (!files.exists(binlogs)) DeleteSource.Files(files)
      else {
        val (wrapped, parquet) = files.partition(binlogs)
        DeleteSource.Deferred(L0DeleteReader(wrapped, parquet, deleteRoot))
      }
    }
    val schemaBytes = snapshot.schemaBytes

    val v3Tasks = snapshot.v3Segments.filter(_.hasData).flatMap { seg =>
      val (basePath, listedVersion) = seg.layout match {
        case SegmentLayout.Manifest(path, version) => (path, version)
        case _ =>
          throw new IllegalStateException(
            s"segment ${seg.id} is storage_version 3 but carries a column-group layout"
          )
      }
      val readVersion = deletes.v3ReadVersions.getOrElse(seg.id, listedVersion)
      if (readVersion < 0L) {
        throw new IllegalStateException(
          s"cannot plan V3 segment ${seg.id} at $basePath without a pinned manifest version; " +
            "resolve and pin the version before building the read plan"
        )
      }
      if (readVersion == 0L) {
        require(
          !seg.rows
            .exists(_ > 0L) && !deletes.v3Rows.get(seg.id).exists(_ > 0L),
          s"V3 segment ${seg.id} at $basePath has manifest version 0 but a positive row count"
        )
        None
      } else {
        logInfo(
          s"Planning segment ${seg.id} of partition ${seg.partitionId}: manifest $basePath at version $readVersion"
        )
        Some(
          SegmentReadTask(
            segmentId = seg.id,
            partitionId = seg.partitionId,
            layout = SegmentLayout.Manifest(basePath, readVersion),
            schemaBytes = schemaBytes,
            properties = propertiesFor(3),
            neededFieldIds = neededFieldIds,
            deletes = deleteSourceFor(seg.id),
            indexes = seg.indexes,
            // A snapshot that lists manifests alone states no row count; the
            // manifest read for the delete files states one.
            snapshotRows = seg.rows.orElse(deletes.v3Rows.get(seg.id)),
            limits = limits,
            isSorted = seg.isSorted
          )
        )
      }
    }

    logInfo(s"Planned ${v3Tasks.size} V3 task(s) of ${snapshot.name}")
    ReadPlan(v3Tasks)
  }
}
