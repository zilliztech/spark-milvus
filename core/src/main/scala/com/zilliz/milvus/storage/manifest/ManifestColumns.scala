package com.zilliz.milvus.storage.manifest

import java.io.ByteArrayInputStream
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.avro.file.{DataFileConstants, DataFileStream}
import org.apache.avro.generic.{GenericDatumReader, GenericRecord}
import org.apache.avro.Schema

import com.zilliz.milvus.storage.io.ObjectStore
import com.zilliz.milvus.storage.path.StoragePath

/** Physical column groups of a pinned data manifest, when available within the
  * caller's inspection limit. Only column names and formats are retained.
  */
sealed trait ManifestColumns

object ManifestColumns {
  final case class Group(format: String, columns: Vector[String])
  final case class Available(groups: Vector[Group]) extends ManifestColumns
  case object ExceedsLimit extends ManifestColumns
  case object Compressed extends ManifestColumns
  case object Unavailable extends ManifestColumns

  /** One planning attempt collects only layouts of data manifests that were
    * already opened. Publish its immutable result after successful planning.
    */
  private[zilliz] final class Collector(maxBytes: Long) {
    private val layouts = Map.newBuilder[Long, ManifestColumns]

    private[manifest] def inspect(
        segmentId: Long,
        size: Long,
        reader: DataFileStream[GenericRecord],
        record: GenericRecord
    ): Unit = {
      val layout =
        if (size > maxBytes) ExceedsLimit
        else if (isCompressed(reader)) Compressed
        else fromRecord(record)
      layouts += segmentId -> layout
    }

    def result(): Map[Long, ManifestColumns] = layouts.result()
  }

  private val projection = new Schema.Parser().parse(
    """{"type":"record","name":"milvus_storage.Manifest","fields":[
      |  {"name":"column_groups","type":{"type":"array","items":{
      |    "type":"record","name":"ColumnGroup","fields":[
      |      {"name":"columns","type":{"type":"array","items":"string"}},
      |      {"name":"format","type":"string"}
      |    ]}}}
      |]}""".stripMargin
  )

  private def isCompressed(reader: DataFileStream[GenericRecord]): Boolean =
    Option(reader.getMetaString(DataFileConstants.CODEC))
      .exists(_ != DataFileConstants.NULL_CODEC)

  private def fromRecord(record: GenericRecord): ManifestColumns =
    try {
      val groups = record
        .get("column_groups")
        .asInstanceOf[java.util.List[GenericRecord]]
        .asScala
      Available(groups.iterator.map { group =>
        val columns = group
          .get("columns")
          .asInstanceOf[java.util.List[CharSequence]]
          .asScala
        Group(
          group.get("format").toString,
          columns.iterator.map(_.toString).toVector
        )
      }.toVector)
    } catch {
      // A writer without group formats can still provide valid deletes and rows.
      case NonFatal(_) => Unavailable
    }

  /** A physical scan does not otherwise read a pinned manifest on the driver.
    * Check the size and codec before decoding its projected layout.
    */
  def load(
      basePath: String,
      readVersion: Long,
      bucket: String,
      store: ObjectStore,
      maxBytes: Long
  ): ManifestColumns = {
    val path = V3ManifestReader.manifestFilePath(basePath, readVersion)
    val key = StoragePath.parse(path, bucket).key
    val size = store.size(key)
    if (size > maxBytes) return ExceedsLimit
    val bytes = store.readAt(key, 0L, size, size)
    val reader = new DataFileStream[GenericRecord](
      new ByteArrayInputStream(bytes),
      new GenericDatumReader[GenericRecord](null, projection)
    )
    try {
      if (isCompressed(reader)) Compressed
      else fromRecord(reader.next())
    } finally reader.close()
  }
}
