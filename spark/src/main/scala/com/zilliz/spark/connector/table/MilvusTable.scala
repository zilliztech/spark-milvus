package com.zilliz.spark.connector.table

import java.{util => ju}
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.connector.catalog.{
  MetadataColumn,
  SupportsMetadataColumns,
  SupportsRead,
  Table,
  TableCapability
}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.types.{
  ArrayType,
  DataType,
  MetadataBuilder,
  StructType
}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import com.zilliz.milvus.storage.schema.{FieldMetadata, SchemaMapper}
import com.zilliz.milvus.storage.snapshot.Snapshot
import com.zilliz.spark.connector.options.MilvusOption
import com.zilliz.spark.connector.read.{MetadataColumns, MilvusScanBuilder}
import com.zilliz.spark.connector.types.SparkTypes

/** One collection as one table load sees it: the [[Snapshot]] `MilvusTables`
  * resolved through `SnapshotSources`, the Spark schema derived from it, and
  * the scan builder that plans against it. Opens nothing itself.
  *
  * @param sparkSchema
  *   for a DataSource load, the schema Spark passed to `getTable`: the user's
  *   `.schema()` or the inferred one. It is the read schema, with the Milvus
  *   type metadata restored from the snapshot.
  */
case class MilvusTable(
    snapshot: Snapshot,
    milvusOption: MilvusOption,
    sparkSchema: Option[StructType]
) extends Table
    with SupportsRead
    with SupportsMetadataColumns {
  // Vector columns come out as stored bytes when the read asks for them raw,
  // which changes the schema, so it is read here rather than at the reader.
  private val rawVectors: Boolean = MilvusOption.readVectorRaw(
    milvusOption.options
  )
  override def newScanBuilder(
      options: CaseInsensitiveStringMap
  ): ScanBuilder =
    new MilvusScanBuilder(schema(), readOptions(options), snapshot)

  /** The options one read of this table runs with: the read's own over the
    * table's, a key the read gives replacing the table's in any case, and the
    * option names are compared case-insensitively.
    */
  def readOptions(
      options: CaseInsensitiveStringMap
  ): CaseInsensitiveStringMap = {
    val merged: ju.Map[String, String] = new ju.HashMap[String, String]()
    milvusOption.options.foreach { case (key, value) =>
      if (!options.containsKey(key)) merged.put(key, value)
    }
    merged.putAll(options)
    new CaseInsensitiveStringMap(merged)
  }

  override def name(): String = snapshot.schema.name

  override def metadataColumns(): Array[MetadataColumn] = {
    MetadataColumns
      .hiddenFields(
        schema(),
        snapshot.schema,
        physicalRead = MilvusOption.isPhysicalRead(milvusOption.options)
      )
      .map { field =>
        new MetadataColumn {
          override def name(): String = field.name
          override def dataType(): DataType = field.dataType
          override def isNullable(): Boolean = field.nullable
        }
      }
      .toArray
  }

  private def rehydrateSnapshotSchemaMetadata(
      baseSchema: StructType
  ): StructType = {
    val collectionFieldByName =
      (SchemaMapper.missingSystemFields(
        snapshot.schema
      ) ++ snapshot.schema.fields)
        .map(field => field.name -> field)
        .toMap

    val parents = snapshot.schema.structArrayFields.map(p => p.name -> p).toMap
    val fields = baseSchema.fields.map { field =>
      val expected = collectionFieldByName
        .get(field.name)
        .map(SparkTypes.toStructField(_, rawVectors))
        .orElse(
          parents.get(field.name).map(SparkTypes.structArray(_, rawVectors))
        )
        .getOrElse {
          val available =
            (collectionFieldByName.keySet ++ parents.keySet).toSeq.sorted
          throw new IllegalArgumentException(
            s"Field '${field.name}' is not present in snapshot schema; available fields: ${available
                .mkString(", ")}"
          )
        }
      val metadata = expected.metadata
      // Spark DDL omits child metadata and can relax nullability. Restore both
      // from the snapshot after checking the names and types of struct members.
      val nested = parents.contains(field.name)
      val matches =
        if (nested)
          DataType.equalsIgnoreNullability(field.dataType, expected.dataType)
        else field.dataType == expected.dataType
      if (!matches) {
        val id = metadata.getLong(FieldMetadata.MilvusFieldIdMetadataKey)
        throw new IllegalArgumentException(
          s"Field '${field.name}' has Spark type ${field.dataType.catalogString}, " +
            s"but snapshot field $id requires ${expected.dataType.catalogString}"
        )
      }

      SparkTypes.validateMetadata(field, expected, nested)
      (field.dataType, expected.dataType) match {
        case (
              ArrayType(actual: StructType, _),
              ArrayType(members: StructType, _)
            ) =>
          actual.fields.zip(members.fields).foreach { case (child, member) =>
            SparkTypes.validateMetadata(child, member, nested = true)
          }
        case _ =>
      }

      expected.copy(metadata =
        new MetadataBuilder()
          .withMetadata(field.metadata)
          .withMetadata(metadata)
          .build()
      )
    }
    StructType(fields)
  }

  override def schema(): StructType =
    sparkSchema
      .filter(_.nonEmpty)
      .map(rehydrateSnapshotSchemaMetadata)
      .getOrElse(MilvusTables.sparkSchemaOf(snapshot, rawVectors))

  override def capabilities(): ju.Set[TableCapability] =
    Set(TableCapability.BATCH_READ).asJava
}
