package com.zilliz.spark.connector.table

import java.util.Base64
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.connector.catalog.{
  SupportsMetadataColumns,
  SupportsRead,
  SupportsWrite,
  TableCapability
}
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.funsuite.AnyFunSuite

import com.zilliz.milvus.storage.snapshot.json.UnsupportedSnapshotSchemaField
import com.zilliz.spark.connector.options.MilvusOption
import com.zilliz.spark.connector.sources.MilvusDataSource
import io.milvus.grpc.schema.{
  CollectionSchema,
  DataType,
  FieldSchema,
  StructArrayFieldSchema
}

class ReadOnlyTableTest extends AnyFunSuite {
  private val schema = CollectionSchema(
    name = "fixed",
    fields = Seq(
      FieldSchema(
        fieldID = 100L,
        name = "id",
        dataType = DataType.Int64,
        isPrimaryKey = true
      )
    )
  )
  private val options = Map(
    MilvusOption.SnapshotMode -> "true",
    MilvusOption.SnapshotSchemaBytes -> Base64.getEncoder.encodeToString(
      schema.toByteArray
    ),
    "fs.storage_type" -> "local"
  )

  test("the public provider creates a read-only table from fixed metadata") {
    val source = MilvusDataSource()
    val inferred =
      source.inferSchema(new CaseInsensitiveStringMap(options.asJava))
    val table = source.getTable(inferred, Array.empty, options.asJava)
    assert(table.name() == "fixed")
    assert(table.isInstanceOf[SupportsRead])
    assert(!table.isInstanceOf[SupportsWrite])
    assert(
      table.capabilities().asScala.toSet == Set(TableCapability.BATCH_READ)
    )
    assert(table.schema().fieldNames.toSeq == Seq("id"))
    val metadataColumns =
      table.asInstanceOf[SupportsMetadataColumns].metadataColumns()
    assert(
      metadataColumns.map(_.name()).toSet == Set(
        "_partition_id",
        "_segment_id",
        "_row_offset",
        "_timestamp"
      )
    )
    assert(metadataColumns.forall(_.dataType() == LongType))
    assert(metadataColumns.forall(column => !column.isNullable()))
  }

  test("collection column names take precedence over hidden metadata columns") {
    val shadowingSchema = schema.addFields(
      FieldSchema(
        fieldID = 101L,
        name = "_ROW_OFFSET",
        dataType = DataType.VarChar
      )
    )
    val properties = (options + (
      MilvusOption.SnapshotSchemaBytes -> Base64.getEncoder.encodeToString(
        shadowingSchema.toByteArray
      )
    )).asJava
    val source = MilvusDataSource()
    val inferred = source.inferSchema(new CaseInsensitiveStringMap(properties))
    val table = source.getTable(inferred, Array.empty, properties)
    assert(table.schema().fieldNames.toSeq == Seq("id", "_ROW_OFFSET"))
    assert(
      table
        .asInstanceOf[SupportsMetadataColumns]
        .metadataColumns()
        .map(_.name())
        .toSet ==
        Set("_partition_id", "_segment_id", "_timestamp")
    )
  }

  test("a read that sets the removed milvus.filter option fails planning") {
    val source = MilvusDataSource()
    val schema =
      source.inferSchema(new CaseInsensitiveStringMap(options.asJava))
    val withFilter = (options + ("milvus.filter" -> "id == 1")).asJava
    val failures = Seq(
      intercept[IllegalArgumentException] {
        source.inferSchema(new CaseInsensitiveStringMap(withFilter))
      },
      intercept[IllegalArgumentException] {
        source.getTable(schema, Array.empty, withFilter)
      }
    )
    failures.foreach { failure =>
      assert(failure.getMessage.contains("'milvus.filter' was removed"))
    }
  }

  test(
    "the provider rejects unsupported options before resolving a snapshot, receipt or write"
  ) {
    val source = MilvusDataSource()
    val inferred =
      source.inferSchema(new CaseInsensitiveStringMap(options.asJava))
    for {
      (key, value) <- Seq(
        "milvus.partitions" -> "10,11",
        "fieldIDs" -> "100",
        "milvus.extra.columns" -> "_row_offset",
        "milvus.read.include_row_id" -> "true",
        "milvus.read.apply.deletes" -> "false",
        "milvus.read.columnar" -> "false"
      )
      base <- Seq(
        options,
        Map(MilvusOption.ReadMode -> MilvusOption.ReadModeWriteResult),
        Map(
          MilvusOption.WriteOperation -> MilvusOption.WriteOperationReplaceColumns
        )
      )
    } {
      val raw =
        (base + (key.toUpperCase(java.util.Locale.ROOT) -> value)).asJava
      val failures = Seq(
        intercept[IllegalArgumentException](
          source.inferSchema(new CaseInsensitiveStringMap(raw))
        ),
        intercept[IllegalArgumentException](
          source.getTable(inferred, Array.empty, raw)
        )
      )
      failures.foreach { failure =>
        assert(failure.getMessage == s"Unsupported option '$key'")
      }
    }
  }

  test("empty options cannot fall back to an online collection source") {
    val failure = intercept[IllegalArgumentException] {
      MilvusDataSource().inferSchema(
        new CaseInsensitiveStringMap(Map.empty[String, String].asJava)
      )
    }
    assert(failure.getMessage.contains(MilvusOption.SnapshotPath))
  }

  test("MilvusTables rejects struct_array_fields in snapshot options") {
    val structJson =
      """{
        "snapshot_info": {"name": "s", "id": 1, "collection_id": 10, "partition_ids": [20], "create_ts": 100},
        "collection": {"schema": {"name": "orders", "fields": [
          {"fieldID": 100, "name": "id", "data_type": "Int64", "is_primary_key": true}
        ], "struct_array_fields": [{"name": "items", "fields": [{"fieldID": 124, "name": "vec", "data_type": "FloatVector"}]}]}},
        "format_version": 4,
        "indexes": [{"collectionID": "10", "fieldID": "124", "indexID": "9001", "index_name": "items_vec_idx"}],
        "manifest_list": [],
        "storagev2_manifest_list": []
      }"""

    val jsonOptions = new CaseInsensitiveStringMap(
      Map(
        MilvusOption.SnapshotMode -> "true",
        MilvusOption.SnapshotSchemaJson -> structJson,
        "fs.storage_type" -> "local"
      ).asJava
    )
    Seq(
      intercept[UnsupportedSnapshotSchemaField](
        MilvusTables.inferSchema(jsonOptions)
      ),
      intercept[UnsupportedSnapshotSchemaField](
        MilvusTables.load(jsonOptions, None)
      )
    ).foreach { error =>
      assert(error.getMessage.contains("struct_array_fields"))
      assert(error.getMessage.contains("ARRAY<STRUCT>"))
      assert(error.getMessage.contains("items"))
      assert(!error.getMessage.contains("unknown field"))
    }

    val emptyStructJson = structJson
      .replace(
        """"struct_array_fields": [{"name": "items", "fields": [{"fieldID": 124, "name": "vec", "data_type": "FloatVector"}]}]""",
        """"struct_array_fields": []"""
      )
      .replace(
        """"indexes": [{"collectionID": "10", "fieldID": "124", "indexID": "9001", "index_name": "items_vec_idx"}]""",
        """"indexes": []"""
      )
    val emptyStructOptions = new CaseInsensitiveStringMap(
      Map(
        MilvusOption.SnapshotMode -> "true",
        MilvusOption.SnapshotSchemaJson -> emptyStructJson,
        "fs.storage_type" -> "local"
      ).asJava
    )
    assert(
      MilvusTables.inferSchema(emptyStructOptions).fieldNames.toSeq == Seq("id")
    )

    val protoWithStruct = schema.copy(
      name = "orders",
      structArrayFields = Seq(
        StructArrayFieldSchema(
          fieldID = 120L,
          name = "items",
          fields = Seq(
            FieldSchema(
              fieldID = 124L,
              name = "vec",
              dataType = DataType.FloatVector
            )
          )
        )
      )
    )
    val bytesOptions = new CaseInsensitiveStringMap(
      Map(
        MilvusOption.SnapshotMode -> "true",
        MilvusOption.SnapshotSchemaBytes -> Base64.getEncoder.encodeToString(
          protoWithStruct.toByteArray
        ),
        "fs.storage_type" -> "local"
      ).asJava
    )
    Seq(
      intercept[UnsupportedSnapshotSchemaField](
        MilvusTables.inferSchema(bytesOptions)
      ),
      intercept[UnsupportedSnapshotSchemaField](
        MilvusTables.load(bytesOptions, None)
      )
    ).foreach { error =>
      assert(error.getMessage.contains("struct_array_fields"))
      assert(error.getMessage.contains("ARRAY<STRUCT>"))
      assert(error.getMessage.contains("items"))
    }
  }
}
