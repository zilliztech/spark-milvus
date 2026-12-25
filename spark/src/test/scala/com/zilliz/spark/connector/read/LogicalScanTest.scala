package com.zilliz.spark.connector.read

import java.nio.file.{Files, Path}
import java.util.{Base64, Comparator}
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.types.{
  ArrayType,
  BinaryType,
  FloatType,
  LongType,
  Metadata,
  MetadataBuilder,
  StructType
}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.funsuite.AnyFunSuite

import com.zilliz.milvus.storage.io.LocalObjectStore
import com.zilliz.milvus.storage.schema.FieldMetadata
import com.zilliz.milvus.storage.snapshot.{SegmentLayout, SnapshotCatalog}
import com.zilliz.milvus.storage.DataParseException
import com.zilliz.spark.connector.options.MilvusOption
import com.zilliz.spark.connector.table.{
  MilvusTable,
  MilvusTables,
  SnapshotSparkSchema
}
import com.zilliz.spark.connector.types.SparkTypes
import io.milvus.grpc.common.KeyValuePair
import io.milvus.grpc.schema.{
  CollectionSchema,
  DataType => MilvusType,
  FieldSchema,
  TypeSchema
}

class LogicalScanTest extends AnyFunSuite {
  private val bytes = LogicalFixtures.collection.toByteArray
  private val options = Map(
    MilvusOption.SnapshotMode -> "true",
    MilvusOption.SnapshotSchemaBytes -> Base64.getEncoder.encodeToString(bytes),
    "fs.storage_type" -> "local"
  )

  private val input = new CaseInsensitiveStringMap(options.asJava)
  private def tableFromSchema = MilvusTables.load(input, None)

  test(
    "a snapshot plans the segment directory, filesystem and ordered logical dependencies"
  ) {
    val dir = Files.createTempDirectory("logical-planning")
    try {
      LogicalFixtures.metadata(dir)
      val settings = new CaseInsensitiveStringMap(
        LogicalFixtures
          .options(dir)
          .updated(MilvusOption.ReadMode, MilvusOption.ReadModePhysical)
          .asJava
      )
      val store = new LocalObjectStore(dir.toString)
      val snapshot =
        try new SnapshotCatalog(store, "").read("snapshot.json")
        finally store.close()
      assert(snapshot.indexes.get.map(_.fieldId) == Seq(120L))
      val table = MilvusTable(snapshot, MilvusOption(settings), None)
      for (name <- Seq("_milvus_row_id", "_row_offset", "_timestamp")) {
        val parent = snapshot.schema.structArrayFields.head
        val renamed = parent.copy(
          name = name,
          fields =
            parent.fields.map(f => f.copy(name = f.name.replace("items", name)))
        )
        val pin = snapshot.schema.copy(structArrayFields = Seq(renamed))
        def scanBuilder(visible: Option[StructType]) =
          MilvusTable(
            snapshot.copy(schema = pin),
            MilvusOption(settings),
            visible
          )
            .newScanBuilder(settings)
            .asInstanceOf[MilvusScanBuilder]
        val stored = scanBuilder(None)
        val conflict = intercept[IllegalArgumentException] {
          stored.pruneColumns(StructType.fromDDL(s"$name BIGINT"))
          stored.build()
        }
        assert(conflict.getMessage.contains(name))
        val nested = StructType.fromDDL(s"$name ARRAY<STRUCT<score: INT>>")
        stored.pruneColumns(nested)
        assert(
          stored.build().asInstanceOf[MilvusScan].neededFieldIds == Seq(102L)
        )

        val visible = StructType(Seq(table.schema()("f100")))
        val hidden = MetadataColumns
          .hiddenFields(visible, pin, physicalRead = true)
          .find(_.name == name)
          .get
        val builder = scanBuilder(Some(visible))
        intercept[IllegalArgumentException](builder.pruneColumns(nested))
        val requested = hidden.copy(metadata = Metadata.empty)
        builder.pruneColumns(StructType(Seq(requested)))
        val scan = builder.build().asInstanceOf[MilvusScan]
        assert(scan.readSchema()(name) == hidden)
        assert(!scan.neededFieldIds.contains(102L))
      }
      val builder =
        table.newScanBuilder(settings).asInstanceOf[MilvusScanBuilder]
      builder.pruneColumns(
        StructType.fromDDL(
          "items ARRAY<STRUCT<tags: ARRAY<BIGINT>>>, f101 STRING"
        )
      )
      val scan = builder.build().asInstanceOf[MilvusScan]
      val partial = CollectionSchema.parseFrom(scan.projection.schemaBytes.get)
      assert(partial.structArrayFields.head.fields.map(_.fieldID) == Seq(104L))
      val partitions = scan.segmentPartitions()
      assert(partitions.size == 1)
      val part = partitions.head
      assert(part.task.neededFieldIds == Seq(102L, 101L))
      assert(
        part.task.layout == SegmentLayout.Manifest("partition/segment", 1L)
      )
      assert(part.task.properties("fs.root_path") == dir.toString)
      assert(part.task.properties("fs.storage_type") == "local")
      assert(part.task.expectedRows.contains(5L))
      assert(
        ColumnBinding(part, scan.readSchema()).neededColumns == Seq(
          "102",
          "101"
        )
      )
      assert(
        CollectionSchema.parseFrom(part.task.schemaBytes) == snapshot.schema
      )
    } finally {
      val paths = Files.walk(dir)
      try paths.sorted(Comparator.reverseOrder[Path]()).forEach(Files.delete(_))
      finally paths.close()
    }
  }

  test(
    "narrowing one scan preserves the full pin and member declaration order"
  ) {
    val table = tableFromSchema
    val pin = table.snapshot.schema
    val parent = pin.structArrayFields.head
    val visible = table.schema()
    val builder = table.newScanBuilder(input).asInstanceOf[MilvusScanBuilder]
    val requested = StructType.fromDDL(
      "f101 STRING, items ARRAY<STRUCT<float1: ARRAY<FLOAT>, tags: ARRAY<BIGINT>, score: INT>>, f100 BIGINT"
    )
    builder.pruneColumns(requested)
    val partial = builder.build().asInstanceOf[MilvusScan]
    assert(partial.neededFieldIds == Seq(101L, 102L, 100L))
    val members = visible("items").dataType
      .asInstanceOf[ArrayType]
      .elementType
      .asInstanceOf[StructType]
    val selected =
      StructType(Seq(members("float1"), members("tags"), members("score")))
    val items = visible("items").copy(dataType =
      ArrayType(selected, containsNull = false)
    )
    assert(
      partial.readSchema() == StructType(
        Seq(visible("f101"), items, visible("f100"))
      )
    )
    val narrowed =
      CollectionSchema.parseFrom(partial.projection.schemaBytes.get)
    val expected = parent.copy(fields =
      parent.fields.filter(f => Set(103L, 104L, 121L)(f.fieldID))
    )
    assert(narrowed == pin.copy(structArrayFields = Seq(expected)))
    assert(partial.collectionSchema == pin)

    val timestamp = MetadataColumns
      .hiddenFields(visible, pin)
      .find(_.name == "_timestamp")
      .get
    builder.pruneColumns(
      StructType(Seq(visible("items"), timestamp, visible("f100")))
    )
    val whole = builder.build().asInstanceOf[MilvusScan]
    assert(whole.neededFieldIds == Seq(102L, 1L, 100L))
    assert(whole.projection.schemaBytes.isEmpty)
    assert(whole.collectionSchema == LogicalFixtures.collection)
    assert(
      CollectionSchema.parseFrom(partial.projection.schemaBytes.get) == narrowed
    )
  }

  test("a scan cannot request the same struct parent twice") {
    val builder =
      tableFromSchema.newScanBuilder(input).asInstanceOf[MilvusScanBuilder]
    val repeated = StructType.fromDDL(
      "items ARRAY<STRUCT<score: INT>>, items ARRAY<STRUCT<tags: ARRAY<BIGINT>>>"
    )
    val error = intercept[IllegalArgumentException] {
      builder.pruneColumns(repeated)
      builder.build()
    }
    assert(error.getMessage.contains("Duplicate struct array projection"))
  }

  test("pruning validates unselected ordinary fields") {
    val pin = LogicalFixtures.collection
    val tags = StructType.fromDDL("items ARRAY<STRUCT<tags: ARRAY<BIGINT>>>")
    val dim = KeyValuePair("dim", "2")
    val base = FieldSchema(fieldID = 110, name = "unselected")
    val vector =
      base.copy(dataType = MilvusType.FloatVector, typeParams = Seq(dim))
    val invalid = Seq(
      vector.copy(typeParams = Seq.empty),
      vector.copy(typeParams = Seq(dim, dim)),
      vector.copy(typeParams = Seq(dim.copy(value = "1073741825"))),
      vector.copy(elementNullable = true),
      base.copy(dataType = MilvusType.ArrayOfVector),
      base.copy(
        dataType = MilvusType.VarChar,
        typeSchema = Some(TypeSchema().withLeafType(MilvusType.Int32))
      )
    )
    for (raw <- Seq(false, true); field <- invalid) {
      val error = intercept[IllegalArgumentException] {
        NestedProjection(pin.copy(fields = Seq(field)), tags, raw)
      }
      assert(error.getMessage.contains(field.name))
    }
    val malformed =
      base.copy(dataType = MilvusType.Array, elementType = MilvusType.Array)
    intercept[DataParseException] {
      NestedProjection(pin.copy(fields = Seq(malformed)), tags, raw = false)
    }
  }

  test(
    "unknown members, incompatible types and invalid omitted siblings fail planning"
  ) {
    val table = tableFromSchema
    val builder = table.newScanBuilder(input).asInstanceOf[MilvusScanBuilder]
    for (
      (child, message) <- Seq(
        "missing INT" -> "Unknown nested field items.missing",
        "score STRING" -> "Invalid type for items.score",
        "score INT, score INT" -> "duplicate member"
      )
    ) {
      val error = intercept[IllegalArgumentException] {
        builder.pruneColumns(StructType.fromDDL(s"items ARRAY<STRUCT<$child>>"))
        builder.build()
      }
      assert(error.getMessage.contains(message))
    }
    val pin = table.snapshot.schema
    val parent = pin.structArrayFields.head
    val vector = parent.fields.find(_.fieldID == 120).get
    val tags = StructType.fromDDL("items ARRAY<STRUCT<tags: ARRAY<BIGINT>>>")
    for (
      raw <- Seq(false, true);
      (bad, message) <- Seq(
        vector.copy(typeParams =
          vector.typeParams.map(_.copy(value = "1073741825"))
        ) -> "vector width overflow",
        vector.copy(fieldID = 104) -> "duplicate Milvus field ID",
        vector.copy(typeParams = Seq.empty) -> "Invalid vector parameters",
        vector.copy(name = "items[score]") -> "Duplicate member",
        vector.copy(nullable = false) -> "Invalid member"
      )
    ) {
      val invalid = parent.copy(fields =
        parent.fields.map(f => if (f == vector) bad else f)
      )
      val error = intercept[IllegalArgumentException] {
        NestedProjection(
          pin.copy(structArrayFields = Seq(invalid)),
          tags,
          raw = raw
        )
      }
      assert(error.getMessage.contains(message))
    }
  }

  test(
    "a user-supplied struct schema restores nested metadata and rejects incompatible children"
  ) {
    val schema = tableFromSchema.schema()
    val extra = new MetadataBuilder()
      .putLong(FieldMetadata.MilvusVectorDimensionMetadataKey, 99L)
      .build()
    val flat = StructType(Seq(schema("f100").copy(metadata = extra)))
    assert(
      MilvusTables
        .load(input, Some(flat))
        .schema()("f100")
        .metadata
        .getLong(FieldMetadata.MilvusVectorDimensionMetadataKey) == 99L
    )
    val inferred = schema("items")
    val invalidParent = StructType(Seq(inferred.copy(metadata = extra)))
    intercept[IllegalArgumentException] {
      MilvusTables.load(input, Some(invalidParent)).schema()
    }
    val suppliedSchema = StructType(Seq(inferred))
    assert(
      MilvusTables.load(input, Some(suppliedSchema)).schema() == suppliedSchema
    )
    val ddl = StructType.fromDDL(s"items ${inferred.dataType.sql}")
    assert(MilvusTables.load(input, Some(ddl)).schema()("items") == inferred)
    val members = inferred.dataType
      .asInstanceOf[ArrayType]
      .elementType
      .asInstanceOf[StructType]
    for (
      (name, key, value) <- Seq(
        (
          "float1",
          FieldMetadata.MilvusDataTypeMetadataKey,
          MilvusType.Float16Vector.value.toLong
        ),
        ("score", FieldMetadata.MilvusFieldIdMetadataKey, 120L),
        ("score", FieldMetadata.MilvusDataTypeMetadataKey, 999L),
        ("score", FieldMetadata.MilvusVectorDimensionMetadataKey, 99L),
        ("float1", FieldMetadata.MilvusVectorDimensionMetadataKey, 99L)
      )
    ) {
      val conflict = new MetadataBuilder().putLong(key, value).build()
      val children = StructType(
        members.fields.map(f =>
          if (f.name == name) f.copy(metadata = conflict) else f
        )
      )
      val supplied =
        StructType(Seq(inferred.copy(dataType = ArrayType(children))))
      val error = intercept[IllegalArgumentException](
        MilvusTables.load(input, Some(supplied)).schema()
      )
      assert(error.getMessage.contains(key))
      val builder =
        tableFromSchema.newScanBuilder(input).asInstanceOf[MilvusScanBuilder]
      val projectionError = intercept[IllegalArgumentException] {
        builder.pruneColumns(supplied)
        builder.build()
      }
      assert(projectionError.getMessage.contains(key))
    }
    val wrong = StructType.fromDDL("items ARRAY<STRUCT<score: STRING>>")
    intercept[IllegalArgumentException] {
      MilvusTables.load(input, Some(wrong)).schema()
    }
  }

  test("nested array metadata distinguishes integer types that Spark widens") {
    val pin = LogicalFixtures.collection
    val parent = pin.structArrayFields.head
    val tags = parent.fields.find(_.fieldID == 104L).get
    val root = tags.getTypeSchema
    val inner = root.getArrayElement
    def withTags(kind: MilvusType) = {
      val leaf = inner.getArrayElement.withLeafType(kind)
      val child =
        tags.withTypeSchema(root.withArrayElement(inner.withArrayElement(leaf)))
      pin.copy(structArrayFields = Seq(parent.copy(fields = Seq(child))))
    }
    val int8 = withTags(MilvusType.Int8)
    val int16 = withTags(MilvusType.Int16)
    val requested = StructType(
      Seq(
        SparkTypes.structArray(int8.structArrayFields.head, rawVectors = false)
      )
    )
    NestedProjection(int8, requested, raw = false)
    val error = intercept[IllegalArgumentException](
      NestedProjection(int16, requested, raw = false)
    )
    assert(
      error.getMessage.contains(FieldMetadata.MilvusElementTypeMetadataKey)
    )
  }

  test("snapshot JSON keeps nested child types and element nullability") {
    val items = SnapshotSparkSchema
      .toSparkSchema(LogicalFixtures.schema)("items")
      .dataType
      .asInstanceOf[ArrayType]
    val tags = items.elementType.asInstanceOf[StructType]("tags")
    assert(
      tags.metadata.getLong(
        FieldMetadata.MilvusElementTypeMetadataKey
      ) == MilvusType.Int64.value
    )
    assert(
      tags.nullable && tags.dataType == ArrayType(LongType, containsNull = true)
    )
  }

  test("empty snapshots retain the requested nested vector type") {
    for (raw <- Seq(false, true)) {
      val settings = new CaseInsensitiveStringMap(
        options.updated(MilvusOption.ReadVectorRaw, raw.toString).asJava
      )
      val table = MilvusTables.load(settings, None)
      val scan = table.newScanBuilder(settings).build().asInstanceOf[MilvusScan]
      val items = scan.readSchema()("items").dataType.asInstanceOf[ArrayType]
      val vector = items.elementType.asInstanceOf[StructType]("float1")
      assert(vector.dataType == (if (raw) BinaryType else ArrayType(FloatType)))
      assert(scan.planInputPartitions().isEmpty)
    }
  }
}
