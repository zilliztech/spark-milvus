package com.zilliz.spark.connector.read

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.{Collections, Comparator}
import scala.jdk.CollectionConverters._
import scala.util.Using

import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.BigIntVector
import org.apache.avro.file.{DataFileStream, DataFileWriter}
import org.apache.avro.generic.{
  GenericDatumReader,
  GenericDatumWriter,
  GenericRecord
}
import org.apache.avro.io.{DecoderFactory, EncoderFactory}
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.types.{LongType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.TaskContext
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.BeforeAndAfterAll

import com.zilliz.milvus.jni.storage.NativeStorageLibrary
import com.zilliz.milvus.storage.codec.BinlogFixture
import com.zilliz.milvus.storage.delete.DeltaLogReader
import com.zilliz.milvus.storage.manifest.{
  BinlogEntry,
  FieldBinlogEntry,
  SnapshotSegmentFixture,
  SnapshotSegmentSchema
}
import com.zilliz.milvus.storage.read.exec.SegmentReader
import com.zilliz.spark.connector.options.MilvusOption
import com.zilliz.spark.connector.table.MilvusTables
import com.zilliz.spark.connector.testkit.LocalMilvusCollection
import com.zilliz.spark.connector.types.{RowIdentity, SparkTypes}
import io.milvus.grpc.schema.{DataType, FieldSchema}
import io.milvus.storage.MilvusStorageException

/** Public file reads against local V3 data, including nested segments written
  * through the Storage JNI writer.
  */
class V3ReadContractTest extends AnyFunSuite with BeforeAndAfterAll {
  private val mapper = new ObjectMapper()
  private var spark: SparkSession = _
  private var available = true
  private val avro = "files/snapshots/10/manifests/1/30.avro"
  private val manifest = "files/insert_log/10/20/30/_metadata/manifest-2.avro"
  private val delete = "files/insert_log/10/20/30/_delta/delete.parquet"
  private val liveIds = ((3000L until 3008L) ++ (3100L until 3108L))
    .filterNot(Set(3002L, 3105L))
    .sorted

  override def beforeAll(): Unit = {
    val line = org.apache.spark.SPARK_VERSION.split('.').take(2).mkString(".")
    available = line != "3.5" || Runtime.version().feature() < 21
    if (available) {
      try {
        NativeStorageLibrary.load()
      } catch {
        case _: UnsatisfiedLinkError | _: NoClassDefFoundError |
            _: RuntimeException =>
          available = false
      }
    }
    if (available) {
      spark = SparkSession
        .builder()
        .master("local[2,2]")
        .appName("v3-read-contract")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
      spark.sparkContext.setLogLevel("WARN")
    }
  }

  override def afterAll(): Unit = if (spark != null) spark.stop()

  private def fixture(body: (Path, Map[String, String]) => Unit): Unit =
    withRoot(root => body(root, LocalMilvusCollection.load("basic", root)))

  private def logicalFixture(body: (Path, Map[String, String]) => Unit): Unit =
    withRoot(root => LogicalFixtures.foreach(root)(body))

  private def withRoot(body: Path => Unit): Unit = {
    assume(
      available,
      "the native libraries and a compatible Arrow JVM are required"
    )
    val root = Files.createTempDirectory("v3-read-contract-")
    try body(root)
    finally {
      val paths = Files.walk(root)
      try paths.sorted(Comparator.reverseOrder[Path]()).forEach(Files.delete(_))
      finally paths.close()
    }
  }

  private def read(options: Map[String, String]): DataFrame =
    spark.read.format("milvus").options(options).load()

  private def ids(frame: DataFrame): Seq[Long] =
    frame.select("id").collect().map(_.getLong(0)).toSeq.sorted

  private def metadata(root: Path)(change: ObjectNode => Unit): Unit = {
    val path = root.resolve("snapshot.json")
    val json =
      mapper.readTree(Files.readAllBytes(path)).asInstanceOf[ObjectNode]
    change(json)
    Files.write(path, mapper.writeValueAsBytes(json))
  }

  private def renameCategory(root: Path, name: String): Unit =
    metadata(root) { json =>
      json
        .at("/collection/schema/fields")
        .elements()
        .asScala
        .find(_.get("name").asText() == "category")
        .get
        .asInstanceOf[ObjectNode]
        .put("name", name)
    }

  private def segmentMetadata(root: Path, segment: Long)(
      change: GenericRecord => Unit
  ): Unit = {
    val path = root.resolve(s"files/snapshots/10/manifests/1/$segment.avro")
    val schema = SnapshotSegmentSchema.schemaFor(4)
    val record = new GenericDatumReader[GenericRecord](schema).read(
      null,
      DecoderFactory.get().binaryDecoder(Files.readAllBytes(path), null)
    )
    change(record)
    val bytes = new ByteArrayOutputStream()
    val encoder = EncoderFactory.get().directBinaryEncoder(bytes, null)
    new GenericDatumWriter[GenericRecord](schema).write(record, encoder)
    encoder.flush()
    Files.write(path, bytes.toByteArray)
  }

  private def addL0(root: Path, partition: Long, channel: String): Path = {
    val l0Base = s"files/insert_log/10/$partition/41"
    val l0Avro = "files/snapshots/10/manifests/1/41.avro"
    val l0Manifest = root.resolve(s"$l0Base/_metadata/manifest-1.avro")
    Files.createDirectories(l0Manifest.getParent)
    val reader = new DataFileStream[GenericRecord](
      new ByteArrayInputStream(Files.readAllBytes(root.resolve(manifest))),
      new GenericDatumReader[GenericRecord]()
    )
    val record =
      try reader.next()
      finally reader.close()
    // Reuse the frozen delta, with no column groups in the L0 manifest.
    record.put("column_groups", Collections.emptyList[GenericRecord]())
    val writer = new DataFileWriter[GenericRecord](
      new GenericDatumWriter[GenericRecord](record.getSchema)
    )
    writer.create(record.getSchema, l0Manifest.toFile)
    try writer.append(record)
    finally writer.close()
    val l0Delete = root.resolve(s"$l0Base/_delta/delete.parquet")
    Files.createDirectories(l0Delete.getParent)
    Files.copy(root.resolve(delete), l0Delete)
    Files.write(
      root.resolve(l0Avro),
      SnapshotSegmentFixture.encode(
        segmentId = 41L,
        partitionId = partition,
        rows = 0L,
        segmentLevel = 1L,
        channelName = channel
      )
    )
    Seq(30L, 31L).foreach { segment =>
      segmentMetadata(root, segment)(
        _.put("channel_name", "source-channel")
      )
    }
    metadata(root) { json =>
      val items = json.withArray("storagev2_manifest_list")
      items.elements().asScala.foreach { item =>
        if (item.get("segmentID").asLong() == 30L) {
          // Version 1 has no deletes: only a matching L0 removes PK 3002.
          val value = item.asInstanceOf[ObjectNode]
          value.put(
            "manifest",
            value.get("manifest").asText().replace("\"ver\":2", "\"ver\":1")
          )
        }
      }
      items
        .addObject()
        .put("segmentID", 41L)
        .put("manifest", s"""{"ver":1,"base_path":"$l0Base"}""")
      json.withArray("manifest_list").add(l0Avro)
    }
    l0Manifest
  }

  private def damage(root: Path, key: String, missing: Boolean): Unit =
    if (missing) Files.delete(root.resolve(key))
    else
      Files.write(root.resolve(key), "not a valid storage file".getBytes(UTF_8))

  private def messages(error: Throwable): String =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .map(e => String.valueOf(e.getMessage))
      .mkString("\n")

  private def failsWithFile(key: String)(body: => Any): Unit = {
    val failure = intercept[Exception](body)
    assert(messages(failure).contains(key), messages(failure))
  }

  private def failsReadPlanning(
      options: Map[String, String],
      clues: String*
  )(query: DataFrame => DataFrame): Unit = {
    val failure = intercept[Exception] {
      query(read(options)).queryExecution.toRdd
    }
    val detail = messages(failure)
    clues.foreach(clue => assert(detail.contains(clue), detail))
  }

  test(
    "fixed V3 reads need no management parser or service options"
  ) {
    fixture { (_, options) =>
      assert(
        !spark.sessionState.sqlParser.getClass.getName
          .contains("MilvusSqlParser")
      )
      assert(
        !options.keys.exists(key =>
          key.contains("uri") || key.contains("token")
        )
      )
      val frame = read(options)
      assert(ids(frame) == liveIds)
      assert(ids(frame.filter("category IS NULL")) == Seq(3001L))
    }
  }

  test("an explicit schema reads the stored Milvus RowID by name") {
    fixture { (_, options) =>
      // Both segments store RowIDs 0 through 7. Deletes remove 2 from
      // segment 30 and 5 from segment 31.
      val expected = ((0L until 8L).filterNot(_ == 2L) ++
        (0L until 8L).filterNot(_ == 5L)).sorted
      val rowIds = spark.read
        .format("milvus")
        .options(options)
        .schema("RowID BIGINT")
        .load()
        .select("RowID")
      assert(rowIds.collect().map(_.getLong(0)).toSeq.sorted == expected)
    }
  }

  test(
    "partition and segment predicates prune Spark tasks and preserve applicable deletes"
  ) {
    fixture { (root, options) =>
      // PK 3002 is deleted only by this collection-wide L0 segment.
      addL0(root, -1L, "source-channel")
      // The segment record is authoritative for the partition ID. Keep the
      // frozen data and manifest locations while assigning segment 31 to 21.
      segmentMetadata(root, 31L)(_.put("partition_id", 21L))
      metadata(root) { json =>
        json
          .get("snapshot_info")
          .asInstanceOf[ObjectNode]
          .withArray("partition_ids")
          .add(21L)
      }
      val first = liveIds.filter(_ < 3100L)
      val frame = read(options)
      assert(frame.columns.toSeq == Seq("id", "vector", "category"))
      val direct = frame.where("_partition_id IN (20, 22)")
      assert(direct.queryExecution.toRdd.getNumPartitions == 1)
      assert(ids(direct) == first)
      assert(
        frame.select("_timestamp").collect().map(_.getLong(0)).toSeq ==
          Seq.fill(liveIds.size)(100L)
      )
      val bySegment =
        frame.where("_segment_id = 30 AND _row_offset IN (1, 2, 3)")
      assert(bySegment.queryExecution.toRdd.getNumPartitions == 1)
      assert(ids(bySegment) == Seq(3001L, 3003L))

      // A temp view retains the metadata columns selected on the source.
      frame
        .select(
          "id",
          "_partition_id",
          "_segment_id",
          "_row_offset",
          "_timestamp"
        )
        .createOrReplaceTempView("partitioned_snapshot")
      try {
        val query = spark.sql("""
          SELECT id, _partition_id, _segment_id, _row_offset, _timestamp
          FROM partitioned_snapshot
          WHERE _partition_id IN (20, 22) AND _timestamp = 100
        """)
        assert(query.queryExecution.toRdd.getNumPartitions == 1)
        val rows = query.collect().map(_.toSeq).toSet
        assert(
          rows == first.map(id => Seq(id, 20L, 30L, id - 3000L, 100L)).toSet
        )
        val mixed = spark.sql("""
          SELECT id FROM partitioned_snapshot
          WHERE _partition_id = 20 OR id = 3100
        """)
        assert(ids(mixed) == (first :+ 3100L))
      } finally spark.catalog.dropTempView("partitioned_snapshot")

      val absent = frame.where("_partition_id IN (22, 23)")
      assert(absent.queryExecution.toRdd.getNumPartitions == 0)
      assert(ids(absent).isEmpty)
    }
  }

  test("a stored _timestamp field retains its values and predicates") {
    fixture { (root, options) =>
      renameCategory(root, "_timestamp")
      val frame = read(options)
      assert(frame.columns.toSeq == Seq("id", "vector", "_timestamp"))
      assert(ids(frame.where("_timestamp IS NULL")) == Seq(3001L))
      assert(
        frame.where("id = 3000").select("_timestamp").head().getLong(0) == 0L
      )
      val onlyId = spark.read
        .format("milvus")
        .options(options)
        .schema("id BIGINT")
        .load()
      assert(ids(onlyId.where("_timestamp = 100")) == liveIds)
      assert(
        onlyId
          .select("_timestamp")
          .distinct()
          .collect()
          .map(_.getLong(0))
          .toSeq == Seq(100L)
      )
    }
  }

  test("physical reads expose the hidden row identity for every stored row") {
    fixture { (root, options) =>
      val physicalOptions =
        options + (MilvusOption.ReadMode -> MilvusOption.ReadModePhysical)
      val liveFailure = intercept[AnalysisException] {
        read(options).select(RowIdentity.ColumnName).queryExecution.analyzed
      }
      assert(liveFailure.getMessage.contains(RowIdentity.ColumnName))
      val physical = read(physicalOptions)
      assert(
        physical.select("*").columns.toSeq == Seq("id", "vector", "category")
      )
      val rows = physical
        .select(
          "id",
          "_partition_id",
          "_segment_id",
          "_row_offset",
          "_timestamp",
          RowIdentity.ColumnName
        )
        .collect()
      assert(
        rows.map(_.getLong(0)).sorted.toSeq ==
          ((3000L until 3008L) ++ (3100L until 3108L))
      )
      rows.foreach { row =>
        val id = row.getLong(0)
        val segment = id / 100L
        val offset = id % 100L
        assert(row.toSeq.slice(1, 5) == Seq(20L, segment, offset, 100L))
        assert(row.getStruct(5).toSeq == Seq(1L, segment, offset))
      }
      val position = physical
        .where("id = 3105")
        .selectExpr(
          "_milvus_row_id.segment_id",
          "_milvus_row_id.row_offset"
        )
        .head()
      assert(position.toSeq == Seq(31L, 5L))
    }
  }

  test(
    "physical reads require a snapshot id only when the hidden row identity is requested"
  ) {
    fixture { (root, options) =>
      metadata(root)(
        _.get("snapshot_info").asInstanceOf[ObjectNode].remove("id")
      )
      val physicalOptions =
        options + (MilvusOption.ReadMode -> MilvusOption.ReadModePhysical)
      val withoutId = read(physicalOptions)
      assert(withoutId.where("_segment_id = 30").count() == 8L)
      val empty = read(
        (physicalOptions - MilvusOption.SnapshotPath) ++ Map(
          MilvusOption.SnapshotManifests -> "[]",
          MilvusOption.SnapshotSchemaJson -> Files.readString(
            root.resolve("snapshot.json")
          )
        )
      )
      assert(empty.collect().isEmpty)
      for (frame <- Seq(withoutId, empty)) {
        val failure = intercept[Exception] {
          frame.select(RowIdentity.ColumnName).collect()
        }
        val detail = messages(failure)
        assert(detail.contains("has no snapshot_info.id"), detail)
        assert(detail.contains(RowIdentity.ColumnName), detail)
        assert(detail.contains("snapshot file that Milvus created"), detail)
      }
    }
  }

  test(
    "a stored field named _milvus_row_id shadows the physical row identity"
  ) {
    fixture { (root, options) =>
      renameCategory(root, RowIdentity.ColumnName)
      val physical =
        options + (MilvusOption.ReadMode -> MilvusOption.ReadModePhysical)
      val frame = read(physical)
      assert(
        frame.columns.toSeq == Seq("id", "vector", RowIdentity.ColumnName)
      )
      assert(ids(frame.where("_milvus_row_id IS NULL")) == Seq(3001L))
      assert(
        frame
          .where("id = 3002")
          .select(RowIdentity.ColumnName)
          .head()
          .getLong(0) == 1L
      )
      val identity = spark.read
        .format("milvus")
        .options(physical)
        .schema("id BIGINT")
        .load()
        .where("id = 3002")
        .select(RowIdentity.ColumnName)
        .head()
        .getStruct(0)
      assert(identity.toSeq == Seq(1L, 30L, 2L))
      metadata(root)(
        _.get("snapshot_info").asInstanceOf[ObjectNode].remove("id")
      )
      val stored = read(physical)
        .where("id = 3002")
        .select(RowIdentity.ColumnName)
        .head()
      assert(stored.getLong(0) == 1L)
    }
  }

  test(
    "live reads apply scoped L0 and segment deletes while physical reads return every row"
  ) {
    for (
      (partition, channel, applies) <- Seq(
        (-1L, "source-channel", true),
        (20L, "source-channel", true),
        (21L, "source-channel", false),
        (-1L, "other-channel", false)
      )
    ) withClue(s"L0 partition=$partition channel=$channel: ") {
      fixture { (root, options) =>
        addL0(root, partition, channel)
        val expectedAll = if (applies) liveIds else (liveIds :+ 3002L).sorted
        val physical = read(
          options + (MilvusOption.ReadMode -> MilvusOption.ReadModePhysical)
        )
        assert(ids(physical) == ((3000L until 3008L) ++ (3100L until 3108L)))
        val live = read(options)
        assert(ids(live) == expectedAll)
        // Partition selection must retain every data segment in partition 20
        // and any applicable collection-wide L0 deletes.
        val narrowed = live.where("_partition_id = 20")
        assert(ids(narrowed) == expectedAll)
      }
    }
  }

  private def addAvroL0(
      root: Path,
      id: Long,
      partition: Long,
      channel: String,
      bytes: Array[Byte],
      rows: Long
  ): Unit = {
    val key = s"files/delta_log/10/$partition/$id/7"
    val log = root.resolve(key)
    Files.createDirectories(log.getParent)
    Files.write(log, bytes)
    val path = s"files/snapshots/10/manifests/1/$id.avro"
    Files.createDirectories(root.resolve(path).getParent)
    Files.write(
      root.resolve(path),
      SnapshotSegmentFixture.encode(
        segmentId = id,
        partitionId = partition,
        rows = 0L,
        storageVersion = 0L,
        segmentLevel = 1L,
        channelName = channel,
        deltaLogs = Seq(FieldBinlogEntry(0L, Seq(BinlogEntry(7L, key, rows))))
      )
    )
    metadata(root)(_.withArray("manifest_list").add(path))
  }

  private def logicalTask(settings: Map[String, String]) = {
    val input = new CaseInsensitiveStringMap(settings.asJava)
    MilvusTables
      .load(input, None)
      .newScanBuilder(input)
      .build()
      .asInstanceOf[MilvusScan]
      .segmentPartitions()
      .head
      .task
  }

  test("metrics remain available after a failed logical read") {
    logicalFixture { (_, settings) =>
      val task = logicalTask(settings)
      val schema = LogicalFixtures.collection
      // Column 110 stores Int32 arrays. Asking for Bool fails while decoding.
      val wrong = schema.copy(fields = schema.fields.map {
        case f if f.fieldID == 110 => f.copy(elementType = DataType.Bool)
        case f                     => f
      })
      Using.resource(new RootAllocator()) { allocator =>
        Using.resource(
          SegmentReader
            .openLogical(task, wrong.toByteArray, Seq(110L), allocator)
        ) { reader =>
          intercept[MilvusStorageException](reader.next())
          assert(reader.metrics.batches == 0)
        }
      }
    }
  }

  test(
    "logical struct lists retain child offsets, nulls and selected physical positions"
  ) {
    logicalFixture { (_, settings) =>
      val task =
        logicalTask(settings.updated(MilvusOption.ReadBatchMaxRows, "2"))
      val collection = LogicalFixtures.collection
      val parent = collection.structArrayFields.head
      for (raw <- Seq(false, true)) {
        Using.resource(new RootAllocator()) { allocator =>
          val fields = Seq(
            SparkTypes.structArray(parent, raw),
            StructField(MetadataColumns.RowOffset, LongType, nullable = false),
            SparkTypes.toStructField(
              collection.fields.find(_.fieldID == 111).get
            )
          )
          val segment = SegmentReader.openLogical(
            task,
            task.schemaBytes,
            Seq(102L, 100L, 111L),
            allocator
          )
          val reader = new MilvusColumnarPartitionReader(
            StructType(fields),
            segment,
            collection,
            (root, i) =>
              root.getVector("100").asInstanceOf[BigIntVector].get(i) == 43L,
            Map("items" -> "102", "native" -> "111"),
            raw,
            20L,
            30L
          )
          val offsets = List.newBuilder[Long]
          var batches = 0
          try {
            while (reader.next()) {
              val batch = reader.get()
              batches += 1
              assert(batch.numRows() <= 2)
              for (i <- 0 until batch.numRows()) {
                val offset = batch.column(1).getLong(i)
                offsets += offset
                val items = batch.column(0)
                offset match {
                  case 1 => assert(items.isNullAt(i))
                  case 2 => assert(items.getArray(i).numElements() == 0)
                  case _ =>
                    val values = items.getArray(i)
                    assert(values.numElements() == 2)
                    val first = values.getStruct(0, parent.fields.size)
                    val second = values.getStruct(1, parent.fields.size)
                    assert(first.getInt(0) == 1 && second.getInt(0) == 2)
                    assert(second.isNullAt(3) == (offset == 0))
                    assert(second.isNullAt(1))
                    if (offset == 0) {
                      assert(first.getArray(1).getLong(0) == 3L)
                      assert(first.getArray(1).isNullAt(1))
                      assert(batch.column(2).getArray(i).isNullAt(1))
                    } else assert(first.getArray(1).numElements() == 0)
                    if (raw) {
                      val prefix = first.getBinary(2).take(2)
                      assert(
                        prefix.sameElements(
                          Array[Byte](120, (offset * 2).toByte)
                        )
                      )
                    } else {
                      val bits = java.lang.Float.floatToRawIntBits(
                        first.getArray(2).getFloat(0)
                      )
                      assert(bits == 120 + 512 * offset)
                      assert(first.getArray(8).getShort(0) == 126)
                      assert(first.getBinary(10).length == 2)
                    }
                }
              }
            }
            assert(offsets.result() == List(0L, 1L, 2L, 4L))
            assert(batches >= 3)
            assert(segment.metrics.copies > 0)
          } finally reader.close()
          assert(segment.metrics.copiedBytes > 0)
          assert(allocator.getAllocatedMemory == 0L)
        }
      }
    }
  }

  test("SQL projects, indexes, filters and explodes struct arrays") {
    logicalFixture { (_, settings) =>
      def query(sql: String) = spark.sql(sql).collect()
      read(settings).createOrReplaceTempView("milvus_collection")
      try {
        val whole = query("""
            SELECT f100, items FROM milvus_collection ORDER BY f100
          """)
        assert(whole.head.getSeq[Any](1).size == 2)
        assert(whole(1).isNullAt(1))
        assert(whole(2).getSeq[Any](1).isEmpty)

        val scores = query("""
            SELECT f100, items.score AS scores
            FROM milvus_collection ORDER BY f100
          """)
        assert(
          scores.map(_.getLong(0)).toList == List(40L, 41L, 42L, 43L, 44L)
        )
        assert(scores.head.getSeq[Int](1) == Seq(1, 2))
        assert(scores(1).isNullAt(1))
        assert(scores(2).getSeq[Int](1).isEmpty)

        val first = query("""
            SELECT items[0].score, items[0].tags[0], items[0].float0[0]
            FROM milvus_collection WHERE f100 = 40
          """).head
        assert(first.getInt(0) == 1 && first.getLong(1) == 3L)
        assert(java.lang.Float.floatToRawIntBits(first.getFloat(2)) == 120)

        val all = query("SELECT * FROM milvus_collection ORDER BY f100")
        assert(
          all.map(_.getAs[Long]("f100")).toList == List(40L, 41L, 42L, 43L, 44L)
        )
        assert(
          all.map(r => r.get(r.fieldIndex("items"))).toList == whole
            .map(_.get(1))
            .toList
        )

        val filtered = query("""
            SELECT f100, get(items, 0).tags
            FROM milvus_collection WHERE get(items, 0).score = 1 ORDER BY f100
          """)
        assert(filtered.map(_.getLong(0)).toList == List(40L, 43L, 44L))
        assert(filtered.head.getSeq[java.lang.Long](1) == Seq(3L, null))
        assert(filtered.tail.forall(_.getSeq[Long](1).isEmpty))

        val exploded = query("""
            SELECT f100, item.score, item.tags, item.float0
            FROM milvus_collection
            LATERAL VIEW explode(items) t AS item
            ORDER BY f100, item.score
          """)
        assert(
          exploded.map(r => (r.getLong(0), r.getInt(1))).toList ==
            List(40L -> 1, 40L -> 2, 43L -> 1, 43L -> 2, 44L -> 1, 44L -> 2)
        )
        assert(exploded.head.getSeq[java.lang.Long](2) == Seq(3L, null))
        assert(exploded(1).isNullAt(2))
        assert(exploded(2).getSeq[Long](2).isEmpty)
        assert(exploded(3).getSeq[Long](2) == Seq(7L))
        assert(
          exploded
            .map(r =>
              java.lang.Float.floatToRawIntBits(r.getSeq[Float](3).head)
            )
            .toList ==
            List(0, 1, 6, 7, 8, 9).map(i => 120 + 256 * i)
        )

        val outer = query("""
            SELECT f100, item.score
            FROM milvus_collection
            LATERAL VIEW OUTER explode(items) t AS item
            WHERE item IS NULL ORDER BY f100
          """)
        assert(outer.map(_.getLong(0)).toList == List(41L, 42L))
        assert(outer.forall(_.isNullAt(1)))
      } finally spark.catalog.dropTempView("milvus_collection")
    }
  }

  test(
    "logical V3 scans retain nested offsets and apply hidden deletes and filters"
  ) {
    withRoot { root =>
      val session = spark
      import session.implicits._
      val delta = BinlogFixture.encode(
        parquetBytes(
          root,
          "logical-delete",
          Seq(42L -> 15L, 43L -> 15L).toDF("pk", "ts")
        ),
        dataType = DataType.Int64.value,
        extras = """{"version":"MULTI_FIELD"}""",
        eventType = 2
      )
      LogicalFixtures.foreach(root) { (dir, settings) =>
        addAvroL0(dir, 42L, -1L, "source", delta, 2L)
        val live = read(settings)
        val rows = live
          .where("f100 >= 40")
          .selectExpr("_row_offset", "items", "f101", "encoded", "native")
          .orderBy("_row_offset")
          .collect()
        assert(rows.map(_.getLong(0)).toList == List(0L, 1L, 3L, 4L))
        assert(rows(1).isNullAt(1) && rows(1).isNullAt(2))
        assert(rows(2).getString(2) == "café")
        assert(rows(0).getSeq[Int](3) == Seq(1, 2))
        assert(rows(0).getSeq[Integer](4)(1) == null)
        val selected = live
          .where("f100 IN (40, 43) AND items[0].score = 1")
          .selectExpr(
            "items[0].float0[0]",
            "items[1].float1",
            "items[0].tags",
            "_timestamp"
          )
          .orderBy("_timestamp")
          .collect()
        assert(selected.length == 2 && selected.head.isNullAt(1))
        assert(selected.head.getSeq[java.lang.Long](2).head == 3L)
        assert(
          java.lang.Float.floatToRawIntBits(
            selected.last.getFloat(0)
          ) == 120 + 6 * 256
        )
        assert(selected.last.getLong(3) == 15L)
        val physical = read(
          settings.updated(MilvusOption.ReadMode, MilvusOption.ReadModePhysical)
        )
        assert(physical.count() == 5L)
        assert(
          physical
            .where("f100 = 42")
            .selectExpr("size(items)")
            .head()
            .getInt(0) == 0
        )
      }
    }
  }

  private def isolatedVector(dir: Path): Path = {
    val segment = dir.resolve("partition/segment")
    val input = new DataFileStream[GenericRecord](
      Files.newInputStream(segment.resolve("_metadata/manifest-1.avro")),
      new GenericDatumReader[GenericRecord]()
    )
    def records(record: GenericRecord, key: String) =
      record.get(key).asInstanceOf[java.util.List[GenericRecord]].asScala
    try {
      val files = records(input.next(), "column_groups")
        .filter { group =>
          group
            .get("columns")
            .asInstanceOf[java.util.List[CharSequence]]
            .asScala
            .map(_.toString)
            .toList == List("120")
        }
        .flatMap(group => records(group, "files"))
      assert(files.size == 1)
      segment.resolve("_data").resolve(files.head.get("path").toString)
    } finally input.close()
  }

  test(
    "logical Catalyst pruning skips an unavailable vector and preserves whole parents"
  ) {
    logicalFixture { (dir, settings) =>
      def source = read(settings)
      def full = source
        .selectExpr("_row_offset", "items")
        .orderBy("_row_offset")
        .collect()
        .toList
      def vector = source
        .where("f100 = 40")
        .selectExpr("items[0].float0[0]")
        .head()
        .getFloat(0)
      val baseline = full
      assert(java.lang.Float.floatToRawIntBits(vector) == 120)
      val path = isolatedVector(dir)
      val held = Files.move(path, dir.resolve("withheld"))
      try {
        val selected = source
          .where("items[0].score = 1 AND f100 IN (40, 43)")
          .selectExpr("items[0].tags AS tags", "_row_offset")
          .orderBy("_row_offset")
        assert(selected.columns.toList == List("tags", "_row_offset"))
        val rows = selected.collect()
        assert(rows.map(_.getLong(1)).toList == List(0L, 3L))
        assert(rows.head.getSeq[java.lang.Long](0) == Seq(3L, null))
        assert(rows.last.getSeq[Long](0).isEmpty)
        val empty =
          source.where("f100 = 99").selectExpr("items[0].tags AS tags")
        assert(empty.schema("tags").dataType.sql == "ARRAY<BIGINT>")
        assert(empty.collect().isEmpty)
        val physical = read(
          settings.updated(
            MilvusOption.ReadMode,
            MilvusOption.ReadModePhysical
          )
        )
        val tags = physical
          .selectExpr("_row_offset", "items.tags")
          .orderBy("_row_offset")
          .collect()
        assert(
          tags.length == 5 && tags(1)
            .isNullAt(1) && tags(2).getSeq[Any](1).isEmpty
        )
        val sibling =
          read(settings.updated(MilvusOption.ReadVectorRaw, "true"))
            .where("f100 = 44")
            .selectExpr("items[0].float1")
            .head()
            .getAs[Array[Byte]](0)
        assert(sibling.toSeq == Seq[Byte](121, 8, 0, 0, 0, 0, 0, 0))
        val missingVector = intercept[Exception](vector)
        val missingParent = intercept[Exception](full)
        Seq(missingVector, missingParent).foreach { failure =>
          assert(
            messages(failure).contains(path.getFileName.toString),
            messages(failure)
          )
        }
      } finally Files.move(held, path)
      assert(java.lang.Float.floatToRawIntBits(vector) == 120)
      assert(full == baseline)
    }
  }

  private def parquetBytes(
      root: Path,
      name: String,
      frame: DataFrame
  ): Array[Byte] = {
    val dir = root.resolve(name)
    frame.coalesce(1).write.parquet(dir.toString)
    val files = Files.newDirectoryStream(dir, "*.parquet")
    try Files.readAllBytes(files.iterator().next())
    finally files.close()
  }

  test(
    "a fixed V3 snapshot replays Avro-only L0 deletes with manifest deletes"
  ) {
    fixture { (root, options) =>
      val session = spark
      import session.implicits._

      // Segment 30 inherits its V3 L0 delete; 31 keeps its own V3 delete.
      addL0(root, -1L, "source-channel")
      segmentMetadata(root, 31L)(_.put("channel_name", "other-channel"))
      val singleField = BinlogFixture.encode(
        parquetBytes(
          root,
          "single-field",
          Seq("""{"pk":3003,"ts":101,"pkType":5}""", "3103,101", "3001,100")
            .toDF("delta")
        ),
        dataType = DataType.String.value,
        extras = "{}",
        eventType = 2
      )
      val multiField = BinlogFixture.encode(
        parquetBytes(
          root,
          "multi-field",
          Seq(3104L -> 101L, 3004L -> 101L).toDF("pk", "ts")
        ),
        dataType = DataType.Int64.value,
        extras = """{"version":"MULTI_FIELD"}""",
        eventType = 2
      )
      addAvroL0(root, 42L, -1L, "source-channel", singleField, 3L)
      addAvroL0(root, 43L, 20L, "other-channel", multiField, 2L)
      addAvroL0(root, 44L, 21L, "other-channel", singleField, 3L)

      val namedKey = "files/snapshots/current.json"
      Files.copy(root.resolve("snapshot.json"), root.resolve(namedKey))
      val named = options.updated(MilvusOption.SnapshotPath, namedKey)
      val snapshot = read(named)
      assert(ids(snapshot) == liveIds.filterNot(Set(3003L, 3104L)))
      assert(
        ids(snapshot.where("_segment_id = 31")) == liveIds
          .filter(_ >= 3100L)
          .filterNot(_ == 3104L)
      )
      val physical =
        options + (MilvusOption.ReadMode -> MilvusOption.ReadModePhysical)
      assert(
        ids(read(physical)) == ((3000L until 3008L) ++ (3100L until 3108L))
      )
      val key = "files/delta_log/10/-1/42/7"
      val selectedLog = root.resolve(key)
      // The named snapshot owns files/. A link resolving outside that prefix
      // must fail even when it points to a valid copy of the selected log.
      val other = Files.move(selectedLog, root.resolve("other-log"))
      Files.createSymbolicLink(selectedLog, other)
      failsWithFile(key) { ids(read(named)) }
    }
  }

  test("single-field L0 deletes preserve string keys and exact timestamps") {
    fixture { (root, _) =>
      val session = spark
      import session.implicits._
      val ts = 469093213902995459L
      val rows =
        Seq(s"""{"pk":"east,west","ts":$ts,"pkType":21}""").toDF("delta")
      val bytes = BinlogFixture.encode(
        parquetBytes(root, "string-keys", rows),
        dataType = DataType.String.value,
        extras = "{}",
        eventType = 2
      )
      val pk = FieldSchema(name = "key", dataType = DataType.VarChar)
      val plan = DeltaLogReader
        .decodeL0Binlog(bytes, pk, "delta_log/8")
        .fold(throw _, identity)
      assert(plan.containsStringPk("east,west", ts - 1L))
      assert(!plan.containsStringPk("east,west", ts))
      assert(
        DeltaLogReader
          .decodeL0Binlog(
            bytes,
            pk.copy(dataType = DataType.Int64),
            "delta_log/8"
          )
          .isLeft
      )
    }
  }

  test(
    "nonempty explicit metadata requires a snapshot path to retain L0 deletes"
  ) {
    fixture { (root, options) =>
      addL0(root, -1L, "source-channel")
      val json =
        mapper.readTree(Files.readAllBytes(root.resolve("snapshot.json")))
      val explicit = (options - MilvusOption.SnapshotPath) ++ Map(
        MilvusOption.SnapshotSchemaJson -> json.toString,
        MilvusOption.SnapshotCollectionId -> "10",
        MilvusOption.SnapshotPartitionIds -> "20",
        MilvusOption.SnapshotManifests -> json
          .get("storagev2_manifest_list")
          .toString
      )
      failsReadPlanning(explicit, MilvusOption.SnapshotPath)(identity)
    }
  }

  test("a zero-record L0 manifest fails read planning") {
    fixture { (root, options) =>
      val l0Manifest = addL0(root, -1L, "source-channel")
      val reader = new DataFileStream[GenericRecord](
        new ByteArrayInputStream(Files.readAllBytes(l0Manifest)),
        new GenericDatumReader[GenericRecord]()
      )
      val schema =
        try reader.getSchema
        finally reader.close()
      val writer = new DataFileWriter[GenericRecord](
        new GenericDatumWriter[GenericRecord](schema)
      )
      // Keep the Avro container header and schema, but omit its manifest record.
      writer.create(schema, l0Manifest.toFile)
      writer.close()
      failsReadPlanning(
        options,
        "files/insert_log/10/-1/41",
        "no record"
      )(_.where("_partition_id = 20"))
    }
  }

  test(
    "an L0 manifest without its snapshot segment record fails before narrowing"
  ) {
    fixture { (root, options) =>
      addL0(root, -1L, "source-channel")
      metadata(root) { json =>
        val retained = json
          .get("manifest_list")
          .elements()
          .asScala
          .map(_.asText())
          .filterNot(_.endsWith("/41.avro"))
          .toVector
        val items = json.putArray("manifest_list")
        retained.foreach(items.add)
      }
      // Segment 30 has no local delete for PK 3002. Losing the L0 role must
      // fail before selection could discard that delete source as data.
      failsReadPlanning(
        options,
        "41",
        "snapshot segment Avro"
      )(_.where("_partition_id = 20"))
    }
  }

  test("invalid L0 manifest references never fall back to the latest version") {
    val base = "files/insert_log/10/-1/41"
    val malformed = s"""{"ver":1,"base_path":"$base"}""".dropRight(1)
    for (reference <- Seq(base, malformed)) {
      fixture { (root, options) =>
        addL0(root, -1L, "source-channel")
        metadata(root) { json =>
          json
            .get("storagev2_manifest_list")
            .elements()
            .asScala
            .find(_.get("segmentID").asLong() == 41L)
            .get
            .asInstanceOf[ObjectNode]
            .put("manifest", reference)
        }
        failsReadPlanning(options, "segment 41", "manifest reference")(identity)
      }
    }
  }

  test(
    "fixed V3 tables remain readable through views and reject append writes"
  ) {
    fixture { (root, options) =>
      val frame = read(options)
      frame.createOrReplaceTempView("public_fixed_snapshot")
      try {
        val all = spark.sql("SELECT * FROM public_fixed_snapshot")
        assert(all.columns.toSeq == Seq("id", "vector", "category"))
        assert(ids(all) == liveIds)
      } finally spark.catalog.dropTempView("public_fixed_snapshot")
      def files(): Set[String] = {
        val paths = Files.walk(root)
        try paths.iterator().asScala.map(root.relativize(_).toString).toSet
        finally paths.close()
      }
      val before = files()
      val failure = intercept[Exception] {
        frame.write.format("milvus").options(options).mode("append").save()
      }
      val error = messages(failure).toLowerCase(java.util.Locale.ROOT)
      assert(
        error.contains("write") || error.contains("append") ||
          error.contains("does not allow create table as select"),
        error
      )
      assert(files() == before)
      assert(ids(frame) == liveIds)
    }
  }

  test("an empty V3 snapshot retains its schema and yields no rows") {
    fixture { (root, options) =>
      metadata(root) { json =>
        json.putArray("manifest_list")
        json.putArray("storagev2_manifest_list")
        json.putArray("indexes")
        json.putArray("build_ids")
      }
      val frame = read(options)
      assert(frame.schema.fieldNames.toSeq == Seq("id", "vector", "category"))
      assert(ids(frame).isEmpty)
    }
  }

  test("missing or corrupt snapshot and segment metadata fails visibly") {
    for (
      key <- Seq("snapshot.json", avro, manifest); missing <- Seq(true, false)
    ) {
      fixture { (root, options) =>
        damage(root, key, missing)
        withClue(s"$key missing=$missing: ") {
          val context =
            if (key == manifest) "files/insert_log/10/20/30" else key
          failsWithFile(context) { ids(read(options)) }
        }
      }
    }
  }

  test("missing or corrupt V3 data cannot become a partial successful read") {
    for (missing <- Seq(true, false)) fixture { (root, options) =>
      val paths = Files.list(root.resolve("files/insert_log/10/20/30/_data"))
      val data =
        try paths.iterator().asScala.toSeq.sortBy(_.toString).head
        finally paths.close()
      val key = root.relativize(data).toString
      damage(root, key, missing)
      // A projection may correctly avoid this column group's file. Read all
      // columns so the damaged group is required by this action.
      val context =
        if (missing) data.getFileName.toString
        else "Parquet magic bytes not found in footer"
      failsWithFile(context) { read(options).collect() }
    }
  }

  test(
    "missing or corrupt required deletes fail instead of resurrecting rows"
  ) {
    for (missing <- Seq(true, false)) fixture { (root, options) =>
      damage(root, delete, missing)
      failsWithFile("delete.parquet") { ids(read(options)) }
    }
  }

  test("one relation retains its fixed snapshot across repeated actions") {
    fixture { (root, options) =>
      val frame = read(options)
      assert(ids(frame) == liveIds)
      metadata(root) { json =>
        val items = json.get("storagev2_manifest_list")
        items.elements().asScala.foreach { item =>
          val value = item.asInstanceOf[ObjectNode]
          value.put(
            "manifest",
            value.get("manifest").asText().replace("\"ver\":2", "\"ver\":1")
          )
        }
      }
      assert(ids(frame) == liveIds)
      assert(
        ids(frame.filter("category IS NOT NULL")) == liveIds.filterNot(
          _ == 3001L
        )
      )
      assert(ids(read(options)) == ((3000L until 3008L) ++ (3100L until 3108L)))
    }
  }

  test("a real task retry rereads the fixed V3 relation") {
    fixture { (_, options) =>
      val frame = read(options).select("id")
      val retried = frame.rdd
        .mapPartitions { rows =>
          val values = rows.map(_.getLong(0)).toVector
          val task = TaskContext.get()
          if (task.partitionId() == 0 && task.attemptNumber() == 0)
            throw new IllegalStateException(
              "fail once after reading native V3 rows"
            )
          values.iterator.map(id => id -> task.attemptNumber())
        }
        .collect()
        .toSeq
      assert(retried.map(_._1).sorted == liveIds)
      assert(retried.exists(_._2 > 0), "the task must actually retry")
      assert(ids(frame) == liveIds)
    }
  }

  test("a declared V3 segment rejects old and unknown Avro storage versions") {
    for (version <- Seq(2L, 0L, 1L, 4L, -1L)) fixture { (root, options) =>
      Files.write(
        root.resolve(avro),
        SnapshotSegmentFixture.encode(rows = 8L, storageVersion = version)
      )
      val failure = intercept[IllegalArgumentException] { read(options) }
      assert(messages(failure).contains("30"))
      assert(messages(failure).contains("require Storage V3"))
    }
  }

  test("an unknown-only snapshot cannot silently resolve to an empty table") {
    fixture { (root, options) =>
      Files.write(
        root.resolve(avro),
        SnapshotSegmentFixture.encode(rows = 8L, storageVersion = 9L)
      )
      metadata(root) { json =>
        json.putArray("storagev2_manifest_list")
        json.putArray("manifest_list").add(avro)
      }
      val failure = intercept[IllegalArgumentException] { read(options) }
      assert(messages(failure).contains("30=9"))
    }
  }
}
