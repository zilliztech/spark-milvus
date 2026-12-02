package com.zilliz.milvus.storage.delete

import java.nio.file.{Files, Paths}

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.zilliz.milvus.storage.codec.BinlogFixture
import com.zilliz.milvus.storage.io.LocalObjectStore
import com.zilliz.milvus.storage.snapshot.DeltaLogFile
import io.milvus.grpc.schema.{DataType, FieldSchema}

class DeltaLogReaderTest extends AnyFunSuite with Matchers {
  test(
    "bare Parquet decoder shares the delete plan without a storage session"
  ) {
    val payload = Files.readAllBytes(
      Paths.get("core/src/test/data/v3-delta-469093182140298464.parquet")
    )
    val pkField = FieldSchema(name = "id", dataType = DataType.Int64)
    val plan = DeltaLogReader
      .decodeParquet(payload, pkField, "delta.parquet")
      .fold(throw _, identity)
    val deleteTs = 469093213902995459L
    (0L until 10L).foreach { id =>
      plan.containsLongPk(id, deleteTs - 1L) shouldBe true
      plan.containsLongPk(id, deleteTs + 1L) shouldBe false
    }
    plan.containsLongPk(10L, deleteTs - 1L) shouldBe false
    DeltaLogReader
      .decodeParquet(
        payload,
        pkField.copy(dataType = DataType.Float),
        "delta.parquet"
      )
      .left
      .toOption
      .get shouldBe a[IllegalArgumentException]
  }

  test(
    "bare Parquet decoder rejects legacy binlog envelopes instead of unwrapping them"
  ) {
    val payload = Files.readAllBytes(
      Paths.get("core/src/test/data/v3-delta-469093182140298464.parquet")
    )
    val envelope = BinlogFixture.encode(
      payload,
      dataType = 5,
      extras = """{"version":"MULTI_FIELD"}""",
      eventType = 2
    )
    val error = DeltaLogReader
      .decodeParquet(
        envelope,
        FieldSchema(name = "id", dataType = DataType.Int64),
        "legacy.binlog"
      )
      .left
      .toOption
      .get
    error shouldBe a[IllegalArgumentException]
    error.getMessage should include("legacy.binlog")
    error.getMessage should include("bare Parquet")
  }

  test("Avro L0 logs decode delete events but reject insert events") {
    val pk = FieldSchema(name = "id", dataType = DataType.Int64)
    val parquet = Files.readAllBytes(
      Paths.get("core/src/test/data/v3-delta-469093182140298464.parquet")
    )
    def envelope(eventType: Int): Array[Byte] =
      BinlogFixture.encode(
        parquet,
        dataType = DataType.Int64.value,
        extras = """{"version":"MULTI_FIELD"}""",
        eventType = eventType
      )

    val deletedAt = 469093213902995459L
    val plan = DeltaLogReader
      .decodeL0Binlog(envelope(2), pk, "delta_log/7")
      .fold(throw _, identity)
    plan.containsLongPk(9L, deletedAt - 1L) shouldBe true
    plan.containsLongPk(9L, deletedAt) shouldBe false
    val error = DeltaLogReader
      .decodeL0Binlog(envelope(1), pk, "delta_log/7")
      .left
      .toOption
      .get
    error.getMessage should include("delta_log/7")
  }

  test(
    "delete file loading rejects legacy envelopes instead of returning deleted rows"
  ) {
    val payload = Files.readAllBytes(
      Paths.get("core/src/test/data/v3-delta-469093182140298464.parquet")
    )
    val path = Files.createTempFile("delete-binlog-codec", ".binlog")
    val store = new LocalObjectStore()
    try {
      Files.write(
        path,
        BinlogFixture.encode(
          payload,
          dataType = 5,
          extras = """{"version":"MULTI_FIELD"}""",
          eventType = 2
        )
      )
      val rejected = DeltaLogReader
        .loadDeletePlan(
          Seq(DeltaLogFile(1L, path.toString, 10L)),
          FieldSchema(
            fieldID = 100L,
            name = "id",
            dataType = DataType.Int64,
            isPrimaryKey = true
          ),
          "",
          store
        )
        .left
        .toOption
        .get
      rejected shouldBe a[IllegalArgumentException]
      rejected.getMessage should include("bare Parquet")
    } finally {
      store.close()
      Files.deleteIfExists(path)
    }
  }

  test("delete plan union keeps the latest delete timestamp per PK") {
    val merged = DeletePlan.union(
      DeletePlan.fromLongPks(Map(7L -> 100L)),
      DeletePlan.fromLongPks(Map(7L -> 200L, 8L -> 150L))
    )

    merged.containsLongPk(7L, 150L) shouldBe true
    merged.containsLongPk(7L, 250L) shouldBe false
    merged.containsLongPk(8L, 140L) shouldBe true
  }

  test("a V3 segment's bare-parquet delete file is read by its header") {
    // The file Milvus wrote under {segment}/_delta/ on the UAT instance once
    // it folded an L0 delete of ids 0..9 into a V3 segment: a plain parquet
    // file with a pk and a ts column and no event header.
    val plan = DeltaLogReader
      .loadDeletePlan(
        Seq(
          DeltaLogFile(
            469093182140298464L,
            "v3-delta-469093182140298464.parquet",
            10L
          )
        ),
        FieldSchema(
          fieldID = 100,
          name = "id",
          dataType = DataType.Int64,
          isPrimaryKey = true
        ),
        "",
        new LocalObjectStore("core/src/test/data")
      )
      .fold(e => throw e, identity)
    val deleteTs = 469093213902995459L
    (0L until 10L).foreach { id =>
      plan.containsLongPk(
        id,
        deleteTs + 1
      ) shouldBe false // deleted after the row
      plan.containsLongPk(id, deleteTs - 1) shouldBe true
    }
    plan.containsLongPk(10L, deleteTs - 1) shouldBe false
  }
}
