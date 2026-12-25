package com.zilliz.milvus.storage.write

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters._
import scala.util.Using

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.{
  BigIntVector,
  FieldVector,
  FixedSizeBinaryVector,
  IntVector,
  VarBinaryVector,
  VarCharVector,
  VectorSchemaRoot
}
import org.apache.arrow.vector.complex.ListVector
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType, Schema}

import io.milvus.storage.{MilvusStorageProperties, MilvusStorageTransaction}

/** Write the Spark nested projection cases through the pinned Storage writer.
  */
object StorageLayouts {
  private val segment = "partition/segment"
  private val largeId = 1L << 40
  private val int64 = new ArrowType.Int(64, true)
  private val binary = new ArrowType.Binary()
  private val scores =
    Array[Byte](18, 4, 10, 2, 1, 2) // ScalarField.int_data [1, 2]
  private case class Column(field: Field, rows: Seq[Any])

  private def list(name: String, child: Field): Field =
    new Field(name, FieldType.nullable(new ArrowType.List()), Seq(child).asJava)

  private val nested: Seq[Column] = {
    val arrays = Seq(scores, null, Array.emptyByteArray, scores, scores)
    val tags = Seq(
      Seq(Seq(3L, null), null),
      null,
      Seq.empty,
      Seq(Seq.empty, Seq(7L)),
      Seq(Seq.empty, null)
    )
    val scalars = Seq(
      Column(Field.nullable("0", int64), 0L until 5L),
      Column(Field.nullable("1", int64), 12L until 17L),
      Column(Field.nullable("100", int64), 40L until 45L),
      Column(Field.nullable(largeId.toString, int64), 50L until 55L),
      Column(
        Field.nullable("101", new ArrowType.Utf8()),
        Seq("a", null, "", "café", "longer than twelve")
      ),
      Column(Field.nullable("103", binary), arrays),
      Column(list("104", list("item", Field.nullable("item", int64))), tags),
      Column(Field.nullable("110", binary), arrays),
      Column(
        list("111", Field.nullable("item", new ArrowType.Int(32, true))),
        Seq(Seq(1, null), null, Seq.empty, Seq(2), Seq(3))
      )
    )
    val vectors =
      for ((width, n) <- Seq(8, 4, 4, 2, 2).zipWithIndex; suffix <- 0 to 1)
        yield {
          val id = 120 + 2 * n + suffix
          val element =
            if (suffix == 0) new ArrowType.FixedSizeBinary(width) else binary
          val rows = tags.zipWithIndex.map { case (items, row) =>
            if (items == null) null
            else
              items.indices.map { i =>
                if (suffix == 1 && row == 0 && i == 1) null
                else
                  Array(id.toByte, (row * 2 + i).toByte) ++ new Array[Byte](
                    width - 2
                  )
              }
          }
          Column(list(id.toString, Field.nullable("item", element)), rows)
        }
    scalars ++ vectors
  }

  private def put(vector: FieldVector, i: Int, value: Any): Unit = {
    (vector, value) match {
      case (_, null)                  => vector.setNull(i)
      case (v: BigIntVector, n: Long) => v.setSafe(i, n)
      case (v: IntVector, n: Int)     => v.setSafe(i, n)
      case (v: VarCharVector, text: String) =>
        v.setSafe(i, text.getBytes(UTF_8))
      case (v: VarBinaryVector, bytes: Array[Byte])       => v.setSafe(i, bytes)
      case (v: FixedSizeBinaryVector, bytes: Array[Byte]) => v.setSafe(i, bytes)
      case (v: ListVector, children: Seq[_]) =>
        val start = v.startNewValue(i)
        children.zipWithIndex.foreach { case (child, j) =>
          put(v.getDataVector, start + j, child)
        }
        v.endValue(i, children.size)
    }
  }

  private def writeColumn(
      column: Column,
      format: String,
      chunk: Int,
      fs: Map[String, String],
      alloc: RootAllocator,
      txn: MilvusStorageTransaction
  ): Unit = {
    val schema = new Schema(Seq(column.field).asJava)
    val settings = fs + ("writer.format" -> format)
    Using.resource(new V3SegmentWriter(segment, schema, settings, alloc)) {
      writer =>
        column.rows.grouped(chunk).foreach { rows =>
          Using.resource(VectorSchemaRoot.create(schema, alloc)) { batch =>
            batch.allocateNew()
            rows.zipWithIndex.foreach { case (value, row) =>
              put(batch.getVector(0), row, value)
            }
            batch.setRowCount(rows.size)
            writer.write(batch)
          }
        }
        Using.resource(writer.finish()) { groups =>
          require(groups.format(0) == format)
          txn.addColumnGroups(groups.nativeHandle)
        }
    }
  }

  def generate(root: Path): Seq[Path] = Using.resource(new RootAllocator()) {
    alloc =>
      Seq("parquet", "vortex", "mixed").map { layout =>
        val dir = Files.createDirectories(root.resolve(layout))
        val fs =
          Map("fs.storage_type" -> "local", "fs.root_path" -> dir.toString)
        val props = new MilvusStorageProperties()
        try {
          props.create(fs)
          Using.resource(new MilvusStorageTransaction()) { txn =>
            txn.begin(segment, props)
            nested.zipWithIndex.foreach { case (column, i) =>
              val format =
                if (layout != "mixed") layout
                else if (i % 2 == 0) "vortex"
                else "parquet"
              writeColumn(column, format, 2 + i % 3, fs, alloc, txn)
            }
            require(txn.commit() == 1L)
          }
        } finally props.free()
        dir
      }
  }
}
