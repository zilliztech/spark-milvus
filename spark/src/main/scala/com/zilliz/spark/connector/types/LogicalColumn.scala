package com.zilliz.spark.connector.types

import org.apache.arrow.vector.{FieldVector, TinyIntVector}
import org.apache.arrow.vector.complex.{ListVector, StructVector}
import org.apache.spark.sql.types.{
  ArrayType,
  DataType,
  Decimal,
  ShortType,
  StructField,
  StructType
}
import org.apache.spark.sql.vectorized.{
  ArrowColumnVector,
  ColumnVector,
  ColumnarArray,
  ColumnarMap
}
import org.apache.spark.unsafe.types.UTF8String

import com.zilliz.milvus.storage.schema.{FieldMetadata, MilvusTypes}
import io.milvus.grpc.schema.{DataType => MilvusType}

private[connector] object LogicalColumn {
  def apply(
      vector: FieldVector,
      dataType: DataType,
      raw: Boolean
  ): ColumnVector =
    (vector, dataType) match {
      case (list: ListVector, ArrayType(element, _)) =>
        val values = apply(list.getDataVector, element, raw)
        new BorrowedColumn(list, dataType) {
          override def getArray(row: Int): ColumnarArray = {
            if (list.isNull(row)) return null
            val offset = list.getElementStartIndex(row)
            new ColumnarArray(
              values,
              offset,
              list.getElementEndIndex(row) - offset
            )
          }
          override def getChild(index: Int): ColumnVector =
            if (index == 0) values else throw new IndexOutOfBoundsException
        }
      case (struct: StructVector, schema: StructType) =>
        val children = schema.fields.map { field =>
          val child = struct.getChild(field.name)
          require(child != null, s"Missing logical child ${field.name}")
          member(child, field, raw)
        }
        new BorrowedColumn(struct, schema) {
          override def getChild(index: Int): ColumnVector = children(index)
        }
      case (bytes: TinyIntVector, ShortType) =>
        new BorrowedColumn(bytes, ShortType) {
          override def getShort(row: Int): Short = bytes.get(row).toShort
        }
      case _ => new ArrowColumnVector(vector)
    }

  private def member(
      vector: FieldVector,
      field: StructField,
      raw: Boolean
  ): ColumnVector = {
    val kind = MilvusType.fromValue(
      field.metadata.getLong(FieldMetadata.MilvusDataTypeMetadataKey).toInt
    )
    if (MilvusTypes.isDenseVectorType(kind)) {
      val dim = Math.toIntExact(
        field.metadata.getLong(FieldMetadata.MilvusVectorDimensionMetadataKey)
      )
      MilvusVectorColumn(vector, kind, dim, raw)
    } else apply(vector, field.dataType, raw)
  }
}

/** The owning VectorSchemaRoot releases every descendant exactly once. */
private abstract class BorrowedColumn(vector: FieldVector, t: DataType)
    extends ColumnVector(t) {
  override def close(): Unit = ()
  override def hasNull: Boolean = numNulls != 0
  override def numNulls: Int = vector.getNullCount
  override def isNullAt(row: Int): Boolean = vector.isNull(row)
  private def unsupported: Nothing = throw new UnsupportedOperationException(
    t.catalogString
  )
  override def getBoolean(row: Int): Boolean = unsupported
  override def getByte(row: Int): Byte = unsupported
  override def getShort(row: Int): Short = unsupported
  override def getInt(row: Int): Int = unsupported
  override def getLong(row: Int): Long = unsupported
  override def getFloat(row: Int): Float = unsupported
  override def getDouble(row: Int): Double = unsupported
  override def getDecimal(row: Int, precision: Int, scale: Int): Decimal =
    unsupported
  override def getUTF8String(row: Int): UTF8String = unsupported
  override def getBinary(row: Int): Array[Byte] = unsupported
  override def getArray(row: Int): ColumnarArray = unsupported
  override def getMap(row: Int): ColumnarMap = unsupported
  override def getChild(index: Int): ColumnVector = unsupported
}
