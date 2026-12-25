package com.zilliz.spark.connector.read

import org.apache.spark.sql.types.{ArrayType, DataType, StructField, StructType}

import com.zilliz.milvus.storage.schema.FieldMetadata
import com.zilliz.spark.connector.types.SparkTypes
import io.milvus.grpc.schema.{CollectionSchema, DataType => MilvusType}

/** Catalyst supplies the union of output and residual filter inputs. Spark
  * consumes these fields in requested order. Storage reconstructs each parent
  * in declaration order and LogicalColumn binds its children by name.
  */
private[read] final case class NestedProjection(
    output: StructType,
    schemaBytes: Option[Array[Byte]]
)

private[read] object NestedProjection {
  private val idKey = FieldMetadata.MilvusFieldIdMetadataKey

  def isStructArray(field: StructField): Boolean = field.dataType match {
    case ArrayType(_: StructType, _) => true
    case _                           => false
  }

  private def resolve(
      full: StructField,
      requested: StructField
  ): StructField = {
    val members = membersOf(full).iterator.map(f => f.name -> f).toMap
    SparkTypes.validateMetadata(requested, full, nested = true)
    val wanted = membersOf(requested)
    require(
      wanted.nonEmpty && wanted.fieldNames.distinct.length == wanted.length,
      s"Empty or duplicate member selection for ${full.name}"
    )
    val fields = wanted.fields.map { child =>
      val path = s"${full.name}.${child.name}"
      val member = members.getOrElse(
        child.name,
        throw new IllegalArgumentException(s"Unknown nested field $path")
      )
      require(
        DataType.equalsIgnoreNullability(member.dataType, child.dataType),
        s"Invalid type for $path"
      )
      SparkTypes.validateMetadata(child, member, nested = true)
      member
    }
    full.copy(dataType = ArrayType(StructType(fields), containsNull = false))
  }

  private def membersOf(field: StructField): StructType = field.dataType match {
    case ArrayType(children: StructType, _) => children
    case _ =>
      throw new IllegalArgumentException(
        s"Expected an array of structs for ${field.name}"
      )
  }

  def apply(
      pin: CollectionSchema,
      required: StructType,
      raw: Boolean
  ): NestedProjection = {
    pin.fields.foreach(SparkTypes.validateField)
    if (pin.structArrayFields.isEmpty) return NestedProjection(required, None)

    // A duplicate on an omitted sibling must not disappear before native validation.
    val ids = pin.fields.map(_.fieldID) ++ pin.structArrayFields.flatMap(p =>
      p.fieldID +: p.fields.map(_.fieldID)
    )
    require(
      ids.forall(_ >= 0) && ids.distinct.size == ids.size,
      "Invalid or duplicate Milvus field ID"
    )
    require(
      pin.fields.forall(f => f.fieldID > 1 || f.dataType == MilvusType.Int64),
      "Invalid Milvus system field"
    )
    val names = pin.fields.map(_.name) ++ pin.structArrayFields.map(_.name)
    require(names.distinct.size == names.size, "Duplicate Milvus field name")
    // Validate every original sibling even when Catalyst requests only one.
    val full = pin.structArrayFields
      .map(p => p.name -> SparkTypes.structArray(p, raw))
      .toMap
    val output = StructType(required.fields.map { field =>
      if (isStructArray(field))
        full.get(field.name).fold(field)(resolve(_, field))
      else field
    })
    val byId = output.fields
      .filter(_.metadata.contains(idKey))
      .groupBy(_.metadata.getLong(idKey))
    val parents = pin.structArrayFields.map { parent =>
      byId.get(parent.fieldID) match {
        case None => parent
        case Some(fields) =>
          require(
            fields.length == 1,
            s"Duplicate struct array projection for ${parent.name}"
          )
          val keep =
            membersOf(fields.head).iterator.map(_.metadata.getLong(idKey)).toSet
          if (keep.size == parent.fields.size) parent
          else parent.copy(fields = parent.fields.filter(f => keep(f.fieldID)))
      }
    }
    val bytes =
      if (parents == pin.structArrayFields) None
      else Some(pin.copy(structArrayFields = parents).toByteArray)
    NestedProjection(output, bytes)
  }
}
