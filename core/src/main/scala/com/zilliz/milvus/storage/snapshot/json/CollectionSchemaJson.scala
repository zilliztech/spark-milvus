package com.zilliz.milvus.storage.snapshot.json

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.annotation.{JsonAlias, JsonIgnore, JsonProperty}
import com.fasterxml.jackson.databind.JsonNode

import io.milvus.grpc.common.KeyValuePair
import io.milvus.grpc.schema.{
  CollectionSchema => ProtoCollectionSchema,
  DataType,
  FieldSchema,
  FieldState,
  StructArrayFieldSchema,
  TypeSchema
}

/** A `{key, value}` pair: a field's `type_params` entry or a collection's
  * `properties` entry (`KeyValuePair` in the Milvus proto).
  */
case class KeyValueJson(
    @JsonProperty("key") key: String,
    @JsonProperty("value") value: String
)

/** One entry of `collection.schema.fields`. */
case class FieldJson(
    @JsonProperty("fieldID") fieldID: Option[JsonNode] = None,
    @JsonProperty("name") name: String,
    @JsonProperty("description") description: Option[String] = None,
    @JsonProperty("data_type") rawDataType: Option[JsonNode] = None,
    @JsonProperty("is_primary_key") isPrimaryKey: Option[Boolean] = None,
    @JsonProperty("is_clustering_key") isClusteringKey: Option[Boolean] = None,
    @JsonProperty("type_params") typeParams: Option[Seq[KeyValueJson]] = None,
    @JsonProperty("autoID") @JsonAlias(Array("auto_id")) autoID: Option[
      Boolean
    ] = None,
    @JsonProperty("state") rawState: Option[JsonNode] = None,
    @JsonProperty("element_type") rawElementType: Option[JsonNode] = None,
    @JsonProperty("is_dynamic") isDynamic: Option[Boolean] = None,
    @JsonProperty("is_partition_key") isPartitionKey: Option[Boolean] = None,
    @JsonProperty("nullable") nullable: Option[Boolean] = None,
    @JsonProperty("is_function_output") isFunctionOutput: Option[Boolean] =
      None,
    @JsonProperty("default_value") defaultValue: Option[JsonNode] = None,
    @JsonProperty("external_field") @JsonAlias(
      Array("externalField")
    ) externalField: Option[String] = None,
    @JsonProperty("element_nullable") @JsonAlias(
      Array("elementNullable")
    ) elementNullable: Boolean = false,
    @JsonProperty("type_schema") @JsonAlias(
      Array("typeSchema")
    ) typeSchema: Option[JsonNode] = None
) {

  /** The data type code, whether the JSON wrote `5` or `"Int64"`. */
  def dataType: Int =
    rawDataType.map(JsonValues.toDataTypeCode).getOrElse(0)

  def getTypeParam(key: String): Option[String] =
    typeParams.flatMap(_.find(_.key == key).map(_.value))

  def getFieldIDAsLong: Long = fieldID.map(JsonValues.toLong).getOrElse(0L)

  def state: Int = rawState.map(JsonValues.toFieldStateCode).getOrElse(0)

  def elementType: Int =
    rawElementType.map(JsonValues.toDataTypeCode).getOrElse(0)
}

case class UnsupportedSnapshotSchemaField(message: String)
    extends IllegalArgumentException(message)

object FieldJson {

  /** `DataType` enum names to codes, as in the Milvus proto. */
  private val dataTypeNameToCodeMap: Map[String, Int] = Map(
    "None" -> 0,
    "Bool" -> 1,
    "Int8" -> 2,
    "Int16" -> 3,
    "Int32" -> 4,
    "Int64" -> 5,
    "Float" -> 10,
    "Double" -> 11,
    "String" -> 20,
    "VarChar" -> 21,
    "Array" -> 22,
    "JSON" -> 23,
    "Geometry" -> 24,
    "Text" -> 25,
    "Timestamptz" -> 26,
    "BinaryVector" -> 100,
    "FloatVector" -> 101,
    "Float16Vector" -> 102,
    "BFloat16Vector" -> 103,
    "SparseFloatVector" -> 104,
    "Int8Vector" -> 105,
    "ArrayOfVector" -> 106,
    "ArrayOfStruct" -> 200,
    "Struct" -> 201
  )

  private val fieldStateNameToCodeMap: Map[String, Int] = Map(
    "FieldCreated" -> 0,
    "FieldCreating" -> 1,
    "FieldDropping" -> 2,
    "FieldDropped" -> 3
  )

  def dataTypeNameToCode(name: String): Int =
    dataTypeNameToCodeMap.getOrElse(name, 0)

  def fieldStateNameToCode(name: String): Int =
    fieldStateNameToCodeMap.getOrElse(name, 0)
}

/** `collection.schema`. */
case class CollectionSchemaJson(
    @JsonProperty("name") name: String,
    @JsonProperty("description") description: Option[String] = None,
    @JsonProperty("fields") fields: Seq[FieldJson],
    @JsonProperty("properties") properties: Option[Seq[KeyValueJson]] = None,
    @JsonProperty("autoID") @JsonAlias(Array("auto_id")) autoID: Option[
      Boolean
    ] = None,
    @JsonProperty("enable_dynamic_field") enableDynamicField: Option[Boolean] =
      None,
    @JsonProperty("version") version: Int = 0,
    @JsonProperty("external_source") @JsonAlias(
      Array("externalSource")
    ) externalSource: Option[String] = None,
    @JsonProperty("external_spec") @JsonAlias(
      Array("externalSpec")
    ) externalSpec: Option[String] = None,
    @JsonProperty("struct_array_fields") @JsonAlias(
      Array("structArrayFields")
    ) structArrayFields: Option[Seq[JsonNode]] = None
) {

  /** External locations and connection settings stay in the driver-side JSON.
    */
  @JsonIgnore
  def isExternalCollection: Boolean = {
    def hasMapping(field: JsonNode): Boolean =
      field.path("external_field").asText("").nonEmpty ||
        field.path("externalField").asText("").nonEmpty
    externalSource.exists(_.nonEmpty) || externalSpec.exists(_.nonEmpty) ||
    fields.exists(_.externalField.exists(_.nonEmpty)) ||
    structArrayFields.iterator.flatten.exists { parent =>
      hasMapping(parent) || parent
        .path("fields")
        .elements()
        .asScala
        .exists(hasMapping)
    }
  }

  def getFieldByName(name: String): Option[FieldJson] =
    fields.find(_.name == name)

  def primaryKey: Option[FieldJson] =
    fields.find(_.isPrimaryKey.contains(true))

  def fieldNamesById: Map[Long, String] =
    fields.map(f => f.getFieldIDAsLong -> f.name).toMap

  def fieldIdsByName: Map[String, Long] =
    fields.map(f => f.name -> f.getFieldIDAsLong).toMap

  /** The same schema as the protobuf `CollectionSchema`, serialized: what the
    * native reader and every planner take. The system fields `RowID` and
    * `Timestamp` are left out, as the proto never lists them.
    */
  def toProtobufBytes: Array[Byte] = {
    val userFields =
      fields.filterNot(f => f.name == "RowID" || f.name == "Timestamp")

    ProtoCollectionSchema(
      name = name,
      description = description.getOrElse(""),
      autoID = autoID.getOrElse(false),
      fields = userFields.map(CollectionSchemaJson.toFieldSchema),
      structArrayFields = structArraySchemas,
      enableDynamicField = enableDynamicField.getOrElse(false),
      properties = properties.getOrElse(Seq.empty).map { prop =>
        KeyValuePair(key = prop.key, value = prop.value)
      },
      version = version
    ).toByteArray
  }

  def structArraySchemas: Seq[StructArrayFieldSchema] =
    structArrayFields
      .getOrElse(Seq.empty)
      .map { node =>
        val parent = Mapper.mapper.treeToValue(node, classOf[FieldJson])
        val children = node
          .path("fields")
          .elements()
          .asScala
          .map { child =>
            CollectionSchemaJson.toFieldSchema(
              Mapper.mapper.treeToValue(child, classOf[FieldJson])
            )
          }
          .toVector
        StructArrayFieldSchema(
          fieldID = parent.getFieldIDAsLong,
          name = parent.name,
          description = parent.description.getOrElse(""),
          nullable = parent.nullable.getOrElse(false),
          typeParams = parent.typeParams
            .getOrElse(Seq.empty)
            .map(t => KeyValuePair(t.key, t.value)),
          fields = children
        )
      }
}

object CollectionSchemaJson {
  private def typeOf(node: JsonNode): TypeSchema = {
    val params = Option(node.get("type_params"))
      .orElse(Option(node.get("typeParams")))
      .toSeq
      .flatMap(
        _.elements().asScala.map(p =>
          KeyValuePair(p.path("key").asText(), p.path("value").asText())
        )
      )
    val base = TypeSchema(
      nullable = node.path("nullable").asBoolean(false),
      typeParams = params
    )
    Option(node.get("array_element"))
      .orElse(Option(node.get("arrayElement"))) match {
      case Some(child) => base.withArrayElement(typeOf(child))
      case None =>
        val leaf =
          Option(node.get("leaf_type")).getOrElse(node.path("leafType"))
        base.withLeafType(DataType.fromValue(JsonValues.toDataTypeCode(leaf)))
    }
  }
  def toFieldSchema(field: FieldJson): FieldSchema = {
    FieldSchema(
      fieldID = field.getFieldIDAsLong,
      name = field.name,
      description = field.description.getOrElse(""),
      dataType = DataType.fromValue(field.dataType),
      isPrimaryKey = field.isPrimaryKey.getOrElse(false),
      isClusteringKey = field.isClusteringKey.getOrElse(false),
      typeParams = field.typeParams.getOrElse(Seq.empty).map { tp =>
        KeyValuePair(key = tp.key, value = tp.value)
      },
      autoID = field.autoID.getOrElse(false),
      state = FieldState.fromValue(field.state),
      elementType = DataType.fromValue(field.elementType),
      elementNullable = field.elementNullable,
      typeSchema = field.typeSchema.map(typeOf),
      isDynamic = field.isDynamic.getOrElse(false),
      isPartitionKey = field.isPartitionKey.getOrElse(false),
      nullable = field.nullable.getOrElse(false),
      isFunctionOutput = field.isFunctionOutput.getOrElse(false),
      defaultValue = field.defaultValue.map(
        CollectionSchemaJson.protobufDefaultValue(_, field.name)
      )
    )
  }

  /** A field's `default_value` as the proto `ValueField`. The JSON carries one
    * of the `*_data` members, in snake or camel case.
    */
  private def protobufDefaultValue(
      node: JsonNode,
      fieldName: String
  ): io.milvus.grpc.schema.ValueField = {
    import io.milvus.grpc.schema.ValueField

    val value = Option(node).filterNot(_.isNull).getOrElse {
      throw UnsupportedSnapshotSchemaField(
        s"default_value for field $fieldName is null"
      )
    }

    def child(names: String*): Option[JsonNode] =
      names.iterator.map(value.get).find(v => v != null && !v.isNull)

    child("bool_data", "boolData")
      .map(v => ValueField().withBoolData(v.asBoolean()))
      .orElse(
        child("int_data", "intData").map(v =>
          ValueField().withIntData(v.asInt())
        )
      )
      .orElse(
        child("long_data", "longData").map(v =>
          ValueField().withLongData(v.asLong())
        )
      )
      .orElse(
        child("float_data", "floatData").map(v =>
          ValueField().withFloatData(v.floatValue())
        )
      )
      .orElse(
        child("double_data", "doubleData").map(v =>
          ValueField().withDoubleData(v.asDouble())
        )
      )
      .orElse(
        child("string_data", "stringData").map(v =>
          ValueField().withStringData(v.asText())
        )
      )
      .orElse(
        child("bytes_data", "bytesData").map { v =>
          ValueField().withBytesData(
            com.google.protobuf.ByteString.copyFrom(
              java.util.Base64.getDecoder.decode(v.asText())
            )
          )
        }
      )
      .orElse(
        child("timestamptz_data", "timestamptzData").map(v =>
          ValueField().withTimestamptzData(v.asLong())
        )
      )
      .getOrElse {
        throw UnsupportedSnapshotSchemaField(
          s"default_value for field $fieldName uses an unsupported shape: $value"
        )
      }
  }
}

/** `collection`. */
case class CollectionJson(
    @JsonProperty("schema") schema: CollectionSchemaJson,
    @JsonProperty("num_partitions") rawNumPartitions: Option[JsonNode] = None,
    @JsonProperty("num_shards") rawNumShards: Option[JsonNode] = None,
    @JsonProperty("properties") properties: Option[Seq[KeyValueJson]] = None,
    @JsonProperty("consistency_level") rawConsistencyLevel: Option[JsonNode] =
      None
) {
  def numPartitions: Option[Int] = rawNumPartitions.map(JsonValues.toInt)
  def numShards: Option[Int] = rawNumShards.map(JsonValues.toInt)
  def consistencyLevel: Option[Int] = rawConsistencyLevel.map(JsonValues.toInt)
}
