package com.zilliz.spark.connector.read

import java.nio.file.{Files, Path}

import com.zilliz.milvus.storage.manifest.SnapshotSegmentFixture
import com.zilliz.milvus.storage.snapshot.json.SnapshotJson
import com.zilliz.milvus.storage.write.StorageLayouts
import com.zilliz.spark.connector.options.MilvusOption
import io.milvus.grpc.schema.CollectionSchema

private[read] object LogicalFixtures {
  private val snapshot = {
    val vectors = Seq(
      "float" -> "FloatVector",
      "half" -> "Float16Vector",
      "bfloat" -> "BFloat16Vector",
      "int8" -> "Int8Vector",
      "packed" -> "BinaryVector"
    )
    val members =
      for (((name, kind), i) <- vectors.zipWithIndex; suffix <- 0 to 1) yield {
        val dim = if (kind == "BinaryVector") 16 else 2
        s"""{"fieldID":${120 + i * 2 + suffix},"name":"$name$suffix",
           |"data_type":"ArrayOfVector","element_type":"$kind","nullable":true,
           |"element_nullable":${suffix == 1},"type_params":[{"key":"dim","value":"$dim"}]}""".stripMargin
      }
    s"""{"snapshot_info":{"name":"logical","id":1,"collection_id":10,
       |"create_ts":1,"partition_ids":[20]},"collection":{"schema":{
       |"name":"pinned\\u0000schema","fields":[
       | {"fieldID":100,"name":"f100","data_type":"Int64","nullable":true,"is_primary_key":true},
       | {"fieldID":101,"name":"f101","data_type":"VarChar","nullable":true},
       | {"fieldID":1099511627776,"name":"f1099511627776","data_type":"Int64","nullable":true},
       | {"fieldID":110,"name":"encoded","data_type":"Array","element_type":"Int32","nullable":true},
       | {"fieldID":111,"name":"native","data_type":"Array","element_type":"Int32","nullable":true,"element_nullable":true}
       |],"struct_array_fields":[{"fieldID":102,"name":"items","nullable":true,"fields":[
       | {"fieldID":103,"name":"score","data_type":"Array","element_type":"Int32","nullable":true},
       | {"fieldID":104,"name":"items[tags]","data_type":"Array","element_type":"Array",
       |  "nullable":true,"element_nullable":true,"type_schema":{"nullable":true,
       |  "array_element":{"nullable":true,"array_element":{"nullable":true,"leaf_type":"Int64"}}}},
       | ${members.mkString(",\n")}
       |]}]}},
       |"format_version":4,"indexes":[{"collectionID":"10","fieldID":"120","indexID":"900",
       |"index_name":"nested_vector","index_params":[{"key":"index_type","value":"AUTOINDEX"}]}],"build_ids":[],"manifest_list":["segment.avro"],
       |"storagev2_manifest_list":[{"segmentID":30,
       |"manifest":"{\\"ver\\":1,\\"base_path\\":\\"partition/segment\\"}"}]}""".stripMargin
  }

  val schema = SnapshotJson.parse(snapshot).fold(throw _, _.collection.schema)
  val collection = CollectionSchema.parseFrom(schema.toProtobufBytes)

  def metadata(dir: Path): Unit = {
    Files.writeString(dir.resolve("snapshot.json"), snapshot)
    Files.write(
      dir.resolve("segment.avro"),
      SnapshotSegmentFixture.encode(rows = 5L, channelName = "source")
    )
  }

  def options(dir: Path): Map[String, String] = Map(
    "fs.storage_type" -> "local",
    "fs.root_path" -> dir.toString,
    MilvusOption.SnapshotPath -> "snapshot.json"
  )

  def foreach(root: Path)(body: (Path, Map[String, String]) => Unit): Unit = {
    StorageLayouts.generate(root).foreach { dir =>
      metadata(dir)
      body(dir, options(dir))
    }
  }
}
