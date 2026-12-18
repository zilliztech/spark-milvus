package com.zilliz.spark.connector.options

import java.nio.charset.StandardCharsets
import java.util.{HashMap => JuHashMap}

import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.zilliz.milvus.storage.credential.StorageProperties
import com.zilliz.milvus.storage.io.{FileInfo, ObjectStore}
import com.zilliz.milvus.storage.manifest.SnapshotSegmentFixture
import com.zilliz.milvus.storage.snapshot.SnapshotCatalog
import com.zilliz.spark.connector.read.{MilvusInputPartition, MilvusScan}
import com.zilliz.spark.connector.table.MilvusTables

class StorageOptionsTest extends AnyFunSuite with Matchers {

  private val AzureAccount = "zilliztestv0b2f72e36821"
  private val AzureContainer = "zilliz-az-westus3-4jlzc2ubf7hn1"
  private val AzureRoot = "77b620ef99c79ca"
  private val AzureEndpoint = "core.windows.net"
  private val AzureSnapshotKey =
    s"$AzureRoot/snapshots/471221111669392852/metadata/471221111670633999.json"
  private val AzureSnapshotUri =
    s"azure://$AzureAccount.blob.$AzureEndpoint/$AzureContainer/$AzureSnapshotKey"

  private val azureOptions = Map(
    StorageProperties.CloudProvider -> "azure",
    StorageProperties.Address -> AzureEndpoint,
    StorageProperties.BucketName -> AzureContainer,
    StorageProperties.RootPath -> AzureRoot,
    StorageProperties.AccessKeyId -> AzureAccount,
    StorageProperties.UseIam -> "true",
    StorageProperties.UseSSL -> "true",
    StorageProperties.UseVirtualHost -> "false"
  )

  test("snapshotBucket treats azure:// as an endpoint-authority URI") {
    StorageOptions.snapshotBucket(AzureSnapshotUri) shouldBe None
    StorageOptions.snapshotS3BucketForRelativePaths(
      AzureSnapshotUri,
      azureOptions
    ) shouldBe Some(AzureContainer)
    StorageOptions.snapshotBucketsToConfigure(
      AzureSnapshotUri,
      AzureContainer
    ) shouldBe Seq(AzureContainer)
  }

  test(
    "storagePropertiesFor preserves Azure native properties and ignores ambient S3A config"
  ) {
    val confWithAmbientS3a = new Configuration(false)
    confWithAmbientS3a.set(
      "fs.s3a.aws.credentials.provider",
      HadoopStorageKeys.S3AAssumedRoleProvider
    )
    confWithAmbientS3a.set("fs.s3a.assumed.role.arn", "arn:aws:iam::1:role/bad")
    confWithAmbientS3a.set("fs.s3a.access.key", "stale-s3-ak")
    confWithAmbientS3a.set("fs.s3a.secret.key", "stale-s3-sk")
    confWithAmbientS3a.set("fs.s3a.endpoint", "https://s3.amazonaws.com")

    val resolved = StorageOptions.storagePropertiesFor(
      confWithAmbientS3a,
      AzureContainer,
      azureOptions
    )
    resolved(StorageProperties.CloudProvider) shouldBe "azure"
    resolved(StorageProperties.Address) shouldBe AzureEndpoint
    resolved(StorageProperties.BucketName) shouldBe AzureContainer
    resolved(StorageProperties.RootPath) shouldBe AzureRoot
    resolved(StorageProperties.AccessKeyId) shouldBe AzureAccount
    resolved(StorageProperties.UseIam) shouldBe "true"
    resolved(StorageProperties.UseSSL) shouldBe "true"
    resolved(StorageProperties.UseVirtualHost) shouldBe "false"
    resolved should not contain key(StorageProperties.AccessKeyValue)
    resolved should not contain key(StorageProperties.RoleArn)
  }

  test(
    "buildHadoopConfForOptions does not inject S3A credentials for Azure"
  ) {
    val defaultConf = new Configuration()
    val conf =
      StorageOptions.buildHadoopConfForOptions(azureOptions, AzureSnapshotUri)
    conf.get("fs.s3a.endpoint") shouldBe null
    conf.get("fs.s3a.impl.disable.cache") shouldBe null
    conf.get("fs.s3a.aws.credentials.provider") shouldBe defaultConf.get(
      "fs.s3a.aws.credentials.provider"
    )
  }

  test(
    "SnapshotCatalog and MilvusScan resolve Azure snapshot URI and ship intact fs.* to executors"
  ) {
    val manifestPath = s"$AzureRoot/insert_log/10/20/30"
    val manifestAvroKey =
      s"$AzureRoot/snapshots/471221111669392852/manifests/471221111670633999/30.avro"
    val manifestAvroUri =
      s"azure://$AzureAccount.blob.$AzureEndpoint/$AzureContainer/$manifestAvroKey"
    val segmentAvroBytes = SnapshotSegmentFixture.encode(
      segmentId = 30L,
      partitionId = 20L,
      rows = 7L,
      storageVersion = 3L,
      segmentLevel = 2L,
      channelName = "c1"
    )
    val metadataJson =
      s"""{
         |  "format_version": 4,
         |  "snapshot_info": {
         |    "name": "s1",
         |    "id": 1,
         |    "collection_id": 10,
         |    "partition_ids": [20],
         |    "create_ts": 100
         |  },
         |  "collection": {
         |    "schema": {
         |      "name": "azure_snap",
         |      "fields": [
         |        {"fieldID": 100, "name": "id", "data_type": 5, "is_primary_key": true}
         |      ]
         |    }
         |  },
         |  "manifest_list": ["$manifestAvroUri"],
         |  "storagev2_manifest_list": [
         |    {"segmentID": 30, "manifest": "{\\"ver\\": 7, \\"base_path\\": \\"azure://$AzureAccount.blob.$AzureEndpoint/$AzureContainer/$manifestPath\\"}"}
         |  ]
         |}""".stripMargin.getBytes(StandardCharsets.UTF_8)

    val payloadByKey = Map(
      AzureSnapshotKey -> metadataJson,
      manifestAvroKey -> segmentAvroBytes
    )

    val store = new ObjectStore {
      override def readAll(key: String): Array[Byte] =
        payloadByKey.getOrElse(
          key,
          fail(s"unexpected ObjectStore readAll key: $key")
        )
      override def readAt(
          key: String,
          offset: Long,
          length: Long,
          fileSize: Long
      ): Array[Byte] = Array.emptyByteArray
      override def size(key: String): Long =
        payloadByKey
          .getOrElse(
            key,
            fail(s"unexpected ObjectStore size key: $key")
          )
          .length
          .toLong
      override def list(
          key: String,
          recursive: Boolean
      ): Seq[FileInfo] = Seq.empty
      override def exists(key: String): Boolean = payloadByKey.contains(key)
      override def close(): Unit = ()
    }

    val snapshot = new SnapshotCatalog(
      store = store,
      bucket = AzureContainer,
      endpoint = AzureEndpoint
    ).read(AzureSnapshotUri)

    snapshot.bucket shouldBe AzureContainer
    snapshot.segments should have size 1
    snapshot.segments.head.layout.toString should include(manifestPath)

    val sparkSchema = MilvusTables.sparkSchemaOf(snapshot, rawVectors = false)
    val javaOptions = new JuHashMap[String, String]()
    azureOptions.foreach { case (k, v) => javaOptions.put(k, v) }
    javaOptions.put(MilvusOption.ReadMode, MilvusOption.ReadModePhysical)
    val scan = new MilvusScan(
      sparkSchema,
      new CaseInsensitiveStringMap(javaOptions),
      snapshot
    )
    val partitions = scan.planInputPartitions()
    partitions should have size 1
    val task = partitions.head.asInstanceOf[MilvusInputPartition].task
    task.properties(StorageProperties.CloudProvider) shouldBe "azure"
    task.properties(StorageProperties.Address) shouldBe AzureEndpoint
    task.properties(StorageProperties.BucketName) shouldBe AzureContainer
    task.properties(StorageProperties.AccessKeyId) shouldBe AzureAccount
    task.properties(StorageProperties.UseIam) shouldBe "true"
    task.properties(StorageProperties.UseSSL) shouldBe "true"
    task.properties(StorageProperties.UseVirtualHost) shouldBe "false"
    task.properties should not contain key(StorageProperties.AccessKeyValue)
  }
}
