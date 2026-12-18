package com.zilliz.milvus.storage.credential

import java.util.Locale

/** How a cloud provider handles `fs.access_key_id` and `fs.access_key_value`
  * when IAM or an assumed role provides the credential.
  */
sealed trait IamIdentityContract {
  def validateAndSanitize(
      properties: Map[String, String],
      requireKey: String => Unit
  ): Map[String, String]
}

object IamIdentityContract {

  /** Cloud providers whose IAM credential chain resolves the identity without
    * `fs.access_key_id` or `fs.access_key_value`. Any static keys present are
    * stripped so they do not override the native chain.
    */
  case object StripStaticKeys extends IamIdentityContract {
    override def validateAndSanitize(
        properties: Map[String, String],
        requireKey: String => Unit
    ): Map[String, String] =
      properties - StorageProperties.AccessKeyId - StorageProperties.AccessKeyValue
  }

  /** Azure identifies its storage account through `fs.access_key_id` even when
    * `fs.use_iam=true` selects Workload Identity, Managed Identity, SPN, or the
    * SAS broker (`azure_fs_producer.cpp`). Require and preserve
    * `fs.access_key_id` while stripping only `fs.access_key_value`.
    */
  case object RequireAccountInAccessKeyId extends IamIdentityContract {
    override def validateAndSanitize(
        properties: Map[String, String],
        requireKey: String => Unit
    ): Map[String, String] = {
      requireKey(StorageProperties.AccessKeyId)
      properties - StorageProperties.AccessKeyValue
    }
  }
}

/** Native storage backend identifiers recognized by `milvus-storage`. */
sealed abstract class CloudProvider(
    val id: String,
    val iamIdentityContract: IamIdentityContract,
    val usesS3aHadoopNamespace: Boolean
)

object CloudProvider {

  case object Aws
      extends CloudProvider(
        "aws",
        IamIdentityContract.StripStaticKeys,
        usesS3aHadoopNamespace = true
      )

  case object Gcp
      extends CloudProvider(
        "gcp",
        IamIdentityContract.StripStaticKeys,
        usesS3aHadoopNamespace = false
      )

  case object Aliyun
      extends CloudProvider(
        "aliyun",
        IamIdentityContract.StripStaticKeys,
        usesS3aHadoopNamespace = false
      )

  case object Azure
      extends CloudProvider(
        "azure",
        IamIdentityContract.RequireAccountInAccessKeyId,
        usesS3aHadoopNamespace = false
      )

  case object Tencent
      extends CloudProvider(
        "tencent",
        IamIdentityContract.StripStaticKeys,
        usesS3aHadoopNamespace = true
      )

  case object Huawei
      extends CloudProvider(
        "huawei",
        IamIdentityContract.StripStaticKeys,
        usesS3aHadoopNamespace = false
      )

  case object Volcengine
      extends CloudProvider(
        "volcengine",
        IamIdentityContract.StripStaticKeys,
        usesS3aHadoopNamespace = false
      )

  final case class Other(override val id: String)
      extends CloudProvider(
        id,
        IamIdentityContract.StripStaticKeys,
        usesS3aHadoopNamespace = false
      )

  val Default: CloudProvider = Aws

  val known: Seq[CloudProvider] =
    Seq(Aws, Gcp, Aliyun, Azure, Tencent, Huawei, Volcengine)

  private val byId: Map[String, CloudProvider] =
    known.map(provider => provider.id -> provider).toMap

  def from(raw: Option[String]): CloudProvider =
    raw.flatMap(parse).getOrElse(Default)

  def parse(raw: String): Option[CloudProvider] =
    Option(raw)
      .map(_.trim.toLowerCase(Locale.ROOT))
      .filter(_.nonEmpty)
      .map(id => byId.getOrElse(id, Other(id)))
}
