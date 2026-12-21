package com.zilliz.milvus.storage.credential

import com.zilliz.milvus.storage.credential.{CloudProvider => StorageCloud}

/** Builds the `fs.*` property map the native layer takes.
  *
  * This is the only place that parses storage configuration. It validates what
  * the C layer needs and hands the rest through unchanged: the C property
  * registry checks types on read, so listing every known key here would only
  * mean editing Scala whenever milvus-storage adds one.
  *
  * Backend dispatch runs in the C layer keyed by `fs.cloud_provider`. Per-cloud
  * IAM identity requirements (such as Azure carrying its storage account name
  * in `fs.access_key_id`) are modeled in [[CloudProvider]].
  */
object StorageProperties {

  val Prefix = "fs."
  val ExternalPrefix = "extfs."

  val StorageType = "fs.storage_type"
  val CloudProvider = "fs.cloud_provider"
  val Address = "fs.address"
  val BucketName = "fs.bucket_name"
  val RootPath = "fs.root_path"
  val Region = "fs.region"
  val UseSSL = "fs.use_ssl"
  val UseIam = "fs.use_iam"
  val AccessKeyId = "fs.access_key_id"
  val AccessKeyValue = "fs.access_key_value"
  val RoleArn = "fs.role_arn"
  val GcpTargetServiceAccount = "fs.gcp_target_service_account"
  val CredentialEndpoint = "fs.credential_endpoint"
  val SessionName = "fs.session_name"
  val ExternalId = "fs.external_id"
  val UseVirtualHost = "fs.use_virtual_host"

  /** Part size of native uploads; a write smaller than one part is sent as a
    * single request when its writer closes.
    */
  val MultiPartUploadSize = "fs.multi_part_upload_size"

  /** Whether S3-compatible backends upload through the CRT transport, which
    * streams every upload as a multipart upload.
    */
  val S3UseCrt = "fs.s3.use_crt"

  /** Whether Azure Blob Storage skips the Data Lake DFS Hierarchical Namespace
    * (HNS) probe and uses only the flat-namespace Blob API.
    */
  val AzureForceFlatNamespace = "fs.azure_force_flat_namespace"

  /** The highest directory a local write synchronizes after it completes;
    * defaults to `fs.root_path`.
    */
  val LocalDurabilityRoot = "fs.local_durability_root"

  /** Value of `fs.storage_type` that reads the local filesystem, where bucket,
    * endpoint and credentials do not apply.
    */
  val StorageTypeLocal = "local"
  private val StorageTypeRemote = "remote"

  /** Conventions, not developer conveniences: `files` is where Milvus puts
    * segment data, and these two match the C layer's own defaults.
    */
  private val Defaults = Map(
    StorageType -> StorageTypeRemote,
    RootPath -> "files",
    UseSSL -> "false",
    // Inherited from the code this replaces. A region is as arbitrary as a
    // bucket name, but dropping it changes the SigV4 signing region, so it
    // stays until someone decides that deliberately.
    Region -> "us-west-2"
  )

  /** Location and credentials carry no defaults.
    *
    * A missing bucket or endpoint used to fall back to the MinIO values a
    * developer runs locally, so a deployment that forgot one option connected
    * to the wrong place and failed at request time. The rule is that a missing
    * value fails at startup.
    */
  def from(
      options: scala.collection.Map[String, String]
  ): Map[String, String] = {
    val cleaned = clean(options)
    val default = cleaned.filter { case (k, _) => k.startsWith(Prefix) }
    val out = Map.newBuilder[String, String]
    out ++= validated(Defaults ++ default, "")

    externalNames(cleaned).foreach { name =>
      val prefix = s"$ExternalPrefix$name."
      val group = cleaned.collect {
        case (k, v) if k.startsWith(prefix) =>
          (Prefix + k.substring(prefix.length)) -> v
      }
      validated(Defaults ++ group, s"$ExternalPrefix$name.").foreach {
        case (k, v) => out += (prefix + k.substring(Prefix.length)) -> v
      }
    }
    out.result()
  }

  /** The names registered under `extfs.<name>.*`, in first-seen order. */
  def externalNames(
      options: scala.collection.Map[String, String]
  ): Seq[String] =
    options.keys.toSeq
      .filter(_.startsWith(ExternalPrefix))
      .flatMap { key =>
        val rest = key.substring(ExternalPrefix.length)
        val dot = rest.indexOf('.')
        if (dot > 0) Some(rest.substring(0, dot)) else None
      }
      .distinct
      .sorted

  private def clean(
      options: scala.collection.Map[String, String]
  ): Map[String, String] =
    options.iterator.collect {
      case (k, v)
          if k != null &&
            (k.startsWith(Prefix) || k.startsWith(ExternalPrefix)) &&
            v != null && v.trim.nonEmpty =>
        k -> v.trim
    }.toMap

  private def validated(
      group: Map[String, String],
      label: String
  ): Map[String, String] = {
    val normalized =
      Seq(UseSSL, UseIam, UseVirtualHost, AzureForceFlatNamespace)
        .foldLeft(group) { case (properties, key) =>
          properties.get(key) match {
            case None => properties
            case Some(raw) if raw.equalsIgnoreCase("true") =>
              properties.updated(key, "true")
            case Some(raw) if raw.equalsIgnoreCase("false") =>
              properties.updated(key, "false")
            case Some(raw) =>
              val name =
                if (label.isEmpty) key
                else label + key.substring(Prefix.length)
              throw new IllegalArgumentException(
                s"$name must be 'true' or 'false', got '$raw'"
              )
          }
        }
    val isRemote =
      !normalized(StorageType).equalsIgnoreCase(StorageTypeLocal)
    if (!isRemote) return normalized - AccessKeyId - AccessKeyValue

    require(normalized, BucketName, label)
    require(normalized, Address, label)

    val provider = StorageCloud.from(normalized.get(CloudProvider))
    val canonical =
      if (normalized.contains(CloudProvider))
        normalized.updated(CloudProvider, provider.id)
      else normalized

    // Under IAM or AssumeRole the native layer resolves credentials itself,
    // subject to each provider's IAM identity contract (e.g. Azure still
    // identifies its storage account via fs.access_key_id). Otherwise both
    // static keys are needed: one without the other signs requests the backend
    // rejects.
    val assumesRole = canonical.contains(RoleArn)
    val usesIam = canonical.get(UseIam).contains("true")
    if (assumesRole || usesIam) {
      provider.iamIdentityContract.validateAndSanitize(
        canonical,
        key => require(canonical, key, label)
      )
    } else {
      require(canonical, AccessKeyId, label)
      require(canonical, AccessKeyValue, label)
      canonical
    }
  }

  private def require(
      group: Map[String, String],
      key: String,
      label: String
  ): Unit =
    if (!group.contains(key)) {
      val name =
        if (label.isEmpty) key else label + key.substring(Prefix.length)
      throw new IllegalArgumentException(s"$name must be set")
    }
}
