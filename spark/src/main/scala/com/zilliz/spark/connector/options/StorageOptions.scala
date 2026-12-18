package com.zilliz.spark.connector.options

import java.net.URI
import java.util.Locale
import scala.collection.{Map => CollectionMap}

import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.SparkSession

import com.zilliz.milvus.storage.credential.{CloudProvider, StorageProperties}
import com.zilliz.milvus.storage.io.ObjectStore
import com.zilliz.milvus.storage.snapshot.json.SnapshotJson

/** How the driver reaches object storage from the options it was given.
  *
  * Bucket resolution for fixed snapshot locations, the translation of the
  * connector's `fs.*` options into a Hadoop `Configuration`, and `storeFor`,
  * the one place the driver opens an `ObjectStore`. Used by the table (schema
  * rehydration from fixed metadata) and by every scan planner.
  */
object StorageOptions {

  /** Owns a driver-side store until its operation completes, preserving the
    * primary failure if releasing the store also fails.
    */
  def withStore[A](
      open: => ObjectStore
  )(use: ObjectStore => A): A = {
    val store = open
    useAndClose(store.close())(use(store))
  }

  private[connector] def useAndClose[A](close: => Unit)(use: => A): A = {
    var primaryFailure: Throwable = null
    try use
    catch {
      case failure: Throwable =>
        primaryFailure = failure
        throw failure
    } finally {
      try close
      catch {
        case closeFailure: Throwable =>
          if (primaryFailure == null) throw closeFailure
          if (closeFailure ne primaryFailure)
            primaryFailure.addSuppressed(closeFailure)
      }
    }
  }

  private val DefaultAwsCredentialsProvider =
    "software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider"
  private val SimpleAwsCredentialsProvider =
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
  private val s3aProviderKey = "fs.s3a.aws.credentials.provider"

  private[connector] sealed trait UriAuthorityKind
  private[connector] object UriAuthorityKind {
    case object BucketAuthority extends UriAuthorityKind
    case object EndpointAuthority extends UriAuthorityKind
    case object LocalPath extends UriAuthorityKind
  }

  private[connector] sealed abstract class StorageScheme(
      val scheme: String,
      val authorityKind: UriAuthorityKind
  )
  private[connector] object StorageScheme {
    case object S3 extends StorageScheme("s3", UriAuthorityKind.BucketAuthority)
    case object S3A
        extends StorageScheme("s3a", UriAuthorityKind.BucketAuthority)
    case object Gs extends StorageScheme("gs", UriAuthorityKind.BucketAuthority)
    case object Oss
        extends StorageScheme("oss", UriAuthorityKind.BucketAuthority)
    case object Http
        extends StorageScheme("http", UriAuthorityKind.EndpointAuthority)
    case object Https
        extends StorageScheme("https", UriAuthorityKind.EndpointAuthority)
    case object Minio
        extends StorageScheme("minio", UriAuthorityKind.EndpointAuthority)
    case object Azure
        extends StorageScheme("azure", UriAuthorityKind.EndpointAuthority)
    case object File extends StorageScheme("file", UriAuthorityKind.LocalPath)

    val all: Seq[StorageScheme] =
      Seq(S3, S3A, Gs, Oss, Http, Https, Minio, Azure, File)
    private val byName: Map[String, StorageScheme] =
      all.map(entry => entry.scheme -> entry).toMap

    def parse(scheme: String, location: String): StorageScheme =
      byName.getOrElse(
        scheme.toLowerCase(Locale.ROOT),
        throw new IllegalArgumentException(
          s"Unsupported storage location scheme '$scheme' in $location; use ${all.map(_.scheme).mkString(", ")}, or a bucket-relative key with ${StorageProperties.BucketName}"
        )
      )
  }

  /** The bucket a snapshot location names. Bucket-authority URIs (`s3`, `s3a`,
    * `gs`, `oss`) carry the bucket as their authority. `file` URIs and
    * bucket-relative keys carry none, and endpoint-authority URIs (`http`,
    * `https`, `minio`, `azure`) carry the service endpoint in their authority
    * and resolve the bucket against the configured endpoint and bucket. Any
    * other scheme is refused: the native filesystem cannot open it, and
    * treating it as bucket-less would read a different file from the local
    * backend.
    */
  private[connector] def snapshotBucket(location: String): Option[String] = {
    val trimmed = Option(location).map(_.trim).getOrElse("")
    if (trimmed.isEmpty) {
      None
    } else {
      val uri = new URI(trimmed)
      Option(uri.getScheme).map(StorageScheme.parse(_, trimmed)) match {
        case Some(parsed)
            if parsed.authorityKind == UriAuthorityKind.BucketAuthority =>
          Option(uri.getHost).orElse {
            Option(uri.getAuthority)
              .map(_.takeWhile(_ != '@'))
              .map(_.split(":").head)
              .filter(_.nonEmpty)
          }
        case Some(_) => None
        case None    => None
      }
    }
  }

  private[connector] def snapshotBucketsToConfigure(
      snapshotPath: String,
      connectorBucket: String
  ): Seq[String] = {
    (Seq(connectorBucket).filter(_.nonEmpty) ++ snapshotBucket(
      snapshotPath
    )).distinct
  }

  private[connector] def optionValue(
      options: CollectionMap[String, String],
      key: String
  ): Option[String] = {
    options.collectFirst {
      case (optionKey, value) if optionKey.equalsIgnoreCase(key) => value
    }
  }

  /** Configured endpoint used by both Milvus-path detection and storage
    * clients. The native `fs.address` key is authoritative; Hadoop's
    * `fs.s3a.endpoint` and the legacy `s3.endpoint` spelling remain aliases.
    */
  private[connector] def effectiveEndpoint(
      options: CollectionMap[String, String]
  ): Option[String] =
    Seq(
      StorageProperties.Address,
      "fs.s3a.endpoint",
      MilvusOption.S3Endpoint
    ).view
      .flatMap(key => optionValue(options, key))
      .map(_.trim)
      .find(_.nonEmpty)

  /** Path-style setting shared by Hadoop S3A and the native store.
    * `fs.use_virtual_host` expresses the inverse, so it is converted once at
    * this boundary.
    */
  private[connector] def effectivePathStyleAccess(
      options: CollectionMap[String, String]
  ): Option[Boolean] =
    booleanOption(options, "fs.s3a.path.style.access")
      .orElse(booleanOption(options, MilvusOption.S3PathStyleAccess))
      .orElse(
        booleanOption(options, StorageProperties.UseVirtualHost).map(!_)
      )

  private def booleanOption(
      options: CollectionMap[String, String],
      key: String
  ): Option[Boolean] =
    optionValue(options, key).map(_ =>
      OptionParsing.boolean(
        candidate => optionValue(options, candidate),
        key,
        defaultValue = false
      )
    )

  /** The one place the driver opens object storage.
    *
    * Two sources feed it, and explicit beats inferred: the connector's own
    * `fs.*` options win over the `fs.s3a.*` / `fs.oss.*` keys translated out of
    * the Hadoop configuration, which are there for a deployment that only
    * configures storage the Hadoop way.
    *
    * An empty `bucket` means no object-storage location — a local directory, or
    * a path that carries its own bucket. That is the C layer's local backend,
    * which needs neither an endpoint nor credentials.
    *
    * Keys handed to the store are bucket-relative: the C filesystem appends
    * them to a subtree rooted at `fs.bucket_name`.
    */
  def storeFor(
      conf: Configuration,
      bucket: String,
      options: CollectionMap[String, String] = Map.empty
  ): ObjectStore = {
    val trimmed = Option(bucket).map(_.trim).getOrElse("")
    HadoopStorageKeys.storeFrom(storagePropertiesFor(conf, trimmed, options))
  }

  /** The exact native `fs.*` bag for a bucket, exposed separately from the live
    * store so alias translation stays unit-testable without loading JNI.
    */
  def storagePropertiesFor(
      conf: Configuration,
      bucket: String,
      options: CollectionMap[String, String]
  ): Map[String, String] = {
    val trimmed = Option(bucket).map(_.trim).getOrElse("")
    val declared = options.filter { case (k, _) =>
      k.startsWith(
        StorageProperties.Prefix
      ) ||
      k.startsWith(
        StorageProperties.ExternalPrefix
      )
    }.toMap
    if (trimmed.isEmpty) {
      return HadoopStorageKeys.canonicalProperties(
        Map(
          StorageProperties.StorageType -> StorageProperties.StorageTypeLocal
        ) ++ declared
      )
    }
    val translatedAliases =
      effectiveEndpoint(options)
        .map(StorageProperties.Address -> _)
        .toMap ++
        effectivePathStyleAccess(options)
          .map(pathStyle =>
            StorageProperties.UseVirtualHost -> (!pathStyle).toString
          )
          .toMap
    val merged = HadoopStorageKeys
      .toFsProperties(conf, trimmed, declared = declared) ++ declared ++
      translatedAliases ++
      Map(
        StorageProperties.BucketName -> trimmed
      )
    HadoopStorageKeys.canonicalProperties(merged)
  }

  /** The endpoint of the store [[storeFor]] opens for the same arguments. A
    * snapshot or manifest URI in Milvus's `https://<endpoint>/<bucket>/<key>`
    * form is recognized against this value, so an endpoint that reaches the
    * store only through the session's Hadoop keys is recognized too.
    */
  def storeEndpoint(
      conf: org.apache.hadoop.conf.Configuration,
      bucket: String,
      options: scala.collection.Map[String, String]
  ): String =
    storagePropertiesFor(conf, bucket, options)
      .getOrElse(StorageProperties.Address, "")

  private[connector] def connectorS3BucketOption(
      options: CollectionMap[String, String]
  ): Option[String] = {
    Seq(
      StorageProperties.BucketName,
      MilvusOption.FsBucketName,
      MilvusOption.S3BucketName
    ).view
      .flatMap(key => optionValue(options, key).map(_.trim).filter(_.nonEmpty))
      .headOption
  }

  def snapshotS3BucketForRelativePaths(
      snapshotPath: String,
      options: CollectionMap[String, String]
  ): Option[String] = {
    snapshotBucket(snapshotPath).orElse(connectorS3BucketOption(options))
  }

  private[connector] def parsePositiveLongOption(
      options: CaseInsensitiveStringMap,
      key: String,
      defaultValue: Long
  ): Long =
    OptionParsing.positiveLong(
      candidate => OptionParsing.value(options, candidate),
      key,
      defaultValue
    )

  /** Fixed snapshot JSON size limit.
    */
  private[connector] def snapshotMaxJsonBytes(
      options: CaseInsensitiveStringMap
  ): Long =
    parsePositiveLongOption(
      options,
      MilvusOption.SnapshotMaxJsonBytes,
      SnapshotJson.MaxBytes
    )

  /** Build a Hadoop `Configuration` for reading objects referenced by a
    * snapshot path, applying the connector's `fs.*` options plus any per-bucket
    * S3A configuration. Extracted as a companion method so both the scan
    * planner and table-level schema rehydration share it.
    */
  def buildHadoopConfForOptions(
      rawOptions: CollectionMap[String, String],
      path: String
  ): Configuration = {
    val conf = SparkSession.getActiveSession
      .orElse(SparkSession.getDefaultSession)
      .map(_.sessionState.newHadoopConf())
      .getOrElse(new Configuration())
    val endpoint = effectiveEndpoint(rawOptions)
    val accessKey = optionValue(rawOptions, StorageProperties.AccessKeyId)
    val secretKey =
      optionValue(rawOptions, StorageProperties.AccessKeyValue)
    val useSsl = booleanOption(rawOptions, StorageProperties.UseSSL)
      .map(_.toString)
    val region = optionValue(rawOptions, StorageProperties.Region)
    val useIam =
      booleanOption(rawOptions, StorageProperties.UseIam).getOrElse(false)
    val pathStyle = effectivePathStyleAccess(rawOptions).map(_.toString)
    val declaredCloud = optionValue(rawOptions, StorageProperties.CloudProvider)
      .flatMap(CloudProvider.parse)
    if (declaredCloud.exists(!_.usesS3aHadoopNamespace)) {
      return conf
    }

    def setIfDefined(key: String, value: Option[String]): Unit = {
      value.map(_.trim).filter(_.nonEmpty).foreach(conf.set(key, _))
    }

    // The session's own chain, read before this method changes it: a managed
    // runtime selects an AssumeRole provider for its data role, and fs.use_iam
    // names only the source credential that role is assumed from, so a chain
    // that is only that role is kept. Any other chain gives way to the default
    // chain fs.use_iam asks for.
    val sessionProvider =
      Option(conf.getTrimmed(s3aProviderKey)).filter(_.nonEmpty)
    def assumesRole(prefix: String): Boolean =
      Option(conf.getTrimmed(s"$prefix.aws.credentials.provider"))
        .filter(_.nonEmpty)
        .orElse(sessionProvider)
        .exists(HadoopStorageKeys.onlyAssumedRole)

    def configureS3A(prefix: String): Unit = {
      setIfDefined(s"$prefix.endpoint", endpoint)
      setIfDefined(s"$prefix.connection.ssl.enabled", useSsl)
      setIfDefined(s"$prefix.path.style.access", pathStyle)
      setIfDefined(s"$prefix.endpoint.region", region)
      setIfDefined(s"$prefix.region", region)
      if (useIam) {
        conf.unset(s"$prefix.access.key")
        conf.unset(s"$prefix.secret.key")
        if (!assumesRole(prefix)) {
          conf.set(
            s"$prefix.aws.credentials.provider",
            DefaultAwsCredentialsProvider
          )
        }
      } else {
        setIfDefined(s"$prefix.access.key", accessKey)
        setIfDefined(s"$prefix.secret.key", secretKey)
        if (
          accessKey.exists(_.trim.nonEmpty) && secretKey.exists(_.trim.nonEmpty)
        ) {
          conf.set(
            s"$prefix.aws.credentials.provider",
            SimpleAwsCredentialsProvider
          )
        }
      }
    }

    if (conf.get("fs.s3a.impl") == null) {
      conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    }
    conf.set("fs.s3a.impl.disable.cache", "true")
    configureS3A("fs.s3a")

    snapshotBucketsToConfigure(
      path,
      connectorS3BucketOption(rawOptions).getOrElse("")
    ).foreach(bucket => configureS3A(s"fs.s3a.bucket.$bucket"))
    conf
  }
}
