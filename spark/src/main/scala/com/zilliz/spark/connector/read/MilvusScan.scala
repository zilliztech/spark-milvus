package com.zilliz.spark.connector.read

import java.util.OptionalLong
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.spark.internal.Logging
import org.apache.spark.sql.connector.expressions.{Expressions, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.metric.{CustomMetric, CustomTaskMetric}
import org.apache.spark.sql.connector.read.{
  Batch,
  InputPartition,
  PartitionReaderFactory,
  Scan,
  Statistics,
  SupportsReportStatistics,
  SupportsRuntimeV2Filtering
}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import com.zilliz.milvus.storage.credential.StorageProperties
import com.zilliz.milvus.storage.expr.PredicateExpr
import com.zilliz.milvus.storage.io.ObjectStore
import com.zilliz.milvus.storage.manifest.ManifestColumns
import com.zilliz.milvus.storage.read.plan.{DeleteFileListing, ReadPlan}
import com.zilliz.milvus.storage.schema.FieldMetadata
import com.zilliz.milvus.storage.snapshot.Snapshot
import com.zilliz.milvus.storage.stats.{PrimaryKeyBloomPruner, PrimaryKeyFilter}
import com.zilliz.spark.connector.expr.SparkPredicateTranslator
import com.zilliz.spark.connector.metrics.{
  OperationalMetrics,
  ReadOperationalMetrics,
  ScanMetrics
}
import com.zilliz.spark.connector.options.{MilvusOption, StorageOptions}
import io.milvus.grpc.schema.{DataType => MilvusDataType}

/** One read of one [[Snapshot]]: the table resolved it once, this plans one
  * partition per data segment and builds the reader factory from it. Driver
  * storage is opened only for manifest metadata, delete-file listings and
  * primary-key Bloom statistics.
  */
class MilvusScan(
    schema: StructType,
    private[connector] val options: CaseInsensitiveStringMap,
    private[connector] val snapshot: Snapshot,
    private[connector] val pushedExpression: Option[PredicateExpr] = None,
    private[read] val pushedLimit: Option[Int] = None,
    private[read] val planningSchema: StructType = null,
    private[read] val neededFieldIds: Seq[Long] = Seq.empty
) extends SegmentScan
    with SupportsReportStatistics
    with SupportsRuntimeV2Filtering
    with Logging {
  private val milvusOption = MilvusOption(options)
  private val physicalRead = MilvusOption.isPhysicalRead(options)
  private val rawVectors = MilvusOption.readVectorRaw(options)
  private[read] val projection = NestedProjection(
    snapshot.schema,
    schema,
    rawVectors
  )
  override def collectionSchema = snapshot.schema
  override def segmentOptions: Map[String, String] = milvusOption.options.toMap
  override def segmentPredicate: Option[PredicateExpr] = pushedExpression
  override def segments =
    snapshot.dataSegments.map(segment => segment.id -> segment.indexes)
  override def segmentPartitions(): Seq[MilvusInputPartition] =
    planInputPartitions().toSeq.map(_.asInstanceOf[MilvusInputPartition])

  /** Column layouts requested on the builder, keyed by data segment for this
    * pinned scan. Physical reads and scans without a request return no layout.
    */
  def listedManifestColumns: Map[Long, ManifestColumns] = synchronized {
    planInputPartitions()
    cachedColumns
  }

  private val predicateSchema =
    Option(planningSchema).getOrElse(projection.output)
  private val runtimePrimaryKey =
    snapshot.primaryKeyField.filter(field =>
      field.dataType == MilvusDataType.Int64 ||
        field.dataType == MilvusDataType.VarChar
    )
  private val pushedPrimaryKeyFilter =
    for {
      primaryKey <- runtimePrimaryKey
      expression <- pushedExpression
      filter <- PrimaryKeyFilter.fromPredicate(expression, primaryKey)
    } yield filter

  @transient private var runtimePrimaryKeyFilter: Option[PrimaryKeyFilter] =
    None
  private var columnBytesLimit: Option[Long] = None
  @transient private var cachedColumns: Map[Long, ManifestColumns] = Map.empty

  private[read] def retainManifestColumns(maxBytes: Long): Unit = {
    require(
      cachedDeleteListing == null,
      "Column inspection must be requested before planning"
    )
    columnBytesLimit = Some(maxBytes)
  }

  @transient private var cachedDeleteListing: DeleteFileListing = null
  @transient private var cachedBloomPruner: PrimaryKeyBloomPruner = null
  @transient private var plannedPartitions: Array[InputPartition] = null

  /** Row count is the sum over planned partitions; the byte size is that count
    * times an estimated row width. Both come from the plan already built, so
    * this opens nothing. Spark uses them to pick a join strategy, which is what
    * makes a broadcast join possible for a small collection.
    */
  override def estimateStatistics(): Statistics =
    MilvusScan.statisticsFor(planInputPartitions(), readSchema())

  override def readSchema(): StructType = projection.output

  override def toBatch: Batch = this

  override def supportedCustomMetrics(): Array[CustomMetric] =
    ScanMetrics.supported

  override def reportDriverMetrics(): Array[CustomTaskMetric] =
    ReadOperationalMetrics.planned(planInputPartitions().length.toLong)

  override def columnarSupportMode(): Scan.ColumnarSupportMode =
    Scan.ColumnarSupportMode.SUPPORTED

  /** The primary key, when the scan reads it. Spark resolves these references
    * against the scan output, and Spark 4.2 does so whenever it plans the scan
    * (SPARK-56467), so a key pruned out of `readSchema()` cannot be offered. A
    * join on the key keeps it in the output.
    */
  override def filterAttributes(): Array[NamedReference] =
    runtimePrimaryKey
      .filter(field => readSchema().fieldNames.contains(field.name))
      .map(field => Array(Expressions.column(field.name)))
      .getOrElse(Array.empty[NamedReference])

  /** Spark can call this more than once as more join-side values become
    * available. Each accepted finite primary-key set narrows the prior set;
    * unsupported shapes leave the current plan unchanged.
    */
  override def filter(predicates: Array[Predicate]): Unit = {
    if (runtimePrimaryKey.isEmpty || predicates == null) return
    val primaryKey = runtimePrimaryKey.get
    val incoming = predicates.iterator
      .flatMap(predicate =>
        SparkPredicateTranslator
          .translate(predicate, predicateSchema)
          .flatMap(translated =>
            PrimaryKeyFilter.fromPredicate(translated.expr, primaryKey)
          )
      )
      .reduceLeftOption(_.intersect(_))
    incoming.foreach { accepted =>
      synchronized {
        val next = runtimePrimaryKeyFilter
          .map(_.intersect(accepted))
          .orElse(Some(accepted))
        if (next != runtimePrimaryKeyFilter) {
          runtimePrimaryKeyFilter = next
          plannedPartitions = null
        }
      }
    }
  }

  private[read] def currentPrimaryKeyFilter: Option[PrimaryKeyFilter] =
    effectivePrimaryKeyFilter

  private def effectivePrimaryKeyFilter: Option[PrimaryKeyFilter] =
    (pushedPrimaryKeyFilter, runtimePrimaryKeyFilter) match {
      case (Some(pushed), Some(runtime)) => Some(pushed.intersect(runtime))
      case (some @ Some(_), None)        => some
      case (None, some @ Some(_))        => some
      case _                             => None
    }

  /** Every plan uses one fixed snapshot. Runtime filters may replace the
    * partition array, while delete listing and Bloom inputs remain cached.
    */
  override def planInputPartitions(): Array[InputPartition] = synchronized {
    if (plannedPartitions == null) plannedPartitions = plan()
    plannedPartitions
  }

  private def bucket: Option[String] =
    Option(snapshot.bucket).map(_.trim).filter(_.nonEmpty)

  private[read] def openPlanningStore(): ObjectStore =
    StorageOptions.storeFor(
      hadoopConf,
      bucket.getOrElse(""),
      milvusOption.options
    )

  /** Hadoop configuration for objects under `path`, from the connector's `fs.*`
    * options plus per-bucket S3A settings.
    */
  private[read] def hadoopConfFor(path: String): Configuration =
    StorageOptions.buildHadoopConfForOptions(milvusOption.options, path)

  /** Per-bucket Hadoop settings are keyed by the location being read. */
  private def hadoopConf = hadoopConfFor("")

  private def errorContext: String = s"snapshot ${snapshot.name}"

  private def plan(): Array[InputPartition] = {
    logInfo(
      s"Planning ${snapshot.segments.size} segment(s) of ${snapshot.name} from ${snapshot.origin}"
    )
    // Live scans list applicable delete files on the driver. Physical scans
    // only need the data segments' fixed manifest versions.
    def listDeletes(
        store: ObjectStore,
        endpoint: String = ""
    ): DeleteFileListing = {
      val columns = columnBytesLimit.map(new ManifestColumns.Collector(_))
      val listing = DeleteFileListing
        .of(
          snapshot,
          applyDeletes = !physicalRead,
          bucket.getOrElse(""),
          store,
          endpoint,
          columns
        )
        .fold(
          e =>
            throw new IllegalStateException(
              s"cannot list the delete files of $errorContext: ${e.getMessage}",
              e
            ),
          identity
        )
      cachedColumns = columns.fold(Map.empty[Long, ManifestColumns])(_.result())
      listing
    }
    val primaryKeyFilter = effectivePrimaryKeyFilter
    val needsBloomStore =
      primaryKeyFilter.exists(_.values.nonEmpty) && cachedBloomPruner == null
    val needsDeleteStore =
      cachedDeleteListing == null &&
        DeleteFileListing.requiresStore(snapshot, applyDeletes = !physicalRead)

    // Validate metadata that needs no storage before optional Bloom loading.
    // There are no delete paths to normalize in this case, so resolving an
    // endpoint must not move optional initialization outside its failure policy.
    if (cachedDeleteListing == null && !needsDeleteStore) {
      cachedDeleteListing = listDeletes(null)
    }

    def loadBloom(store: ObjectStore, endpoint: String): Unit =
      if (needsBloomStore) {
        cachedBloomPruner = PrimaryKeyBloomPruner.load(
          snapshot,
          runtimePrimaryKey.get,
          Option(cachedDeleteListing)
            .map(_.v3ReadVersions)
            .getOrElse(Map.empty),
          bucket.getOrElse(""),
          endpoint,
          store
        )
      }

    if (needsDeleteStore || needsBloomStore) {
      try {
        val endpoint = StorageOptions.storeEndpoint(
          hadoopConf,
          bucket.getOrElse(""),
          milvusOption.options
        )
        StorageOptions.withStore(
          openPlanningStore()
        ) { store =>
          if (needsDeleteStore)
            cachedDeleteListing = listDeletes(store, endpoint)
          loadBloom(store, endpoint)
        }
      } catch {
        case NonFatal(e) if !needsDeleteStore && needsBloomStore =>
          logWarning(
            s"Retaining all segments of $errorContext because its primary-key " +
              s"Bloom statistics cannot be loaded: ${e.getMessage}"
          )
          cachedBloomPruner = PrimaryKeyBloomPruner.unavailable(
            snapshot.dataSegments.map(_.id).toSet,
            runtimePrimaryKey.get
          )
      }
    }

    val plannedSnapshot = primaryKeyFilter match {
      case Some(filter) if filter.values.isEmpty =>
        snapshot.retainDataSegments(Set.empty)
      case Some(filter) =>
        snapshot.retainDataSegments(
          cachedBloomPruner.retainedSegmentIds(filter)
        )
      case None => snapshot
    }
    inputPartitions(plannedSnapshot, cachedDeleteListing)
  }

  /** The plan, `core.read.plan.ReadPlan.of`, wrapped into Spark input
    * partitions.
    */
  private[read] def inputPartitions(
      snapshot: Snapshot,
      deletes: DeleteFileListing = DeleteFileListing.empty
  ): Array[InputPartition] = {
    // Every path in the snapshot is a key of `snapshot.bucket`, so that is the
    // bucket the native reader is rooted at, whatever the raw options say (a
    // snapshot source derives it from its fixed location).
    val canonicalOptions = milvusOption.options ++
      bucket.map(StorageProperties.BucketName -> _)
    val planProperties = StorageOptions.storagePropertiesFor(
      hadoopConf,
      bucket.getOrElse(""),
      canonicalOptions
    )
    // Parsed once for the whole plan rather than per partition: a bad storage
    // configuration should fail planning, not every task.
    val plan = ReadPlan.of(
      snapshot,
      properties = _ => planProperties,
      applyDeletes = !physicalRead,
      deletes = deletes,
      neededFieldIds = neededFieldIds,
      limits = milvusOption.readLimits
    )
    plan.specs.map(task => MilvusInputPartition(task): InputPartition).toArray
  }

  override def createReaderFactory(): PartitionReaderFactory = {
    // A Scan can be reused by another SQL execution. Capture its operation at
    // execution preparation, rather than serializing a token from planning.
    val operation = OperationalMetrics.begin("read")
    try {
      OperationalMetrics.phase(operation, "planning")
      OperationalMetrics.set(
        operation,
        ReadOperationalMetrics.PlannedSegments,
        planInputPartitions().length.toLong
      )
      OperationalMetrics.phase(operation, "reading")
      new MilvusPartitionReaderFactory(
        readSchema(),
        rawVectors,
        pushedExpression,
        pushedLimit,
        snapshotId =
          if (physicalRead) snapshot.id.getOrElse(0L)
          else 0L,
        operationToken = Some(operation),
        scanSchemaBytes = projection.schemaBytes
      )
    } catch {
      case failure: Throwable =>
        OperationalMetrics.failure(operation, "planning", "other")
        OperationalMetrics.finish(operation, "failed")
        throw failure
    }
  }
}

object MilvusScan extends Logging {

  /** Table statistics from a plan. Pure, so it is testable without storage.
    *
    * `numRows` is known only when every partition knows its own count; one
    * unknown makes the total unknown rather than an undercount Spark would
    * trust. `sizeInBytes` is rows times [[estimatedRowWidth]].
    */
  private[read] def statisticsFor(
      partitions: Array[InputPartition],
      schema: StructType
  ): Statistics = {
    val specs = partitions.collect { case p: MilvusInputPartition => p.task }
    val rows =
      ReadPlan(specs.toSeq).totalRows
    val width = estimatedRowWidth(schema)
    new Statistics {
      override def numRows(): OptionalLong =
        rows.fold(OptionalLong.empty())(OptionalLong.of)
      override def sizeInBytes(): OptionalLong =
        rows.fold(OptionalLong.empty())(r => OptionalLong.of(r * width))
    }
  }

  /** Bytes per row of `schema`, as stored.
    *
    * A vector field is presented as an array but stored as a fixed-width blob,
    * so its width is dimension times element width from the field metadata;
    * Spark's own `defaultSize` for an array assumes one element and would put a
    * 768-dimensional column at 4 bytes. Everything else takes `defaultSize`.
    */
  private[read] def estimatedRowWidth(schema: StructType): Long =
    schema.fields.map { field =>
      val md = field.metadata
      if (md.contains(FieldMetadata.MilvusVectorDimensionMetadataKey)) {
        val dim = md.getLong(FieldMetadata.MilvusVectorDimensionMetadataKey)
        val kind =
          if (md.contains(FieldMetadata.MilvusDataTypeMetadataKey)) {
            val value = md.getLong(FieldMetadata.MilvusDataTypeMetadataKey)
            if (value >= Int.MinValue && value <= Int.MaxValue)
              Some(MilvusDataType.fromValue(value.toInt))
            else None
          } else None
        kind match {
          case Some(MilvusDataType.FloatVector) => dim * 4
          case Some(MilvusDataType.Float16Vector) |
              Some(MilvusDataType.BFloat16Vector) =>
            dim * 2
          case Some(MilvusDataType.Int8Vector)   => dim
          case Some(MilvusDataType.BinaryVector) => (dim + 7) / 8
          case _                                 => dim * 4
        }
      } else field.dataType.defaultSize.toLong
    }.sum
}
