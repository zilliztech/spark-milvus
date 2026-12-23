# Connector reference

The reader consumes fixed Storage V3 snapshots without service calls; the
[column replacement](column-replacement.md) writes new columns of such a
snapshot back from a DataFrame. Both support the Spark/Scala combinations in
[README](../README.md#requirements-and-compatibility).
This reference describes the current source. The [3.0.1 reference](https://github.com/zilliztech/spark-milvus/blob/v3.0.1/docs/reference.md)
documents the published version.
Follow the [installation guide](../README.md#installing) to select matching
artifacts; CI candidates are not automatically published to Maven Central.

## 1. Reading with DataFrames

Read an existing snapshot without connecting to the Milvus service:

```scala
import com.zilliz.spark.connector.options.MilvusOption

val snapshotOptions = Map(
  MilvusOption.SnapshotPath ->
    "s3a://your-milvus-bucket/files/snapshots/123/metadata/snapshot.json",
  "fs.address" -> "s3.us-west-2.amazonaws.com",
  "fs.bucket_name" -> "your-milvus-bucket",
  "fs.root_path" -> "files",
  "fs.cloud_provider" -> "aws",
  "fs.region" -> "us-west-2",
  "fs.use_ssl" -> "true",
  "fs.use_iam" -> "true"
)

val docs = spark.read.format("milvus")
  .options(snapshotOptions)
  .load()

docs.select("id", "title").show(false)
docs.createOrReplaceTempView("docs")
spark.sql("SELECT id, title FROM docs WHERE category = 1").show(false)
```

Replace the snapshot path, storage values and field names with your input.
Schema and segments come from the snapshot; no Milvus URI, token or Java SDK
is needed. Ordinary `select` and `where` operations work on the result.

The caller retains the snapshot and all referenced data, delete and index files
until every job using them finishes. The reader does not create snapshots,
acquire or renew service pins, select a latest/named/as-of version, or delete
files. This AWS example uses the process credential chain on both driver and
executors. Native libraries must be available as described in
[Native dependency bundle](#native-dependency-bundle).

### 1.1 How it works

Table loading resolves one immutable `Snapshot` for its schema, selected
segments, statistics and scan plan. A scan never requests a newer view.
`inferSchema` resolves schema separately before table loading. Every driver
object store opened to materialize metadata closes on success or failure,
before executor tasks are serialized. Reader factories carry presentation
options; each segment task binds its storage identity.

A valid empty snapshot keeps its schema and returns zero rows. Missing required
identity, timestamp or schema fails planning. Each data segment requires a
pinned V3 manifest and is read in its own Spark partition. On a live read, the
driver sends delete-file descriptors to the executors. The executors apply
segment-local and L0 deletes by
primary key and timestamp. L0 deletes apply within their source channel and
partition, with partition `-1` covering all partitions of that channel.
Milvus may store an L0 segment with `storage_version=0` alongside V3 data.
For a delete-only L0 of this kind, the reader uses the delta logs listed in
the segment Avro record in the snapshot. A physical read skips delete filtering
and returns all stored rows. An unreadable
required file or a segment yielding fewer rows than its declared count fails
the task.

### 1.2 Metrics

Scans and column replacements report operational progress, failures and
confirmed write milestones. See [Operational monitoring](monitoring.md) for
metric definitions, retry semantics and the optional Driver metrics plugin
for Prometheus. Spark 3.5 requires the plugin for driver write milestones;
Spark 4 also reports those milestones in the SQL UI.

Each snapshot scan reports its C/JVM boundary costs on the scan node of the
Spark SQL page: `milvus.jni.calls`, `milvus.jni.nanos`, `milvus.arrow.batches`,
`milvus.arrow.bytes` (Arrow bytes handed over), `milvus.copies`,
`milvus.copied.bytes` (columns copied because a native batch arrived sliced),
and `milvus.arrow.allocated.max` (allocator peak, maximum over tasks).
Segment-data bytes read from object storage are not included: those reads
happen inside milvus-storage.

## 2. `milvus` format parameters

Pass connector options to `.option("key", "value")` or `.options(...)` on the
DataFrame reader or writer. Connector read/write option names are
case-insensitive; use the canonical lowercase spellings for native storage
properties. For a normal read, start with `milvus.snapshot.path` and the
storage settings in [section 2.2](#22-storage-location-and-credentials); the read options in
[section 2.3](#23-data-operation-parameters) are optional.

### 2.1 Fixed snapshot inputs

Use `milvus.snapshot.path` for every nonempty Snapshot. Its file supplies the
schema and data locations, so you do not need to provide schema, collection ID
or partition IDs separately.

| Option | Default | Meaning |
| --- | --- | --- |
| `milvus.snapshot.path` | unset | Fixed snapshot JSON location: a standard object-store URI, bucket-relative key, or local path for a local backend. Schema, partitions, deletes, indexes and segments come from this file. |
| `milvus.snapshot.max.json.bytes` | 67108864 (64 MiB) | Positive maximum size of the snapshot JSON file, in bytes. Increase it only when your snapshot metadata needs a larger limit. |

The following options describe an **empty Snapshot** without a snapshot file.
They are not needed for ordinary reads. When `milvus.snapshot.path` is set,
schema, collection ID and partition metadata are read from that file instead
of these explicit metadata options.

| Option | Default | Meaning |
| --- | --- | --- |
| `milvus.snapshot.mode` | inferred | Inferred as `true` from a nonblank path or manifest list. Set `true` explicitly when supplying only schema metadata. Setting it to `false` rejects a snapshot read; it does not select an online read mode. |
| `milvus.snapshot.manifests` | unset | Only the empty JSON array `[]` is accepted, with schema bytes or schema JSON below. Nonempty lists are rejected: use `milvus.snapshot.path`. Mutually exclusive with `milvus.snapshot.path`. |
| `milvus.snapshot.schema.bytes` | unset | Base64-encoded protobuf `CollectionSchema` bytes for an empty snapshot. Takes precedence over schema JSON when both are supplied. |
| `milvus.snapshot.schema.json` | unset | Raw snapshot JSON containing the collection schema, used when schema bytes are absent. This is not Spark `StructType` JSON. |
| `milvus.snapshot.collection.id` | 0 when absent | Collection ID for the empty snapshot; a supplied value must be a positive Long. |
| `milvus.snapshot.partition.ids` | unset | Comma-separated nonnegative partition IDs declared by the empty snapshot. To filter a snapshot read, use a [predicate on `_partition_id`](#spark-predicate-pushdown). |

A standard object-store URI uses `s3a://`, `s3://`, `gs://` or `oss://` with
the bucket as its authority. A bucket-relative key uses `fs.bucket_name`.
Milvus-produced `https://<endpoint>/<bucket>/<key>` and
`minio://<endpoint>/<bucket>/<key>` snapshot locations are
recognized by an explicit endpoint port or a host matching the configured
endpoint. Their bucket must match the configured input. A local backend
accepts local paths or `file:` URIs and rejects bucket-bearing locations.
Unsupported schemes and cross-bucket references fail during planning.

A manifest entry has a numeric `segmentID` (or `segmentIDLong`) and a `manifest`
string containing JSON with `ver` and `base_path`. This is the V3 manifest
representation named `storagev2_manifest_list` in Milvus snapshot JSON; that
wire name does not mean Storage V2 support. Invalid manifest JSON, empty base
paths and negative versions fail during planning; a bare path does not select
the latest version. Version `0` is Milvus Storage's initial empty state and
requires no manifest file. Positive versions read the exact file named by the
snapshot. An Avro manifest with no records is invalid; one record with empty
fields is valid, including an L0 manifest with no column groups.

The snapshot file supplies segment Avro records for the segment level,
partition, source channel, row count and persisted index metadata. Every V3
manifest mapping must match one Avro record. A delete-only L0 with
`storage_version=0` has its own Avro record and no V3 manifest mapping.
These checks run before segment selection. Use `milvus.snapshot.path` for a
nonempty snapshot so the reader can identify L0 segments and their delete scope.
Each field in the snapshot schema must have a unique physical field ID.
Readers and column replacement validate this even when the caller supplies
a Spark schema. Field names, types and selection must match the fixed input.

For snapshot data, supply `milvus.snapshot.path` and call `.load()` without a
path argument. Spark's `.load(path)` selects the result location only when
`milvus.read.mode=write_result` reads a column-replacement receipt. Use the
canonical `fs.*` keys below for storage location and credentials.

### 2.2 Storage location and credentials

Use the same storage location and identity for metadata and segment reads.
Credentials must be available to both driver and executors. With static keys,
set `spark.redaction.regex=(?i)secret|password|token|access[._]?key` before
starting Spark; preserve any additional rules your environment already uses.
The default Spark pattern does not match the underscore spelling of these keys.

| Canonical property | Default / resolution | Meaning |
| --- | --- | --- |
| `fs.storage_type` | `remote` with a resolved bucket; otherwise inferred `local` | Use `local` for files available at the same path to driver and executors. Local storage does not use a bucket, endpoint or credentials. |
| `fs.address` | Explicit option or Hadoop endpoint; no fallback | Storage endpoint. Required for remote storage after configuration is resolved. |
| `fs.bucket_name` | Snapshot URI or explicit configuration | Bucket bound to the input. Required for a bucket-relative remote key; a bucket that conflicts with the URI fails. |
| `fs.root_path` | `files` | Storage root, including the local filesystem root. It is not automatically prepended to remote Snapshot keys: include the full bucket-relative key in the path. |
| `fs.cloud_provider` | Hadoop translation or native default `aws` | Backend recognized by the bundled native library: `aws`, `gcp`, `aliyun`, `azure`, `tencent`, `huawei` or `volcengine`. Backend-specific credentials may require additional native properties. Column replacement needs conditional creation, which `huawei` does not provide. |
| `fs.region` | Hadoop region or fallback `us-west-2` | Region used by storage requests. Set your actual region explicitly. |
| `fs.use_ssl` | Resolved from explicit option, endpoint scheme or Hadoop SSL configuration | Whether storage requests use TLS. Set explicitly to match your endpoint; resolution details follow below. |
| `fs.use_iam` | `true` for remote storage when no explicit setting, complete static-key pair or role is resolved | Use the native credential chain. Explicit `false` disables that fallback and requires static keys unless a role is selected. |
| `fs.access_key_id`, `fs.access_key_value` | Unset or translated Hadoop keys | Paired long-term static credentials, used only when neither IAM nor a role is selected. On `azure`, `fs.access_key_id` carries the storage account name and remains required even when `fs.use_iam=true`. |
| `fs.role_arn` | Unset or translated Hadoop role | AssumeRole identity. Uses the native chain for source credentials and takes precedence over static keys. |
| `fs.session_name`, `fs.external_id` | Unset | Optional role session name and external ID, where supported by the backend. |
| `fs.use_virtual_host` | Inherited addressing setting or native default `false` | Virtual-host access, the inverse of path-style access. Some cloud backends require virtual-host addressing. |

Set `fs.use_iam=true` to use credentials available in each driver and executor
process, such as an AWS role or AWS environment variables. For explicit
long-term keys, replace it with `fs.use_iam=false` and provide both
`fs.access_key_id` and `fs.access_key_value`. There is no `fs.session_token`
option; use the native credential chain for temporary AWS credentials.

On `aws`, the native credential chain reads the `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` environment variables, then a web identity token such
as IRSA provides, and the EC2 instance profile only when the process
environment sets `AWS_EC2_METADATA_ENABLE=true`. It does not use ECS task
roles, EKS Pod Identity, keys stored in shared credential or configuration
profiles, credential processes or SSO. When none of its sources yields
credentials, requests are sent unsigned and a bucket that requires
authentication refuses them. To use an instance profile, for example on EMR,
set the variable for the
driver and for every executor: `spark.executorEnv.AWS_EC2_METADATA_ENABLE=true`
for executors, and for the driver the environment that launches it in client
mode, `spark.yarn.appMasterEnv.AWS_EC2_METADATA_ENABLE=true` on YARN in cluster
mode, or `spark.kubernetes.driverEnv.AWS_EC2_METADATA_ENABLE=true` on
Kubernetes. Other identities need IRSA, `fs.role_arn` or static keys.

`fs.s3.use_crt` defaults to `true` in the bundled native library: S3-compatible
backends other than `gcp` stream every upload, including small files, as a
multipart upload. With `false`, an upload smaller than
`fs.multi_part_upload_size` (10 MiB by default) is sent as one request. Column
replacement records are always sent as one request.

Additional native `fs.*` properties, such as `fs.ssl_ca_cert`, and
`extfs.<name>.*` groups pass to milvus-storage for validation and interpretation.
Supported properties depend on the bundled native version and backend. Each
external group needs its own location and credential settings; IAM fallback
is not added to those groups. They do not enable cross-bucket references within
one Snapshot. Storage options are per input; reading one input does not change
the session's shared Hadoop configuration.

#### Existing Hadoop configuration and aliases

Prefer the canonical names above in new applications. For the bucket, legacy
aliases `fs.bucketName` and `s3.bucketName` are accepted after `fs.bucket_name`,
in that order.

For S3-compatible endpoints, `fs.address` is the canonical endpoint option;
DataFrame options `fs.s3a.endpoint` and `s3.endpoint` are aliases, in that
priority order. Existing Spark/Hadoop `fs.s3a.*` / `fs.oss.*` configuration is
also translated, per bucket first: the endpoint, region, role and static keys,
`connection.ssl.enabled` (`connection.secure.enabled` for OSS) to `fs.use_ssl`
(true when unset, as in Hadoop, unless the endpoint carries its own `http://` or
`https://`), and an explicitly set `path.style.access`. The effective
credential provider chain decides what is used, in order, as it does in Hadoop:
a bucket whose provider is `SimpleAWSCredentialsProvider` uses its keys and not a
globally configured role, and a chain that starts with static keys that are set
uses them. The native layer takes one identity per bucket, so a chain it cannot
take the same way fails and asks for `fs.*` options: a role mixed with another
source, an environment provider ahead of static keys that are set, a role whose
AssumeRole call Hadoop signs with static keys (`fs.s3a.assumed.role.credentials.provider`
naming `SimpleAWSCredentialsProvider`, its default), a provider class the
connector does not know, or a list in `fs.oss.credentials.provider`. With no
provider configured, a role together with static keys fails the same way.
Static keys (`fs.access_key_id` with `fs.access_key_value`) or `fs.role_arn`
given as options decide the identity, and the Hadoop chain is then not judged;
`fs.use_iam=true` preserves a single assumed-role provider or the AWS SDK v2
web identity token file provider. Other chains use the default provider. The
OSS and COS role adapters can also explicitly select direct web identity with
`fs.oss.web.identity.enabled=true` or `fs.s3a.web.identity.enabled=true`,
respectively. The provider must support this mode. A bucket with its own role
ARN still uses that role. A blank role, or an external ID or policy without a role, fails
instead of selecting the workload's credentials. The OSS keys of a session reading
an S3 bucket, and the S3A keys of one reading an OSS bucket, are skipped when
they supply no endpoint, role or key. Static keys that equal the driver's
`AWS_*` variables may sign an AssumeRole call, because the native default chain
reads the same variables. An explicit `fs.*` option always wins over the
translated value.
A temporary credential (keys plus `fs.s3a.session.token` or `fs.oss.securityToken`)
cannot be translated, because the native storage layer takes no session token.
When the three values are the driver's `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`, which Spark copies into those
keys, the keys are left out and the native default chain reads the same
variables. Any other temporary credential is rejected; set `fs.use_iam=true` or
pass long-term keys as `fs.access_key_id` and `fs.access_key_value`.
The endpoint that results is also the one Milvus-produced
`https://<endpoint>/<bucket>/<key>` and `minio://<endpoint>/<bucket>/<key>`
locations are recognized against, including
an endpoint that only the Hadoop configuration supplies.
Milvus metadata may spell an object as
`s3://endpoint:port/bucket/key`. The connector recognizes that form only while
decoding Milvus-produced metadata (an explicit authority port, or an authority
host equal to the configured endpoint host), and normalizes it to the same `(bucket,
key)` as `s3a://bucket/key`. A user-supplied standard S3 URI always treats its
authority as the bucket. Path-style access is taken from
`fs.s3a.path.style.access`, then `s3.pathStyleAccess`, then the inverse of
`fs.use_virtual_host`; each setting is strictly boolean.
Snapshot JSON, Avro, V3 manifests, data files, and delete files
must all normalize to the snapshot's one bucket; a cross-bucket reference
fails during planning.

### 2.3 Data Operation Parameters

By default, a scan reads all live rows and collection fields in the fixed
snapshot and converts vectors to Spark types. Snapshot scans deliver Arrow
columnar batches to Spark in both live and physical mode. Spark converts a
batch to rows when a downstream operation requires them.

#### Selecting rows and columns

Select collection fields by name, for example `docs.select("id", "title")`.
To read the stored Milvus `RowID` (system field ID `0`) when the collection
schema omits it, include `RowID BIGINT` in the reader's explicit schema.
Filter Milvus partitions with `docs.where("_partition_id IN (10, 11)")`
or individual segments with `docs.where("_segment_id IN (100, 101)")`.
An ID absent from the snapshot matches no rows.

##### Hidden metadata columns

The default schema and `SELECT *` omit hidden columns. Reference one by name
in `select` or `where`. The first four columns below are available on both
live and physical reads.

| Column | Spark type | Value |
| --- | --- | --- |
| `_partition_id` | `LongType`, non-null | Milvus partition ID of the row's data segment. Equality and `IN` conditions can prune partitions before segment reads are planned. |
| `_segment_id` | `LongType`, non-null | ID of the data segment containing the row. Equality and `IN` conditions can prune individual segment reads. |
| `_row_offset` | `LongType`, non-null | Zero-based physical row position within the segment. Filtering deleted rows can leave gaps. |
| `_timestamp` | `LongType`, snapshot nullability | Stored Milvus system timestamp (field ID `1`). |
| `_milvus_row_id` | Non-null struct of three non-null `LongType` fields: `snapshot_id`, `segment_id`, `row_offset` | Row identity for column replacement on a physical read. Requesting this column fails during scan planning if the snapshot lacks a positive `snapshot_info.id`. Carry it unchanged through to the write. |

For example, `docs.select("*", "_segment_id", "_row_offset")` adds the physical
location to every returned row. A visible collection field with the same name
takes precedence. To access the hidden column in that case, supply a read
schema containing only the collection fields you need, omitting the namesake.

For SQL through a temporary view, project the hidden columns into the view
before registering it. The same example works in Scala and PySpark.

```python
docs.select(
    "id", "_partition_id", "_segment_id", "_row_offset", "_timestamp"
).createOrReplaceTempView("located_docs")
spark.sql("""
    SELECT id, _segment_id, _row_offset, _timestamp
    FROM located_docs
    WHERE _partition_id IN (10, 11)
""").show()
```

For a [column replacement](column-replacement.md#example), select the row
identity directly from a physical read, for example:

```python
source = (spark.read.format("milvus").options(**snapshot_options)
          .option("milvus.read.mode", "physical").load())
prepared = source.select("_milvus_row_id", "score")
```

#### Read modes and output

| Option | Default | Meaning |
| --- | --- | --- |
| `milvus.read.mode` | unset (live rows) | Leave unset for live rows only. Set `physical` to read all stored rows, including rows marked deleted, as required for [column replacement](column-replacement.md). Set `write_result` to read a receipt with `.load(resultPath)`. Values are case-insensitive. A blank value behaves as unset. |
| `milvus.read.vector.raw` | `false` | `false` converts vectors to Spark arrays or maps as listed under [Supported data types](#supported-data-types). `true` returns stored vector bytes as `BinaryType`, for applications that decode them themselves or pass them to a native library. Binary vectors remain `BinaryType` in either mode. |

`write_result` reads the fixed receipt schema. Supply the result path and
storage options for the receipt.

#### Batch size and memory

| Option | Default | Meaning |
| --- | --- | --- |
| `milvus.read.batch.max.rows` | 8192 | Positive Int: maximum rows requested for one native record batch. Passed to milvus-storage as `reader.record_batch_max_rows`. |
| `milvus.read.batch.max.bytes` | 33554432 (32 MiB) | Positive Long: target byte limit for one native record batch. Maximum 4294967296 (4 GiB). Passed as `reader.record_batch_max_size`; this is not a limit on total task memory. |
| `milvus.read.arrow.max.bytes` | 9223372036854775807 (`Long.MaxValue`) | Positive Long: hard limit of one read task's Arrow child allocator. Covers imported/read Arrow buffers, but not milvus-storage's separate native memory pool or other Spark memory. |

Boolean read options (`milvus.snapshot.mode`, `milvus.read.vector.raw`)
accept only `true` or `false`,
case-insensitively. Positive integer/long options reject blanks, zero, negative,
non-decimal and overflowing values, reporting the key and supplied value. Use
decimal byte counts such as `33554432`, not size strings such as `32m`.

#### Spark predicate pushdown

The scan planner accepts top-level `=` and `IN` predicates on the hidden
`_partition_id` and `_segment_id` columns. For example,
`_partition_id = 10 AND _segment_id IN (100, 101)` plans reads only for
segments 100 and 101 that belong to partition 10, retaining their applicable
delete records.

Spark evaluates range comparisons on the hidden IDs, and conditions on them
that still contain `OR` or `NOT` after optimization. Conditions on the hidden
`_timestamp` column support the same pushdown as other stored `LongType` fields.

Spark SQL and DataFrame `where` conditions use DataSource V2 predicate
pushdown. Bool fields support equality, inequality, null-safe equality (`<=>`),
`IN`, and null checks. Numeric fields support all six comparisons, `<=>`, `IN`, and null
checks. String, VarChar, and Text fields additionally support prefix and suffix
conditions. These operators preserve Spark SQL three-valued NULL semantics.

Each predicate tree is pushed only when the connector supports the whole tree.
Spark evaluates unsupported operators, casts, nested references and filters on
JSON, Array, Geometry and vector fields. It also evaluates filters on
`_row_offset`, `_milvus_row_id` and its struct fields.
Fields used only in predicates can be omitted from the result. The DataSource
V1 Filter API is not supported.

Spark predicates are the only filter on field values. Setting the removed
`milvus.filter` option fails planning instead of returning unfiltered rows;
write the condition with `where`, for example
`.where("category = 1 AND rating >= 2.0")`.

### 2.4 Column replacement and receipts

The writer replaces the fields selected in the input DataFrame. It requires
`milvus.write.operation=replace_columns`, the original `milvus.snapshot.path`,
storage settings, and `.mode("append").save(resultPath)`. Use a fresh result
path for each write. The [write option table](column-replacement.md#write-options)
lists all accepted settings and the read options that the writer rejects.

To read the receipt, set `milvus.read.mode=write_result` and call
`.load(resultPath)` with storage options for that address. No Snapshot file is
required for this read. See [Receipt](column-replacement.md#receipt)
for its fixed schema and configuration.

## Output schema

The output schema for `milvus` format depends on the Milvus collection schema and includes:

- Collection fields selected by Spark projection. Each field
  keeps the snapshot's name, field ID, Milvus data type, nullability, key flags,
  and vector dimension in its Spark metadata.
- `$meta` when the collection schema records its authoritative field ID as one
  JSON field marked dynamic. If dynamic fields are enabled but that definition
  is missing or inconsistent, planning fails; the connector never guesses the
  physical field ID.
- Any [hidden metadata columns](#hidden-metadata-columns) you explicitly
  select, in the order of your projection.

## Supported data types

### Scalar types

- Bool (`BooleanType`)
- Int8, Int16, Int32, Int64 (`ByteType`, `ShortType`, `IntegerType`, `LongType`)
- Float, Double (`FloatType`, `DoubleType`)
- String, VarChar, Text, JSON (`StringType`)

### Vector types

| Milvus type | Default Spark SQL type | With `milvus.read.vector.raw=true` |
| --- | --- | --- |
| FloatVector, Float16Vector, BFloat16Vector | `array<float>` | `binary` |
| Int8Vector | `array<smallint>` | `binary` |
| SparseFloatVector | `map<bigint,float>` | `binary` |
| BinaryVector | `binary` | `binary` |

### Complex types

- Array of Bool, Int8, Int16, Int32, Int64, Float, Double, String, or VarChar
- Struct arrays (`array<struct<...>>`) with scalar, scalar array and dense
  vector members. The [vector type mappings](#vector-types) and
  `milvus.read.vector.raw` also apply to dense vector members.

Standalone `ArrayOfVector`, Geometry, Timestamptz and unknown future Milvus
types remain unsupported. Schema resolution or value conversion reports the
unsupported type.

### Struct array queries

The examples use a temporary view registered with
`rows.createOrReplaceTempView("milvus_collection")`. The snapshot has a
primary key `f100` and an `items` array. Each item includes an integer
`score`, a `tags` array of long integers and a float vector `float0`.

The connector reads struct arrays automatically in both live and physical
mode. The [read mode](#read-modes-and-output) controls row visibility.
Inferred schemas now include supported struct arrays in `SELECT *`.
Select columns explicitly if downstream code expects a fixed schema.

Select the whole array or project a member across all its elements. Both
queries preserve one output row per input row. A null parent yields null
scores and an empty parent yields an empty scores array.

```sql
SELECT f100, items FROM milvus_collection ORDER BY f100;

SELECT f100, items.score AS scores
FROM milvus_collection ORDER BY f100;
```

Array indices start at zero. In this example row 40 has an item with at
least one tag and a vector. With ANSI mode enabled, an out-of-bounds
index can raise an error.

```sql
SELECT items[0].score, items[0].tags[0], items[0].float0[0]
FROM milvus_collection WHERE f100 = 40;
```

Use `get` to return null for a missing element. This query keeps rows whose
first item has score 1. Spark evaluates the nested filter. The scan retains
both `score` and `tags` and can skip unrequested members such as `float0`
when Spark supplies a pruned schema.

```sql
SELECT f100, get(items, 0).tags
FROM milvus_collection WHERE get(items, 0).score = 1 ORDER BY f100;
```

Use `explode` for one row per item. Null and empty arrays produce no rows.
With raw vector mode enabled, `item.float0` returns binary data. Decode the
bytes before indexing individual vector elements.

```sql
SELECT f100, item.score, item.tags, item.float0
FROM milvus_collection
LATERAL VIEW explode(items) t AS item
ORDER BY f100, item.score;
```

Use `OUTER` to keep parents with null or empty arrays. The following query
selects just those parents. Their item fields are null.

```sql
SELECT f100, item.score
FROM milvus_collection
LATERAL VIEW OUTER explode(items) t AS item
WHERE item IS NULL ORDER BY f100;
```

## Native dependency bundle

Use one matching Storage platform bundle on both driver and executor classpaths.
Native manifest format 2 lives under `native/milvus/2/<platform>/`; each binding
publishes its component requirement under `META-INF/milvus-native/requirements/`.
A missing component, mismatched source revision or corrupt library fails loading.
The JVM implementation JAR contains no Milvus native libraries; Maven entry
artifacts bring the matching platform JARs through their dependencies. See
[release artifacts](release-artifacts.md) for Maven coordinates and
[contributing](contributing.md) for native build checks.
