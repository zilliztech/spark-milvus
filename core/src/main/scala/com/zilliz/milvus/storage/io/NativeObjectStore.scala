package com.zilliz.milvus.storage.io

import java.nio.file.Paths

import com.zilliz.milvus.jni.storage.NativeStorageLibrary
import com.zilliz.milvus.storage.credential.StorageProperties
import io.milvus.storage.{MilvusStorageFileSystem, MilvusStorageProperties}

/** [[ObjectStore]] over milvus-storage's C filesystem.
  *
  * The handle is a pointer inside this process: never serialize it, and close
  * the store when the task ends.
  */
final class NativeObjectStore private (
    filesystem: MilvusStorageFileSystem,
    properties: MilvusStorageProperties,
    rootPath: String,
    private[io] val local: Boolean
) extends ObjectStore {

  private var closed = false

  /** A key is relative to the bucket, so it carries `fs.root_path`. The C layer
    * roots a remote backend at the bucket and a local one at `fs.root_path`,
    * one level deeper, so on the local backend that segment is taken off on the
    * way down and put back on the way up. Callers keep one convention whichever
    * backend answers.
    */
  private def down(key: String): String =
    NativeObjectStore.belowRoot(rootPath, key)

  private def up(key: String): String =
    if (rootPath.isEmpty || rootPath == "/" || key.startsWith(rootPath)) key
    else if (key.isEmpty) rootPath
    else rootPath + "/" + key

  /** Resolve a reference supplied by metadata under the local storage mount,
    * accounting for symbolic links before opening it on this executor.
    */
  private[storage] def checkLocalReadRoot(key: String, scope: String): Unit =
    if (local) {
      val root = Paths.get(rootPath).toAbsolutePath.normalize()
      val file = root.resolve(down(key)).toFile.getCanonicalFile.toPath
      val mounted = root.toFile.getCanonicalFile.toPath
      val scoped = root.resolve(down(scope)).toFile.getCanonicalFile.toPath
      require(
        scoped.startsWith(mounted) && file != scoped && file.startsWith(scoped),
        s"object key is outside the local storage root: $key"
      )
    }

  override def readAll(key: String): Array[Byte] =
    active.readFileAll(down(key))

  override def size(key: String): Long = active.fileSize(down(key))

  override def list(key: String, recursive: Boolean): Seq[FileInfo] =
    active
      .list(down(key), recursive)
      .toSeq
      .map(e => FileInfo(up(e.path), e.isDirectory, e.size, e.modifiedNanos))

  override def exists(key: String): Boolean = active.exists(down(key))

  override def readAt(
      key: String,
      offset: Long,
      length: Long,
      fileSize: Long
  ): Array[Byte] = {
    val reader = active.openReader(down(key), fileSize)
    try reader.readAt(offset, length)
    finally reader.close()
  }

  /** Runs a low-level operation with this session and its normalized key. The
    * callback borrows the filesystem: it must not close or retain it. Adapters
    * share the store's identity, path rules and lifetime through this boundary;
    * they must not open another backend or resolve credentials.
    */
  def withFileSystem[A](key: String)(
      operation: (MilvusStorageFileSystem, String) => A
  ): A = operation(active, down(key))

  override def close(): Unit = synchronized {
    if (!closed) {
      closed = true
      try filesystem.close()
      finally properties.free()
    }
  }

  private def active: MilvusStorageFileSystem = {
    if (closed) {
      throw new IllegalStateException("object store is closed")
    }
    filesystem
  }
}

object NativeObjectStore {

  /** The key to pass directly to a native storage operation on this backend. */
  private[zilliz] def filesystemKey(
      properties: Map[String, String],
      key: String
  ): String = belowRoot(localRootPath(properties), key)

  /** The filesystem path that `key` names when `properties` describe local
    * storage, by the rule every store operation applies: a key that carries
    * `fs.root_path` and one written below it name the same path. Object storage
    * has no filesystem path.
    */
  def localPath(
      properties: Map[String, String],
      key: String
  ): Option[String] =
    if (!isLocal(properties)) None
    else
      Some(
        Paths
          .get(
            properties
              .get(StorageProperties.RootPath)
              .map(_.trim)
              .getOrElse(""),
            filesystemKey(properties, key)
          )
          .toString
      )

  private def isLocal(properties: Map[String, String]): Boolean =
    properties
      .get(StorageProperties.StorageType)
      .map(_.trim)
      .contains(StorageProperties.StorageTypeLocal)

  /** What the local backend roots at, and what a key built from `fs.root_path`
    * therefore repeats; empty for every backend the C layer roots at the
    * bucket.
    */
  private def localRootPath(properties: Map[String, String]): String =
    if (isLocal(properties))
      properties
        .get(StorageProperties.RootPath)
        .map(_.trim)
        .map {
          case "/"  => "/"
          case root => root.stripSuffix("/")
        }
        .getOrElse("")
    else ""

  /** The key the C filesystem takes for `key` when it is rooted at `rootPath`:
    * only a whole leading root segment is taken off.
    */
  private def belowRoot(rootPath: String, key: String): String =
    if (rootPath == "/") key.stripPrefix("/")
    else if (rootPath.isEmpty) key
    else if (key == rootPath) ""
    else if (key.startsWith(rootPath + "/")) key.substring(rootPath.length + 1)
    else key

  /** Carries the `fs.*` map, not a handle, so it survives the trip to an
    * executor.
    */
  final case class Factory(properties: Map[String, String])
      extends ObjectStoreFactory {

    override def open(path: String): NativeObjectStore = {
      NativeStorageLibrary.load()
      val nativeProperties = new MilvusStorageProperties()
      var filesystem: MilvusStorageFileSystem = null
      try {
        nativeProperties.create(properties)
        filesystem = new MilvusStorageFileSystem(nativeProperties, path)
        new NativeObjectStore(
          filesystem,
          nativeProperties,
          localRootPath(properties),
          isLocal(properties)
        )
      } catch {
        case failure: Throwable =>
          try if (filesystem != null) filesystem.close()
          catch {
            case closeFailure: Throwable => failure.addSuppressed(closeFailure)
          }
          try nativeProperties.free()
          catch {
            case closeFailure: Throwable => failure.addSuppressed(closeFailure)
          }
          throw failure
      }
    }
  }
}
