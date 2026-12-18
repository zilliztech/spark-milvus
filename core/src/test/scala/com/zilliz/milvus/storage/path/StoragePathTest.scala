package com.zilliz.milvus.storage.path

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/** The seven storage path spellings the connector accepts, plus the rules the C
  * layer's StorageUri::Parse follows.
  */
class StoragePathTest extends AnyFunSuite with Matchers {

  private val Bucket = "milvus-bucket"

  test("scheme and authority: the authority is the bucket") {
    StoragePath.parse("s3a://a-bucket/files/x") shouldBe
      StoragePath("a-bucket", "files/x")
    StoragePath.parse("s3://a-bucket/files/x") shouldBe
      StoragePath("a-bucket", "files/x")
    StoragePath.parse("oss://a-bucket/files/x") shouldBe
      StoragePath("a-bucket", "files/x")
  }

  test("a URI's own bucket wins over the default") {
    StoragePath.parse("s3a://other/files/x", Bucket) shouldBe
      StoragePath("other", "files/x")
  }

  test("no scheme: the whole path is the key and the caller's bucket is used") {
    StoragePath.parse("files/insert_log/1/2/3/4/5", Bucket) shouldBe
      StoragePath(Bucket, "files/insert_log/1/2/3/4/5")
    StoragePath.parse("_delta/xxx", Bucket) shouldBe
      StoragePath(Bucket, "_delta/xxx")
  }

  test("a leading slash does not make the path absolute") {
    StoragePath.parse("/files/x", Bucket) shouldBe StoragePath(
      Bucket,
      "files/x"
    )
    StoragePath.parse("///files/x", Bucket) shouldBe StoragePath(
      Bucket,
      "files/x"
    )
  }

  test("a bucket-prefixed path without a scheme is still just a key") {
    // The two spellings are the same shape as strings, so the parser must not
    // guess that the first segment is a bucket. Doing so is what produces
    // a-bucket/a-bucket/files/... once the C layer prepends its own subtree.
    StoragePath.parse("a-bucket/files/x", Bucket) shouldBe
      StoragePath(Bucket, "a-bucket/files/x")
  }

  test(
    "no bucket means no object-storage location: the string stays verbatim"
  ) {
    // This is what lets a bare relative path and a local URI keep resolving
    // against the local filesystem.
    StoragePath.parse("file:///tmp/seg/x") shouldBe
      StoragePath("", "file:///tmp/seg/x")
    StoragePath.parse("files/seg/x") shouldBe StoragePath("", "files/seg/x")
    StoragePath.parse("/files/seg/x") shouldBe StoragePath("", "/files/seg/x")
  }

  test("a supplied bucket turns those into real locations") {
    StoragePath.parse("file:///tmp/seg/x", Bucket) shouldBe
      StoragePath(Bucket, "tmp/seg/x")
    StoragePath.parse("/files/seg/x", Bucket) shouldBe
      StoragePath(Bucket, "files/seg/x")
  }

  test("blank input and key-less URIs are rejected") {
    an[IllegalArgumentException] should be thrownBy StoragePath.parse("")
    an[IllegalArgumentException] should be thrownBy StoragePath.parse("   ")
    an[IllegalArgumentException] should be thrownBy StoragePath.parse(null)
    an[IllegalArgumentException] should be thrownBy StoragePath.parse(
      "s3a://a-bucket"
    )
    an[IllegalArgumentException] should be thrownBy StoragePath.parse(
      "s3a://a-bucket/"
    )
  }

  test("resolve joins a fragment onto the key") {
    val base = StoragePath("b", "files/seg/1")
    StoragePath.resolve(base, "_delta/d1") shouldBe
      StoragePath("b", "files/seg/1/_delta/d1")
    StoragePath.resolve(base, "/_delta/d1") shouldBe
      StoragePath("b", "files/seg/1/_delta/d1")
    StoragePath.resolve(base.copy(key = "files/seg/1/"), "x") shouldBe
      StoragePath("b", "files/seg/1/x")
  }

  test("resolve keeps the base when the fragment is empty") {
    val base = StoragePath("b", "files/seg/1")
    StoragePath.resolve(base, "") shouldBe base
    StoragePath.resolve(base, null) shouldBe base
  }

  test("an absolute fragment replaces the base") {
    val base = StoragePath("b", "files/seg/1")
    StoragePath.resolve(base, "s3a://other/abs/x") shouldBe
      StoragePath("other", "abs/x")
  }

  test("resolve starting from an empty key does not leave a leading slash") {
    StoragePath.resolve(StoragePath("b", ""), "files/x") shouldBe
      StoragePath("b", "files/x")
  }

  test("uri renders back, and accepts the scheme with or without ://") {
    StoragePath("b", "files/x").uri("s3a") shouldBe "s3a://b/files/x"
    StoragePath("b", "files/x").uri("s3a://") shouldBe "s3a://b/files/x"
    StoragePath("b", "files/x").uri("oss") shouldBe "oss://b/files/x"
  }

  test("uri without a bucket hands the string back unchanged") {
    StoragePath("", "files/x").uri("s3a") shouldBe "files/x"
    StoragePath("", "file:///tmp/x").uri("s3a") shouldBe "file:///tmp/x"
  }

  test("a path with no bucket round-trips through parse and uri") {
    Seq("files/seg/x", "/files/seg/x", "file:///tmp/x").foreach { raw =>
      StoragePath.parse(raw).uri("s3a") shouldBe raw
    }
  }

  test("parse and uri round-trip, normalising s3 to the asked-for scheme") {
    StoragePath.parse("s3://a/files/x").uri("s3a") shouldBe "s3a://a/files/x"
  }

  test("parse never treats a user URI authority as an endpoint") {
    StoragePath.parse(
      "https://storage.internal/milvus-bucket/files/x",
      Bucket
    ) shouldBe StoragePath("storage.internal", "milvus-bucket/files/x")
  }

  test("parseMilvus recognizes an endpoint authority with an explicit port") {
    StoragePath.parseMilvus(
      "s3://minio:9000/milvus-bucket/files/x",
      Bucket
    ) shouldBe StoragePath("milvus-bucket", "files/x")
  }

  test("parseMilvus recognizes an exact configured endpoint host") {
    StoragePath.parseMilvus(
      "https://storage.internal/milvus-bucket/files/x",
      Bucket,
      "https://STORAGE.internal:443"
    ) shouldBe StoragePath("milvus-bucket", "files/x")
  }

  test("parseMilvus leaves standard dotted and single-label buckets intact") {
    StoragePath.parseMilvus(
      "s3://bucket.with.dots/milvus-bucket/files/x",
      Bucket,
      "storage.internal"
    ) shouldBe StoragePath("bucket.with.dots", "milvus-bucket/files/x")
    StoragePath.parseMilvus(
      "s3://archive/milvus-bucket/files/x",
      Bucket,
      "storage.internal"
    ) shouldBe StoragePath("archive", "milvus-bucket/files/x")
  }

  test("parseMilvus does not use the configured bucket as a path heuristic") {
    StoragePath.parseMilvus(
      "s3://other-bucket/milvus-bucket/files/x",
      Bucket
    ) shouldBe StoragePath("other-bucket", "milvus-bucket/files/x")
  }

  test("parseMilvus detects ported endpoint paths that java.net.URI rejects") {
    StoragePath.parseMilvus(
      "s3://minio:9000/milvus-bucket/files/key with space",
      Bucket
    ) shouldBe StoragePath("milvus-bucket", "files/key with space")
  }

  test("parseMilvus requires a key after the endpoint and bucket") {
    val error = intercept[IllegalArgumentException] {
      StoragePath.parseMilvus("s3://minio:9000/milvus-bucket", Bucket)
    }
    error.getMessage should include("no key")
  }

  test(
    "parseMilvus resolves Azure blob and dfs service-subdomain snapshot URIs"
  ) {
    val container = "zilliz-az-westus3-4jlzc2ubf7hn1"
    val key =
      "77b620ef99c79ca/snapshots/471221111669392852/metadata/471221111670633999.json"
    StoragePath.parseMilvus(
      s"azure://zilliztestv0b2f72e36821.blob.core.windows.net/$container/$key",
      container,
      "core.windows.net"
    ) shouldBe StoragePath(container, key)

    StoragePath.parseMilvus(
      s"AZURE://ZillizTest01.DFS.core.windows.net/$container/$key",
      container,
      "https://core.windows.net:443"
    ) shouldBe StoragePath(container, key)

    val missingKey = intercept[IllegalArgumentException] {
      StoragePath.parseMilvus(
        s"azure://zilliztestv0b2f72e36821.blob.core.windows.net/$container",
        container,
        "core.windows.net"
      )
    }
    missingKey.getMessage should include("no key")
  }

  test(
    "parseMilvus rejects multi-label, malformed, or unrelated Azure authorities"
  ) {
    val container = "zilliz-az-westus3-4jlzc2ubf7hn1"
    val key = "77b620ef99c79ca/snapshots/1/metadata/2.json"
    Seq(
      "evil.zilliztestv0b2f72e36821.blob.core.windows.net",
      "blob.core.windows.net",
      ".blob.core.windows.net",
      "-bad.blob.core.windows.net",
      "bad-.blob.core.windows.net",
      "bad_acct.blob.core.windows.net",
      ("a" * 64) + ".blob.core.windows.net",
      "zilliztestv0b2f72e36821.queue.core.windows.net",
      "zilliztestv0b2f72e36821.blob.core.windows.net.evil.com"
    ).foreach { authority =>
      withClue(authority) {
        StoragePath.parseMilvus(
          s"azure://$authority/$container/$key",
          container,
          "core.windows.net"
        ) shouldBe StoragePath(authority, s"$container/$key")
      }
    }
  }
}
