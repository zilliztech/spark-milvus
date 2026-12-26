"""An Actions cache miss may reuse only a matching, trusted main artifact."""

from contextlib import redirect_stdout
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import restore_main_native as restore


class MainNativeTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.out = self.root / "native"
        self.inputs = self.root / "expected.json"
        self.inputs.write_text('{"pins":{"milvus-storage":"commit-a"}}')
        self.platform = "linux-x86_64"
        repo = {"id": 5, "full_name": restore.REPOSITORY}
        source = {"id": 100, "head_sha": "a" * 40, "head_branch": "main",
                  "repository_id": 5, "head_repository_id": 5}
        self.run = dict(source, run_number=10, event="push", status="completed", conclusion="success",
                        repository=repo, head_repository=repo, path=".github/workflows/ci.yml")
        self.downloads = []
        self.status = "ahead"
        self.index = {"native-cache-inputs.json": self.inputs.read_bytes()}
        jar = f"milvus-native-{self.platform}.jar"
        sha = hashlib.sha256(b"native").hexdigest()
        self.bundle = {jar: b"native", jar + ".properties": f"platform={self.platform}\njar.sha256={sha}\n",
                       "cache-inputs.json": self.inputs.read_bytes(),
                       "abi.json": json.dumps({"platform": self.platform, "jar.sha256": sha})}
        self.artifacts = [
            {"id": n, "name": prefix + self.platform, "workflow_run": source, "expired": False}
            for n, prefix in enumerate(("cache-inputs-", "native-"), 1)
        ]
        mock = patch.object(restore, "api", side_effect=self.api)
        self.addCleanup(mock.stop)
        mock.start()

    def api(self, path, *, output=None):
        if path.startswith("actions/workflows/ci.yml/runs?"):
            return json.dumps({"workflow_runs": [self.run]})
        if path == "actions/runs/100/artifacts?per_page=100":
            self.zips = {}
            for item, files in zip(self.artifacts, (self.index, self.bundle)):
                data = io.BytesIO()
                with zipfile.ZipFile(data, "w") as archive:
                    for name, value in files.items():
                        archive.writestr(zipfile.ZipInfo(name), value)
                self.zips[item["id"]] = data.getvalue()
                item.setdefault("digest", "sha256:" + hashlib.sha256(data.getvalue()).hexdigest())
            return json.dumps({"artifacts": self.artifacts})
        if path == "compare/" + "a" * 40 + "..." + "b" * 40 + "?per_page=1":
            return json.dumps({"status": self.status})
        for identifier, data in self.zips.items():
            if path == f"actions/artifacts/{identifier}/zip":
                self.downloads.append(identifier)
                output.write(data)
                return
        self.fail("Unexpected request: " + path)

    def restore(self):
        return restore.restore(self.platform, "b" * 40, self.inputs, self.out)

    def test_install_only_verified_bundle(self):
        self.assertTrue(self.restore())
        self.assertEqual(self.downloads, [1, 2])
        self.assertEqual((self.out / "milvus-native-linux-x86_64.jar").read_bytes(), b"native")

    def test_ignore_failed_fork_queue_tag_or_other_workflow_runs(self):
        for field, value in (("conclusion", "failure"), ("head_branch", "topic"),
                             ("event", "merge_group"), ("event", "pull_request"),
                             ("path", ".github/workflows/release.yml"),
                             ("head_repository", {"full_name": "fork/spark-milvus"})):
            with self.subTest(field=field), patch.dict(self.run, {field: value}):
                self.assertFalse(self.restore())
        self.assertEqual(self.downloads, [])

    def test_ignore_expired_wrong_platform_or_other_runs_bundle(self):
        for field, value in (("expired", True), ("name", "native-linux-aarch64"),
                             ("workflow_run", {"id": 99})):
            with self.subTest(field=field), patch.dict(self.artifacts[1], {field: value}):
                self.assertFalse(self.restore())
        self.assertEqual(self.downloads, [])

    def test_check_inputs_and_ancestry_before_large_download(self):
        self.status = "diverged"
        self.assertFalse(self.restore())
        self.status = "ahead"
        self.inputs.write_text('{"pins":{"milvus-storage":"commit-b"}}')
        self.assertFalse(self.restore())
        self.assertEqual(self.downloads, [1, 1])
        self.assertFalse(self.out.exists())

    def test_corrupt_or_mismatched_archives_never_leave_a_partial_install(self):
        for change in ({"../escape": "file"}, {"cache-inputs.json": "{}"},
                       {"milvus-native-linux-x86_64.jar": b"altered"}):
            with self.subTest(change=change), patch.dict(self.bundle, change), patch.dict(self.artifacts[1]):
                with self.assertRaises(restore.reuse.VerificationError):
                    self.restore()
            self.assertFalse(self.out.exists())
        self.assertEqual(list(self.root.iterdir()), [self.inputs])

    def test_missing_api_or_digest_mismatch_reports_a_cache_miss(self):
        report = self.root / "output"
        argv = ["restore", "--expected-cache-inputs", str(self.inputs),
                "--platform", self.platform, "--artifact", str(self.out)]
        with (patch.dict(os.environ, GITHUB_SHA="b" * 40, GITHUB_OUTPUT=str(report)),
              patch("sys.argv", argv), redirect_stdout(io.StringIO())):
            self.artifacts[1]["digest"] = "sha256:" + "0" * 64
            restore.main()
            with patch.object(restore, "api", side_effect=subprocess.CalledProcessError(1, "gh")):
                restore.main()
        self.assertEqual(report.read_text(), "hit=false\nhit=false\n")
        self.assertFalse(self.out.exists())
