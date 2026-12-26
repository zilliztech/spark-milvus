"""Release must traverse every native and consumer gate, even after PR tuning."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import yaml


ROOT = Path(__file__).resolve().parents[2]


def workflow(name):
    # BaseLoader preserves the YAML 1.2 key "on" instead of interpreting it as
    # YAML 1.1's Boolean true. Scalar values stay strings for explicit checks.
    return yaml.load((ROOT / ".github/workflows" / name).read_text(), Loader=yaml.BaseLoader)


class WorkflowGateTest(unittest.TestCase):
    def test_external_actions_and_reusable_workflows_are_pinned(self):
        for path in (ROOT / ".github/workflows").iterdir():
            if path.suffix not in {".yml", ".yaml"}:
                continue
            for name, job in workflow(path.name)["jobs"].items():
                for entry in [job, *job.get("steps", [])]:
                    uses = entry.get("uses")
                    if uses and not uses.startswith("./"):
                        with self.subTest(workflow=path.name, job=name, uses=uses):
                            self.assertRegex(uses, r"@[0-9a-f]{40}\Z")

    def test_source_and_native_lanes_consume_the_exported_matrix(self):
        jobs = workflow("ci.yml")["jobs"]
        exporter = jobs["read-matrix"]
        self.assertEqual(set(exporter["outputs"]), {"shared", "spark"})
        self.assertTrue(any("exportBuildMatrix" in step.get("run", "")
                            for step in exporter["steps"]))
        for name, group in (("shared-libraries", "shared"), ("spark-sources", "spark"),
                            ("shared-native", "shared"), ("spark-native", "spark")):
            job = jobs[name]
            with self.subTest(job=name):
                self.assertEqual(job["strategy"]["matrix"],
                                 "${{ fromJSON(needs.read-matrix.outputs." + group + ") }}")
                check = next(step for step in job["steps"]
                             if "read_validation.py " + group in step.get("run", ""))
                self.assertIn("--matrix build-matrix.json", check["run"])
                self.assertIn("--scala '${{ matrix.scala }}'", check["run"])
                self.assertNotIn("continue-on-error", check)
                if name.endswith("native"):
                    self.assertIn("--native-bundle", check["run"])
                    self.assertEqual(job["if"], "(github.event_name != 'pull_request' && "
                                                "github.event_name != 'merge_group') || "
                                                "inputs.full_validation == true")
                else:
                    self.assertNotIn("if", job)
        aggregate = jobs["build-and-test"]
        runs = [step.get("run", "") for step in aggregate["steps"]]
        # The shared modules' tests run once, in the matrix; the aggregate keeps
        # the default line's whole Spark suite.
        self.assertIn("sbt spark/test", runs)
        self.assertNotIn("sbt test", runs)
        # Each source matrix job holds its own combination to the clean
        # contract, so no job recompiles the whole matrix to clean it.
        self.assertFalse(any("read_validation.py clean" in step.get("run", "")
                             for job in jobs.values() for step in job.get("steps", [])))

    def test_real_storage_reads_run_with_two_identities_and_always_clean_up(self):
        steps = workflow("ci.yml")["jobs"]["spark-native"]["steps"]
        start = next(step for step in steps if "read_storage.py start" in step.get("run", ""))
        read = next(step for step in steps if "read_validation.py integration" in step.get("run", ""))
        stop = next(step for step in steps if "read_storage.py stop" in step.get("run", ""))
        self.assertEqual(start["if"], "matrix.line == '4.0'")
        self.assertEqual(read["if"], start["if"])
        self.assertEqual(set(read["env"]), {"MILVUS_READ_IT_OPTIONS", "MILVUS_READ_IT_OPTIONS_B"})
        self.assertNotEqual(*read["env"].values())
        self.assertEqual(stop["if"], "always() && matrix.line == '4.0'")
        self.assertLess(steps.index(start), steps.index(read))
        self.assertLess(steps.index(read), steps.index(stop))

    def test_every_line_replaces_columns_on_local_and_object_storage(self):
        jobs = workflow("ci.yml")["jobs"]
        steps = jobs["spark-native"]["steps"]
        start = next(step for step in steps if "input_storage.py start" in step.get("run", ""))
        native = next(step for step in steps if "read_validation.py column-write" in step.get("run", ""))
        stop = next(step for step in steps if "input_storage.py stop" in step.get("run", ""))
        # The column write lives in the spark module, which every line builds.
        self.assertNotIn("if", start)
        self.assertNotIn("if", native)
        self.assertEqual(stop["if"], "always()")
        self.assertIn("--line '${{ matrix.line }}'", native["run"])
        self.assertIn("--scala '${{ matrix.scala }}'", native["run"])
        self.assertIn("--native-bundle", native["run"])
        self.assertEqual(native["env"]["SPARK35_TEST_JAVA_HOME"], "${{ steps.test-java.outputs.path }}")
        self.assertLess(steps.index(start), steps.index(native))
        self.assertLess(steps.index(native), steps.index(stop))
        # No workflow builds, tests or consumes a backfill module any more.
        for name in ("ci.yml", "integration.yml", "build-artifacts.yml"):
            for job in workflow(name)["jobs"].values():
                for step in job.get("steps", []):
                    self.assertNotIn("backfill", step.get("run", "").lower(), name)

    def test_helm_lints_the_service_free_read_mode(self):
        steps = workflow("ci.yml")["jobs"]["integration-helm"]["steps"]
        lint = next(step for step in steps if "helm lint" in step.get("run", ""))
        for values in ("ci-values.read.example.yaml",):
            self.assertIn("-f deploy/helm/spark-milvus-integration/" + values, lint["run"])
        self.assertNotIn("ci-values.managed", lint["run"])
        self.assertNotIn("/ci-values.example", lint["run"])

    def test_release_plan_uses_versions_export_without_an_independent_jvm_matrix(self):
        steps = workflow("build-artifacts.yml")["jobs"]["plan"]["steps"]
        export = next(step for step in steps if "exportBuildMatrix" in step.get("run", ""))
        plan = next(step for step in steps if "release.py plan" in step.get("run", ""))
        self.assertIn("--matrix build-matrix.json", plan["run"])
        self.assertLess(steps.index(export), steps.index(plan))
        self.assertNotIn("jvm", json.loads((ROOT / "scripts/release-matrix.json").read_text()))

    def release_identity(self, tag):
        steps = workflow("release.yml")["jobs"]["identity"]["steps"]
        script = next(step for step in steps if step.get("id") == "identity")["run"]
        code = script.split("python3 - <<'PY'\n", 1)[1].rsplit("\nPY", 1)[0]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "github-output"
            with mock.patch.dict(os.environ, {"RELEASE_TAG": tag, "GITHUB_OUTPUT": str(output)}):
                exec(compile(code, "release-identity", "exec"), {})
            return dict(line.split("=", 1) for line in output.read_text().splitlines())

    def test_release_and_central_test_tags_are_disjoint(self):
        self.assertEqual(self.release_identity("v3.0.2"), {
            "version": "3.0.2", "mode": "publish"})
        self.assertEqual(self.release_identity("v3.0.2-rc.3"), {
            "version": "3.0.2-rc.3", "mode": "publish"})
        self.assertEqual(self.release_identity("v3.0.2-central-test.7"), {
            "version": "3.0.2-central-test.7", "mode": "test"})
        for tag in ("v3.0.2-central-test", "v3.0.2-central-test.preview",
                    "v3.0.2-central-test7", "v3.0.2-central-testing.1",
                    "v3.0.2-CENTRAL-TEST.7", "v3.0.2-central.test.7",
                    "v3.0.2-rc.central-test.7", "v2.1.2", "v2.1.2-central-test.7"):
            with self.subTest(tag=tag), self.assertRaises(SystemExit):
                self.release_identity(tag)

    def test_release_identity_supports_another_minor_version(self):
        for version, mode in (("3.1.0", "publish"), ("3.1.0-rc.2", "publish"),
                              ("3.1.0-central-test.7", "test")):
            with self.subTest(version=version):
                self.assertEqual(self.release_identity("v" + version), {
                    "version": version, "mode": mode})

    def test_release_requires_full_ci_and_its_candidate(self):
        release = workflow("release.yml")
        self.assertEqual(release["on"]["push"]["tags"], ["v3.*"])
        self.assertEqual(release["permissions"], {"actions": "read", "contents": "read"})
        identity = release["jobs"]["identity"]
        self.assertEqual(set(identity["outputs"]), {"version", "mode", "native_source_run_id"})
        identity_script = next(step for step in identity["steps"]
                               if step.get("id") == "identity")["run"]
        self.assertIn("-central-test\\.\\d+", identity_script)
        self.assertLess(identity_script.index("if central_test"), identity_script.index("elif release"))
        self.assertIn("reserved_test_name", identity_script)
        self.assertIn("re.IGNORECASE", identity_script)
        self.assertIn("version, mode", identity_script)
        validate = release["jobs"]["validate"]
        self.assertEqual(validate["uses"], "./.github/workflows/ci.yml")
        self.assertEqual(validate["with"]["full_validation"], "true")
        self.assertEqual(validate["with"]["version"], "${{ needs.identity.outputs.version }}")
        self.assertEqual(validate["with"]["native_source_run_id"],
                         "${{ needs.identity.outputs.native_source_run_id }}")
        publish = release["jobs"]["publish"]
        self.assertIn("validate", publish["needs"])
        self.assertEqual(publish["if"], "needs.identity.outputs.mode == 'publish'")
        self.assertEqual(publish["environment"], "maven-central")
        steps = publish["steps"]
        guard = next(i for i, step in enumerate(steps) if step.get("name") == "Require the fully validated candidate")
        download = next(i for i, step in enumerate(steps) if step.get("uses", "").startswith("actions/download-artifact@"))
        self.assertLess(guard, download)
        self.assertEqual(steps[guard]["run"], 'test -n "$CANDIDATE_ARTIFACT"')
        identity_check = next(step for step in steps
                              if step.get("name") == "Verify the tested candidate before accessing credentials")
        self.assertEqual(identity_check["env"]["RELEASE_VERSION"], "${{ needs.identity.outputs.version }}")
        self.assertIn("manifest['plan']['sourceSha']", identity_check["run"])
        self.assertIn("manifest['version']", identity_check["run"])
        signing = next(step for step in steps if step.get("name") == "Sign the tested files")
        self.assertEqual(signing["env"], {
            "GPG_PRIVATE_KEY": "${{ secrets.PGP_SECRET }}",
            "GPG_PASSPHRASE": "${{ secrets.PGP_PASSPHRASE }}",
        })
        publication = next(step for step in steps
                           if step.get("name") == "Validate and publish the signed files")
        self.assertEqual(publication["env"], {
            "CENTRAL_USERNAME": "${{ secrets.SONATYPE_USERNAME }}",
            "CENTRAL_TOKEN": "${{ secrets.SONATYPE_PASSWORD }}",
        })
        self.assertNotIn("CENTRAL_USERNAME", signing["env"])
        self.assertNotIn("GPG_PRIVATE_KEY", publication["env"])

    def test_release_native_source_is_exact_trusted_successful_push(self):
        release = workflow("release.yml")
        identity = release["jobs"]["identity"]
        source = next(step for step in identity["steps"] if step.get("id") == "native-source")
        self.assertEqual(source["env"], {
            "GH_TOKEN": "${{ github.token }}",
            "RELEASE_REPOSITORY": "${{ github.repository }}",
            "RELEASE_SHA": "${{ github.sha }}",
            "RELEASE_BRANCH": "main",
        })
        script = source["run"]
        for fragment in (
                "actions/workflows/ci.yml/runs", "event=push",
                "status=success", 'head_sha="$RELEASE_SHA"', 'branch="$RELEASE_BRANCH"',
                "run.get('path') == '.github/workflows/ci.yml'",
                "run.get('head_branch') == branch",
                "run.get('head_sha') == sha", "run.get('status') == 'completed'",
                "run.get('conclusion') == 'success'", "scripts/release-matrix.json",
                "'native-' + row['platform'] for row in matrix['native']", "artifact.get('expired') is False",
                "artifact.get('workflow_run', {}).get('id') == run_id",
                "artifact.get('workflow_run', {}).get('head_branch') == branch"):
            self.assertIn(fragment, script)
        self.assertNotIn("secrets.", str(source))

    def native_source_fixture(self):
        sha = "a" * 40
        repository = "example/spark-milvus"
        run_id = 12345
        run = {
            "id": run_id, "created_at": "2026-10-16T00:00:00Z",
            "repository": {"full_name": repository},
            "head_repository": {"full_name": repository},
            "path": ".github/workflows/ci.yml", "event": "push",
            "head_branch": "main", "head_sha": sha,
            "status": "completed", "conclusion": "success",
        }
        artifact_run = {"id": run_id, "head_branch": "main", "head_sha": sha}
        artifacts = [{
            "name": name, "expired": False, "size_in_bytes": 1,
            "workflow_run": artifact_run,
        } for name in ("native-" + row["platform"] for row in
                       json.loads((ROOT / "scripts/release-matrix.json").read_text())["native"])]
        self.assertIn("native-darwin-aarch64", [artifact["name"] for artifact in artifacts])
        return run, artifacts

    def resolve_native_source(self, runs, artifacts):
        source = next(step for step in workflow("release.yml")["jobs"]["identity"]["steps"]
                      if step.get("id") == "native-source")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            runs_path = root / "runs.json"
            artifacts_path = root / "artifacts.json"
            output = root / "output"
            runs_path.write_text(json.dumps({"workflow_runs": runs}))
            artifacts_path.write_text(json.dumps({
                "total_count": len(artifacts), "artifacts": artifacts}))
            fake_gh = root / "gh"
            # Deliberately return all runs regardless of query filters: the
            # resolver must itself reject a run from the wrong branch.
            fake_gh.write_text(
                '#!/bin/sh\ncase "$*" in *"/artifacts"*) cat "$FAKE_ARTIFACTS";; '
                '*) cat "$FAKE_RUNS";; esac\n')
            fake_gh.chmod(0o755)
            environment = dict(os.environ, PATH=str(root) + os.pathsep + os.environ["PATH"],
                               GH_TOKEN="token", RELEASE_REPOSITORY="example/spark-milvus",
                               RELEASE_SHA="a" * 40,
                               RELEASE_BRANCH=source["env"]["RELEASE_BRANCH"], RUNNER_TEMP=str(root),
                               GITHUB_OUTPUT=str(output), FAKE_RUNS=str(runs_path),
                               FAKE_ARTIFACTS=str(artifacts_path))
            result = subprocess.run(["bash", "-c", source["run"]], cwd=ROOT,
                                    env=environment, text=True, capture_output=True)
            return result, output.read_text() if output.exists() else None

    def test_release_native_source_resolver_accepts_only_matching_artifacts(self):
        run, artifacts = self.native_source_fixture()
        result, output = self.resolve_native_source([run], artifacts)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(output, f"run_id={run['id']}\n")

        run["head_sha"] = "b" * 40
        result, output = self.resolve_native_source([run], artifacts)
        self.assertNotEqual(result.returncode, 0)
        self.assertIsNone(output)

    def test_release_native_source_rejects_a_run_from_another_branch(self):
        for branch in ("3.0", "3.1", "2.0", "release-3.0", "feature"):
            with self.subTest(branch=branch):
                run, artifacts = self.native_source_fixture()
                run["head_branch"] = branch
                result, output = self.resolve_native_source([run], artifacts)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Release requires a successful push CI run on main "
                              "for the exact tag commit", result.stderr)
                self.assertIsNone(output)

    def test_release_native_source_rejects_an_artifact_from_another_branch(self):
        for branch in ("3.0", "3.1"):
            for index in range(len(self.native_source_fixture()[1])):
                with self.subTest(branch=branch, artifact=index):
                    run, artifacts = self.native_source_fixture()
                    # Isolate one artifact without changing the valid run or
                    # the other platforms' provenance.
                    artifacts[index]["workflow_run"] = dict(
                        artifacts[index]["workflow_run"], head_branch=branch)
                    result, output = self.resolve_native_source([run], artifacts)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("Native source run lacks one unexpired " +
                                  artifacts[index]["name"] + " artifact", result.stderr)
                    self.assertIsNone(output)

    def test_release_native_source_chooses_main_over_newer_release_branch_run(self):
        run, artifacts = self.native_source_fixture()
        release_run = dict(run, id=run["id"] + 1, head_branch="3.0",
                           created_at="2026-10-17T00:00:00Z")
        result, output = self.resolve_native_source([release_run, run], artifacts)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(output, f"run_id={run['id']}\n")

    def test_central_test_validates_downloads_and_drops_without_publishing(self):
        release = workflow("release.yml")
        publish = release["jobs"]["publish"]
        central = release["jobs"]["central-test"]
        self.assertEqual(central["if"], "needs.identity.outputs.mode == 'test'")
        self.assertEqual(central["environment"], "maven-central")
        self.assertEqual(publish["concurrency"], central["concurrency"])
        self.assertEqual(central["concurrency"], {
            "group": "maven-central-${{ github.repository }}",
            "cancel-in-progress": "false",
        })

        steps = central["steps"]
        identity_check = next(step for step in steps
                              if step.get("name") == "Verify the tested candidate before accessing credentials")
        self.assertIn("manifest['plan']['sourceSha']", identity_check["run"])
        self.assertIn("manifest['version']", identity_check["run"])
        test = next(step for step in steps if step.get("id") == "central_test")
        signing = next(step for step in steps if step.get("name") == "Sign the tested files")
        self.assertIn("release.py bundle", signing["run"])
        self.assertIn("release.py test-publish", test["run"])
        self.assertIn('--github-output "$GITHUB_OUTPUT"', test["run"])
        self.assertNotIn("release.py publish --bundle", test["run"])
        self.assertEqual(signing["env"], {
            "GPG_PRIVATE_KEY": "${{ secrets.PGP_SECRET }}",
            "GPG_PASSPHRASE": "${{ secrets.PGP_PASSPHRASE }}",
        })
        self.assertEqual(test["env"], {
            "CENTRAL_USERNAME": "${{ secrets.SONATYPE_USERNAME }}",
            "CENTRAL_TOKEN": "${{ secrets.SONATYPE_PASSWORD }}",
        })
        cleanup = next(step for step in steps
                       if step.get("name") == "Retry Central deployment cleanup")
        self.assertEqual(cleanup["if"],
                         "always() && steps.central_test.outputs.deployment_id != ''")
        self.assertIn("release.py drop", cleanup["run"])
        self.assertEqual(cleanup["env"]["DEPLOYMENT_ID"],
                         "${{ steps.central_test.outputs.deployment_id }}")
        self.assertIn("--report central-test-report.json", cleanup["run"])
        candidate = next(step for step in steps
                         if step.get("name") == "Upload the authenticated Central candidate")
        self.assertGreater(steps.index(candidate), steps.index(test))
        self.assertEqual(candidate["with"]["path"], "central-candidate/")
        self.assertEqual(candidate["with"]["if-no-files-found"], "error")
        report = next(step for step in steps
                      if step.get("name") == "Preserve the Central test report")
        self.assertEqual(report["if"], "always()")
        self.assertEqual(report["with"]["path"], "central-test-report.json")
        self.assertEqual(report["with"]["if-no-files-found"], "warn")

        consumer = release["jobs"]["central-test-consumer"]
        self.assertEqual(set(consumer["needs"]), {"identity", "validate", "central-test"})
        self.assertEqual(consumer["if"], "needs.identity.outputs.mode == 'test'")
        smoke = next(step for step in consumer["steps"]
                     if step.get("name") == "Consume the authenticated Central files with fresh caches")
        verification = next(step for step in consumer["steps"]
                            if step.get("name") == "Verify the authenticated Central candidate")
        self.assertIn("--candidate central-test-input", verification["run"])
        self.assertNotIn("central-test-input/central-candidate", verification["run"])
        self.assertIn("--candidate central-test-input", smoke["run"])
        self.assertNotIn("central-test-input/central-candidate", smoke["run"])
        self.assertNotIn("--central", smoke["run"])
        public = release["jobs"]["public-consumer"]
        self.assertEqual(public["if"], "needs.identity.outputs.mode == 'publish'")

    def test_direct_pr_omits_only_native_build_and_consumer(self):
        ci = workflow("ci.yml")
        self.assertEqual(ci["on"]["workflow_call"]["inputs"]["full_validation"], {
            "type": "boolean", "default": "true",
        })
        self.assertEqual(ci["on"]["workflow_call"]["inputs"]["native_source_run_id"], {
            "type": "string", "default": "",
        })
        self.assertEqual(ci["permissions"], {"actions": "read", "contents": "read"})
        self.assertIn("workflow_dispatch", ci["on"])

    def test_ci_pushes_to_one_branch_supersede_each_other(self):
        ci = workflow("ci.yml")
        self.assertEqual(ci["concurrency"], {
            "group": "ci-${{ github.workflow }}-${{ github.event_name == 'workflow_dispatch' "
                     "&& github.run_id || github.event.pull_request.number || github.ref }}",
            "cancel-in-progress": "true",
        })
        condition = ("(github.event_name != 'pull_request' && github.event_name != 'merge_group') "
                     "|| inputs.full_validation == true")
        self.assertEqual(ci["on"]["merge_group"]["branches"], ci["on"]["pull_request"]["branches"])
        self.assertEqual(ci["jobs"]["artifacts"]["with"]["build_native"], "${{ " + condition + " }}")
        self.assertEqual(ci["jobs"]["artifacts"]["with"]["native_source_run_id"],
                         "${{ inputs.native_source_run_id }}")
        self.assertEqual(ci["jobs"]["consumer"]["if"], condition)
        self.assertEqual(ci["jobs"]["consumer"]["needs"], "artifacts")
        for job in ("artifacts", "build-and-test", "native-build-driver", "integration-helm"):
            self.assertNotIn("if", ci["jobs"][job])

    def test_jvm_exports_run_without_native_and_candidate_requires_both(self):
        build = workflow("build-artifacts.yml")
        self.assertEqual(build["on"]["workflow_call"]["inputs"]["build_native"], {
            "type": "boolean", "default": "true",
        })
        self.assertEqual(build["on"]["workflow_call"]["inputs"]["native_source_run_id"], {
            "type": "string", "default": "",
        })
        self.assertEqual(build["permissions"], {"actions": "read", "contents": "read"})
        self.assertNotIn("if", build["jobs"]["jvm"])
        for name in ("native", "darwin-reads", "candidate"):
            self.assertEqual(build["jobs"][name]["if"], "inputs.build_native")
        self.assertEqual(set(build["jobs"]["candidate"]["needs"]), {"native", "darwin-reads", "jvm-gate"})
        # The macOS read suites run on the darwin bundle before any candidate is assembled.
        darwin = build["jobs"]["darwin-reads"]
        self.assertEqual(darwin["runs-on"], "macos-15")
        self.assertEqual(darwin["needs"], "native")
        downloads = [step["with"]["name"] for step in darwin["steps"]
                     if step.get("uses", "").startswith("actions/download-artifact")]
        self.assertEqual(downloads, ["native-darwin-aarch64"])
        suites = [step["run"] for step in darwin["steps"] if "read_validation.py" in step.get("run", "")]
        self.assertEqual(len(suites), 2)
        # The runner's platform binaries honor DYLD_INSERT_LIBRARIES (SIP is off);
        # a JVM's children need tools that can load the inserted libjsig.
        runs = [step.get("run", "") for step in darwin["steps"]]
        children = next(index for index, run in enumerate(runs) if "prepare_macos_jvm_children.sh" in run)
        self.assertLess(children, min(index for index, run in enumerate(runs) if "read_validation.py" in run))
        self.assertTrue((ROOT / "scripts/ci/prepare_macos_jvm_children.sh").is_file())
        consumer = workflow("integration.yml")["jobs"]["consumer"]["steps"]
        prepare = next(step for step in consumer if "prepare_macos_jvm_children.sh" in step.get("run", ""))
        self.assertEqual(prepare["if"], "runner.os == 'macOS'")
        record = next(step for step in consumer if step.get("name", "").startswith("Record the consumer"))
        self.assertIn("sw_vers", record["run"])
        self.assertTrue(all("--native-bundle native-input/milvus-native-darwin-aarch64.jar" in run for run in suites))
        self.assertTrue(any(" shared " in run for run in suites) and any(" spark " in run for run in suites))
        candidate_inputs = [step["with"]["pattern"] for step in build["jobs"]["candidate"]["steps"]
                            if step.get("uses", "").startswith("actions/download-artifact") and "pattern" in step.get("with", {})]
        self.assertIn("native-linux-*", candidate_inputs)
        self.assertIn("native-darwin-*", candidate_inputs)
        self.assertNotIn("secrets", build["on"]["workflow_call"])
        self.assertNotIn("environment", build["jobs"]["native"])
        self.assertNotIn("environment", build["jobs"]["jvm"])

    def test_jvm_exports_and_consumers_keep_scala_variants_separate(self):
        jobs = workflow("build-artifacts.yml")["jobs"]
        self.assertNotIn("thin", jobs)
        self.assertEqual(jobs["jvm"]["name"], "JVM (Spark ${{ matrix.line }})")
        self.assertEqual(jobs["jvm35"]["name"],
                         "JVM (Spark ${{ matrix.line }}, Scala ${{ matrix.scalaBinary }})")
        steps = jobs["jvm"]["steps"]
        self.assertEqual(jobs["jvm"]["strategy"]["matrix"], "${{ fromJSON(needs.plan.outputs.jvm) }}")
        java = next(step for step in steps if step.get("uses", "").startswith("actions/setup-java"))
        self.assertEqual(java["with"]["java-version"], "${{ matrix.buildJava }}")
        export = next(step for step in steps if "releaseJvmArtifacts" in step.get("run", ""))
        self.assertEqual(export["env"]["RELEASE_VERSION"], "${{ inputs.version }}")
        self.assertEqual(export["env"]["SCALA_VERSION"], "${{ matrix.scala }}")
        self.assertIn('"-DscalaVersion=$SCALA_VERSION"', export["run"])
        upload = next(step for step in steps if step.get("uses", "").startswith("actions/upload-artifact"))
        self.assertEqual(upload["with"]["name"], "jvm-${{ matrix.line }}-${{ matrix.scalaBinary }}")
        self.assertEqual(upload["with"]["path"], "target/release-jvm/${{ matrix.line }}/${{ matrix.scalaBinary }}/")
        self.assertEqual(upload["with"]["if-no-files-found"], "error")
        self.assertLess(steps.index(export), steps.index(upload))
        candidate = jobs["candidate"]["steps"]
        download = next(step for step in candidate if step.get("with", {}).get("pattern") == "jvm-*")
        stage = next(step for step in candidate if "release.py stage" in step.get("run", ""))
        self.assertLess(candidate.index(download), candidate.index(stage))
        self.assertFalse(any(step.get("with", {}).get("pattern") == "thin-*" for step in candidate))

        consumer = workflow("integration.yml")["jobs"]["consumer"]["steps"]
        runtime = next(step for step in consumer if step.get("id") == "runtime-java")
        self.assertEqual(runtime["with"]["java-version"], "${{ matrix.java }}")
        build = next(step for step in consumer if step.get("uses", "").startswith("actions/setup-java")
                     and step.get("id") != "runtime-java")
        self.assertEqual(build["with"]["java-version"], "${{ matrix.buildJava }}")
        self.assertLess(consumer.index(runtime), consumer.index(build))
        run = next(step for step in consumer if "consumer_smoke.py" in step.get("run", ""))
        self.assertEqual(run["env"]["SCALA_VERSION"], "${{ matrix.scala }}")
        self.assertEqual(run["env"]["CONSUMER_JAVA_HOME"], "${{ steps.runtime-java.outputs.path }}")
        self.assertIn('--scala "$SCALA_VERSION"', run["run"])
        upload = next(step for step in consumer if step.get("uses", "").startswith("actions/upload-artifact"))
        self.assertEqual(upload["with"]["name"],
                         "consumer-${{ matrix.platform }}-${{ matrix.os_version }}-${{ matrix.line }}-${{ matrix.scalaBinary }}")

    def test_spark35_bundles_the_missing_arm_bridge_without_a_milvus_build(self):
        jobs = workflow("build-artifacts.yml")["jobs"]
        bridge = jobs["arrow-cdata"]
        self.assertNotIn("if", bridge)
        self.assertEqual(bridge["runs-on"], "ubuntu-22.04-arm")
        build = next(step for step in bridge["steps"] if "arrow_cdata.py build" in step.get("run", ""))
        self.assertIn("arrow_cdata.py verify", build["run"])
        self.assertNotIn("milvus-storage", build["run"])
        self.assertEqual(jobs["jvm"]["needs"], "plan")
        self.assertEqual(jobs["jvm35"]["needs"], ["plan", "arrow-cdata"])
        self.assertFalse(any(step.get("with", {}).get("name") == "arrow-cdata-12-linux-aarch64"
                             for step in jobs["jvm"]["steps"]))
        download = next(step for step in jobs["jvm35"]["steps"]
                        if step.get("with", {}).get("name") == "arrow-cdata-12-linux-aarch64")
        self.assertNotIn("if", download)
        export = next(step for step in jobs["jvm35"]["steps"] if "releaseJvmArtifacts" in step.get("run", ""))
        self.assertIn("-Darrow.cdata.supplement=", export["run"])
        logs = next(step for step in bridge["steps"] if step.get("name") == "Preserve Arrow build diagnostics")
        self.assertEqual(logs["if"], "always()")
        self.assertIn("configure.log", logs["with"]["path"])
        self.assertIn("build.log", logs["with"]["path"])

    def test_jvm_gate_rejects_missing_failed_canceled_and_skipped_builds(self):
        gate = workflow("build-artifacts.yml")["jobs"]["jvm-gate"]
        self.assertEqual(gate["if"], "always()")
        expected = {"plan", "arrow-cdata", "jvm", "jvm35"}
        self.assertEqual(set(gate["needs"]), expected)
        code = gate["steps"][0]["run"].split("python3 - <<'PY_GATE'\n", 1)[1].rsplit("\nPY_GATE", 1)[0]
        results = {name: {"result": "success"} for name in expected}
        with mock.patch.dict(os.environ, {"BUILD_RESULTS": json.dumps(results)}):
            exec(compile(code, "jvm-gate", "exec"), {})
        for name in expected:
            for result in ("failure", "cancelled", "skipped", None):
                bad = dict(results)
                if result is None:
                    del bad[name]
                else:
                    bad[name] = {"result": result}
                with self.subTest(name=name, result=result), \
                        mock.patch.dict(os.environ, {"BUILD_RESULTS": json.dumps(bad)}), \
                        self.assertRaises(SystemExit):
                    exec(compile(code, "jvm-gate", "exec"), {})

    def test_spark35_partition_preserves_all_exported_profiles(self):
        plan = next(step for step in workflow("build-artifacts.yml")["jobs"]["plan"]["steps"]
                    if step.get("id") == "plan")
        code = plan["run"].split("python3 - <<'PY'\n", 1)[1].rsplit("\nPY", 1)[0]
        profiles = [{"line": line, "scalaBinary": binary} for line, binary in
                    (("3.5", "2.12"), ("3.5", "2.13"), ("4.0", "2.13"), ("4.1", "2.13"), ("4.2", "2.13"))]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "plan.json").write_text(json.dumps({"jvm": profiles, "native": [
                {"platform": "linux-" + arch, "runner": "runner"} for arch in ("x86_64", "aarch64")]}))
            output = root / "output"
            subprocess.run(["python3", "-c", code], cwd=root, check=True,
                           env={**os.environ, "GITHUB_OUTPUT": str(output)})
            matrices = dict(line.split("=", 1) for line in output.read_text().splitlines())
            self.assertEqual(json.loads(matrices["jvm35"])["include"], profiles[:2])
            self.assertEqual(json.loads(matrices["jvm"])["include"], profiles[2:])

    def test_public_consumers_and_assembly_select_scala_from_candidate(self):
        release = workflow("release.yml")["jobs"]
        for name in ("central-test-consumer", "public-consumer"):
            run = next(step["run"] for step in release[name]["steps"]
                       if "consumer_smoke.py" in step.get("run", ""))
            self.assertIn("candidate_scala.py --candidate", run)
            self.assertIn('--scala "$scala_version"', run)
            self.assertNotIn("2.13.16", run)
        assembly = workflow("build-artifacts.yml")["jobs"]["assembly"]
        run = next(step["run"] for step in assembly["steps"] if "spark/assembly" in step.get("run", ""))
        self.assertIn("candidate_scala.py --plan", run)
        self.assertIn('"-DscalaVersion=$scala_version"', run)

    def test_public_native_build_has_no_cpu_variant_job(self):
        build = workflow("build-artifacts.yml")
        self.assertNotIn("native-cpu", build["jobs"])

    def test_native_cache_hit_still_requires_current_audit(self):
        native = workflow("build-artifacts.yml")["jobs"]["native"]
        steps = native["steps"]
        by_name = {step.get("name"): step for step in steps}
        prepare = by_name["Prepare native toolchain"]
        fingerprint = by_name["Fingerprint native inputs and the prepared toolchain"]
        bundle = by_name["Restore the exact native bundle"]
        branch_bundle = by_name["Restore the exact-commit branch native artifact"]
        branch_verify = by_name["Verify the exact-commit branch native artifact"]
        main_bundle = by_name["Recover an evicted native bundle from main CI"]
        dependencies = by_name["Restore compatible native dependencies"]
        build = by_name["Build Storage and its JNI bindings on a bundle cache miss"]
        audit = by_name["Audit the native ABI on every build and cache hit"]
        trim = by_name["Trim dependency caches before saving"]
        self.assertLess(steps.index(prepare), steps.index(fingerprint))
        self.assertLess(steps.index(fingerprint), steps.index(bundle))
        self.assertLess(steps.index(bundle), steps.index(branch_bundle))
        self.assertLess(steps.index(branch_bundle), steps.index(branch_verify))
        self.assertLess(steps.index(branch_verify), steps.index(main_bundle))
        self.assertLess(steps.index(main_bundle), steps.index(dependencies))
        self.assertEqual(main_bundle["if"], "steps.bundle-cache.outputs.cache-hit != 'true' && "
                         "inputs.native_source_run_id == '' && github.repository == 'zilliztech/spark-milvus' "
                         "&& github.ref_type == 'branch' && "
                         "(github.event_name == 'push' || github.event_name == 'workflow_dispatch')")
        self.assertIn("scripts/ci/restore_main_native.py", main_bundle["run"])
        self.assertEqual(main_bundle["env"]["GH_TOKEN"], "${{ github.token }}")
        index = by_name["Preserve cache inputs before a potentially long rebuild"]
        archive = next(step for step in steps if step.get("uses", "").startswith("actions/upload-artifact@")
                       and step["with"].get("name") == "native-${{ matrix.platform }}")
        self.assertEqual(index["with"]["retention-days"], archive["with"]["retention-days"])
        self.assertNotIn("restore-keys", bundle["with"])
        self.assertEqual(bundle["with"]["key"], "${{ steps.fingerprint.outputs.key }}")
        self.assertEqual(len(bundle["with"]["path"].splitlines()), 2)
        self.assertNotIn("abi.json", bundle["with"]["path"])
        available = ("steps.bundle-cache.outputs.cache-hit != 'true' && "
                     "steps.branch_bundle_verify.outcome != 'success' && steps.main-bundle.outputs.hit != 'true'")
        self.assertEqual(build["if"], available)
        self.assertEqual(dependencies["if"], build["if"])
        self.assertEqual(branch_bundle["if"],
                         "steps.bundle-cache.outputs.cache-hit != 'true' && inputs.native_source_run_id != ''")
        self.assertEqual(branch_bundle["uses"].split("@")[0], "actions/download-artifact")
        self.assertEqual(branch_bundle["with"], {
            "name": "native-${{ matrix.platform }}",
            "path": "target/native-${{ matrix.platform }}",
            "github-token": "${{ github.token }}",
            "repository": "${{ github.repository }}",
            "run-id": "${{ inputs.native_source_run_id }}",
        })
        self.assertEqual(branch_verify["if"], "steps.branch-bundle.outcome == 'success'")
        self.assertIn("scripts/ci/verify_native_reuse.py", branch_verify["run"])
        self.assertIn("--expected-cache-inputs", branch_verify["run"])
        self.assertEqual(dependencies["with"]["restore-keys"], "${{ steps.fingerprint.outputs.dependency_key_prefix }}")
        self.assertNotIn("if", audit)
        self.assertIn("scripts/check-native-abi.py", audit["run"])
        self.assertLess(steps.index(build), steps.index(audit))
        # The dependency cache is restored and saved explicitly, and saved even
        # after a failed or timed-out build so the next attempt continues.
        self.assertEqual(dependencies["uses"].split("@")[0], "actions/cache/restore")
        self.assertEqual(dependencies["id"], "dependency-cache")
        self.assertEqual(trim["if"], "${{ !cancelled() && steps.native_build.outcome != 'skipped' }}")
        save = by_name["Save native dependencies"]
        self.assertEqual(save["uses"].split("@")[0], "actions/cache/save")
        # Not always(): a cache saved by a cancelled run would shadow a complete one.
        self.assertEqual(save["if"], "${{ !cancelled() && steps.native_build.outcome != 'skipped' "
                                     "&& steps.dependency-cache.outputs.cache-hit != 'true' }}")
        self.assertEqual(save["with"]["key"], dependencies["with"]["key"])
        self.assertEqual(save["with"]["path"], dependencies["with"]["path"])
        self.assertLess(steps.index(trim), steps.index(save))
        self.assertLess(steps.index(audit), steps.index(trim))
        self.assertIn("conan cache clean '*' --build --source --download --temp", trim["run"])
        self.assertIn("ccache --cleanup", trim["run"])
        self.assertIn('if [[ -d "$cache_dir" ]]', trim["run"])
        locations = by_name["Initialize cache locations"]
        self.assertLess(steps.index(locations), steps.index(prepare))
        # Java comes from the repository's pin file, not from the runner image.
        pins = by_name["Read the pinned toolchain versions"]
        self.assertEqual(pins["id"], "toolchain")
        self.assertIn("native/build/toolchain.json", pins["run"])
        self.assertIn('["temurinSemver"]', pins["run"])
        java = next(step for step in steps if step.get("uses", "").startswith("actions/setup-java@"))
        self.assertLess(steps.index(pins), steps.index(java))
        self.assertEqual(java["with"]["java-version"], "${{ steps.toolchain.outputs.java }}")
        self.assertTrue((ROOT / "native/build/toolchain.json").is_file())
        for variable in ("CONAN_HOME", "CCACHE_DIR", "CARGO_HOME"):
            self.assertIn(variable + "=", locations["run"])
        self.assertIn('"$GITHUB_ENV"', locations["run"])
        self.assertIn("CCACHE_MAXSIZE=2G", locations["run"])
        self.assertEqual(dependencies["with"]["path"].splitlines(), [
            "${{ env.CONAN_HOME }}/p", "${{ env.CCACHE_DIR }}",
            "${{ env.CARGO_HOME }}/registry", "${{ env.CARGO_HOME }}/git",
        ])


    def test_assembly_is_built_verified_and_consumed_from_the_audited_bundle(self):
        build = workflow("build-artifacts.yml")
        self.assertEqual(set(build["jobs"]["plan"]["outputs"]), {"native", "jvm", "jvm35", "assembly"})
        plan = next(step for step in build["jobs"]["plan"]["steps"] if step.get("id") == "plan")["run"]
        self.assertIn("{'linux-x86_64', 'linux-aarch64'}", plan)
        self.assertIn("must build every Linux native platform", plan)
        assembly = build["jobs"]["assembly"]
        self.assertEqual(assembly["if"], "inputs.build_native")
        self.assertEqual(set(assembly["needs"]), {"plan", "native"})
        self.assertEqual(assembly["strategy"]["matrix"], "${{ fromJSON(needs.plan.outputs.assembly) }}")
        self.assertEqual(assembly["runs-on"], "${{ matrix.runner }}")
        self.assertNotIn("environment", assembly)
        self.assertNotIn("secrets.", str(assembly))
        downloads = [step["with"]["name"] for step in assembly["steps"]
                     if step.get("uses", "").startswith("actions/download-artifact")]
        self.assertEqual(downloads, ["release-plan", "native-${{ matrix.platform }}"])
        runs = [step.get("run", "") for step in assembly["steps"]]
        sbt = next(index for index, run in enumerate(runs) if "spark/assembly" in run)
        stage = next(index for index, run in enumerate(runs) if "assembly.py stage" in run)
        verify = next(index for index, run in enumerate(runs) if "assembly.py verify" in run)
        smoke = next(index for index, run in enumerate(runs) if "./demo/run.sh python" in run)
        upload = next(index for index, step in enumerate(assembly["steps"])
                      if step.get("uses", "").startswith("actions/upload-artifact"))
        self.assertLess(sbt, stage)
        self.assertLess(stage, verify)
        self.assertLess(verify, smoke)
        self.assertLess(smoke, upload)
        self.assertIn('-DsparkVersion=4.0 "-DscalaVersion=$scala_version"', runs[sbt])
        self.assertIn('"-Drelease.version=$RELEASE_VERSION"', runs[sbt])
        self.assertIn("-Dmilvus.native.bundle=$GITHUB_WORKSPACE/native-input/milvus-native-$NATIVE_PLATFORM.jar",
                      runs[sbt])
        self.assertIn("--plan release-inputs/plan.json", runs[stage])
        self.assertIn("--native-bundle", runs[stage])
        self.assertIn('--version "$RELEASE_VERSION"', runs[verify])
        self.assertIn('--source-sha "$(git rev-parse HEAD)"', runs[verify])
        self.assertIn("release-inputs/plan.json", runs[smoke])
        self.assertIn('"pyspark==$spark_version"', runs[smoke])
        self.assertIn('export CONNECTOR_JAR="$GITHUB_WORKSPACE/target/assembly-$NATIVE_PLATFORM/', runs[smoke])
        self.assertIn("./demo/run.sh python 01_read_snapshot.py", runs[smoke])
        self.assertIn("./demo/run.sh java FilterProject --explain", runs[smoke])
        self.assertEqual(assembly["steps"][upload]["with"]["name"], "assembly-${{ matrix.platform }}")
        self.assertEqual(assembly["steps"][upload]["with"]["if-no-files-found"], "error")
        self.assertTrue((ROOT / "scripts/ci/assembly.py").is_file())

    def test_release_credentials_are_scoped_to_maven_publication(self):
        release = workflow("release.yml")
        protected = {name: job["environment"] for name, job in release["jobs"].items()
                     if "environment" in job}
        self.assertEqual(protected, {"publish": "maven-central", "central-test": "maven-central"})
        for name in ("release.yml", "build-artifacts.yml"):
            text = (ROOT / ".github/workflows" / name).read_text()
            for obsolete in ("DOCKERHUB_", "IMAGE_REPOSITORY", "docker/build.sh", "docker-hub"):
                self.assertNotIn(obsolete, text)


if __name__ == "__main__":
    unittest.main()
