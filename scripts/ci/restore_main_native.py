"""Recover an evicted Storage bundle from a successful main CI ancestor."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import zipfile

import verify_native_reuse as reuse


REPOSITORY = "zilliztech/spark-milvus"


def api(path, *, output=subprocess.PIPE):
    return subprocess.run(
        ["gh", "api", f"repos/{REPOSITORY}/{path}"], check=True, stdout=output, timeout=300
    ).stdout


def candidates(platform):
    # Only main pushes can provide a bundle. Exclude forks, PRs, queue builds,
    # tags and manual workflows even when they use the same artifact names.
    path = "actions/workflows/ci.yml/runs?branch=main&event=push&status=success&per_page=10"
    runs = json.loads(api(path))["workflow_runs"]
    for run in sorted(runs, key=lambda item: item["run_number"], reverse=True):
        if (run["path"] != ".github/workflows/ci.yml" or run["event"] != "push"
                or run["status"] != "completed" or run["conclusion"] != "success"
                or run["head_branch"] != "main" or run["repository"]["full_name"] != REPOSITORY
                or run["head_repository"]["full_name"] != REPOSITORY):
            continue
        source = {"id": run["id"], "head_branch": "main", "head_sha": run["head_sha"],
                  "repository_id": run["repository"]["id"], "head_repository_id": run["head_repository"]["id"]}
        artifacts = json.loads(api(f"actions/runs/{run['id']}/artifacts?per_page=100"))["artifacts"]
        pairs = []
        for name in ("cache-inputs-" + platform, "native-" + platform):
            matches = [a for a in artifacts if a["name"] == name and a["expired"] is False
                       and a.get("workflow_run") == source]
            if len(matches) == 1:
                pairs.append(matches[0])
        if len(pairs) == 2:
            yield source, pairs[0], pairs[1]


def download(artifact, directory, filenames):
    archive = directory / "download.zip"
    with archive.open("wb") as stream:
        api(f"actions/artifacts/{artifact['id']}/zip", output=stream)
    reuse.require(artifact.get("digest") == "sha256:" + reuse.digest(archive),
                  "GitHub archive digest mismatch")
    with zipfile.ZipFile(archive) as bundle:
        reuse.require(sorted(bundle.namelist()) == sorted(filenames), "Unexpected archive entries")
        for name in filenames:
            with bundle.open(name) as source, (directory / name).open("wb") as target:
                shutil.copyfileobj(source, target)
    archive.unlink()


def restore(platform, revision, inputs, destination):
    # A cache miss must leave the ordinary source build a clean destination.
    expected = reuse.json_object(inputs, "Current cache inputs")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as work:
        root = Path(work)
        for source, index, artifact in candidates(platform):
            # Check the small fingerprint before downloading a multi-hundred MB JAR.
            download(index, root, ["native-cache-inputs.json"])
            previous = reuse.json_object(root / "native-cache-inputs.json", "Main cache inputs")
            if not reuse.same_json(expected, previous):
                continue
            producer = source["head_sha"]
            if not re.fullmatch("[0-9a-f]{40}", producer):
                continue
            if producer != revision:
                comparison = json.loads(api(f"compare/{producer}...{revision}?per_page=1"))
                if comparison["status"] != "ahead":
                    continue
            staged = root / "bundle"
            staged.mkdir()
            jar = f"milvus-native-{platform}.jar"
            download(artifact, staged, [jar, jar + ".properties", "abi.json", "cache-inputs.json"])
            reuse.verify(staged, inputs, platform)
            staged.rename(destination)
            print(f"Restored {platform} from main CI run {source['id']} at {producer}, "
                  f"artifact {artifact['id']} ({artifact['digest']})")
            return True
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", choices=reuse.PLATFORMS, required=True)
    parser.add_argument("--expected-cache-inputs", type=Path, required=True)
    parser.add_argument("--artifact", type=Path, required=True)
    args = parser.parse_args()
    try:
        hit = restore(args.platform, os.environ["GITHUB_SHA"], args.expected_cache_inputs, args.artifact)
    except (subprocess.SubprocessError, OSError, ValueError, KeyError, zipfile.BadZipFile,
            reuse.VerificationError) as error:
        print(f"Main native artifact unavailable ({type(error).__name__})")
        hit = False
    if not hit:
        print("No verified main bundle available. Building Storage from source.")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print(f"hit={str(hit).lower()}", file=output)


if __name__ == "__main__":
    main()
