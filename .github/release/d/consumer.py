"""Exercise a fresh module, two independent CLIs, and a cold tag download."""

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

EXPECTED = [("YQ==", {"n": 1}), ("Yg==", {"n": 2})]
ROOT = Path(__file__).resolve().parents[3]


def check_records(records):
    ordered = sorted(records, key=lambda item: item[0])
    if json.dumps(ordered, sort_keys=True, allow_nan=False) != json.dumps(EXPECTED, sort_keys=True):
        raise ValueError(f"unexpected documents: {records}")


def check_module(module, version):
    if (
        module["Path"] != "treedb.dev"
        or module["Version"] != version
        or "Replace" in module
        or not module.get("Sum")
    ):
        raise ValueError("unexpected module or replacement")


def run(*args, cwd=ROOT, env=None):
    try:
        return subprocess.check_output(args, cwd=cwd, text=True, env=env, timeout=900)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        if exc.output:
            print(exc.output, file=sys.stderr)
        raise


def stable(version):
    if not re.fullmatch(r"v0\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)", version):
        raise ValueError("expected a stable v0 module version")
    return tuple(map(int, version[1:].split(".")))


def build_external(directory, version, candidate):
    directory.mkdir()
    shutil.copyfile(Path(__file__).with_name("seed.go.txt"), directory / "main.go")
    run("go", "mod", "init", "example.org/probe", cwd=directory)
    run("go", "mod", "edit", f"-require=treedb.dev@{version}", cwd=directory)
    if candidate:
        run("go", "mod", "edit", f"-replace=treedb.dev={ROOT}", cwd=directory)
    run("go", "mod", "tidy", cwd=directory)
    module = json.loads(run("go", "list", "-m", "-json", "treedb.dev", cwd=directory))
    if candidate:
        if Path(module["Replace"]["Dir"]).resolve() != ROOT:
            raise ValueError("wrong local replacement")
    else:
        check_module(module, version)
    run("go", "run", "-trimpath", ".", "db", cwd=directory)
    run("go", "build", "-trimpath", "-o", "cli", "treedb.dev/cmd/treedb", cwd=directory)


def export(cli, db, path):
    run(cli, "collections-export-jsonl", db, "--out", path)
    return check_stream(path.read_bytes())


def check_stream(data):
    lines = data.splitlines(keepends=True)
    rows = [json.loads(line) for line in lines]
    if [row.get("type") for row in rows] != ["header", "collection", "doc", "doc", "trailer"]:
        raise ValueError("wrong export record sequence")
    header, schema, first, second, trailer = rows
    if (header.get("collections") != ["docs"] or header.get("version") != 1
            or schema.get("name") != "docs" or not schema.get("meta")
            or any(doc.get("collection") != "docs" for doc in (first, second))):
        raise ValueError("wrong schema or document collection")
    if (trailer.get("documents") != 2 or trailer.get("collections") != 1
            or trailer.get("sha256") != hashlib.sha256(b"".join(lines[1:-1])).hexdigest()):
        raise ValueError("wrong export counts or checksum")
    check_records([(row["id_b64"], row["doc"]) for row in (first, second)])
    return json.dumps(schema["meta"], sort_keys=True, allow_nan=False)


def local(tmp, previous, target):
    if stable(previous) >= stable(target):
        raise ValueError("previous stable version must precede target")
    run("go", "mod", "tidy", "-diff")
    run("go", "mod", "verify")
    if json.loads(run("go", "mod", "edit", "-json")).get("Replace"):
        raise ValueError("repository must not use replacements")
    run(
        "go",
        "test",
        "-trimpath",
        "-count=1",
        "./internal/repoguards",
        "./cmd/treedb",
        "./collections",
        "-run",
        "TestGoModAndArtifactHygiene|JSONL",
    )
    old, new = tmp / "old", tmp / "new"
    build_external(old, previous, False)
    build_external(new, target, True)
    export(new / "cli", new / "db", tmp / "reopened.jsonl")
    original = export(old / "cli", old / "db", tmp / "old.jsonl")
    run(
        new / "cli",
        "collections-import-jsonl",
        tmp / "fresh",
        "--in",
        tmp / "old.jsonl",
        "--command-wal",
    )
    if export(new / "cli", tmp / "fresh", tmp / "migrated.jsonl") != original:
        raise ValueError("migration changed collection metadata")
    for name in ("reopened", "migrated"):
        run(new / "cli", "collections-import-jsonl", tmp / ("verify-" + name),
            "--in", tmp / (name + ".jsonl"), "--command-wal")
    return ["module-hygiene", "external-build", "cli-reopen", "logical-migration"]


def check_origin(module, sha):
    if module.get("Origin", {}).get("Hash") != sha:
        raise ValueError("missing or mismatched module source commit")


def cold(tmp, version, sha):
    stable(version)
    env = dict(
        os.environ,
        GOMODCACHE=str(tmp / "cache"),
        GOBIN=str(tmp / "bin"),
        GOFLAGS="-modcacherw",
    )
    module = json.loads(
        run("go", "mod", "download", "-json", "treedb.dev@" + version, cwd=tmp, env=env)
    )
    check_module(module, version)
    check_origin(module, sha)
    refs = run(
        "git",
        "ls-remote",
        "https://github.com/tree-db/treedb.git",
        "refs/tags/" + version,
        "refs/tags/" + version + "^{}",
    )
    tags = {ref: oid for oid, ref in (row.split() for row in refs.splitlines())}
    tag = "refs/tags/" + version
    if tags.get(tag + "^{}", tags.get(tag)) != sha:
        raise ValueError("published tag or module changed")
    run(
        "go",
        "install",
        "-trimpath",
        "treedb.dev/cmd/treedb@" + version,
        cwd=tmp,
        env=env,
    )
    info = run("go", "version", "-m", tmp / "bin/treedb", cwd=tmp, env=env)
    if (
        not any(
            line.split() == ["mod", "treedb.dev", version, module["Sum"]]
            for line in info.splitlines()
        )
        or "=>" in info
    ):
        raise ValueError("installed CLI module mismatch")
    return ["cold-module-download", "cold-cli-install", "resolved-tag"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("slot", choices=["consumer-local", "consumer-cold"])
    args = parser.parse_args()
    os.environ.update(GOWORK="off", CGO_ENABLED="0", GOFLAGS="")
    request = json.loads(os.environ["REQUEST"])
    sha = request["engine_sha"]
    version = request["module_versions"]["engine"]
    if run("git", "rev-parse", "HEAD").strip() != sha:
        raise ValueError("wrong checkout")
    previous = os.environ.get("PREVIOUS", "")
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        tests = (
            local(tmp, previous, version)
            if args.slot == "consumer-local"
            else cold(tmp, version, sha)
        )
    Path("out").mkdir()
    Path("request.json").write_text(json.dumps(request))
    Path("out/evidence.json").write_text(
        json.dumps(
            {
                "mode": "candidate" if args.slot == "consumer-local" else "released",
                "tests": dict.fromkeys(tests, "pass"),
                "version": version,
                "previous": previous,
                "sha": sha,
            }
        )
    )


if __name__ == "__main__":
    main()
