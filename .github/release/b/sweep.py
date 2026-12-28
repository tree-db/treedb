"""Native package planner, streaming go test observer and final coverage check."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

ROLLUPS = {
    "treedb.dev/collections/TestColumnAggregateRollupAutoConsolidateOnQueryReady",
    "treedb.dev/collections/TestColumnAggregateRollupSingleReadConsolidation",
}
CERT_PACKAGE = "treedb.dev/internal/compactioncert"
CERT_TEST = CERT_PACKAGE + "/TestRunSmokeFullScenario"
SHARDS = 4


def split(names, count):
    if len(names) != len(set(names)) or len(names) < count or "treedb.dev" not in names:
        raise ValueError("invalid package inventory")
    return [names[i::count] for i in range(count)]


def identity():
    return [os.getenv(k) for k in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "GITHUB_SHA")]


def validate(names, parts, platform):
    counts = {}
    passed = set()
    for planned, report in zip(split(names, len(parts)), parts, strict=True):
        if report.get("identity") != identity():
            raise ValueError("stale shard")
        if set(planned) != set(report["packages"]):
            raise ValueError("shard assignment mismatch")
        if any(type(n) is not int or n < 0 for n in report["packages"].values()):
            raise ValueError("invalid test count")
        for name in report["passed"]:
            pkg = name.rsplit("/", 1)[0]
            if name not in ROLLUPS | {CERT_TEST} or not report["packages"].get(pkg):
                raise ValueError("required test is outside its shard")
        counts.update(report["packages"])
        passed.update(report["passed"])
    if CERT_PACKAGE not in counts or CERT_TEST not in passed:
        raise ValueError("missing continuous-writer certificate")
    if not sum(counts.values()):
        raise ValueError("no tests ran")
    if platform == "windows" and not ROLLUPS <= passed:
        raise ValueError("missing Windows rollup passes")
    return counts


def run(*args, **kw):
    print("+", *args, flush=True)
    subprocess.run(args, check=True, **kw)


def inventory():
    return sorted(
        subprocess.check_output(["go", "list", "./..."], text=True).splitlines()
    )


def observe(names, output):
    counts = {}
    passed, skipped = set(), set()
    # Keep unrelated test processes off the runner during the timed workload.
    groups = [[name for name in names if name != CERT_PACKAGE]]
    if CERT_PACKAGE in names:
        groups.insert(0, [CERT_PACKAGE])
    failed = False
    with (
        open(output.with_suffix(".log"), "wb") as log,
        open(output.with_suffix(".jsonl"), "wb") as events,
    ):
        for group in groups:
            if not group:
                continue
            results, ok = observe_group(group, log, events, passed, skipped)
            counts.update(results)
            failed |= not ok
    if failed or (CERT_PACKAGE in names and CERT_TEST not in passed):
        raise ValueError("failed or missing package results")
    output.write_text(
        json.dumps(
            {"identity": identity(), "packages": counts, "passed": sorted(passed), "skipped": sorted(skipped)}
        )
    )


def observe_group(names, log, events, passed, skipped):
    counts = dict.fromkeys(names, 0)
    finished = set()
    failed = False
    with subprocess.Popen(
        ["go", "test", "-trimpath", "-json", "-count=1", "-timeout=60m", *names],
        stdout=subprocess.PIPE,
    ) as proc:
        for line in proc.stdout:
            events.write(line)
            event = json.loads(line)
            pkg, test, action = event.get("Package"), event.get("Test"), event["Action"]
            if action in ("output", "build-output"):
                log.write(event["Output"].encode())
            if action == "fail":
                failed = True
                print("FAIL", pkg, test, file=sys.stderr)
            if action not in ("pass", "skip"):
                continue
            if pkg not in counts or pkg in finished:
                raise ValueError(f"unexpected result for {pkg}")
            if not test:
                if action == "skip" and counts[pkg]:
                    raise ValueError(f"unexpected package result {pkg}")
                finished.add(pkg)
            elif action == "pass":
                counts[pkg] += 1
                if pkg + "/" + test in ROLLUPS | {CERT_TEST}:
                    passed.add(pkg + "/" + test)
            else:
                skipped.add(pkg + "/" + test)
        return counts, proc.wait() == 0 and not failed and finished == set(names)


def linux_checks():
    pure = dict(os.environ, CGO_ENABLED="0")
    run(
        "go",
        "test",
        "-trimpath",
        "-short",
        "-count=1",
        "-timeout=60m",
        "./...",
        env=pure,
    )
    run("go", "vet", "-trimpath", "./...", env=pure)
    for target, arch in (("darwin", "arm64"), ("windows", "amd64")):
        run(
            "go",
            "build",
            "-trimpath",
            "./...",
            env=dict(pure, GOOS=target, GOARCH=arch),
        )
    tracked = subprocess.check_output(["git", "ls-files", "-z"]).decode().split("\0")
    mods = [p for p in tracked if p.endswith("/go.mod")]
    expected_mods = [
        "internal/typedcolumn/simdgen/go.mod",
        "query/simdgen/go.mod",
    ]
    if mods != expected_mods:
        raise ValueError(f"review nested modules: {mods}")
    for mod in mods:
        run(
            "go",
            "test",
            "-trimpath",
            "-count=1",
            "./...",
            cwd=str(Path(mod).parent),
            env=pure,
        )
    files = [p for p in tracked if p.endswith(".go")]
    for offset in range(0, len(files), 100):
        bad = subprocess.check_output(
            ["gofmt", "-l", *files[offset : offset + 100]], text=True
        )
        if bad:
            raise ValueError("unformatted files: " + bad)


def main():
    os.umask(0o022)
    parser = argparse.ArgumentParser()
    parser.add_argument("platform", choices=["linux", "macos", "windows"])
    parser.add_argument("--shard", type=int, choices=range(SHARDS))
    args = parser.parse_args()
    names = inventory()
    parts_dir = Path(os.environ["RUNNER_TEMP"]) / "parts"
    if args.shard is not None:
        parts_dir.mkdir(exist_ok=True)
        observe(split(names, SHARDS)[args.shard], parts_dir / f"part-{args.shard}.json")
        return
    parts = [
        json.loads((parts_dir / f"part-{i}.json").read_bytes()) for i in range(SHARDS)
    ]
    counts = validate(names, parts, args.platform)
    tests = {"native-suite": "pass"}
    if args.platform == "windows":
        tests.update(dict.fromkeys(ROLLUPS, "pass"))
    if args.platform == "linux":
        linux_checks()
        tests.update(
            dict.fromkeys(
                [
                    "pure-go-short",
                    "vet",
                    "format",
                    "cross-darwin-arm64",
                    "cross-windows-amd64",
                    "nested-generators",
                ],
                "pass",
            )
        )
    Path("out").mkdir(exist_ok=True)
    Path("out/evidence.json").write_text(
        json.dumps(
            {
                "mode": "candidate",
                "tests": tests,
                "packages": counts,
                "skipped": [p["skipped"] for p in parts],
            },
            sort_keys=True,
        )
    )
    print(len(names), "packages;", sum(counts.values()), "passing test events")


if __name__ == "__main__":
    main()
