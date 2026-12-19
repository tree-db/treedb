"""Run bounded release tests and derive evidence from Go's JSON events."""

import argparse
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time

SHARDS = 4
# Separate substantial packages before distributing the rest in stable order.
HEAVY_PACKAGES = [
    ("treedb.dev/collections", "treedb.dev/engine/page"),
    ("treedb.dev/engine/db", "treedb.dev/engine/mvcc"),
    ("treedb.dev/internal/storagefuzz", "treedb.dev/engine/caching"),
    ("treedb.dev/sql", "treedb.dev/engine/kv", "treedb.dev/protocol/mongo_gateway"),
]
STORAGE = [
    ("./engine/db", ("TestVacuumOnlineCatchupStress",)),
    ("./internal/storagefuzz", (
        "TestStorageCutMatrix", "TestStorageProcessKill",
        "TestStorageMaintenanceStress", "TestStorageFaultInjectStress",
        "TestStorageTruncationStress", "TestStorageEncryptionStress",
        "TestStorageEncryptionProcessKillStress", "TestStorageEncryptionPITRStress",
        "TestStorageEncryptionKeyRotationStress", "TestStorageEncryptionFaultInjectStress",
        "TestCOWPressureEvictionFuzz", "TestCOWProcessKillStress", "TestPITRBackupRestoreFuzz",
    )),
    ("./collections", (
        "TestStorageCollectionsStress", "TestStorageCollectionsEncryptionStress",
        "TestStorageCollectionsEncryptionKeyRotationStress", "TestStorageIndexParityStress",
        "TestStorageTCATruncationStress", "TestStorageCollectionsBufferedCrashReopen",
    )),
    ("./engine/mvcc", ("TestStorageMVCCStress",)),
    ("./sql", ("TestStorageSQLMVCCStress",)),
    ("./protocol/mongo_gateway", ("TestStorageCluster2PCChangeStreamStress",)),
]
STORAGE_RACE = [
    ("./internal/storagefuzz", ("TestStorageRaceStress", "TestCOWConcurrentRaceChaos")),
    ("./internal/storagefuzz", ("TestStorageEncryptionStress/concurrent_race_chaos_stress",)),
    ("./collections", ("TestStorageCollectionsStress", "TestStorageCollectionsEncryptionStress")),
    ("./engine/mvcc", ("TestStorageMVCCRaceStress",)),
    ("./sql", ("TestStorageSQLMVCCRaceStress",)),
    ("./protocol/mongo_gateway", ("TestStorageCluster2PCChangeStreamRaceStress",)),
]
REQUIRED_CHILDREN = {
    "TestStorageMVCCRaceStress": ("cmdwal_durable_inline", "cmdwal_relaxed_pointers"),
    "TestStorageSQLMVCCRaceStress": ("cmdwal_durable_row", "cmdwal_relaxed_row", "wal_off_relaxed_json"),
    "TestVacuumOnlineCatchupStress": (
        "vacuum_online_catchup_durable", "vacuum_online_catchup_nowal",
    ),
    "TestStorageMaintenanceStress": (
        "compact_index_nowal_stress", "bg_storage_compaction_durable",
    ),
    "TestStorageRaceStress": (
        "stress_cmdwal_durable", "stress_cmdwal_relaxed",
        "stress_nowal_fast", "stress_semantic_cow_relaxed",
    ),
    "TestStorageMVCCStress": ("primary_only_generation_retention_deep",),
    "TestStorageCluster2PCChangeStreamStress": ("2PCChaosStress", "ChangeStreamResumeStress"),
}
PRIMARY = {
    "primary-lifecycle": [("./engine/mvcc", (
        "TestCommitAtPrimaryOnlyRetainsActualDataGeneration",
        "TestCommitAtDurablePrimarySinglePhysicalFenceV6",
    ))],
    "primary-process-kill": [("./.github/release/c", ("TestPrimaryMVCCProcessKill",))],
    "primary-recovery": [("./engine/mvcc", ("TestPrimaryReplacementReusesDurableRawLeafPrefix",))],
    "primary-concurrent-stress": [("./.github/release/c", ("TestPrimaryMVCCConcurrentStress",))],
}

# Do not override built-in per-scenario seeds, which include distinct SQL and
# Mongo histories. The raw event log retains the subtest names and replay logs.
TEST_ENV = {
    "GOENV": "off",
    "GOFLAGS": "",
    "GOTOOLCHAIN": "local",
    "GOWORK": "off",
    "TREEDB_FUZZ_SEED": "",
    "TREEDB_STORAGEFUZZ_SEED": "",
}


def run_output(args, **kwargs):
    return subprocess.check_output(args, text=True, timeout=120, **kwargs).strip()


def inventory(env):
    packages = run_output(["go", "list", "-race", "./..."], env=env).splitlines()
    if len(packages) < SHARDS or len(packages) != len(set(packages)):
        raise ValueError("incomplete or duplicate Go package inventory")
    return sorted(packages)


def partition(packages, shard):
    anchored = {package for group in HEAVY_PACKAGES for package in group}
    rest = sorted(set(packages) - anchored)
    return sorted(set(packages).intersection(HEAVY_PACKAGES[shard])) + rest[shard::SHARDS]


def assess(stream, packages, required):
    terminals = {}
    outcomes = {}
    no_test_files = set()
    errors = []
    expected = set(packages)
    unexpected = set()
    build_failures = set()
    for line in stream:
        event = json.loads(line)
        action = event["Action"]
        if action == "build-fail":
            build_failures.add(event["ImportPath"])
        package = event.get("Package")
        if package is None:  # The raw JSONL also retains Go build output.
            continue
        if package not in expected:
            unexpected.add(package)
            continue
        if action == "output" and "[no test files]" in event.get("Output", ""):
            no_test_files.add(package)
        if action not in ("pass", "fail", "skip"):
            continue
        name = event.get("Test")
        key = package, name
        if name is None:
            if package in terminals:
                errors.append(f"duplicate package result: {package}")
            terminals[package] = action
        else:
            # A package-wide test stream can contain repeated subtest run names.
            # Preserve any skip or failure when checking required tests.
            if outcomes.get(key, "pass") == "pass":
                outcomes[key] = action
            if action == "fail":
                errors.append(f"{package}/{name}: fail")

    errors.extend(f"{path}: build failed" for path in sorted(build_failures))
    errors.extend(f"unexpected package: {package}" for package in sorted(unexpected))
    for package in packages:
        status = terminals.get(package, "missing package result")
        if status != "pass" and (status != "skip" or package not in no_test_files):
            errors.append(f"{package}: {status}")
    for package, name in required:
        status = outcomes.get((package, name), "missing")
        if status != "pass":
            errors.append(f"{package}/{name}: {status}")

    counts = dict.fromkeys(packages, 0)
    skips = {}
    for (package, name), outcome in outcomes.items():
        if package not in counts:
            continue
        if outcome == "pass":
            counts[package] += 1
        if outcome == "skip":
            skips.setdefault(package, []).append(name)
            if (package, name) not in required and any(
                pkg == package and name.startswith(parent + "/") for pkg, parent in required
            ):
                errors.append(f"{package}/{name}: skip")
    return {
        "packages": counts,
        "skips": skips,
        "packages_without_tests": sorted(no_test_files),
        "required": {f"{package}/{name}": outcomes.get((package, name), "missing")
                     for package, name in required},
        "errors": errors,
    }


def run_tests(name, packages, required, flags, env, out):
    timeout_seconds = (140 if name == "race" else 35) * 60
    command = ["go", "test", "-json", "-trimpath", "-count=1", "-timeout=100m" if name == "race" else "-timeout=15m",
               *flags, *packages]
    print(f"{name}: {command}", flush=True)
    started = time.monotonic()
    event_file = out / f"{name}.jsonl"
    with event_file.open("w", encoding="utf-8") as stdout, \
            (out / f"{name}.stderr").open("w", encoding="utf-8") as stderr:
        with subprocess.Popen(command, env=env, stdout=stdout, stderr=stderr,
                              start_new_session=True) as process:
            try:
                status = process.wait(timeout=timeout_seconds)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
                status = "timeout"

    with event_file.open(encoding="utf-8") as stream:
        try:
            result = assess(stream, packages, required)
        except ValueError as error:
            result = {"errors": [f"invalid Go events: {error}"]}
    if status != 0:
        result["errors"].append(f"go test exited with {status}")
    print(f"{name}: " + ("; ".join(result["errors"]) if result["errors"] else "pass"), flush=True)
    return {
        **result, "command": command, "timeout_seconds": timeout_seconds,
        "elapsed_seconds": round(time.monotonic() - started, 2), "exit": status,
    }


def select_tests(label, inventory_cases, flags, env, out):
    runs = []
    for index, (path, names) in enumerate(inventory_cases):
        package = run_output(["go", "list", *flags, path], env=env)
        # Go's -run expressions operate on slash-separated test-name levels.
        if len(names) == 1 and "/" in names[0]:
            selector = "/".join(f"^{re.escape(part)}$" for part in names[0].split("/"))
        else:
            selector = "^(" + "|".join(re.escape(name) for name in names) + ")$"
        required = [(package, name) for name in names]
        required.extend((package, f"{name}/{child}")
                        for name in names for child in REQUIRED_CHILDREN.get(name, ()))
        runs.append(run_tests(f"{label}-{index}", [package], required,
                              [*flags, "-run", selector], env, out))
    return runs


def write(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", choices=["race-shard", "release-race", "release-storage-stress",
                                        "release-mvcc"])
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--shard", type=int, choices=range(SHARDS))
    parser.add_argument("--shards-dir", type=Path)
    parser.add_argument("--go-parallel", type=int, choices=range(1, 17), default=2)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    stress = args.job == "release-storage-stress"
    env = {**os.environ, **TEST_ENV, "GOFLAGS": f"-p={args.go_parallel}", "CGO_ENABLED": "1",
           "TREEDB_STORAGEFUZZ_STRESS": "1" if stress else ""}
    metadata = {
        "mode": "candidate",
        "attempt": os.getenv("GITHUB_RUN_ATTEMPT"),
        "run": os.getenv("GITHUB_RUN_ID"),
        "commit": run_output(["git", "rev-parse", "HEAD"]),
        "tree": run_output(["git", "rev-parse", "HEAD^{tree}"]),
        "go_version": run_output(["go", "version"], env=env),
        "environment": {key: env[key] for key in (*TEST_ENV, "TREEDB_STORAGEFUZZ_STRESS")},
        "seed_source": "fixture defaults from the pinned commit",
    }
    if args.job == "race-shard":
        if args.shard is None:
            parser.error("race-shard requires --shard")
        packages = partition(inventory(env), args.shard)
        result = run_tests("race", packages, [], ["-race"], env, args.out)
        write(args.out / "shard.json", {**metadata, **result, "shard": args.shard})
        return bool(result["errors"])

    evidence = dict(metadata)
    if args.job == "release-race":
        if args.shards_dir is None:
            parser.error("release-race requires --shards-dir")
        packages = inventory(env)
        evidence["packages"] = {}
        evidence["shards"] = []
        for number in range(SHARDS):
            shard = json.loads(
                (args.shards_dir / f"release-race-shard-{number}" / "shard.json").read_text()
            )
            if (any(shard.get(key) != value for key, value in metadata.items())
                    or shard.get("shard") != number or shard.get("exit") != 0 or shard.get("errors")
                    or set(shard["packages"]) != set(partition(packages, number))
                    or any(type(count) is not int or count < 0 for count in shard["packages"].values())):
                raise ValueError(f"race shard {number} did not qualify")
            evidence["packages"].update(shard["packages"])
            evidence["shards"].append(shard)
        evidence["tests"] = {"race-suite": "pass"}
    else:
        if stress:
            suites = {"storage-stress": (STORAGE, []), "storage-stress-race": (STORAGE_RACE, ["-race"])}
        else:
            suites = {name: (tests, ["-race", "-tags=treedb_test"]) for name, tests in PRIMARY.items()}
        evidence["runs"] = {name: select_tests(name, tests, flags, env, args.out)
                            for name, (tests, flags) in suites.items()}
        evidence["tests"] = {
            name: ("fail" if any(run["errors"] for run in runs) else "pass")
            for name, runs in evidence["runs"].items()
        }
    write(args.out / "evidence.json", evidence)
    return "fail" in evidence["tests"].values()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(str(error))
