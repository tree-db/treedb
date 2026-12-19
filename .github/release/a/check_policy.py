"""Compare release policy with the tracked Go package census and incumbent jobs."""
import argparse
from collections import defaultdict
from pathlib import Path
import re
import subprocess
import sys

from contract import ContractError, read_policy, require

JOB_LINE = re.compile(r"^  ([\w-]+):\s*(?:#.*)?$")
DISPLAY_NAME = re.compile(r"^    name: (.+)$")
STEP_LINE = re.compile(r"^      - name: (.+)$")
TEST_DECLARATION = re.compile(r"^func (?:Test(?!Main\b)|Example)[A-Z0-9_]?\w*\(", re.MULTILINE)


def check_workflows(root, policy):
    by_workflow = defaultdict(dict)
    for slot, rule in policy["slots"].items():
        if rule.get("api_only"):
            by_workflow[rule["workflow"]][rule.get("job", slot)] = set(rule["steps"])
    for workflow, expected in by_workflow.items():
        jobs = {}
        display_names = {}
        job = None
        in_jobs = False
        for line in (root / ".github" / "workflows" / workflow).read_text().splitlines():
            if line and not line[0].isspace() and not line.startswith("#"):
                in_jobs = line == "jobs:"
            if not in_jobs:
                continue
            match = JOB_LINE.fullmatch(line)
            if match:
                job = match[1]
                require(job not in jobs, f"duplicate workflow job: {workflow}: {job}")
                jobs[job] = set()
            match = DISPLAY_NAME.fullmatch(line)
            if job is not None and match:
                display_names[job] = match[1].strip("\"'")
            match = STEP_LINE.fullmatch(line)
            if job is not None and match:
                jobs[job].add(match[1])
        named_jobs = {display_names.get(key, key): steps for key, steps in jobs.items()}
        require(len(named_jobs) == len(jobs), f"duplicate workflow display name: {workflow}")
        jobs = named_jobs
        require(jobs.keys() == expected.keys(),
                f"workflow job drift in {workflow}: added {sorted(jobs.keys() - expected.keys())}; "
                f"missing {sorted(expected.keys() - jobs.keys())}")
        for job, steps in expected.items():
            require(steps <= jobs[job], f"workflow step drift in {workflow}/{job}: {sorted(steps - jobs[job])}")


def check_inventory(root, policy, tracked=None):
    if tracked is None:
        tracked = subprocess.check_output(
            ["git", "ls-files", "-z", "--", "*.go"], cwd=root, text=True,
        ).split("\0")
    sources = defaultdict(list)
    for name in filter(None, tracked):
        source = Path(name)
        if any(part in {"testdata", "vendor"} or part.startswith((".", "_"))
               for part in source.parent.parts):
            continue
        sources[source.parent.as_posix()].append(source)
    exclusions = policy["package_exclusions"]
    require(exclusions.keys() <= sources.keys() and all(exclusions.values()), "stale or undocumented package exclusion")
    inventory = {}
    for directory, files in sources.items():
        if directory in exclusions:
            continue
        package = "treedb.dev" if directory == "." else f"treedb.dev/{directory}"
        inventory[package] = int(any(
            file.name.endswith("_test.go") and TEST_DECLARATION.search((root / file).read_text())
            for file in files
        ))
    expected = policy["native_packages"]
    added = sorted(inventory.keys() - expected.keys())
    missing = sorted(expected.keys() - inventory.keys())
    require(not added and not missing, f"native package policy drift: uncovered {added}; removed {missing}")
    changed = sorted(package for package, minimum in inventory.items() if expected[package] != minimum)
    require(not changed, f"native package minimum test count drift: {changed}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    args = parser.parse_args()
    try:
        policy, _ = read_policy(args.root / ".github" / "release-policy.json")
        check_workflows(args.root, policy)
        check_inventory(args.root, policy)
    except (ContractError, OSError, subprocess.SubprocessError) as error:
        print(error, file=sys.stderr)
        return 1
    print(f"Release policy matches pinned incumbent workflows and {len(policy['native_packages'])} native packages")
    return 0


if __name__ == "__main__":
    sys.exit(main())
