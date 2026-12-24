"""Versioned TreeDB release evidence. This command only reads GitHub."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import zipfile

VERSION = 1
REPOS = {
    "engine": "tree-db/treedb",
    "cluster": "tree-db/treedb-distributed",
    "bench": "tree-db/treedb-bench",
    "mcp": "tree-db/treedb-repo-mcp",
}
REQUEST_FIELDS = {
    "schema_version", "release_id", "engine_sha", "cluster_sha",
    "consumer_shas", "module_versions", "policy_sha256",
}
RECEIPT_FIELDS = {"schema_version", "request", "workflow", "job", "slot", "tests", "artifacts"}
SHA = r"[a-f0-9]{40}"
DIGEST = r"[a-f0-9]{64}"
TOKEN = r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}"
NUMBER = r"(?:0|[1-9][0-9]*)"
PRE = rf"(?:{NUMBER}|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
BUILD = r"[0-9A-Za-z-]+"
SEMVER = rf"v{NUMBER}\.{NUMBER}\.{NUMBER}(?:-{PRE}(?:\.{PRE})*)?(?:\+{BUILD}(?:\.{BUILD})*)?"
MAX_ARCHIVE_BYTES = 256 * 1024 * 1024
MAX_JSON_BYTES = 16 * 1024 * 1024


class ContractError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise ContractError(message)


def matches(value, pattern):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def positive(value):
    return type(value) is int and value > 0


def fields(value, expected, label):
    require(isinstance(value, dict) and value.keys() == expected, f"invalid {label} fields")


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, f"duplicate JSON key: {key}")
        result[key] = value
    return result


def parse_json(data):
    require(len(data) <= MAX_JSON_BYTES, "JSON exceeds size limit")
    return json.loads(data, object_pairs_hook=unique_object)


def load(path):
    return parse_json(Path(path).read_bytes())


def digest(data):
    return hashlib.sha256(data).hexdigest()


def write(value, path=None):
    encoded = json.dumps(value, indent=2, sort_keys=True) + "\n"
    if path is None:
        print(encoded, end="")
    else:
        Path(path).write_text(encoded, encoding="utf-8")


def check_request(request, policy_sha256=None):
    fields(request, REQUEST_FIELDS, "request")
    require(type(request["schema_version"]) is int and request["schema_version"] == VERSION,
            "unsupported request version")
    require(matches(request["release_id"], TOKEN), "invalid release ID")
    require(matches(request["engine_sha"], SHA), "invalid engine SHA")
    fields(request["consumer_shas"], {"cluster", "bench", "mcp"}, "consumer SHA")
    for consumer, sha in request["consumer_shas"].items():
        require(matches(sha, SHA), f"invalid {consumer} SHA")
    require(request["cluster_sha"] == request["consumer_shas"]["cluster"], "cluster SHA mismatch")
    fields(request["module_versions"], REPOS.keys(), "module version")
    for name, version in request["module_versions"].items():
        require(matches(version, SEMVER), f"invalid {name} module version")
    require(matches(request["policy_sha256"], DIGEST), "invalid policy digest")
    if policy_sha256 is not None:
        require(request["policy_sha256"] == policy_sha256, "policy digest mismatch")


def check_tests(tests, required_tests, allowed_skips=()):
    require(isinstance(tests, dict) and tests, "zero test results")
    for test in required_tests:
        require(tests.get(test) == "pass", f"required test missing or did not pass: {test}")
    for test, outcome in tests.items():
        require(isinstance(test, str) and test.strip(), "empty test name")
        require(outcome in ("pass", "skip", "fail"), f"invalid test outcome: {test}")
        require(outcome != "fail", f"failed test: {test}")
        require(outcome != "skip" or test in allowed_skips, f"undocumented test skip: {test}")


def check_receipt(receipt, request, required_tests, allowed_skips=()):
    require(receipt.get("request") == request, "receipt request does not match pinned input")
    check_tests(receipt.get("tests"), required_tests, allowed_skips)


def check_packages(packages, expected):
    require(isinstance(packages, dict), "missing package results")
    missing = sorted(expected.keys() - packages.keys())
    extra = sorted(packages.keys() - expected.keys())
    require(not missing and not extra, f"package inventory mismatch: missing {missing}; extra {extra}")
    for package, minimum in expected.items():
        count = packages[package]
        require(type(count) is int and count >= minimum, f"zero or invalid test count: {package}")


def make_receipt(args):
    request = load(args.request)
    check_request(request)
    require(matches(args.slot, TOKEN) and matches(args.tree_sha, SHA), "invalid slot or source tree")
    workflow = {
        "repository": os.environ["GITHUB_REPOSITORY"],
        "ref": os.environ["GITHUB_WORKFLOW_REF"],
        "sha": os.environ["GITHUB_WORKFLOW_SHA"],
        "event": os.environ["GITHUB_EVENT_NAME"],
        "run_id": int(os.environ["GITHUB_RUN_ID"]),
        "run_attempt": int(os.environ["GITHUB_RUN_ATTEMPT"]),
        "tree_sha": args.tree_sha,
    }
    source = os.environ["GITHUB_SHA"]
    require(source == workflow["sha"], "workflow and source commit differ")
    require(positive(workflow["run_id"]) and positive(workflow["run_attempt"]), "invalid run identity")
    artifacts = {}
    tests = None
    for artifact in args.artifact:
        path = Path(artifact)
        require(matches(path.name, TOKEN) and path.name not in artifacts and path.name != "receipt.json",
                f"invalid or duplicate artifact: {path.name}")
        data = path.read_bytes()
        require(data, f"empty artifact: {path.name}")
        artifacts[path.name] = digest(data)
        if path.name == "evidence.json":
            tests = parse_json(data).get("tests")
    require(isinstance(tests, dict), "evidence.json must contain a tests object")
    write({"schema_version": VERSION, "request": request, "workflow": workflow,
           "job": args.slot, "slot": args.slot, "tests": tests, "artifacts": artifacts}, args.out)


class GitHub:
    def __init__(self):
        self.cache = {}

    def api(self, path):
        if path not in self.cache:
            # A fixed host and validated paths keep receipt data out of command options and URLs.
            self.cache[path] = subprocess.run(
                ["gh", "api", "--hostname", "github.com", path],
                check=True, stdout=subprocess.PIPE, timeout=90,
            ).stdout
        return self.cache[path]

    def json(self, path):
        return parse_json(self.api(path))

    def download(self, path, size):
        with tempfile.TemporaryFile() as archive:
            subprocess.run(["gh", "api", "--hostname", "github.com", path],
                           check=True, stdout=archive, timeout=90)
            require(archive.tell() == size, "GitHub artifact size mismatch")
            archive.seek(0)
            return archive.read()


def api_list(body, key):
    members = body[key]
    require(isinstance(members, list) and body["total_count"] == len(members),
            f"incomplete GitHub {key} response")
    return members


def unique_match(items, key, value, label):
    found = [item for item in items if item.get(key) == value]
    require(len(found) == 1, f"missing or duplicate {label}: {value}")
    return found[0]


def check_job(jobs, name, run_id, attempt, sha, required_steps=()):
    job = unique_match(jobs, "name", name, "GitHub job")
    require(positive(job.get("id")) and job.get("run_id") == run_id
            and job.get("run_attempt") == attempt and job.get("head_sha") == sha,
            f"stale GitHub job: {name}")
    require(job.get("status") == "completed" and job.get("conclusion") == "success",
            f"GitHub job did not pass: {name}")
    for step in required_steps:
        result = unique_match(job["steps"], "name", step, "GitHub step")
        require(result.get("status") == "completed" and result.get("conclusion") == "success",
                f"GitHub step did not pass: {step}")
    return job


def check_checksums(data, artifacts, minimum):
    assets = {}
    for line in data.decode("utf-8").splitlines():
        entry = re.fullmatch(rf"({DIGEST}) [ *]({TOKEN})", line)
        require(entry is not None, "invalid SHA256SUMS entry")
        checksum, name = entry.groups()
        require(name not in {"evidence.json", "release-manifest.json", "SHA256SUMS"}
                and name not in assets and artifacts.get(name) == checksum,
                f"SHA256SUMS does not match a unique uploaded asset: {name}")
        assets[name] = checksum
    require(set(artifacts) - {"SHA256SUMS", "evidence.json", "release-manifest.json"} == set(assets),
            "unlisted asset outside SHA256SUMS")
    require(len(assets) >= minimum, "SHA256SUMS omits required release assets")
    return assets


def check_archive(archive, archive_digest, rule, workflow, slot, request, policy):
    require(len(archive) <= MAX_ARCHIVE_BYTES, "artifact archive exceeds size limit")
    require(archive_digest == "sha256:" + digest(archive), "GitHub artifact digest mismatch")
    with zipfile.ZipFile(io.BytesIO(archive)) as bundle:
        members = bundle.infolist()
        names = {member.filename for member in members}
        require(len(names) == len(members) and all(matches(name, TOKEN) for name in names),
                "artifact contains duplicate or invalid member names")
        require(sum(member.file_size for member in members) <= MAX_ARCHIVE_BYTES,
                "uncompressed artifact exceeds size limit")
        require({"receipt.json", "evidence.json"} <= names, "missing receipt.json or evidence.json")
        for name in ("receipt.json", "evidence.json"):
            require(bundle.getinfo(name).file_size <= MAX_JSON_BYTES, f"{name} exceeds size limit")
        receipt = parse_json(bundle.read("receipt.json"))
        fields(receipt, RECEIPT_FIELDS, "receipt")
        require(type(receipt["schema_version"]) is int and receipt["schema_version"] == VERSION,
                "unsupported receipt version")
        require(receipt["workflow"] == workflow and receipt["slot"] == slot and receipt["job"] == slot,
                "receipt workflow, source tree or job does not match GitHub")
        check_receipt(receipt, request, rule["tests"], rule.get("allowed_test_skips", {}))
        fields(receipt["artifacts"], names - {"receipt.json"}, "artifact manifest")
        require(set(rule.get("outputs", [])) <= receipt["artifacts"].keys(), "missing required outputs")
        for name, sha256 in receipt["artifacts"].items():
            require(bundle.getinfo(name).file_size > 0 and sha256 == digest(bundle.read(name)),
                    f"artifact member size or digest mismatch: {name}")
        if "release-manifest.json" in rule.get("outputs", []):
            manifest = parse_json(bundle.read("release-manifest.json"))
            repo_key = rule["repository"]
            expected = {"schema_version": VERSION, "request": request, "repository": REPOS[repo_key],
                        "commit": request["consumer_shas"][repo_key], "tag": request["module_versions"][repo_key]}
            require(manifest == expected and type(manifest["schema_version"]) is int,
                    "invalid release manifest or mismatched publication identity")
            check_request(manifest["request"])
        assets = None
        if "minimum_checksummed_assets" in rule:
            assets = check_checksums(bundle.read("SHA256SUMS"), receipt["artifacts"], rule["minimum_checksummed_assets"])
            if rule["repository"] == "mcp":
                version = request["module_versions"]["mcp"]
                expected = {f"treedb-repo-mcp_{version}_{target}.tar.gz"
                            for target in policy["mcp_archive_targets"]}
                require(assets.keys() == expected, "wrong MCP archive targets or version")
        evidence = parse_json(bundle.read("evidence.json"))
        require(evidence.get("tests") == receipt["tests"], "receipt and evidence test results differ")
        require(evidence.get("mode") == rule["mode"], "wrong release qualification mode")
        if rule.get("package_inventory"):
            check_packages(evidence.get("packages"), policy["native_packages"])
        return assets


def verify_slot(rule, pin, request, slot, github, policy):
    fields(pin, {"run_id", "run_attempt"}, "run pin")
    run_id, attempt = pin["run_id"], pin["run_attempt"]
    require(positive(run_id) and positive(attempt), "run ID and attempt must be positive integers")
    repo = REPOS[rule["repository"]]
    sha = request["engine_sha"] if rule["repository"] == "engine" else request["consumer_shas"][rule["repository"]]
    path = ".github/workflows/" + rule["workflow"]
    if slot == "consumer-cold":
        require(rule["tag"] == "engine", "cold evidence requires the engine tag")
        source = request["module_versions"]["engine"]
        ref = "refs/tags/" + source
    else:
        source = rule["branch"]
        ref = "refs/heads/" + source
    base = f"/repos/{repo}/actions/runs/{run_id}"
    attempt_url = f"{base}/attempts/{attempt}"
    latest = github.json(base)
    require(latest.get("id") == run_id and latest.get("run_attempt") == attempt
            and latest.get("status") == "completed", "GitHub run attempt was superseded or is unfinished")
    run = github.json(attempt_url)
    require(run.get("id") == run_id and run.get("run_attempt") == attempt, "stale GitHub run or attempt")
    require(run.get("head_sha") == sha and run.get("head_branch") == source,
            "GitHub run has the wrong source SHA or branch")
    require(run.get("path") in (path, f"{path}@{ref}") and run.get("event") in rule["events"],
            "GitHub run has the wrong workflow or event")
    require(run["repository"]["full_name"] == repo and run["head_repository"]["full_name"] == repo,
            "GitHub run repository or head repository differs")
    require(run.get("status") == "completed" and run.get("conclusion") in rule["run_conclusions"],
            "GitHub run did not reach an allowed completion")
    workflow_id = run.get("workflow_id")
    require(positive(workflow_id), "missing GitHub workflow ID")
    definition = github.json(f"/repos/{repo}/actions/workflows/{workflow_id}")
    require(definition.get("id") == workflow_id and definition.get("state") == "active"
            and definition.get("path") == path, "GitHub workflow is disabled or differs")
    jobs = api_list(github.json(f"{attempt_url}/jobs?per_page=100"), "jobs")
    require(len({job.get("id") for job in jobs}) == len(jobs), "duplicate GitHub job ID")
    job = check_job(jobs, rule.get("job", slot), run_id, attempt, sha, rule.get("steps", []))
    for shard in rule.get("shard_jobs", []):
        check_job(jobs, shard, run_id, attempt, sha)
    result = {
        "repository": repo, "run_id": run_id, "run_attempt": attempt,
        "job_id": job["id"], "required_job_count": 1 + len(rule.get("shard_jobs", [])),
    }
    if rule.get("api_only"):
        return result
    tree_sha = github.json(f"/repos/{repo}/git/commits/{sha}")["tree"]["sha"]
    require(matches(tree_sha, SHA), "invalid GitHub source tree")
    workflow = {
        "repository": repo, "ref": f"{repo}/{path}@{ref}", "sha": sha,
        "event": run["event"], "run_id": run_id, "run_attempt": attempt, "tree_sha": tree_sha,
    }
    artifacts = api_list(github.json(f"{base}/artifacts?name={slot}&per_page=100"), "artifacts")
    artifact = unique_match(artifacts, "name", slot, "GitHub artifact")
    artifact_id = artifact.get("id")
    require(positive(artifact_id) and artifact.get("expired") is False, "artifact unavailable or expired")
    artifact_run = artifact["workflow_run"]
    require(artifact_run.get("id") == run_id and artifact_run.get("head_sha") == sha,
            "artifact is from a different run or commit")
    size = artifact.get("size_in_bytes")
    require(positive(size) and size <= MAX_ARCHIVE_BYTES, "invalid GitHub artifact size")
    archive = github.download(f"/repos/{repo}/actions/artifacts/{artifact_id}/zip", size)
    require(len(archive) == size, "GitHub artifact size mismatch")
    assets = check_archive(archive, artifact.get("digest"), rule, workflow, slot, request, policy)
    if assets is not None:
        result["assets"] = assets
    return dict(result, artifact_id=artifact_id, artifact_digest=artifact["digest"])


def verify(policy, phase, request, pins, github, engine_request=None):
    required = policy["phases"][phase]
    if engine_request is not None:
        require(phase.startswith("publish-"), "--engine-request applies only to downstream publication")
        identity = ("release_id", "engine_sha", "policy_sha256")
        require(all(request[key] == engine_request[key] for key in identity)
                and request["module_versions"]["engine"] == engine_request["module_versions"]["engine"],
                "downstream release changes the pinned engine release")
    require(isinstance(pins, dict), "run pins must be an object keyed by slot")
    evidence, errors, groups = {}, {}, {}
    for slot in required:
        try:
            require(slot in pins, "missing run pin")
            rule = policy["slots"][slot]
            if "run_group" in rule:
                group = rule["run_group"]
                require(groups.setdefault(group, pins[slot]) == pins[slot],
                        f"{group} job evidence spans multiple run attempts")
            if not rule.get("api_only") and "mode" not in rule:
                rule = dict(rule, mode="candidate" if phase == "pre-tag" else "released")
            if slot == "mcp-engine" and phase != "pre-tag":
                rule = dict(rule, run_conclusions=["success"])
            slot_request = engine_request if engine_request is not None and slot == "consumer-cold" else request
            evidence[slot] = verify_slot(rule, pins[slot], slot_request, slot, github, policy)
        except (ContractError, OSError, ValueError, TypeError, KeyError, AttributeError,
                subprocess.SubprocessError, zipfile.BadZipFile) as error:
            errors[slot] = str(error)
    if phase == "publish-mcp" and not errors:
        if evidence["mcp-packaging"]["assets"] != evidence["mcp-release"]["assets"]:
            errors["mcp-release"] = "release assets differ from qualified archives"
    return {"phase": phase, "release_id": request["release_id"], "passed": not errors,
            "evidence": evidence, "errors": errors}


def read_policy(path):
    data = Path(path).read_bytes().replace(b"\r\n", b"\n")
    policy = parse_json(data)
    require(type(policy["schema_version"]) is int and policy["schema_version"] == VERSION,
            "unsupported policy version")
    return policy, digest(data)


def make_request(args):
    _, policy_sha256 = read_policy(args.policy)
    request = {
        "schema_version": VERSION, "release_id": args.release_id,
        "engine_sha": args.engine_sha, "cluster_sha": args.cluster_sha,
        "consumer_shas": {repo: getattr(args, repo + "_sha") for repo in REPOS if repo != "engine"},
        "module_versions": {repo: getattr(args, repo + "_version") for repo in REPOS},
        "policy_sha256": policy_sha256,
    }
    check_request(request, policy_sha256)
    write(request, args.out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    request = commands.add_parser("request", help="Create a versioned release request")
    request.add_argument("--release-id", required=True)
    request.add_argument("--out", required=True)
    for repo in REPOS:
        request.add_argument(f"--{repo}-sha", required=True)
        request.add_argument(f"--{repo}-version", required=True)
    receipt = commands.add_parser("receipt", help="Bind producer outputs to the current GitHub job")
    receipt.add_argument("--slot", required=True)
    receipt.add_argument("--tree-sha", required=True)
    receipt.add_argument("--artifact", action="append", required=True)
    receipt.add_argument("--out", required=True)
    verifier = commands.add_parser("verify", help="Verify a phase against live GitHub results")
    verifier.add_argument("--phase", required=True)
    verifier.add_argument("--runs", required=True)
    verifier.add_argument("--engine-request", help="Original engine request when downstream pins have changed")
    for command in (receipt, verifier):
        command.add_argument("--request", required=True)
    for command in (request, verifier):
        command.add_argument("--policy", default=".github/release-policy.json")
    args = parser.parse_args()
    try:
        if args.command == "request":
            make_request(args)
        elif args.command == "receipt":
            make_receipt(args)
        else:
            policy, sha256 = read_policy(args.policy)
            require(args.phase in policy["phases"], f"unknown phase: {args.phase}")
            request = load(args.request)
            check_request(request, sha256)
            engine_request = None
            if args.engine_request:
                engine_request = load(args.engine_request)
                check_request(engine_request, sha256)
            result = verify(policy, args.phase, request, load(args.runs), GitHub(), engine_request)
            write(result)
            return 0 if result["passed"] else 1
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        print(f"release evidence: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
