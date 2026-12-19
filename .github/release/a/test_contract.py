import copy
import io
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from check_policy import check_inventory, check_workflows
from contract import (
    REPOS,
    ContractError,
    check_checksums,
    check_packages,
    check_receipt,
    check_request,
    digest,
    parse_json,
    read_policy,
    verify,
)


class GreenRunRegression(unittest.TestCase):
    def test_green_run_with_missing_shard(self):
        with self.assertRaisesRegex(ContractError, "engine/caching"):
            check_packages({"treedb.dev": 1}, {"treedb.dev": 1, "treedb.dev/engine/caching": 1})

    def test_green_run_with_skipped_required_test(self):
        request = {"consumer_shas": {"bench": "a" * 40}}
        receipt = {"request": request, "tests": {"required-test": "skip"}}
        with self.assertRaisesRegex(ContractError, "required-test"):
            check_receipt(receipt, request, {"required-test"})

    def test_green_run_with_stale_consumer(self):
        request = {"consumer_shas": {"bench": "a" * 40}}
        receipt = {"request": {"consumer_shas": {"bench": "b" * 40}},
                   "tests": {"required-test": "pass"}}
        with self.assertRaisesRegex(ContractError, "request"):
            check_receipt(receipt, request, {"required-test"})


ROOT = Path(__file__).resolve().parents[3]
FIXTURES = Path(__file__).with_name("fixtures")


class FixtureGitHub:
    """REST fixtures served separately from producer JSON and archive data."""

    def __init__(self, policy, request):
        self.policy = policy
        self.request = request
        self.pins = {}
        self.responses = {}
        self.downloads = {}
        self.next_id = 10

    def json(self, url):
        return self.responses[url]

    def download(self, url, size):
        return self.downloads[url]

    def add(self, slot, group=None, mode="candidate"):
        rule = self.policy["slots"][slot]
        repo_key = rule["repository"]
        repo = REPOS[repo_key]
        sha = self.request["engine_sha"] if repo_key == "engine" else self.request["consumer_shas"][repo_key]
        branch = self.request["module_versions"]["engine"] if slot == "consumer-cold" else rule["branch"]
        namespace = "tags" if slot == "consumer-cold" else "heads"
        workflow_path = ".github/workflows/" + rule["workflow"]
        if group is None:
            group = next((existing for existing in self.pins
                          if rule.get("run_group")
                          and self.policy["slots"][existing].get("run_group") == rule["run_group"]), None)
        if group is None:
            self.next_id += 1
            run_id = self.next_id
        else:
            run_id = self.pins[group]["run_id"]
        self.pins[slot] = {"run_id": run_id, "run_attempt": 1}
        base = f"/repos/{repo}/actions/runs/{run_id}"
        attempt = base + "/attempts/1"
        jobs_path = attempt + "/jobs?per_page=100"
        run = {
            "id": run_id, "run_attempt": 1, "head_sha": sha, "head_branch": branch,
            "path": workflow_path, "event": rule["events"][0], "status": "completed",
            "conclusion": "success", "workflow_id": run_id,
            "repository": {"full_name": repo}, "head_repository": {"full_name": repo},
        }
        self.responses[base] = copy.deepcopy(run)
        self.responses[attempt] = run
        self.responses[f"/repos/{repo}/actions/workflows/{run_id}"] = {
            "id": run_id, "state": "active", "path": workflow_path,
        }
        jobs = self.responses.setdefault(jobs_path, {"jobs": [], "total_count": 0})
        for name in (rule.get("job", slot), *rule.get("shard_jobs", [])):
            jobs["jobs"].append({
                "id": run_id * 100 + len(jobs["jobs"]), "name": name, "run_id": run_id,
                "run_attempt": 1, "head_sha": sha, "status": "completed", "conclusion": "success",
                "steps": [{"name": step, "status": "completed", "conclusion": "success"}
                          for step in rule.get("steps", [])],
            })
        jobs["total_count"] = len(jobs["jobs"])
        if rule.get("api_only"):
            return base, jobs_path
        tree_sha = "f" * 40
        self.responses[f"/repos/{repo}/git/commits/{sha}"] = {"tree": {"sha": tree_sha}}
        tests = dict.fromkeys(rule["tests"], "pass")
        evidence = {"tests": tests, "mode": rule.get("mode", mode)}
        if rule.get("package_inventory"):
            evidence["packages"] = self.policy["native_packages"].copy()
        outputs = {name: b"verified output\n" for name in rule.get("outputs", [])}
        if "release-manifest.json" in outputs:
            manifest = {"schema_version": 1, "request": self.request, "repository": repo,
                        "commit": sha, "tag": self.request["module_versions"][repo_key]}
            outputs["release-manifest.json"] = getattr(self, "manifest", json.dumps(manifest).encode())
        if "minimum_checksummed_assets" in rule:
            checksums = []
            for number in range(rule["minimum_checksummed_assets"]):
                asset = f"release-{number}.tar.gz"
                if repo_key == "mcp" and not getattr(self, "unnamed", False):
                    target = ("linux_amd64", "linux_arm64", "darwin_amd64", "darwin_arm64")[number]
                    asset = f"treedb-repo-mcp_{self.request['module_versions']['mcp']}_{target}.tar.gz"
                outputs[asset] = f"verified output {number}".encode() + getattr(self, "suffix", b"")
                checksums.append(f"{digest(outputs[asset])}  {asset}\n")
            outputs["SHA256SUMS"] = "".join(checksums).encode()
        outputs["evidence.json"] = json.dumps(evidence).encode()
        receipt = {
            "schema_version": 1, "request": self.request, "slot": slot, "job": slot, "tests": tests,
            "workflow": {"repository": repo, "ref": f"{repo}/{workflow_path}@refs/{namespace}/{branch}",
                         "event": run["event"], "sha": sha, "tree_sha": tree_sha, "run_id": run_id,
                         "run_attempt": 1},
            "artifacts": {name: digest(data) for name, data in outputs.items()},
        }
        outputs["receipt.json"] = json.dumps(receipt).encode()
        self.archive(base, repo, run_id, slot, sha, outputs)
        return base, jobs_path

    def archive(self, base, repo, run_id, slot, sha, files):
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as bundle:
            for name, contents in files.items():
                bundle.writestr(name, contents)
        data = archive.getvalue()
        artifact_id = run_id * 1000 + sum(1 for pin in self.pins.values() if pin["run_id"] == run_id)
        self.responses[f"{base}/artifacts?name={slot}&per_page=100"] = {
            "total_count": 1, "artifacts": [{
                "id": artifact_id, "name": slot, "expired": False, "size_in_bytes": len(data),
                "digest": "sha256:" + digest(data), "workflow_run": {"id": run_id, "head_sha": sha},
            }],
        }
        self.downloads[f"/repos/{repo}/actions/artifacts/{artifact_id}/zip"] = data


class QualificationTest(unittest.TestCase):
    def setUp(self):
        self.policy, self.policy_sha = read_policy(ROOT / ".github/release-policy.json")
        self.request = parse_json((FIXTURES / "request.json").read_bytes())
        check_request(self.request, self.policy_sha)
        self.github = FixtureGitHub(self.policy, self.request)

    def check(self, phase):
        return verify(self.policy, phase, self.request, self.github.pins, self.github)

    def add_phase(self, phase):
        for slot in self.policy["phases"][phase]:
            self.github.add(slot, mode="candidate" if phase == "pre-tag" else "released")

    def test_all_phases_have_a_positive_control(self):
        for phase in self.policy["phases"]:
            with self.subTest(phase=phase):
                self.github = FixtureGitHub(self.policy, self.request)
                self.add_phase(phase)
                result = self.check(phase)
                self.assertTrue(result["passed"], result)
                self.assertEqual(len(result["evidence"]), len(self.policy["phases"][phase]))

    def test_candidate_without_tag_and_failed_mcp_ui(self):
        self.add_phase("pre-tag")
        mcp_base, jobs = self.github.add("mcp-ui", group="mcp-engine")
        self.github.responses[mcp_base + "/attempts/1"]["conclusion"] = "failure"
        self.github.responses[jobs]["jobs"][-1]["conclusion"] = "failure"
        self.assertTrue(self.check("pre-tag")["passed"])
        self.assertIn("consumer-cold", self.check("post-tag")["errors"])
        self.assertIn("mcp-ui", self.check("publish-mcp")["errors"])
        self.assertIn("mcp-engine", self.check("publish-mcp")["errors"])

    def test_missing_actual_shard_even_when_run_green(self):
        self.add_phase("pre-tag")
        slot = "full-sweep-linux"
        run_id = self.github.pins[slot]["run_id"]
        jobs = self.github.responses[f"/repos/tree-db/treedb/actions/runs/{run_id}/attempts/1/jobs?per_page=100"]
        jobs["jobs"].pop(1)
        jobs["total_count"] -= 1
        self.assertIn("missing or duplicate GitHub job", self.check("pre-tag")["errors"][slot])

    def test_old_run_attempt_rejected_after_rerun(self):
        base, _ = self.github.add("consumer-cold")
        self.github.responses[base]["run_attempt"] = 2
        self.assertIn("superseded", self.check("post-tag")["errors"]["consumer-cold"])

    def test_rejects_api_pin_drift(self):
        for field, value in (("head_sha", "0" * 40), ("head_branch", "elsewhere"), ("head_branch", "main"),
                             ("path", ".github/workflows/elsewhere.yml"), ("event", "pull_request"),
                             ("conclusion", "cancelled")):
            with self.subTest(field=field):
                base, _ = self.github.add("consumer-cold")
                self.github.responses[base + "/attempts/1"][field] = value
                self.assertFalse(self.check("post-tag")["passed"])

    def test_disabled_workflow_and_duplicate_job_rejected(self):
        base, jobs_path = self.github.add("consumer-cold")
        run = self.github.responses[base + "/attempts/1"]
        definition = self.github.responses[f"/repos/tree-db/treedb/actions/workflows/{run['workflow_id']}"]
        definition["state"] = "disabled_manually"
        self.assertIn("workflow is disabled", self.check("post-tag")["errors"]["consumer-cold"])
        definition["state"] = "active"
        jobs = self.github.responses[jobs_path]
        duplicate = dict(jobs["jobs"][0], id=99)
        jobs["jobs"].append(duplicate)
        jobs["total_count"] += 1
        self.assertIn("duplicate GitHub job", self.check("post-tag")["errors"]["consumer-cold"])

    def test_api_required_step_skip_rejected(self):
        _, jobs_path = self.github.add("compaction-liveness-and-soak")
        self.github.responses[jobs_path]["jobs"][0]["steps"][-1]["conclusion"] = "skipped"
        self.assertIn("GitHub step did not pass", self.check("pre-tag")["errors"]["compaction-liveness-and-soak"])

    def tamper_archive(self, member, replacement, refresh_archive_digest):
        slot = "consumer-cold"
        base, _ = self.github.add(slot)
        path = f"{base}/artifacts?name={slot}&per_page=100"
        original = self.github.responses[path]["artifacts"][0]
        archive_url = f"/repos/tree-db/treedb/actions/artifacts/{original['id']}/zip"
        with zipfile.ZipFile(io.BytesIO(self.github.downloads[archive_url])) as archive:
            files = {name: archive.read(name) for name in archive.namelist()}
        files[member] = replacement
        self.github.archive(base, REPOS["engine"], self.github.pins[slot]["run_id"],
                            slot, self.request["engine_sha"], files)
        if not refresh_archive_digest:
            self.github.responses[path]["artifacts"][0]["digest"] = original["digest"]

    def test_archive_and_member_digest_checked(self):
        for refresh_digest, expected in ((False, "GitHub artifact digest"), (True, "member size or digest")):
            with self.subTest(refresh_digest=refresh_digest):
                self.tamper_archive("evidence.json", b"{}", refresh_digest)
                self.assertIn(expected, self.check("post-tag")["errors"]["consumer-cold"])

    def test_failed_released_engine_and_split_qualification(self):
        self.add_phase("publish-mcp")
        pin = self.github.pins["mcp-engine"]
        path = f"/repos/{REPOS['mcp']}/actions/runs/{pin['run_id']}/attempts/1"
        self.github.responses[path]["conclusion"] = "failure"
        self.assertIn("mcp-engine", self.check("publish-mcp")["errors"])
        self.github.responses[path]["conclusion"] = "success"
        self.github.pins["mcp-ui"] = dict(pin, run_attempt=2)
        self.assertIn("multiple run attempts", self.check("publish-mcp")["errors"]["mcp-ui"])

    def test_missing_target_with_four_valid_checksums(self):
        self.github.unnamed = True
        self.add_phase("publish-mcp")
        errors = self.check("publish-mcp")["errors"]
        for slot in ("mcp-packaging", "mcp-release"):
            self.assertIn("archive targets", errors[slot])

    def test_policy_line_endings(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "policy.json"
            data = (ROOT / ".github/release-policy.json").read_text()
            path.write_bytes(data.replace("\n", "\r\n").encode())
            self.assertEqual(read_policy(path)[1], self.policy_sha)

    def test_rebuilt_release_with_self_consistent_checksums(self):
        for slot in self.policy["phases"]["publish-mcp"]:
            if slot == "mcp-release":
                self.github.suffix = b"rebuilt"
            self.github.add(slot, mode="released")
        self.assertIn("mcp-release", self.check("publish-mcp")["errors"])

    def test_original_engine_request_links_reconciled_consumer(self):
        self.github.add("consumer-cold")
        downstream = copy.deepcopy(self.request)
        downstream["consumer_shas"]["mcp"] = "0" * 40
        self.github.request = downstream
        for slot in self.policy["phases"]["publish-mcp"][1:]:
            self.github.add(slot, mode="released")
        result = verify(self.policy, "publish-mcp", downstream, self.github.pins, self.github, self.request)
        self.assertTrue(result["passed"], result)
        downstream["engine_sha"] = "1" * 40
        with self.assertRaisesRegex(ContractError, "pinned engine release"):
            verify(self.policy, "publish-mcp", downstream, self.github.pins, self.github, self.request)

    def test_release_manifest(self):
        for blob in (b"not JSON", b'{}', json.dumps({
                "schema_version": 1, "request": self.request, "repository": REPOS["cluster"],
                "commit": self.request["cluster_sha"], "tag": "v99.0.0"}).encode()):
            self.github = FixtureGitHub(self.policy, self.request)
            self.github.manifest = blob
            self.add_phase("publish-cluster")
            self.assertIn("cluster-release", self.check("publish-cluster")["errors"])

    def test_versions(self):
        for suffix in ("-01", "-rc..1", "-rc.02", "+.x", "+b.", "-."):
            bad = copy.deepcopy(self.request)
            bad["module_versions"]["engine"] = "v0.1.24" + suffix
            with self.assertRaises(ContractError):
                check_request(bad)
        for suffix in ("-rc.0+build.01", "-0.20261216090727-45f8eb08d07d", "+incompatible"):
            good = copy.deepcopy(self.request)
            good["module_versions"]["engine"] = "v0.1.24" + suffix
            check_request(good)

    def test_dispatch_and_receipt_fixtures(self):
        request = parse_json((FIXTURES / "request.json").read_bytes())
        check_request(request)
        good = parse_json((FIXTURES / "receipt.json").read_bytes())
        stale = parse_json((FIXTURES / "tampered-receipt.json").read_bytes())
        check_receipt(good, request, self.policy["slots"]["consumer-cold"]["tests"])
        with self.assertRaisesRegex(ContractError, "receipt request"):
            check_receipt(stale, request, self.policy["slots"]["consumer-cold"]["tests"])
        with self.assertRaisesRegex(ContractError, "duplicate JSON key"):
            parse_json(b'{"tests":{"mandatory":"skip","mandatory":"pass"}}')
        with self.assertRaisesRegex(ContractError, "policy digest"):
            check_request(request, "0" * 64)

    def test_checksum_file_requires_all_claimed_assets(self):
        checksum = digest(b"example asset")
        checksums = f"{checksum}  example.tar.gz\n".encode()
        with self.assertRaisesRegex(ContractError, "SHA256SUMS does not match"):
            check_checksums(checksums, {"wrong.tar.gz": checksum}, 1)
        with self.assertRaisesRegex(ContractError, "omits required"):
            check_checksums(checksums, {"example.tar.gz": checksum}, 2)


class DriftTest(unittest.TestCase):
    def setUp(self):
        self.policy, _ = read_policy(ROOT / ".github/release-policy.json")

    def test_checkout_census_and_workflow_jobs(self):
        check_workflows(ROOT, self.policy)
        check_inventory(ROOT, self.policy)

    def test_policy_detects_renamed_incumbent_jobs(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            target = root / ".github" / "workflows"
            target.mkdir(parents=True)
            for workflow in ("ci.yml", "formal-and-durability-nightly.yml"):
                source = ROOT / ".github" / "workflows" / workflow
                (target / workflow).write_text(source.read_text().replace(
                    "  compaction-liveness-and-soak:", "  renamed-compaction-job:"))
            with self.assertRaisesRegex(ContractError, "renamed-compaction-job"):
                check_workflows(root, self.policy)

    def test_policy_detects_new_native_package(self):
        with tempfile.TemporaryDirectory() as scratch:
            self.policy["package_exclusions"] = {}
            self.policy["native_packages"] = {"treedb.dev": 0}
            with self.assertRaisesRegex(ContractError, "treedb.dev/engine/uncovered"):
                check_inventory(Path(scratch), self.policy, ["doc.go", "engine/uncovered/uncovered.go"])

    def test_policy_excludes_hidden_workflow_harness(self):
        self.policy["package_exclusions"] = {}
        self.policy["native_packages"] = {"treedb.dev": 0}
        check_inventory(ROOT, self.policy, ["doc.go", ".github/release/c/primary_linux_test.go"])
