from pathlib import Path
import os
import remote
import unittest
from unittest.mock import patch

from issue_state import BOT, BOT_ID, trusted_comment
from reconcile import Blocked, Pending
from remote import ENGINE, MANIFEST, PROOF, PUBLICATION, GitHubRemote, contract, proxy


TAG = "v1.2.3"
CLUSTER_TAG = "v1.0.4"
ENGINE_SHA = "a" * 40
CLUSTER_SHA = "b" * 40
MCP_SHA = "c" * 40
BENCH_SHA = "d" * 40
RUNS = {"consumer-cold": {"run_id": 30, "run_attempt": 1}}
MANIFEST_DIGEST = "e" * 64
PROOF_DIGEST = "f" * 64
RESULT_DIGEST = "a" * 64
PREFIX = Path(__file__).resolve().parents[2]
POLICY, POLICY_DIGEST = contract.read_policy(PREFIX / "release-policy.json")

ORIGINAL = {
    "schema_version": 1, "release_id": "proof-v1.2.3", "engine_sha": ENGINE_SHA,
    "cluster_sha": CLUSTER_SHA, "consumer_shas": {"cluster": CLUSTER_SHA, "bench": BENCH_SHA, "mcp": MCP_SHA},
    "module_versions": {"engine": TAG, "cluster": CLUSTER_TAG, "mcp": "v1.2.0", "bench": TAG},
    "policy_sha256": POLICY_DIGEST,
}


def asset(name, digest, key):
    return {"name": name, "digest": "sha256:" + digest, "id": key, "size": 11, "state": "uploaded"}


def release(tag, files):
    return {"id": 10, "tag_name": tag, "assets": files, "draft": False, "prerelease": False,
            "body": f"Qualified against TreeDB {TAG}."}


def run(name, run_id, attempt, path, conclusion="success", status="completed"):
    repo = contract.REPOS[name]
    return {"id": run_id, "run_attempt": attempt, "repository": {"full_name": repo},
            "head_repository": {"full_name": repo}, "head_branch": "main", "head_sha": ORIGINAL["consumer_shas"][name],
            "path": f".github/workflows/{path}", "event": "workflow_dispatch", "display_title": "Sync TreeDB " + TAG,
            "status": status, "conclusion": conclusion, "created_at": "2026-01-01T00:00:00Z"}


class RemoteTest(unittest.TestCase):
    def test_engine_public_proof_matches_exact_tag_and_policy(self):
        remote = GitHubRemote()
        payload = release(TAG, [asset(PROOF, PROOF_DIGEST, 1)])
        policy_path = PREFIX / "release-policy.json"
        run_map = {slot: {"run_id": index, "run_attempt": 1}
                   for index, slot in enumerate(POLICY["phases"]["pre-tag"], 1)}
        run_map.update(RUNS)
        bundle = {"request": ORIGINAL, "runs": run_map}
        with patch("remote.api", side_effect=[payload, Path(contract.__file__).read_bytes(), policy_path.read_bytes()]), \
             patch("remote.tag_sha", return_value=ENGINE_SHA), patch("remote.proxy") as origin, \
             patch("remote.asset_json", return_value=bundle), \
             patch("remote.contract.verify", return_value={"passed": True, "evidence": {}, "phase": "engine", "errors": {}}) as verify:
            got = remote.engine(TAG, None)
        self.assertEqual(ENGINE_SHA, got["sha"])
        self.assertEqual("sha256:" + PROOF_DIGEST, got["proof_digest"])
        self.assertEqual(["pre-tag", "post-tag"], [call.args[1] for call in verify.call_args_list])
        origin.assert_called_once_with("engine", TAG, ENGINE_SHA)

    @patch.dict(os.environ, GH_TOKEN="evidence", DISPATCH_TOKEN="dispatch", RELEASE_STATE_TOKEN="state")
    def test_credentials_are_scoped_to_each_operation(self):
        with patch("remote.request", return_value=b"") as send:
            remote.api(f"/repos/{ENGINE}/releases")
            self.assertEqual("evidence", send.call_args.kwargs["token"])
            remote.api(f"/repos/{ENGINE}/issues", state=True, body={})
            self.assertEqual("state", send.call_args.kwargs["token"])
            for name in ("bench", "cluster", "mcp"):
                GitHubRemote().dispatch(name, TAG)
                self.assertEqual("dispatch", send.call_args.kwargs["token"])
            send.reset_mock()
            with self.assertRaises(Blocked):
                GitHubRemote().dispatch("engine", TAG)
            with self.assertRaises(Blocked):
                remote.api(f"/repos/{contract.REPOS['bench']}/releases", body={})
            send.assert_not_called()

    def test_proxy_uses_declared_module_paths(self):
        expected = {
            "engine": "treedb.dev",
            "cluster": "github.com/tree-db/treedb-distributed",
            "bench": "github.com/tree-db/treedb-bench",
            "mcp": "github.com/tree-db/treedb-repo-mcp",
        }
        for key, module in expected.items():
            with patch("remote.request", return_value=None) as request:
                with self.assertRaises(Pending):
                    proxy(key, TAG, ENGINE_SHA)
                request.assert_called_once_with(f"https://proxy.golang.org/{module}/@v/{TAG}.info", optional=True)
        # Historical pre-rename v0.1.0 cluster tag resolves under legacy treedb-cluster path.
        with patch("remote.request", return_value=None) as request:
            with self.assertRaises(Pending):
                proxy("cluster", "v0.1.0", ENGINE_SHA)
            request.assert_called_once_with(
                "https://proxy.golang.org/github.com/tree-db/treedb-cluster/@v/v0.1.0.info", optional=True)

    def test_proxy_failures_distinguish_lag_from_wrong_origin(self):
        with patch("remote.request", return_value=None):
            with self.assertRaisesRegex(Pending, "not visible"):
                proxy("engine", TAG, ENGINE_SHA)
        with patch("remote.request", return_value=b'{"Version":"v1.2.3","Origin":{"Hash":"other"}}'):
            with self.assertRaisesRegex(Blocked, "origin"):
                proxy("engine", TAG, ENGINE_SHA)

    def test_lost_dispatch_lookup_uses_exact_event_run_name_and_head(self):
        row = run("cluster", 41, 2, "sync-treedb.yml")
        row2 = dict(row, id=42, display_title="Sync TreeDB v1.2.30")
        with patch("remote.api", return_value={"total_count": 2, "workflow_runs": [row, row2]}) as incoming:
            got = GitHubRemote().run("cluster", TAG, None, 100)
        self.assertEqual((41, 2), (got["id"], got["run_attempt"]))
        self.assertIn("event=workflow_dispatch", incoming.call_args.args[0])
        with patch("remote.api", return_value=dict(row, head_repository={"full_name": "other/treedb"})):
            with self.assertRaisesRegex(Blocked, "run identity"):
                GitHubRemote().run("cluster", TAG, 41, 100)

    def test_trusted_issue_state_edit(self):
        row = {"node_id": "IC_100", "user": {"type": "Bot", "id": BOT_ID, "login": BOT}}
        response = {"data": {"node": {"lastEditedAt": "recent", "body": "saved", "editor": {"databaseId": BOT_ID}}}}
        with patch("issue_state.api", return_value=response):
            self.assertEqual("saved", trusted_comment(row))
            response["data"]["node"]["editor"] = {"databaseId": 999}
            with self.assertRaisesRegex(Blocked, "outside the trusted"):
                trusted_comment(row)


class PublicationTest(unittest.TestCase):
    def setUp(self):
        self.remote = GitHubRemote()
        self.remote.engine_inputs[TAG] = POLICY, ORIGINAL, RUNS["consumer-cold"]
        self.engine = {"tag": TAG}
        self.files = [asset(MANIFEST, MANIFEST_DIGEST, 1), asset(PUBLICATION, RESULT_DIGEST, 2)]
        self.manifest = {
            "schema_version": 1, "request": ORIGINAL, "repository": contract.REPOS["cluster"],
            "commit": CLUSTER_SHA, "tag": CLUSTER_TAG,
        }
        self.receipt = {
            "schema_version": 1, "manifest_sha256": MANIFEST_DIGEST, "assets": {MANIFEST: MANIFEST_DIGEST},
            "runs": dict(RUNS, **{"cluster-engine": {"run_id": 40, "run_attempt": 1}}),
            "publisher": 50, "attempt": 1,
        }
        self.publisher = run("cluster", 50, 1, "sync-treedb.yml")

    def publication(self, previous=None):
        def metadata(repo, files, name):
            if name == MANIFEST:
                return self.manifest
            return self.receipt
        evidence = {
            "passed": True, "phase": "publish-cluster", "errors": {},
            "evidence": {"cluster-release": {"artifact_id": 200}},
        }
        self.remote.github.outputs[200] = {MANIFEST: self.receipt["manifest_sha256"]}
        with patch("remote.GitHubRemote.candidates", return_value=[(release(CLUSTER_TAG, self.files), True)]), \
             patch("remote.asset_json", side_effect=metadata), patch("remote.tag_sha", return_value=CLUSTER_SHA), \
             patch("remote.proxy"), patch("remote.api", return_value=self.publisher), \
             patch("remote.contract.verify", return_value=evidence):
            return self.remote.publication("cluster", self.engine, previous, None)

    def test_manifest_and_self_slot_bind_publication(self):
        result = self.publication()
        self.assertEqual(CLUSTER_SHA, result["sha"])
        self.assertEqual({"run_id": 50, "run_attempt": 1}, result["runs"]["cluster-release"])
        self.assertEqual("sha256:" + MANIFEST_DIGEST, result["artifacts"][MANIFEST])
        self.assertEqual(result, self.publication(result))

    def test_release_shell_and_unfinished_receipt_are_incomplete(self):
        self.publisher["status"] = "in_progress"
        with self.assertRaisesRegex(Pending, "in progress"):
            self.publication()
        self.files.pop()
        self.assertIsNone(self.publication())

    def test_stale_publication_attempt_and_mismatched_hash_are_rejected(self):
        self.publisher["run_attempt"] = 2
        with self.assertRaisesRegex(Blocked, "attempt"):
            self.publication()
        self.receipt["manifest_sha256"] = "1" * 64
        with self.assertRaisesRegex(Blocked, "assets"):
            self.publication()

    def test_repair_uses_fresh_attempt_without_mutating_verified_stamp(self):
        original = self.publication()
        self.files.append(asset("publication-51-2.json", "1" * 64, 3))
        self.assertEqual(original, self.publication(original))
        self.receipt.update(publisher=51, attempt=2)
        self.publisher = run("cluster", 51, 2, "sync-treedb.yml")
        self.assertEqual("publication-51-2.json", self.publication()["publication_file"])

    def test_fallback_requires_exact_older_verified_module(self):
        old = "v1.2.2"
        self.manifest = {"request": {"module_versions": {"engine": old}}}
        older = {"tag": CLUSTER_TAG, "sha": CLUSTER_SHA, "link": "https://github.com/example"}
        with patch("remote.api", return_value=release(CLUSTER_TAG, self.files)), \
             patch("remote.asset_json", return_value=self.manifest), \
             patch.object(self.remote, "engine", return_value={"tag": old}), \
             patch.object(self.remote, "read_publication", return_value=older):
            self.assertTrue(self.remote.bench_cluster(ORIGINAL, None, TAG)["fallback"])
            older["sha"] = BENCH_SHA
            with self.assertRaisesRegex(Blocked, "exact version and SHA"):
                self.remote.bench_cluster(ORIGINAL, None, TAG)

    def test_legacy_contract_digest_and_renamed_cluster_link_preserved(self):
        current_bytes = Path(contract.__file__).read_bytes()
        legacy_bytes = current_bytes.replace(b'"cluster": "tree-db/treedb-distributed"', b'"cluster": "tree-db/treedb-cluster"')
        self.assertEqual(contract.digest(legacy_bytes), "afbddbab883ac5c7a258291c63108cb00e93b21ec8a6bfc8955acdb671491147")
        legacy_mod = remote.load_contract(legacy_bytes)
        self.assertEqual(legacy_mod.REPOS["cluster"], "tree-db/treedb-cluster")
        with self.assertRaisesRegex(Blocked, "review the release contract"):
            remote.load_contract(legacy_bytes + b"\n# unreviewed\n")

        # Previously verified v0.1.0 cluster release saved with pre-rename manifest & link refreshes cleanly.
        self.manifest["repository"] = "tree-db/treedb-cluster"
        self.manifest["tag"] = "v0.1.0"
        self.manifest["request"] = dict(ORIGINAL, module_versions=dict(ORIGINAL["module_versions"], cluster="v0.1.0"))
        self.remote.engine_inputs[TAG] = (POLICY, ORIGINAL, RUNS["consumer-cold"], legacy_mod)
        expected_runs = dict(self.receipt["runs"], **{"cluster-release": {"run_id": 50, "run_attempt": 1}})
        previous = {
            "tag": "v0.1.0",
            "release_id": 10,
            "sha": CLUSTER_SHA,
            "request": self.manifest["request"],
            "runs": expected_runs,
            "publisher": {"run_id": 50, "run_attempt": 1},
            "publication_file": PUBLICATION,
            "artifacts": {f["name"]: f["digest"] for f in self.files},
            "link": "https://github.com/tree-db/treedb-cluster/releases/tag/v0.1.0",
            "evidence": {"cluster-release": {"ok": True}},
        }
        with patch("remote.api", return_value=release("v0.1.0", self.files)), \
             patch("remote.asset_json", side_effect=[self.manifest, self.receipt]), \
             patch("remote.tag_sha", return_value=CLUSTER_SHA), \
             patch("remote.proxy") as proxy_mock:
            refreshed = self.remote.read_publication("cluster", {"tag": TAG}, previous, None)
        proxy_mock.assert_called_once_with("cluster", "v0.1.0", CLUSTER_SHA)
        self.assertEqual(refreshed["link"], "https://github.com/tree-db/treedb-distributed/releases/tag/v0.1.0")
        self.assertEqual(refreshed["evidence"], previous["evidence"])

        # First-time verification (previous=None) with canonical GitHub API metadata and pre-rename artifact receipt.
        seen_paths = []
        class FakeInner:
            outputs = {200: {MANIFEST: MANIFEST_DIGEST}}
            def json(self, path):
                seen_paths.append(path)
                return {
                    "id": 50,
                    "repository": {"full_name": "tree-db/treedb-distributed"},
                    "head_repository": {"full_name": "tree-db/treedb-distributed"},
                }
            def download(self, path, size):
                seen_paths.append(path)
                return b"zip"

        adapter = remote.verifier_github(FakeInner(), legacy_mod)
        run_obj = adapter.json("/repos/tree-db/treedb-cluster/actions/runs/50/attempts/1")
        self.assertEqual(seen_paths[-1], "/repos/tree-db/treedb-distributed/actions/runs/50/attempts/1")
        self.assertEqual(run_obj["repository"]["full_name"], "tree-db/treedb-cluster")
        self.assertEqual(run_obj["head_repository"]["full_name"], "tree-db/treedb-cluster")
        self.assertEqual(adapter.download("/repos/tree-db/treedb-cluster/actions/artifacts/200/zip", 3), b"zip")
        self.assertEqual(seen_paths[-1], "/repos/tree-db/treedb-distributed/actions/artifacts/200/zip")

        # Spoofed repository in canonical API response is strictly rejected.
        class BadInner(FakeInner):
            def json(self, path):
                return {"repository": {"full_name": "other/repo"}, "head_repository": {"full_name": "other/repo"}}
        with self.assertRaisesRegex(Blocked, "canonical repo"):
            remote.verifier_github(BadInner(), legacy_mod).json("/repos/tree-db/treedb-cluster/actions/runs/50")

        # First-time verification of a post-rename cluster publication against a pre-rename engine contract
        # selects the canonical contract verifier (tree-db/treedb-distributed) for publish-cluster.
        post_manifest = dict(
            self.manifest,
            repository="tree-db/treedb-distributed",
            tag=CLUSTER_TAG,
            request=ORIGINAL,
        )
        post_pub_run = run("cluster", 50, 1, "sync-treedb.yml")
        self.remote.github.outputs[200] = {MANIFEST: self.receipt["manifest_sha256"]}
        seen_verifiers = []
        def fake_contract_verify(policy, phase, req, pins, gh, engine_request=None):
            seen_verifiers.append((contract.REPOS["cluster"], isinstance(gh, remote.LegacyRepoGitHub)))
            return {"passed": True, "phase": phase, "errors": {}, "evidence": {"cluster-release": {"artifact_id": 200}}}
        with patch("remote.api", side_effect=[[release(CLUSTER_TAG, self.files)], post_pub_run, post_pub_run]), \
             patch("remote.asset_json", side_effect=[post_manifest, self.receipt]), \
             patch("remote.tag_sha", return_value=CLUSTER_SHA), \
             patch("remote.proxy"), \
             patch.object(contract, "verify", side_effect=fake_contract_verify), \
             patch.object(legacy_mod, "verify", side_effect=AssertionError("legacy verifier should not run for post-rename publication")):
            got = self.remote.read_publication("cluster", {"tag": TAG}, None, None)
        self.assertEqual(seen_verifiers, [("tree-db/treedb-distributed", False)])
        self.assertEqual(got["link"], f"https://github.com/tree-db/treedb-distributed/releases/tag/{CLUSTER_TAG}")


if __name__ == "__main__":
    unittest.main()
