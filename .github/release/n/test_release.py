import io
import json
import zipfile
import unittest
import release as r


class Publication(unittest.TestCase):
    def test_wrong_head_or_hold(self):
        for enabled in ("false", None):
            with self.assertRaises(ValueError):
                r.authorize("a"*40, enabled)

    def test_pinned_history(self):
        def root(char):
            return dict(truncated=False, tree=[dict(path=".github", type="tree", sha=char*40)])
        comparison = dict(status="ahead", merge_base_commit=dict(sha="a"*40))
        for status, base, tree in (("ahead", "a", "c"), ("diverged", "a", "c"),
                                   ("ahead", "b", "c"), ("ahead", "a", "d")):
            comparison.update(status=status, merge_base_commit=dict(sha=base*40))
            with patch.object(r, "api", side_effect=[dict(sha="b"*40), comparison, root("c"), root(tree)]):
                if (status, base, tree) == ("ahead", "a", "c"):
                    r.authorize("a"*40, "true")
                else:
                    with self.assertRaises(ValueError):
                        r.authorize("a"*40, "true")

    def test_tag_conflict_and_resume(self):
        self.assertEqual(r.route(None, "a"*40, False), "create")
        self.assertEqual(r.route("a"*40, "a"*40, True), "resume")
        for target, resume in ((None, True), ("b"*40, True), ("a"*40, False)):
            with self.assertRaises(ValueError):
                r.route(target, "a"*40, resume)

    def test_reconciliation_must_exist_and_be_enabled(self):
        with patch.object(r.Path, "is_file", return_value=False), self.assertRaisesRegex(ValueError, "missing"):
            r.require_coordinator()
        workflow = dict(path=".github/workflows/reconcile-release.yml", state="disabled_manually")
        with patch.object(r.Path, "is_file", return_value=True), patch.object(r, "api", return_value=workflow):
            with self.assertRaisesRegex(ValueError, "not active"):
                r.require_coordinator()
            workflow["state"] = "active"
            r.require_coordinator()

    def test_direct_tag_denied(self):
        with self.assertRaises(ValueError):
            r.protected([], 10)

    def test_protected_bypass_actors_present_and_redacted(self):
        cond = {"ref_name": {"include": ["refs/tags/v*"], "exclude": []}}
        create_rule = {"target": "tag", "enforcement": "active", "conditions": cond,
                       "rules": [{"type": "creation"}]}
        fixed_rule = {"target": "tag", "enforcement": "active", "conditions": cond,
                      "rules": [{"type": "deletion"}, {"type": "update"}]}
        # Visible bypass_actors matching exact contract passes.
        r.protected([
            dict(create_rule, bypass_actors=[{"actor_id": 10, "actor_type": "Integration", "bypass_mode": "always"}]),
            dict(fixed_rule, bypass_actors=[]),
        ], 10)
        # Redacted bypass_actors (administration:read token) still passes when rules match.
        r.protected([create_rule, fixed_rule], 10)
        # Missing immutable rule still fails even when bypass_actors is redacted.
        with self.assertRaises(ValueError):
            r.protected([create_rule], 10)
        # Single combined ruleset with redacted bypass_actors fails closed.
        combined_rule = {"target": "tag", "enforcement": "active", "conditions": cond,
                         "rules": [{"type": "creation"}, {"type": "deletion"}, {"type": "update"}]}
        with self.assertRaises(ValueError):
            r.protected([combined_rule], 10)
        # Present bypass_actors with wrong actor or unexpected bypass still fails.
        with self.assertRaises(ValueError):
            r.protected([
                dict(create_rule, bypass_actors=[{"actor_id": 99, "actor_type": "Integration", "bypass_mode": "always"}]),
                dict(fixed_rule, bypass_actors=[]),
            ], 10)
        with self.assertRaises(ValueError):
            r.protected([
                dict(create_rule, bypass_actors=[{"actor_id": 10, "actor_type": "Integration", "bypass_mode": "always"}]),
                dict(fixed_rule, bypass_actors=[{"actor_id": 10, "actor_type": "Integration", "bypass_mode": "always"}]),
            ], 10)

    def test_missing_or_duplicate(self):
        with self.assertRaises(ValueError):
            r.complete({"a","b"}, {"a":1})
        with self.assertRaises(ValueError):
            r.complete({"a"}, {"a":1, "b":2})


from unittest.mock import patch
from test_contract import FixtureGitHub


class Chain(unittest.TestCase):
    def setUp(self):
        self.policy, digest = r.c.read_policy(".github/release-policy.json")
        self.request = r.c.load(".github/release/a/fixtures/request.json")
        r.c.check_request(self.request, digest)
        self.gh = FixtureGitHub(self.policy,self.request)
        self.supplied = {"downstream-compatibility.yml":999}
        self.base = {}
        self.jobs = {}
        for slot in self.policy["phases"]["pre-tag"]:
            self.base[slot], self.jobs[slot] = self.gh.add(slot)
            if slot not in r.EXTERNAL:
                workflow = self.policy["slots"][slot]["workflow"]
                self.supplied[workflow] = self.gh.pins[slot]["run_id"]

        base = f"/repos/{r.REPO}/actions/runs/999"
        job = dict(id=9991, name="downstream-compatibility", run_id=999, run_attempt=1,
                   head_sha=self.request["engine_sha"], status="completed", conclusion="success")
        self.gh.responses[base] = dict(id=999, event="workflow_dispatch", conclusion="success", run_attempt=1)
        self.gh.responses[base+"/attempts/1/jobs?per_page=100"] = dict(total_count=1, jobs=[job])
        slots = {key: {"pin": self.gh.pins[key], "state":"pass"} for key in r.EXTERNAL}
        decision = dict(request=self.request, passed=True, slots=slots)
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w") as archive:
            archive.writestr("decision.json", json.dumps(decision))
        data = stream.getvalue()
        self.gh.downloads[f"/repos/{r.REPO}/actions/artifacts/9998/zip"] = data
        self.artifact = dict(id=9998, name="downstream-compatibility", expired=False, workflow_run={"id":999},
                             size_in_bytes=len(data), digest="sha256:"+r.c.digest(data))
        self.gh.responses[base+"/artifacts?per_page=100"] = dict(total_count=1, artifacts=[self.artifact])

    def test_tampered_compatibility_report(self):
        self.artifact["digest"] = "sha256:" + "0"*64
        with self.assertRaisesRegex(ValueError, "decision digest"):
            self.verify()

    def test_policy_drift(self):
        with self.assertRaises(ValueError):
            r.c.check_request(self.request, "f" * 64)

    def verify(self):
        def api(repo,path):
            if path == "commits/main":
                return {"sha": self.request["consumer_shas"][next(k for k,v in r.c.REPOS.items() if v == repo)]}
            if path == "actions/runs/999":
                return {"head_sha":self.request["engine_sha"],"head_branch":"main","id":999,"run_attempt":1,
                        "repository":{"full_name":repo},"head_repository":{"full_name":repo},
                        "path":".github/workflows/downstream-compatibility.yml"}
            return self.gh.json(f"/repos/{repo}/{path}")
        with patch.object(r,"api",side_effect=api), patch.object(r.c,"GitHub",return_value=self.gh):
            return r.verify(self.policy,self.request,self.supplied)

    def test_all_green(self):
        self.assertEqual(self.verify(), self.gh.pins)

    def test_stale_commit(self):
        self.gh.responses[self.base["consumer-local"]]["head_sha"]="f"*40
        with self.assertRaises(ValueError):
            self.verify()

    def test_failed_windows_job(self):
        jobs = self.gh.responses[self.jobs["full-sweep-windows"]]["jobs"]
        jobs[-1]["conclusion"] = "failure"
        with self.assertRaises(ValueError):
            self.verify()

    def test_missing_stress_receipt(self):
        name = "release-storage-stress"
        path = self.base[name]+"/artifacts?name="+name+"&per_page=100"
        self.gh.responses[path] = {"artifacts":[],"total_count":0}
        with self.assertRaises(ValueError):
            self.verify()

    def test_consumer_regression(self):
        self.gh.responses[self.base["bench-engine"]+"/attempts/1"]["conclusion"]="failure"
        with self.assertRaises(ValueError):
            self.verify()

    def test_mcp_distribution_held_with_verified_engine(self):
        base, jobs = self.gh.add("mcp-ui",group="mcp-engine")
        self.gh.responses[base+"/attempts/1"]["conclusion"]="failure"
        self.gh.responses[jobs]["jobs"][-1]["conclusion"]="failure"
        self.assertIn("mcp-engine",self.verify())
        result = r.c.verify(self.policy,"publish-mcp",self.request,self.gh.pins,self.gh)
        self.assertIn("mcp-engine",result["errors"])

    def test_resume_never_recreates_tag(self):
        tag = self.request["module_versions"]["engine"]
        sha = self.request["engine_sha"]
        release = {"tag_name":tag,"target_commitish":sha,"draft":False,"prerelease":False,"assets":[]}
        with patch.object(r,"api",return_value=release) as api, patch.object(r,"target",return_value=sha), \
                patch.object(r,"dispatch",return_value=12) as dispatched:
            self.assertEqual(r.publish(self.request, True, self.policy, self.supplied, self.gh.pins),12)
        self.assertEqual(dispatched.call_args.kwargs["ref"], tag)
        self.assertTrue(all(len(call.args)==2 for call in api.call_args_list))

    def test_rerun_during_verification_prevents_ref_creation(self):
        def api(repo, path, *args, **kwargs):
            if path.startswith("releases/tags/"):
                return None
            if path == "releases/latest":
                return {"tag_name":"v0.0.1"}
            self.assertTrue(path.startswith("actions/runs/"))
            self.assertEqual(r.os.environ["GH_TOKEN"], "reader")
            return dict(id=int(path.split("/")[-1]), run_attempt=2, status="in_progress")

        with (patch.object(r,"api",side_effect=api), patch.object(r,"target",return_value=None),
              patch.object(r,"protect"), patch.dict(r.os.environ, GH_TOKEN="writer", QUALIFICATION_READ_TOKEN="reader")):
            with self.assertRaisesRegex(ValueError, "qualification changed"):
                r.publish(self.request, False, self.policy, self.supplied, self.gh.pins)
            self.assertEqual(r.os.environ["GH_TOKEN"], "writer")
