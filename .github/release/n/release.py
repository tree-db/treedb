"""Manual release of a verified main commit. No implicit latest selection."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "a"))
import contract as c
import lineage
from contract import require

REPO = c.REPOS["engine"]
WORKFLOW = ".github/workflows/release.yml"
EXTERNAL = {"cluster-engine", "mcp-engine", "bench-engine", "bench-guardrails"}


def authorize(sha, enabled):
    require(enabled == "true", "release held")
    lineage.check(lambda path: api(REPO, path), sha, controls=True)


def consumer_history(key, expected):
    lineage.check(lambda path: api(c.REPOS[key], path), expected)


def complete(slots, runs):
    require(set(slots) == runs.keys(), "missing or unexpected run slots")


def route(target, sha, resume):
    if target is None:
        require(not resume, "resume requires an existing tag")
        return "create"
    require(target == sha and resume, "tag exists or conflicts")
    return "resume"


def protected(rulesets, app):
    create = fixed = redacted = False
    expected = [{"actor_id":app, "actor_type":"Integration", "bypass_mode":"always"}]
    for rule in rulesets:
        if (rule.get("target") != "tag" or rule.get("enforcement") != "active" or
                rule.get("conditions", {}).get("ref_name") != {"include":["refs/tags/v*"], "exclude":[]}):
            continue
        types = {r["type"] for r in rule["rules"]}
        if "bypass_actors" in rule:
            actors = rule["bypass_actors"]
            create |= ("creation" in types and actors == expected)
            fixed |= {"deletion", "update"} <= types and actors == []
        else:
            # GitHub omits bypass_actors for administration:read tokens; keep
            # strict target/enforcement/conditions/rule checks, require separate
            # creation and immutable rulesets, and verify bypass_actors via the
            # owner/runbook gate.
            require(not ("creation" in types and ({"deletion", "update"} & types)),
                    "combined creation and immutable tag ruleset requires visible bypass_actors")
            redacted = True
            create |= "creation" in types
            fixed |= {"deletion", "update"} <= types
    require(app > 0 and create and fixed, "missing exclusive creation or immutable tag protections")
    if redacted:
        print("Note: ruleset bypass_actors omitted by administration:read token; verify via owner/runbook gate", flush=True)


def command(*args, data=None, cwd=None):
    return subprocess.check_output(args, input=data, timeout=180, cwd=cwd)


def api(repo, path, body=None, optional=False):
    # Only a confirmed 404 can mean absent. Never interpret rate limits as a missing tag.
    args = ["gh", "api", "--hostname", "github.com", f"repos/{repo}/{path}"]
    if body is not None:
        args.extend(["--input", "-"])
    result = subprocess.run(args, input=json.dumps(body).encode() if body is not None else None,
                            stdout=subprocess.PIPE, timeout=60)
    if result.returncode and optional and json.loads(result.stdout).get("status") == "404":
        return None
    result.check_returncode()
    return json.loads(result.stdout)


def target(repo, tag):
    stable(tag)
    ref = api(repo, f"git/ref/tags/{tag}", optional=True)
    if ref is None:
        return None
    require(ref["ref"] == f"refs/tags/{tag}" and ref["object"]["type"] == "commit",
            "unexpected tag type")
    return ref["object"]["sha"]



def stable(tag):
    require(c.matches(tag, r"v0\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"), "stable v0 release required")
    return tuple(map(int, tag[1:].split(".")))


def pin(run_id, workflow, sha, branch="main"):
    require(c.positive(run_id), "invalid run ID")
    run = api(REPO, f"actions/runs/{run_id}")
    require(run["id"] == run_id and run["path"] == ".github/workflows/" + workflow
            and run["head_sha"] == sha and run["head_branch"] == branch
            and run["repository"]["full_name"] == run["head_repository"]["full_name"] == REPO,
            "untrusted run")
    return {"run_id":run_id, "run_attempt":run["run_attempt"]}


def dispatch(workflow, inputs, ref="main"):
    result = api(REPO, f"actions/workflows/{workflow}/dispatches",
                 {"ref":ref, "inputs":inputs, "return_run_details":True})
    require(c.positive(result["workflow_run_id"]), "dispatch did not return a run")
    print(workflow, f"https://github.com/{REPO}/actions/runs/{result['workflow_run_id']}", flush=True)
    return result["workflow_run_id"]


def prepare(policy, request, supplied):
    sha = request["engine_sha"]
    jobs = {"ci.yml":None, "formal-and-durability-nightly.yml":{},
            "full-sweep.yml":{"request":json.dumps(request)},
            "release-stress.yml":{"request":json.dumps(request)},
            "release-consumer.yml":{"request":json.dumps(request), "slot":"consumer-local"},
            "downstream-compatibility.yml":{"request":json.dumps(request)}}
    require(isinstance(supplied, dict) and supplied.keys() <= jobs.keys(), "invalid workflow names")
    if "ci.yml" not in supplied:
        items = api(REPO, f"actions/workflows/ci.yml/runs?head_sha={sha}&branch=main&event=push")
        require(items["total_count"] == 1, "supply the exact main push CI ID")
        supplied["ci.yml"] = items["workflow_runs"][0]["id"]
    for name, inputs in jobs.items():
        if name not in supplied:
            supplied[name] = dispatch(name, inputs)
        pin(supplied[name], name, sha)
    print(json.dumps(supplied), flush=True)
    c.write(supplied, Path(os.environ["RUNNER_TEMP"]) / "workflows.json")


def compatibility(request, binding):
    import io
    import zipfile
    gh = c.GitHub()
    base = f"/repos/{REPO}/actions/runs/{binding['run_id']}"
    run = gh.json(base)
    require(run["event"] == "workflow_dispatch" and run["conclusion"] == "success"
            and run["run_attempt"] == binding["run_attempt"] == 1, "compatibility did not pass")
    jobs = c.api_list(gh.json(base + "/attempts/1/jobs?per_page=100"), "jobs")
    c.check_job(jobs, "downstream-compatibility", run["id"], 1, request["engine_sha"])
    items = c.api_list(gh.json(base + "/artifacts?per_page=100"), "artifacts")
    item = c.unique_match(items, "name", "downstream-compatibility", "compatibility report")
    require(item["expired"] is False and item["workflow_run"]["id"] == run["id"]
            and 0 < item["size_in_bytes"] <= c.MAX_JSON_BYTES, "invalid decision archive")
    data = gh.download(f"/repos/{REPO}/actions/artifacts/{int(item['id'])}/zip", item["size_in_bytes"])
    require("sha256:" + c.digest(data) == item["digest"], "invalid decision digest")
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        require(z.namelist() == ["decision.json"] and z.getinfo("decision.json").file_size <= c.MAX_JSON_BYTES,
                "invalid decision members")
        report = c.parse_json(z.read("decision.json"))
    require(report["request"] == request and report["passed"] is True, "wrong compatibility decision")
    complete(EXTERNAL, report["slots"])
    return {k:v["pin"] for k,v in report["slots"].items()}


def verify(policy, request, supplied, *, published=False):
    sha = request["engine_sha"]
    runs = {}
    for slot in policy["phases"]["pre-tag"]:
        if slot in EXTERNAL:
            continue
        wf = policy["slots"][slot]["workflow"]
        runs[slot] = pin(supplied[wf], wf, sha)
    wf = "downstream-compatibility.yml"
    runs.update(compatibility(request, pin(supplied[wf], wf, sha)))
    complete(policy["phases"]["pre-tag"], runs)
    result = c.verify(policy, "pre-tag", request, runs, c.GitHub())
    require(result["passed"], str(result["errors"]))
    if published:
        require(target(REPO, request["module_versions"]["engine"]) == sha, "missing original tag")
        return runs
    for key, expected in request["consumer_shas"].items():
        consumer_history(key, expected)
    return runs


def require_coordinator():
    path = ".github/workflows/reconcile-release.yml"
    require(Path(path).is_file(), "reconciliation workflow missing from candidate")
    workflow = api(REPO, "actions/workflows/reconcile-release.yml")
    require(workflow["path"] == path and workflow["state"] == "active",
            "reconciliation workflow is not active")


def protect(sha):
    require_coordinator()
    authorize(sha, api(REPO, "actions/variables/TREEDB_RELEASE_ENABLED")["value"])
    rulesets = api(REPO, "rulesets?per_page=100")
    require(len(rulesets) < 100, "truncated rulesets")
    protected([api(REPO, f"rulesets/{int(r['id'])}") for r in rulesets
               if r["target"] == "tag" and r["source"] == REPO], int(os.environ["WRITER_ID"]))


def check_release(release, tag, sha):
    require(release["tag_name"] == tag and release["target_commitish"] == sha
            and not release["draft"] and not release["prerelease"]
            and target(REPO, tag) == sha, "release identity mismatch")


def current_attempts(policy, request, supplied, runs):
    # The writer is scoped to the engine. Use the cross-repository reader
    # while checking for retries that started during artifact verification.
    writer = os.environ["GH_TOKEN"]
    try:
        os.environ["GH_TOKEN"] = os.environ["QUALIFICATION_READ_TOKEN"]
        required = {(c.REPOS[policy["slots"][slot]["repository"]], pin["run_id"], pin["run_attempt"])
                    for slot, pin in runs.items()}
        required.add((REPO, supplied["downstream-compatibility.yml"], 1))
        for repo, run_id, attempt in sorted(required):
            run = api(repo, f"actions/runs/{run_id}")
            require(run["id"] == run_id and run["run_attempt"] == attempt
                    and run["status"] == "completed", f"qualification changed: {repo} run {run_id}")
        for key, expected in request["consumer_shas"].items():
            consumer_history(key, expected)
    finally:
        os.environ["GH_TOKEN"] = writer


def publish(request, resume, policy, supplied, runs):
    tag = request["module_versions"]["engine"]
    sha = request["engine_sha"]
    release = api(REPO, f"releases/tags/{tag}", optional=True)
    action = route(target(REPO, tag), sha, resume)
    if action == "create":
        require(release is None, "release already exists")
        latest = api(REPO, "releases/latest")
        require(stable(latest["tag_name"]) < stable(tag), "version must increase")
        protect(sha)
        current_attempts(policy, request, supplied, runs)
        api(REPO, "git/refs", {"ref":"refs/tags/"+tag, "sha":sha})
    require(target(REPO, tag) == sha, "tag verification failed")
    if release is None:
        protect(sha)
        api(REPO, "releases", {"tag_name":tag, "target_commitish":sha, "name":tag,
                               "body":f"TreeDB {tag} at {sha}. Await release-proof.json before downstream publication."})
    release = api(REPO, f"releases/tags/{tag}")
    check_release(release, tag, sha)
    require(not release["assets"], "already contains assets, inspect and use finish with the original cold run")
    return dispatch("release-consumer.yml", {"request":json.dumps(request),"slot":"consumer-cold"}, ref=tag)


def finish(request, runs, cold):
    sha = request["engine_sha"]
    tag = request["module_versions"]["engine"]
    runs = dict(runs, **{"consumer-cold":cold})
    path = Path(os.environ["RUNNER_TEMP"]) / "release-proof.json"
    c.write({"request":request,"runs":runs}, path)
    release = api(REPO, f"releases/tags/{tag}")
    check_release(release, tag, sha)
    if not release["assets"]:
        protect(sha)
        command("gh","release","upload",tag,str(path),"-R",REPO)
    release = api(REPO,f"releases/tags/{tag}")
    check_release(release, tag, sha)
    require(len(release["assets"]) == 1, "unexpected release assets")
    item = release["assets"][0]
    require(item["name"] == path.name and item["state"] == "uploaded"
            and item["size"] == path.stat().st_size and item["digest"] == "sha256:"+c.digest(path.read_bytes()),
            "conflicting release proof")
    data = command("gh","api","--hostname","github.com","-H","Accept: application/octet-stream",
                   f"repos/{REPO}/releases/assets/{int(item['id'])}")
    require(data == path.read_bytes(), "release proof readback differs")
    protect(sha)
    dispatch("reconcile-release.yml",{"engine_tag":tag})


def main():
    mode = os.environ["MODE"]
    policy,digest = c.read_policy(".github/release-policy.json")
    request = c.parse_json(os.environ["REQUEST"])
    c.check_request(request,digest)
    tag = os.environ["VERSION"]
    stable(tag)
    require(tag == request["module_versions"]["engine"],"wrong version")
    sha = request["engine_sha"]
    require(os.environ["GITHUB_REPOSITORY"] == REPO and os.environ["GITHUB_REF"] == "refs/heads/main"
            and os.environ["GITHUB_WORKFLOW_REF"] == f"{REPO}/{WORKFLOW}@refs/heads/main"
            and os.environ["GITHUB_EVENT_NAME"] == "workflow_dispatch"
            and os.environ["GITHUB_SHA"] == os.environ["GITHUB_WORKFLOW_SHA"], "wrong workflow source")
    for commit in dict.fromkeys([sha, os.environ["GITHUB_SHA"]]):
        lineage.check(lambda path: api(REPO, path), commit, controls=True)
    supplied = c.parse_json(os.environ.get("WORKFLOWS") or "{}")
    if mode == "prepare":
        require(sha == os.environ["GITHUB_SHA"], "prepare requires candidate workflow")
        prepare(policy,request,supplied)
        return
    require(mode in {"verify","publish","resume","finish"},"unsupported mode")
    runs = verify(policy,request,supplied,published=mode in {"resume","finish"})
    print("Verified pre-tag evidence", json.dumps(runs, sort_keys=True), flush=True)
    if mode == "verify":
        return
    if mode == "finish":
        cold = pin(int(os.environ["COLD"]), "release-consumer.yml", sha, tag)
        result = c.verify(policy, "post-tag", request, {"consumer-cold":cold}, c.GitHub())
        require(result["passed"],str(result["errors"]))
    os.environ["GH_TOKEN"] = os.environ["PUBLISH_TOKEN"]
    protect(sha)
    if mode == "finish":
        finish(request,runs,cold)
    else:
        cold_id = publish(request,mode == "resume",policy,supplied,runs)
        print("Run finish after successful consumer-cold with cold =",cold_id,flush=True)


if __name__ == "__main__":
    main()
