"""Diagnostic-only comparison. Never supplies a passing release slot."""
from datetime import datetime, timezone
import hashlib
import io
import json
import re
import zipfile


def fingerprint(log):
    lines = []
    for line in log.decode("utf-8", "replace").splitlines():
        value = re.sub(r"^\d{4}-\d\d-\d\dT\S+ ", "", line)
        if value.startswith("##[error]") and not value.startswith("##[error]Process completed"):
            lines.append(value)
    if not lines:
        raise ValueError("no comparable failure diagnostic")
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def inputs(c, github, base, repo, sha, run_id):
    items = c.api_list(github.json(base + "/artifacts?name=mcp-input&per_page=100"), "artifacts")
    item = c.unique_match(items, "name", "mcp-input", "diagnostic request")
    size = item["size_in_bytes"]
    c.require(c.positive(size) and size < 65536 and item["expired"] is False
              and item["workflow_run"]["id"] == run_id and item["workflow_run"]["head_sha"] == sha
              and c.positive(item["id"]), "missing input provenance")
    data = github.download(f"/repos/{repo}/actions/artifacts/{item['id']}/zip", size)
    c.require(c.digest(data) == item["digest"].removeprefix("sha256:"), "input digest mismatch")
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        c.require(archive.namelist() == ["request.json"] and archive.getinfo("request.json").file_size < 65536,
                  "ambiguous dispatch input")
        request = c.parse_json(archive.read("request.json"))
    c.check_request(request)
    return request


def failure(c, github, policy, request, slot, run_id):
    repo = c.REPOS["mcp"]
    sha = request["consumer_shas"]["mcp"]
    base = f"/repos/{repo}/actions/runs/{run_id}"
    run = github.json(base)
    c.require(run["id"] == run_id and run["head_sha"] == sha and run["run_attempt"] == 1
              and run["conclusion"] == "failure", "wrong control identity")
    observed = inputs(c, github, base, repo, sha, run_id)
    # Both failed runs must independently pass the required engine job in candidate mode.
    c.verify_slot(dict(policy["slots"]["mcp-engine"], mode="candidate"),
                  {"run_id":run_id, "run_attempt":1}, observed, "mcp-engine", github, policy)
    jobs = c.api_list(github.json(base + "/attempts/1/jobs?per_page=100"), "jobs")
    pr_only = {"fixtures", "native-archive-fixture"}
    failed = [j for j in jobs if j["conclusion"] != "success"
              and not (j["name"] in pr_only and j["conclusion"] == "skipped")]
    c.require(len(failed) == 1 and failed[0]["name"] == slot and failed[0]["conclusion"] == "failure",
              "ambiguous job failure")
    job = failed[0]
    steps = [s["name"] for s in job["steps"] if s["conclusion"] == "failure"]
    c.require(len(steps) == 1 and c.positive(job["id"]), "ambiguous failing step")
    cause = fingerprint(github.api(f"/repos/{repo}/actions/jobs/{job['id']}/logs"))
    return observed, steps[0] + "/" + cause


def review(c, grant, policy, request, candidate_run, comment_id, owner):
    c.require(c.positive(comment_id) and owner, "missing exception owner or approval")
    api = c.GitHub()
    repo = c.REPOS["mcp"]
    approval = api.json(f"/repos/{repo}/issues/comments/{comment_id}")
    c.require(approval["user"]["login"] == owner and approval["author_association"] in ("MEMBER","OWNER"),
              "untrusted approval")
    entry = c.parse_json(approval["body"])
    slot = entry["slot"]
    control_run = entry["control_run"]
    c.require(slot in ("mcp-ui", "mcp-packaging") and c.positive(control_run), "invalid control")
    candidate, reason = failure(c, api, policy, request, slot, candidate_run)
    control, other = failure(c, api, policy, request, slot, control_run)
    last = api.json("/repos/tree-db/treedb/releases/latest")
    tag = last["tag_name"]
    c.require(c.matches(tag, r"v[0-9]+\.[0-9]+\.[0-9]+") and not last["draft"] and not last["prerelease"],
              "no stable control")
    ref = api.json(f"/repos/tree-db/treedb/git/ref/tags/{tag}")["object"]
    c.require(ref["type"] == "commit" and control["engine_sha"] == ref["sha"]
              and control["module_versions"]["engine"] == tag and candidate == request
              and control["consumer_shas"] == candidate["consumer_shas"]
              and all(control["module_versions"][k] == candidate["module_versions"][k]
                      for k in candidate["consumer_shas"]) and reason == other, "unmatched control")
    facts = {"slot":slot, "candidate":request["engine_sha"], "control":ref["sha"],
             "cause":reason, "consumer":request["consumer_shas"]["mcp"],
             "candidate_run":candidate_run, "control_run":control_run}
    c.require(grant(entry, facts, owner, datetime.now(timezone.utc)), "invalid exception scope")
    c.require(approval["html_url"].split("#")[0] == entry["follow_up"], "wrong follow-up issue")
    return {**entry, "approval":approval["html_url"],
            "evidence":[f"https://github.com/{repo}/actions/runs/{run}" for run in (candidate_run,control_run)]}
