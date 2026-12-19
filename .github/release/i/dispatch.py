"""Dispatch and verify the four read-only compatibility slots."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "a"))
import contract as c
import controls
import lineage

SLOTS = ("cluster-engine", "bench-engine", "bench-guardrails", "mcp-engine")


def pin(run, head, run_id):
    c.require(c.positive(run_id) and run["head_sha"] == head and run["id"] == run_id
              and run["run_attempt"] == 1, "unexpected workflow ID, attempt or HEAD")
    return {"run_id": run_id, "run_attempt": 1}


def decision(slot, conclusion, verified):
    if not verified:
        return "block"
    if conclusion == "success":
        return "pass"
    return "hold" if slot == "mcp-engine" and conclusion == "failure" else "block"


def grant(entry, facts, owner, now):
    # Exceptions only classify unrelated diagnostics. They cannot qualify a slot.
    try:
        return (entry["slot"] in ("mcp-ui", "mcp-packaging")
                and all(entry[k] == facts[k] for k in ("slot", "candidate", "control", "cause",
                                                        "consumer", "candidate_run", "control_run"))
                and entry["approver"] == owner and bool(owner) and bool(entry["rationale"].strip())
                and bool(entry["cause"].strip()) and entry["candidate"] != entry["control"]
                and c.positive(entry["candidate_run"]) and c.positive(entry["control_run"])
                and entry["candidate_run"] != entry["control_run"]
                and all(c.matches(entry[k], c.SHA) for k in ("candidate", "control", "consumer"))
                and bool(re.fullmatch(r"https://github.com/tree-db/treedb-repo-mcp/issues/[1-9][0-9]*",
                                      entry["follow_up"]))
                and datetime.fromisoformat(entry["expires"].replace("Z", "+00:00")) > now)
    except (KeyError, ValueError, TypeError, AttributeError):
        return False


def dispatch(repo, workflow, inputs):
    path = f"repos/{repo}/actions/workflows/{workflow}/dispatches"
    body = {"ref": "main", "inputs": inputs, "return_run_details": True}
    data = subprocess.check_output(["gh", "api", "--hostname", "github.com", path,
                                    "--input", "-"], input=json.dumps(body).encode(), timeout=60)
    run_id = c.parse_json(data)["workflow_run_id"]
    c.require(c.positive(run_id), "missing dispatch correlation")
    return run_id


def freeze(request, *, initial=True):
    api = c.GitHub()
    for key, sha in {"engine": request["engine_sha"], **request["consumer_shas"]}.items():
        def read(path):
            return api.json(f"/repos/{c.REPOS[key]}/{path}")
        if initial and key != "engine":
            c.require(read("commits/main")["sha"] == sha, f"{key} main moved")
        else:
            lineage.check(read, sha, controls=key == "engine")


def observe(rule, request, slot, run_id):
    repo = c.REPOS[rule["repository"]]
    github = c.GitHub()
    run = github.json(f"/repos/{repo}/actions/runs/{run_id}")
    binding = pin(run, request["consumer_shas"][rule["repository"]], run_id)
    if run["status"] != "completed":
        return None
    proof = c.verify_slot(dict(rule, mode="candidate"), binding, request, slot, github, POLICY)
    return {"state": decision(slot, run["conclusion"], True), "proof": proof, "pin": binding}


def main():
    global POLICY
    POLICY, digest = c.read_policy(".github/release-policy.json")
    request = c.parse_json(os.environ["REQUEST"])
    c.check_request(request, digest)
    c.require(request["engine_sha"] == os.environ["GITHUB_SHA"] == os.environ["GITHUB_WORKFLOW_SHA"]
              and os.environ["GITHUB_REF"] == "refs/heads/main", "wrong dispatch source")
    freeze(request)
    out = Path(os.environ["RUNNER_TEMP"]) / "compatibility"
    out.mkdir()
    report = {"request": request, "slots": {}, "passed": False}
    resume = c.parse_json(os.getenv("RESUME") or "{}")
    c.require(isinstance(resume, dict) and resume.keys() <= set(SLOTS)
              and all(map(c.positive, resume.values())), "invalid resume manifest")
    pending = set()
    for slot in SLOTS:
        rule = POLICY["slots"][slot]
        repo = c.REPOS[rule["repository"]]
        row = report["slots"][slot] = {"state": "block"}
        try:
            run_id = resume.get(slot) or dispatch(repo, rule["workflow"],
                                                  {"mode": "candidate", "request": json.dumps(request)})
            row.update(run_id=run_id, url=f"https://github.com/{repo}/actions/runs/{run_id}")
            pending.add(slot)
            print(slot, row["url"], flush=True)
        except (KeyError, OSError, ValueError, subprocess.SubprocessError) as exc:
            row["error"] = str(exc)
        c.write(report, out / "decision.json")
    deadline = time.monotonic() + 2400
    while pending and time.monotonic() < deadline:
        for slot in sorted(pending):
            row = report["slots"][slot]
            try:
                result = observe(POLICY["slots"][slot], request, slot, row["run_id"])
                if result is None:
                    continue
                row.update(result)
            except (KeyError, OSError, ValueError, subprocess.SubprocessError) as exc:
                row["error"] = str(exc)
            pending.remove(slot)
            c.write(report, out / "decision.json")
        if pending:
            time.sleep(30)
    for slot in pending:
        report["slots"][slot]["error"] = "wait expired, resume this run ID"
    c.write(report, out / "decision.json")
    freeze(request, initial=False)
    if os.getenv("APPROVAL"):
        row = report["slots"]["mcp-engine"]
        c.require(row["state"] == "hold", "approval requires a verified engine and unrelated failure")
        row["exception"] = controls.review(c, grant, POLICY, request, row["run_id"],
                                           int(os.environ["APPROVAL"]), os.environ["OWNER"])
    report["passed"] = all(row["state"] in ("pass", "hold") for row in report["slots"].values())
    c.write(report, out / "decision.json")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
