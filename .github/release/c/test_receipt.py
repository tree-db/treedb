from pathlib import Path
import unittest
import os
import subprocess
import tempfile
import sys

sys.path.insert(0, ".github/release/a")
import contract as c

policy, d = c.read_policy(".github/release-policy.json")
request = c.load(".github/release/a/fixtures/request.json")


def rev(name):
    return subprocess.check_output(["git", "rev-parse", name], text=True).strip()


class Integration(unittest.TestCase):
    def test_receipt(self):
        passed = set()
        sha = rev("HEAD")
        request["engine_sha"] = sha
        c.check_request(request, d)
        for slot, rule in policy["slots"].items():
            if rule["workflow"] != "release-stress.yml":
                continue
            with tempfile.TemporaryDirectory() as tmp:
                p = Path(tmp)
                c.write(request, p / "request.json")
                c.write(
                    {
                        "mode": rule.get("mode", "candidate"),
                        "tests": dict.fromkeys(rule["tests"], "pass"),
                    },
                    p / "evidence.json",
                )
                env = dict(
                    os.environ,
                    GITHUB_REPOSITORY="tree-db/treedb",
                    GITHUB_WORKFLOW_REF="tree-db/treedb/.github/workflows/"
                    + rule["workflow"]
                    + "@refs/heads/main",
                    GITHUB_WORKFLOW_SHA=sha,
                    GITHUB_SHA=sha,
                    GITHUB_EVENT_NAME="workflow_dispatch",
                    GITHUB_RUN_ID="100",
                    GITHUB_RUN_ATTEMPT="1",
                )
                subprocess.run(
                    [
                        sys.executable,
                        "-B",
                        ".github/release/a/contract.py",
                        "receipt",
                        "--request",
                        p / "request.json",
                        "--slot",
                        slot,
                        "--tree-sha",
                        rev("HEAD^{tree}"),
                        "--artifact",
                        p / "evidence.json",
                        "--out",
                        p / "receipt.json",
                    ],
                    check=True,
                    env=env,
                )
                receipt = c.load(p / "receipt.json")
                c.check_receipt(receipt, request, rule["tests"])
                passed.add(slot)
        self.assertEqual(
            passed, {"release-storage-stress", "release-mvcc", "release-race"}
        )
