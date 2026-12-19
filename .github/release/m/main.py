"""Trusted workflow entry point for issue reconciliation."""
import os
import subprocess
import sys
import time

from issue_state import IssueStore
from reconcile import Blocked, Pending, check, reconcile, stable
from remote import ENGINE, GitHubRemote, PROOF, pages, released, version


def guard():
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    workflow_ref = ENGINE + "/.github/workflows/reconcile-release.yml@refs/heads/main"
    check(os.environ.get("GITHUB_REPOSITORY") == ENGINE
          and os.environ.get("GITHUB_REF") == "refs/heads/main"
          and os.environ.get("GITHUB_WORKFLOW_REF") == workflow_ref
          and os.environ.get("GITHUB_EVENT_NAME") in ("schedule", "workflow_dispatch")
          and os.environ.get("GITHUB_WORKFLOW_SHA") == sha == os.environ.get("GITHUB_SHA"),
          "reconciliation writes require the trusted main workflow and checkout")
    check(os.environ.get("DISPATCH_TOKEN") and os.environ.get("GH_TOKEN") and os.environ.get("RELEASE_STATE_TOKEN"),
          "reconciliation credentials are unavailable")


def sweep(store):
    tags = set(store.open_tags())
    for item in pages(f"/repos/{ENGINE}/releases"):
        if released(item) and item["tag_name"] not in store.issues:
            if any(asset["name"] == PROOF for asset in item["assets"]):
                tags.add(item["tag_name"])
    return sorted(tags, key=version)


def main():
    guard()
    tag = os.environ.get("ENGINE_TAG", "")
    retry = os.environ.get("RETRY_FAILED", "false")
    check((not tag or stable(tag)) and retry in ("true", "false")
          and (retry == "false" or tag and os.environ["GITHUB_EVENT_NAME"] == "workflow_dispatch"),
          "provide a stable engine tag to manually resume a failed publication")
    store = IssueStore()
    remote = GitHubRemote()
    errors = []
    for item in [tag] if tag else sweep(store):
        try:
            state, save, link = store.tracking(item)
            reconcile(remote, state, int(time.time()), save, retry_failed=retry == "true")
            print(f"{item} {link}")
        except (Blocked, Pending) as error:
            errors.append(f"{item} {error}")
    check(not errors, "\n".join(errors))


if __name__ == "__main__":
    try:
        main()
    except (Blocked, Pending) as error:
        sys.exit(str(error))
