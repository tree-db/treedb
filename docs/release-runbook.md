# Release TreeDB

An operator selects each stable v0 engine release. Prepare snapshots the four main
commits. Check dispatch SHAs and restart with a fresh request if a merge
races dispatch. Once dispatched, let main advance normally. Keep the
original request and workflow IDs for verify, publish, resume and finish.
All candidates must stay in main history and the engine .github tree must
match the publisher. The read-only cold check runs on the protected release
tag. Publisher credentials stay restricted to main. No green
result from an earlier commit qualifies a newer one.

## Before enabling publication

Leave TREEDB_RELEASE_ENABLED unset until owners approve the configuration.
Require reviewed changes on main. Limit release-qualification and
release-publisher environments to main and require publisher approval.
Configure READER_APP_ID as an environment variable and
READER_APP_PRIVATE_KEY as an environment secret in both environments.
The App reads contents and Actions across the four repositories.
For a sole maintainer, require a PR, current CI and resolved discussions,
record an independent agent review and merge manually. Keep auto-merge off.
This exception to a second GitHub approval does not change publisher review. Configure QUALIFICATION_APP_ID and
QUALIFICATION_APP_PRIVATE_KEY for contents read, Actions dispatch and
issue read for compatibility. Only release-publisher receives WRITER_APP_ID
and WRITER_APP_PRIVATE_KEY for engine contents and Actions write,
administration and variables read.

Enforce two active repository tag rulesets matching exactly refs/tags/v*
without exclusions. Restrict creation to the writer App as sole bypass.
Restrict updates and deletions separately with no bypass. Test rejected
pushes, REST creation, workflow creation and movement in a disposable
repository. Missing protection blocks publication. Confirm each consumer's
own setup, holds, App isolation and [reconciliation configuration](../.github/release/m/README.md).
Use the repository variable TREEDB_RELEASE_ENABLED=true only after approval.

## Freeze and qualify

Use a clean checkout of engine main and authenticated GitHub CLI. Set TAG
to the next stable engine version, CLUSTER and MCP to their independently
planned stable versions. Bench follows the engine tag. Store evidence outside
the checkout. The following commands run from the engine root.

```sh
set -eu
: "${TAG:?}" "${CLUSTER:?}" "${MCP:?}"
export GH_REPO=tree-db/treedb
evidence=$(mktemp -d)
main_sha() { gh api "repos/tree-db/$1/commits/main" --jq .sha; }
sha=$(main_sha treedb)
test "$(git rev-parse HEAD)" = "$sha"
test -z "$(git status --porcelain)"
python3 -B .github/release/a/contract.py request --release-id "$TAG-$sha" \
  --engine-sha "$sha" --engine-version "$TAG" \
  --cluster-sha "$(main_sha treedb-distributed)" --cluster-version "$CLUSTER" \
  --bench-sha "$(main_sha treedb-bench)" --bench-version "$TAG" \
  --mcp-sha "$(main_sha treedb-repo-mcp)" --mcp-version "$MCP" \
  --out "$evidence/request.json"
release_step() {
  gh workflow run release.yml --ref main -f version="$TAG" \
    -F request=@"$evidence/request.json" "$@"
}
release_step -f mode=prepare
gh run list --workflow release.yml --commit "$sha"
```

Set PREPARE to the numeric ID returned for this prepare. Check the dispatch,
inputs and URL. Save the request, workflow IDs, attempts and logs together.

```sh
wait_for_success() {
  while true; do
    state=$(gh run view "$1" --json status,conclusion,jobs --jq '
      if .status == "completed" then .conclusion
      elif any(.jobs[]; .conclusion == "failure" or .conclusion == "cancelled") then "failure"
      else "waiting" end')
    case "$state" in
      success) return 0 ;;
      waiting) sleep 30 ;;
      *) gh run view "$1"; return 1 ;;
    esac
  done
}
wait_for_success "$PREPARE"
gh run download "$PREPARE" -n release-workflows -D "$evidence"
ids="$evidence/workflows.json"
jq . "$ids"
for id in $(jq -r '.[]' "$ids"); do wait_for_success "$id"; done
release_step -f mode=verify -F workflows=@"$ids"
```

Prepare reuses main push CI and launches formal and durability nightly,
full sweep, storage stress, local module consumption and downstream
compatibility. To reuse a subset, supply prepare with
`-F workflows=@subset.json` mapping workflow filenames to numeric run IDs.
If push CI is absent, merge a reviewed change through normal main CI and
freeze a new request. A manual workflow cannot stand in for push CI.
A missing receipt, failed required shard, stale attempt or engine regression
blocks publication. Inspect failures with `gh run view "$id" --log-failed`.
Fix the cause and prepare again. For compatibility retries, always start a
fresh dispatcher and follow the [matched control procedure](../.github/release/i/README.md).

Only an MCP UI or packaging failure can be classified for a distribution
hold. Record the owner comment with exact failure fingerprint, comparison,
issue and UTC expiry as specified in that procedure. Supply the comment ID
and exact downstream run IDs, then replace the compatibility entry in the
workflow map with the successful new dispatch ID and verify again.

```sh
gh workflow run downstream-compatibility.yml --ref main \
  -F request=@"$evidence/request.json" -F resume=@ids.json -f approval="$COMMENT_ID"
```

No exception waives mandatory engine checks or authorizes MCP distribution.

## Publish and confirm

Watch the verify run by ID with `wait_for_success "$VERIFY"`.
After success and approval run the following command once. Freeze reruns
until the publication finishes. The last attempt and branch reads and tag
creation are separate GitHub requests. A rerun in that interval requires
maintainer investigation before finish.

```sh
release_step -f mode=publish -F workflows=@"$ids"
```

Read the cold run ID from the publisher log. Inspect the release and verify
the tag commit. For proxy lag, retry the cold check using resume after the
proxy catches up. Resume also repairs a missing release after tag creation.
Use only the original request and workflow map. Never move or recreate a tag.
Stop for maintainer review on lost ancestry or engine control drift, conflicting assets or SHA.

```sh
gh release view "$TAG"
test "$(gh api "repos/$GH_REPO/git/ref/tags/$TAG" --jq .object.sha)" = "$sha"
# Only after a partial publication without proof
release_step -f mode=resume -F workflows=@"$ids"
```

With the successful cold run ID, finish verifies consumption, uploads and
reads back release-proof.json and dispatches reconciliation. Retry finish
with identical inputs if the dispatch failed after upload.

```sh
wait_for_success "$COLD"
release_step -f mode=finish -F workflows=@"$ids" -f cold="$COLD"
gh run list --workflow reconcile-release.yml
gh issue list --search "in:title $TAG"
```

## Recover downstream independently

Reconciliation runs daily at 09:23 UTC. Track each target in the engine
issue. Cluster must publish before bench can consume its released version.
MCP may remain held independently. Review dependency PRs and let each
consumer qualify its merged commit. A downstream failure leaves the engine
tag intact and the tracking issue open. Investigate the linked logs before
resetting the retry budget. The following are separate operator actions.

```sh
# Hold a target immediately and inspect any write already in flight
gh variable set TREEDB_RELEASE_ENABLED -R tree-db/treedb-bench --body false
# After owner clearance and repair
gh variable set TREEDB_RELEASE_ENABLED -R tree-db/treedb-bench --body true
gh workflow run reconcile-release.yml --ref main -f engine_tag="$TAG" -F retry_failed=true
# Manual bench catch-up after cluster is verified
gh workflow run sync-treedb.yml -R tree-db/treedb-bench --ref main -f engine_tag="$TAG"
```

Use the same hold variable in the affected repository. Preserve the original
publisher run, receipt and immutable outputs for recovery. A distribution
hold never authorizes unrelated packages, deployments or service restarts.
