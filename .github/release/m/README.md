# Release reconciliation

Run **Reconcile TreeDB releases** on `main` with a stable `engine_tag` to
reconcile one engine release. The engine publisher and each downstream publisher
use this same workflow dispatch after completing publication. Leave the tag empty
to sweep all outstanding releases. A daily sweep at 09:23 UTC also discovers engine
releases with `release-proof.json` and revisits open tracking issues.

The workflow keeps one GitHub Actions bot-authored tracking issue and state
comment per engine tag. The issue shows the last verified release or workflow
link for each repository and the reason for any incomplete target. It closes
once the engine, cluster, bench and MCP publications verify. The state comment
contains the exact tag SHAs, module versions, evidence digests and run attempts.
Use the issue for status and leave its title and tracking comment under the
reconciler's control.

Before enabling publication, run
`gh workflow run reconcile-release.yml --ref main -f check_access=true`
in the engine repository. Verify successful variable, workflow and commit
reads on all four repositories. This mode never mints a dispatcher token,
changes tracking issues or starts downstream updates.

Restrict the release-reconciliation environment to the main branch.
Set READER_APP_ID and DISPATCH_APP_ID as environment variables with
READER_APP_PRIVATE_KEY and DISPATCH_APP_PRIVATE_KEY as environment secrets.
The reader needs contents, Actions and Actions variables read across
the four repositories. The dispatcher needs Actions write on the three
consumers only. The workflow requests short-lived installation tokens
for these roles. The engine
workflow's `GITHUB_TOKEN` owns the tracking issues. Each consumer
`sync-treedb.yml` accepts `engine_tag` on `main` and uses the run name
`Sync TreeDB <engine_tag>` for explicit dispatches. Set a consumer's
`TREEDB_RELEASE_ENABLED` variable to `true` when its publisher is ready.

The engine's tag, Go module proxy origin, pinned policy and all original
release proof receipts must agree. Cluster and MCP can then progress
independently. The reconciler dispatches bench after qualifying the
matching cluster publication. An independently published bench release can
qualify with an older cluster when the older cluster has its own verified
release and bench's smoke and guardrail receipts bind the exact older version
and source to this engine. The tagged engine contract must match the reviewed
contract in the reconciler checkout. Review compatibility when changing a
contract with releases still in flight.

Consumers publish `release-manifest.json` and `publication.json` with the
policy-qualified run pins, publisher identity and public asset digests. Cluster
and bench use the `sync-treedb.yml` publisher attempt for their release slot.
MCP uses the separately pinned `release.yml` attempt. A consumer can append
`publication-<run_id>-<attempt>.json` after repairing an interrupted final
step. Repair records bind the same public outputs to the new attempt.

On a hold, set the consumer variable when publication can resume. For a
permanent error, follow the run and reason in the tracking issue, repair the
publisher or underlying dependency, then dispatch with the exact engine tag
and `retry_failed=true`. The workflow checks completed publications first and
keeps the same tag and verified outputs. An active run is still observed
after a six-hour stall and can be inspected in the linked Actions run.
An unconfirmed dispatch is recovered by its exact run name before retrying.
There are at most three dispatch attempts per retry budget with 10-minute,
one-hour and four-hour minimum intervals before retry or escalation. State is
persisted before each dispatch for interruption recovery.

Run the fixture suite from the repository root.

```sh
python3 -B -m unittest discover -s .github/release/m -p 'test_*.py'
git diff --check
```
