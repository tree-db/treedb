# TreeDB release evidence v1

Use one request per engine candidate. Record the engine commit, all three consumer commits, the engine and consumer module versions, and the digest of `.github/release-policy.json` before dispatch. The release ID stays constant during recovery. The dispatcher records a GitHub run ID and attempt for each slot in a separate run manifest as GitHub assigns them.

## Create a request

Run from the engine repository with the reviewed policy.

```sh
python3 .github/release/a/contract.py request \
  --release-id "$RELEASE_ID" --engine-sha "$ENGINE_SHA" \
  --cluster-sha "$CLUSTER_SHA" --bench-sha "$BENCH_SHA" --mcp-sha "$MCP_SHA" \
  --engine-version "$ENGINE_VERSION" --cluster-version "$CLUSTER_VERSION" \
  --bench-version "$BENCH_VERSION" --mcp-version "$MCP_VERSION" \
  --out request.json
```

Use full lowercase commit SHAs and Go module versions. The request can name a planned version before its tag exists. Send the JSON document as the `request` input for candidate workflows. Preserve the checked-in policy bytes that produced the request digest.

## Emit a receipt

Each workflow should name its final evidence job after the policy slot. A sharded workflow publishes one receipt from its final job after checking all shards and merging package results. Its final job must fail when a shard is absent, has failed, or assigns a package twice. Use that platform’s `go list ./...` package census and include the root package. The policy lists the WASM and nested-module coverage separately. Record the number of passing test or example results per package. A zero is valid only for a native package with a zero minimum in the policy. Preserve raw shard results for diagnosis.

In the job, write `evidence.json` with `mode` (`candidate` or `released`) and a `tests` object mapping policy test IDs to observed `pass`, `skip` or `fail` results. A package inventory slot also needs `packages`, an object mapping fully qualified Go package names to counts. Generate statuses from the commands, assertions and test events that the workflow actually ran. For example, use the Windows Go test events to report the two mandatory column rollup tests.

```sh
python3 "$TRUSTED_CONTRACT" receipt \
  --request request.json --slot "$SLOT" \
  --tree-sha "$(git rev-parse 'HEAD^{tree}')" \
  --artifact "$OUT/evidence.json" --out "$OUT/receipt.json"
```

Set `TRUSTED_CONTRACT` to `.github/release/a/contract.py` or an exact reviewed copy fetched by a consumer workflow. Run this from the checkout whose commit GitHub is qualifying. The command uses the runner's `GITHUB_REPOSITORY`, `GITHUB_WORKFLOW_REF`, `GITHUB_WORKFLOW_SHA`, `GITHUB_SHA`, `GITHUB_EVENT_NAME`, `GITHUB_RUN_ID` and `GITHUB_RUN_ATTEMPT`. Give each additional output its own `--artifact` argument. Use flat, unique filenames and upload the receipt and every listed file together as one Actions artifact named after the slot. Designate the final slot job as that artifact’s sole uploader. For a rerun, refresh the whole qualification run and its slot artifacts. A stale artifact or successful shard from a prior attempt will fail verification.

The incumbent CI and formal/durability workflows use GitHub job and required step conclusions from the same run attempt. They do not yet emit test reports. The native suite, stress and consumer slots use explicit test receipts in addition to GitHub conclusions.

## Verify the phase

Supply a run manifest recorded by the dispatcher or release ledger. Each entry has the slot as its key and a numeric GitHub `run_id` and `run_attempt`. Every slot required by the selected phase must appear. This example records only the post-tag cold verification slot.

```json
{
  "consumer-cold": {"run_id": 123456789, "run_attempt": 1}
}
```

```sh
python3 .github/release/a/contract.py verify --phase post-tag \
  --request request.json --runs runs.json
```

Use a trusted checkout of the pinned policy, the original request and the trusted run manifest. The verifier uses the authenticated GitHub CLI with read access to Actions, workflows and commits in the selected repositories. It looks up the latest attempt, exact run, workflow state, source, jobs and required steps. For receipt-backed slots it downloads the named artifact, checks GitHub’s archive digest, and compares the receipt and member digests with the request and GitHub run. It reads artifact bytes without extracting or running their contents. It returns a JSON report with verified run and job IDs and slot errors and exits nonzero on incomplete qualification.

- **`pre-tag`** requires all five incumbent CI jobs, both incumbent nightly jobs, the engine matrix and stress evidence, local consumer migration, and downstream engine compatibility including bench guardrails.
- **`post-tag`** requires the cold module download, isolated CLI install and exact resolved engine tag. Run it after engine publication and before fan-out.
- **`publish-cluster`, `publish-bench`, `publish-mcp`** require cold engine verification and that publisher’s released-module checks and verified outputs. MCP UI and packaging evidence apply to MCP publication. Bench uses the qualified engine and cluster pins from its request.

When a publisher’s dependency-update PR introduces a new consumer SHA, create its downstream request with the updated pins and pass the original request as `--engine-request`. Both requests must identify the same release ID, engine SHA, engine version and policy bytes. The verifier checks the cold receipt against the original request and downstream receipts against the updated request.

The fixture directory contains a versioned request, passing receipt, evidence file and a receipt with a substituted bench SHA. Fixture SHAs and run IDs are synthetic. Later workflow owners implement the production steps and publication controls for their declared slots.

```sh
python3 -m unittest discover -s .github/release/a -p 'test_*.py'
python3 -m json.tool .github/release-policy.json >/dev/null
python3 .github/release/a/check_policy.py
```

### Publication identity

Each consumer publisher includes a flat `release-manifest.json` in its slot.
Use exactly five keys. Set `schema_version` to integer 1, `request` to the
complete downstream request object, `repository` to the full owner/repo,
`commit` to that consumer's requested SHA and `tag` to its requested module
version. Verify the actual tag and public assets separately before recording
success. This manifest identifies what the publisher attests to.

For MCP publication, engine, UI and packaging jobs must pass together on one successful attempt. Only pre-tag qualification tolerates an unrelated failed job alongside a passing MCP engine job. Publication must carry the exact qualified archive names and digests. Every binary asset must appear in SHA256SUMS.

Use the SHA-256 of policy bytes with CRLF converted to LF. Archive names for MCP are treedb-repo-mcp_VERSION_TARGET.tar.gz with the full v-prefixed version and each mcp_archive_targets entry exactly once.
