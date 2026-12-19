# Linux release stress qualification

Dispatch [Release Stress Qualification](../../workflows/release-stress.yml) on the
branch at the candidate commit. Supply the release request JSON defined by
[the release evidence contract](../a/README.md). Leave the input blank for a
standalone run. A standalone run publishes evidence without a release receipt.
Use a fresh dispatch to repeat a failed candidate run so its shard and receipt
artifacts all belong to the same attempt.

The workflow has seven jobs. Four Linux jobs partition the sorted
`go list -race ./...` inventory and run every package with the race detector.
The `release-race` job checks that all four manifests cover that inventory
exactly once. Each package count comes from terminal Go test or subtest pass
events. A package with no test files contributes zero. The other two jobs run
the opt-in storage suites and tagged PRIMARY/MVCC suites.

| Evidence slot | Required coverage |
| --- | --- |
| `release-race` | All four `race-0` through `race-3` jobs and every package in the race inventory. |
| `release-storage-stress` | Retained modeled cuts, process death, COW and PITR, encryption and key rotation, index parity, truncation, MVCC histories, SQL histories, and Mongo 2PC and change-stream histories. Race runs also require unencrypted and encrypted concurrent storage scenarios, collections, both MVCC layers, and Mongo 2PC. |
| `release-mvcc` | Tagged MVCC PRIMARY-only lifecycle and physical-fence witnesses, a PRIMARY fixture killed by Linux SIGKILL after a durable acknowledgement, tagged dependency and reopen recovery, and concurrent historical/current readers during durable PRIMARY replacements. |

`qualification.py` maps the old `storagefuzz`, `mvcc`, `sql` and
`mongo_gateway` sweep coverage to the current `internal/storagefuzz`,
`engine/mvcc`, `sql` and `protocol/mongo_gateway` packages. It also covers the
retained collection suites in `collections`. The inventory uses current symbols
such as `TestStorageProcessKill`, `TestStorageCollectionsEncryptionKeyRotationStress`,
`TestStorageMVCCRaceStress`, `TestStorageSQLMVCCRaceStress` and
`TestStorageCluster2PCChangeStreamRaceStress`. The retired Raft sweep has no
entry. Native fuzzing and Lean checks run in the existing nightly workflow.

Download the race shard or suite diagnostics to see the package and per-test
outcomes, selections, skip reasons, elapsed time, and raw Go JSON and stderr.
A required test must pass in its expected package. The evidence records the
candidate tree, Go version, environment and timeouts. Tests use the pinned
source's fixture seeds without environment overrides, preserving the distinct
per-scenario seeds. Examples include the storage race seeds 20260311 through
20260314 and the encrypted race seed 64393000. Reproduce a named case from its
recorded command and the same source tree. Full race packages have a 100-minute deadline. Targeted stress packages
have a 15-minute deadline with outer command and job deadlines.

From the repository root, on a leased isolated Linux host, run:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s .github/release/c -p 'test_*.py'
python3 .github/release/c/qualification.py release-storage-stress --out /tmp/treedb-storage-stress
python3 .github/release/c/qualification.py release-mvcc --out /tmp/treedb-primary-mvcc
```

Set `--go-parallel` to the host lease's recommended Go parallelism. For a local
full-race replay, run `race-shard --shard N` once per shard. Write its output
under `release-race-shard-N/` in the chosen evidence directory. Pass that
directory to `release-race --shards-dir` to validate the union.

For the negative controls, run these selectors with the relevant input omitted:

```sh
env -u TREEDB_STORAGEFUZZ_STRESS GOWORK=off go test -race -json -count=1 \
  -run '^TestStorageRaceStress$' ./internal/storagefuzz
GOWORK=off go test -race -json -count=1 \
  -run '^TestCommitAtPrimaryOnlyRetainsActualDataGeneration$' ./engine/mvcc
```

The first case records a skip. The second records no test pass for the tagged
symbol. Both package commands can exit successfully, and both event streams
fail the required-test check.
