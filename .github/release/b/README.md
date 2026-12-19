# Native qualification

Run `gh workflow run full-sweep.yml --ref main` for a diagnostic run.
For a release use `gh workflow run full-sweep.yml --ref main -F request=@request.json`
with the A request for that commit. Only the latter produces receipts.
Require all 12 native shards and three coverage jobs in the same attempt.
Rerun the entire workflow after failures. Compare the run SHA with the
candidate and reject a dispatch that raced a change on main.

Each runner enumerates its own packages with Go 1.26.0. Four interleaved
shards distribute the sorted inventory including the root module. The assigned
runner runs the entire compactioncert package before starting other packages
in that shard. This keeps unrelated disk load out of its timed measurements.
The certificate still runs its continuous writers and background maintenance
together under the original storage and time limits. All three platforms
require a passing TestRunSmokeFullScenario event. Both groups contribute to
one log and package inventory, and either group can fail the shard.

A package with no tests still needs a terminal go test event. The Windows coverage job
requires passing events for both collection rollup regressions. The Linux
coverage job also checks the nested generator module separately, pure-Go
short tests and vet, cross builds and formatting of all tracked Go files.
A formatting difference blocks qualification. Fix it on a reviewed branch.

Use `gh run download RUN -n part-1-windows-0` on attempt 1 to inspect a shard's
combined Go output and JSON summary. Failed shards retain the original JSONL events and logs even when
there is no successful summary. After 14 days rerun to collect diagnostics.
Run `python3 -m unittest discover -s .github/release/b` from the repository
root. On a dedicated runner set `RUNNER_TEMP` to a fresh directory outside the repository, then use `python3 .github/release/b/sweep.py linux --shard 0`
to exercise one partition. Use a fresh checkout and Python 3.11 or newer.
