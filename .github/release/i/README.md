# Downstream compatibility

Use a main-only release-qualification environment. Supply the qualification
App's ID and key as QUALIFICATION_APP_ID and QUALIFICATION_APP_PRIVATE_KEY.
It needs read access to source and Actions dispatch on the four listed
repositories. Do not give this identity tag or release permissions.

Run `gh workflow run downstream-compatibility.yml --ref main -F request=@request.json`.
The caller freezes all four main revisions in one request. The dispatcher
checks them before and after, records GitHub's returned run IDs and waits
up to forty minutes. Download the downstream-compatibility artifact even on
failure. Each slot contains a run URL and its verified proof or a blocker.
On timeout or interruption, supply `-F resume=@ids.json` with the slot to
numeric run ID mapping. Omitted slots are newly dispatched. If a workflow
was rerun, start a fresh dispatch to avoid mixing attempts. Never infer run
identity from the latest green job.

Both bench dependency arms must pass. A failed MCP run with a verified engine
job holds MCP publication. Missing mandatory results, infrastructure failures,
cancellation and engine regressions block engine publication. The publisher
must verify the underlying four pins independently before any tag.

For diagnosis, dispatch the same consumer workflow in candidate mode on
the same consumer revision with only the engine SHA, engine version and
policy digest changed to those of the previous stable release. If that
release lacks the contract, retain the block. Compare the exact failing
step and substantive error lines. MCP UI and packaging holds can be
documented with an issue comment by the configured MCP_EXCEPTION_OWNER.
Give the qualification App issue read permission. Supply the numeric
comment ID via approval and resume the same run IDs. The comment body
must be the JSON object illustrated by test_no_blanket_exception, with
cause set to the failing step name, slash and the SHA-256 from
controls.fingerprint of the failing job log. The follow-up must be the
issue containing this approval. Record the rationale and UTC expiry.
The decision includes both run URLs. The engine job must pass in both
runs. This classification never enables downstream publication or
waives failed mandatory engine evidence.
