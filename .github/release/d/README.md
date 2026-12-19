# External consumer gate

Dispatch from main with the A request for that exact commit.

```sh
gh workflow run release-consumer.yml -f slot=consumer-local -F request=@request.json
# After publication, before dispatching downstream updates
gh workflow run release-consumer.yml -f slot=consumer-cold -F request=@request.json
```

Local qualification resolves the latest stable GitHub release and seeds two
independent external modules. Only the candidate uses a temporary replacement.
Each process closes its own database. The candidate reopens its database and
imports the previous CLI's export into a fresh directory, then re-exports for
an exact key, document and count check. No old physical files are opened
with a new engine. The post-tag check uses a new module cache, verifies the tag
commit and compares the installed binary's module version and sum. On proxy
lag retry only the cold check with the same request. Never recreate a tag.

The jobs upload evidence and receipts under the slot name. Temporary modules,
binaries and databases are scoped to the runner. Inspect the job log and
evidence for the step, versions and SHA. Run the negative controls from root
with `python3 -m unittest discover -s .github/release/d`.
