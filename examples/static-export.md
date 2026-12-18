# Export a static KV snapshot

Use a dedicated, closed KV database that opens with TreeDB readonly. The exporter packages regular metadata files in the database directory. Keep unrelated files outside it. Databases requiring WAL recovery must be recovered and checkpointed first. Column assets are unsupported.

    treedb snapshot-export ./db -output ./site/release

Serve the output over HTTP with byte ranges and identity encoding. Revalidate release/manifest.json and never cache failures. The export stages immutable segments and compressed metadata, reads them back for verification, then conditionally publishes the versioned manifest and current pointer. A failed attempt can leave unreferenced files. Run only one publisher and exclude external writes and GC during publication.

For repeated deployments, retain prior objects and versioned manifests. Verify new objects at the serving origin before replacing the current pointer. Use the stored generation manifest and the normal conditional publication path to roll back. Keep previous generations for at least the maximum supported client lifetime and exclude pinned readers before reclaiming objects. Directory export alone cannot ensure atomic deployment by a hosting service.

Files default to owner-only. Use `-public` on a dedicated public export to write new objects and both manifests with mode 0644 before publication. Ensure the serving account can traverse the directory tree. Private reused objects require a fresh public export directory.
