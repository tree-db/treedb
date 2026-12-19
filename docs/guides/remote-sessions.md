# Reading remote snapshots with a session

Use `readonly/remote.OpenSession` to open a static snapshot manifest and keep
its active generation available across refreshes. Pass a context that lasts
for the session. It governs staging and the network reads made by the
read-only database.

```go
session, err := remote.OpenSession(lifetimeCtx, remote.Options{
    ManifestURL: manifestURL,
    CacheDir:    cacheDir,
})
if err != nil {
    return err
}
defer session.Close()

var value []byte
err = session.Read(ctx, func(db *readonly.DB) error {
    v, err := db.Get(key)
    if err == nil {
        value = v
    }
    return err
})
if err != nil {
    return err
}
consume(value)
```

Keep a callback's results private until `Read` returns successfully. If a
range reports a stale generation, the session can refresh and replay the
entire callback once. A successful callback uses a single generation even
if another caller refreshes the session while it runs.

Use `Pin` when an iterator or a series of operations must keep a generation
after a callback returns. Close iterators before releasing the pin.
The session owns the pinned handle and database.

```go
snapshot, err := session.Pin()
if err != nil {
    return err
}
defer snapshot.Release()

iter, err := snapshot.DB.Iterator(start, end)
if err != nil {
    return err
}
defer iter.Close()
for ; iter.Valid(); iter.Next() {
    consume(iter.Value())
}
return iter.Error()
```

`Refresh` stages and verifies a replacement before making it active. A failed
refresh leaves the current generation available. Concurrent requests can
share a refresh, and each caller's context controls how long it waits.
`Close` stops pending staging and waits for accepted reads and pins to drain.
The session mutex covers generation selection, pins, and refresh state.
Callbacks, HTTP requests, cache operations, and handle close run after it
is released.

`Stats` and `Prefetch` act on the active generation. `Clear` evicts its RAM
entries, matching persistent blocks, and metadata archive. Persistent blocks
are shared by content hash and alignment, and metadata archives are shared
by content hash. Clearing an entry can cause a snapshot with the same
identity to fetch it again. Live operations can also refill evicted entries.

## Preparing the publisher's working copy

Use a private build directory. Flush pending writes, checkpoint and close
the database. Rebind physical dependencies after copying. Never prepare
a directory that readers still use. Keep the original until publication
and readback succeed.

Call `treedb.PrepareSnapshot(ctx, dir, policy)` **before** creating the
archive, hashes, or uploads. The default policy verifies recoverable roots
and runs offline value-log rewrite when the ordinary value or leaf files
could fit in fewer target segments. Set `SegmentTargetBytes` to tune
rotation (default 128 MiB). Check actual file sizes against destination
limits since a single frame can exceed the target. It verifies the rewritten database
and compares the visible key/value digest. Record `Before`, `After` and
`SkipReason`. This check targets file count. It does not estimate stale
bytes or schedule a vacuum.

To copy a borrowed, closed source set both `ReadOnlySource` and `VerifyOnly`.
This mode takes a shared lock on an existing `LOCK` file and fails if it is
missing. Copy during `Stage`, then rebind and prepare the private copy.

Use `SnapshotPolicy.Stage` to read the verified files while the database
lock is held. Stage into a separate destination. Do not reopen the database
or change the public manifest from the callback. Promote only after the
whole call succeeds. On cancellation or error discard the staged output
and start from a fresh working copy. An in-progress offline rewrite can
finish before cancellation is reported.

`VerifyOnly` explicitly skips consolidation for compatible read-only
exports, including clean command-WAL snapshots. Check `NeedsRewrite` for the
input layout. When consolidation is required, reject a verification-only
result with that flag set. Never fall back after a required rewrite fails.

## Binding several outputs to one snapshot

Inside the preparation callback use
`objstore.CaptureSnapshotInventory(ctx, dir)` to record relative file names,
lengths and SHA-256 digests. Keep sole ownership of that directory. Check
destination file limits with `inventory.CheckLimits(maxFiles, maxFileBytes)`.
Count generated archives, sidecars and retained generations separately
against provider quotas.

After preparation succeeds, pass the same inventory by pointer in
`StaticOptions.Inventory` to `ExportStaticWithOptions` or in
`PublishOptions.Inventory` to `StageSnapshot` with a nil database handle.
The static exporter opens a shared reader, so call it after the exclusive
callback returns. Use an unpublished output directory when delivering more
than one format. Check every artifact before promoting it. Immutable objects
staged before an error may remain unreferenced. Apply the destination's
retention and reader protection rules before reclaiming them.

The inventory is local to the publisher. Existing readers use the same
versioned manifest. Omitting the inventory preserves live checkpoint,
incremental and hybrid behavior.
