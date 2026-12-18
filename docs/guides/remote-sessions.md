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
