# Read a published snapshot in a worker

Build this example with Go and run the loopback browser test from the repository root.

```sh
npm install --prefix examples/remote_snapshot --no-save --no-package-lock playwright@1.66.1
examples/remote_snapshot/node_modules/.bin/playwright install chromium
node examples/remote_snapshot/test.mjs --browser chromium --fixture two-block --faults
```

The runner uses a temporary directory. To inspect the files, run
`sh examples/remote_snapshot/build.sh /tmp/treedb-demo` and set
`SNAPSHOT_DIST=/tmp/treedb-demo` for the test. Use a fresh output directory.
The fixture exports a closed database with one key. The test origin extends
the unused segment tails to exercise two full 128 KiB requests.

For your app, copy `examples/treedb_browser/opfs.js` and this directory's
`cache.js` from the same TreeDB version. Load them in a dedicated worker,
await `installRemoteCache("my-cache", 16 << 20)` before loading the Go
toolchain's `wasm_exec.js`, then start the module. Reserve the entire store
for this cache. The exclusive mount discards interrupted staging under
`/cache` on restart. Never use a writable database's store. Close your
snapshot before releasing the mount.

Use `remote.OpenSession` as in [main_js.go](main_js.go). Supply an absolute
manifest URL and keep its context alive through reads. The default worker
transport uses Fetch. Set `FetchTransport.OnBytes` to report stream bytes.
A public [range origin](../remote_http/) must expose Content-Range and
ETag, serve identity bytes, and accept requests without credentials.
The memory budget passed to installRemoteCache applies to fallback file
contents when the mount fails. It does not bound Go heap, live reads,
or the persistent store. Check `mount.persistent` before reporting offline
reuse. Quota errors after a successful mount can still fail writes.

[fixture.go](fixture.go) shows how to close the writer and publish with
`objstore.ExportStatic`. Upload all referenced immutable objects before
switching the public manifest. Keep earlier objects available to pinned
readers. For native use, see the [session example](../../docs/guides/remote-sessions.md).
