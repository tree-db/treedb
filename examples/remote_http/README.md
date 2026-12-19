# Serve a TreeDB snapshot with a Cloudflare Worker

Use [worker.mjs](worker.mjs) as the Worker entrypoint for a public static snapshot.
The Worker maps one public mount to the publisher's root on a static HTTP origin.
The origin serves the manifest, metadata archives, and content-addressed objects.

## Configure the mount

Place this example `wrangler.jsonc` beside the Worker and replace the example
origin with the URL of the directory that holds the published manifest.

```jsonc
{
  "name": "treedb-snapshots",
  "main": "worker.mjs",
  "compatibility_date": "2026-12-01",
  "vars": {
    "PUBLIC_PREFIX": "/release",
    "ORIGIN_PREFIX": "https://static.example.org/project/release"
  }
}
```

Route the release hostname's `/release` mount to this Worker. Omit
`PUBLIC_PREFIX` when the Worker serves an entire release hostname. The example
maps `/release/manifest.json` to `https://static.example.org/project/release/manifest.json`
and `/release/segments/1.log?v=1` to
`https://static.example.org/project/release/segments/1.log?v=1`. The same
mapping applies to canonical `objects/` and `snapshots/` paths.

Use a public static origin that serves single byte ranges over the original bytes
and provides an ETag or Last-Modified validator for revalidation. The Worker
passes those validators and forwards `If-None-Match` and
`If-Modified-Since`. It rejects upstream redirects and forwards no client
credentials. Requests to a different public path return `404`.

## Response policy

| Resource and response | Cache behavior |
| --- | --- |
| `200` or valid `206` for `objects/<sha-prefix>/<sha256>/<basename>` relative to the mount, with a matching lowercase SHA-256 prefix and an empty query | `public, max-age=31536000, immutable, no-transform` |
| Successful manifest, archive, legacy segment, or object with a query string | `public, max-age=0, must-revalidate, no-transform` |
| `304` revalidation | `public, max-age=0, must-revalidate, no-transform` |
| Errors, including `404`, `416`, origin failures, and rejected proxy responses | `no-store` |

The publisher must preserve bytes at every content-addressed key. The Worker
classifies URLs by the publisher's key format and streams bytes without hashing
them. It preserves query strings when forwarding the request, including
`?v=` on mutable legacy segment paths. Preserve `Cache-Control` on the
public route and let downstream caches follow the response policy. The Worker's
origin fetch uses `cache: "no-store"` for each request it handles.
[Cloudflare Fetch options](https://developers.cloudflare.com/workers/runtime-apis/fetch/)
and [Cache-Control behavior](https://developers.cloudflare.com/cache/concepts/cache-control/).

The Worker requests identity encoding for GET and HEAD so the object length and
validators describe the same bytes across full and range requests. Successful
responses carry `no-transform` to preserve that representation downstream.

A GET can request a single bounded, open-ended, or suffix byte range. The
Worker validates `Content-Range` and any supplied `Content-Length` before
streaming a `206`. An encoded success or a malformed or ignored range becomes
`502`. The Worker cancels the origin stream without reading its body. An
upstream `416` keeps its `Content-Range`, when provided.

Cross-origin GET and HEAD requests use anonymous CORS with
`Access-Control-Allow-Origin: *`. OPTIONS preflights allow `Range` and the
supported validators. Browser Fetch clients can read `Accept-Ranges`,
`Content-Range`, and `ETag`.

## Verify

Run the Node fixture from the repository root. It includes a real loopback
origin and a distinct-origin Fetch request and preflight.

```sh
node --test examples/remote_http/*.test.mjs
```

After starting `wrangler dev` with an origin containing a release, run this
from a page on a separate origin. Choose a segment that contains the entire
requested range.

```js
const response = await fetch("http://localhost:8787/release/segments/1.log", {
  headers: { Range: "bytes=0-15", "If-None-Match": '"smoke-probe"' },
});
console.log(response.status, response.headers.get("Content-Range"), response.headers.get("ETag"));
console.log((await response.arrayBuffer()).byteLength);
```

Expect `206`, a `Content-Range` beginning with `bytes 0-15/`, the origin's
ETag if it provides one, and 16 bytes.

## Private R2 origin

Instead of setting `ORIGIN_PREFIX`, bind a dedicated Standard bucket at the
export root. Keep the bucket's public access disabled. **Every key in the
bucket is public through the Worker**. Store only published snapshot data.

```jsonc
{
  "name": "treedb-r2",
  "main": "worker.mjs",
  "compatibility_date": "2026-12-01",
  "vars": { "PUBLIC_PREFIX": "/release" },
  "r2_buckets": [{ "binding": "SNAPSHOTS", "bucket_name": "my-public-snapshots" }]
}
```

Upload the export unchanged, verify immutable objects first, then replace
`manifest.json` last. Preserve earlier snapshots for active readers.
The binding reads the path without the mount, leading slash or query.
It streams single ranges directly and applies the same response checks
as the HTTP origin. HEAD reads metadata only.
