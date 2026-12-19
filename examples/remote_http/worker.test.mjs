import assert from "node:assert/strict";
import { test } from "node:test";

const { default: worker } = await import(process.env.TREEDB_HTTP_WORKER ?? "./worker.mjs");
const env = { ORIGIN_PREFIX: "https://tree-db.github.io/frontier-math" };
const publicRoot = "https://release.example.test";

test("a versioned missing segment is never cached", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response("missing", { status: 404 }));
  const response = await worker.fetch(new Request(publicRoot + "/release/segments/1.log?v=1"), env);
  assert.equal(response.status, 404);
  assert.equal(response.headers.get("Cache-Control"), "no-store");
  assert.equal(await response.text(), "missing");
});

const sha = "ab".repeat(32);
const object = "/objects/ab/" + sha + "/1.log";
const mutable = "public, max-age=0, must-revalidate, no-transform";
const immutable = "public, max-age=31536000, immutable, no-transform";

test("only successful canonical objects under the configured mount are immutable", async (t) => {
  const mounted = {
    ORIGIN_PREFIX: "https://static.example.test/project/release/",
    PUBLIC_PREFIX: "/releases/live/",
  };
  const data = "payload";
  const fetch = t.mock.method(globalThis, "fetch", async (_url, init) => new Response(
    init.method === "HEAD" ? null : data,
    { headers: { "Content-Length": String(data.length), "Cache-Control": "private", ETag: '"x"' } },
  ));

  const matrix = [
    [object, immutable],
    [object + "?v=3", mutable],
    [object.replace("/ab/", "/ff/"), mutable],
    ["/nested" + object, mutable],
    ["/manifest.json?v=3", mutable],
    ["/segments/1.log?v=3", mutable],
    ["/snapshots/ab/meta.tar.zst", mutable],
    ["/snapshots/ab/manifest.json", mutable],
  ];
  for (const [path, policy] of matrix) {
    const response = await worker.fetch(new Request(publicRoot + "/releases/live" + path), mounted);
    assert.equal(response.status, 200, path);
    assert.equal(response.headers.get("Cache-Control"), policy, path);
    assert.equal(await response.text(), data, path);
    const [target, init] = fetch.mock.calls.at(-1).arguments;
    assert.equal(target.href, mounted.ORIGIN_PREFIX.slice(0, -1) + path);
    assert.equal(init.cache, "no-store");
    assert.equal(init.redirect, "manual");
  }

  const response = await worker.fetch(
    new Request(publicRoot + "/releases/live" + object, { method: "HEAD", headers: { Range: "bytes=0-2" } }),
    mounted,
  );
  assert.equal(response.status, 200);
  assert.equal(response.headers.get("Cache-Control"), immutable);
  assert.equal(response.headers.get("Content-Length"), String(data.length));
  assert.equal(response.body, null);
  assert.equal(fetch.mock.calls.at(-1).arguments[1].headers.get("Range"), null);
});

test("mutable paths revalidate and expose the changed generation", async (t) => {
  let generation = 1;
  t.mock.method(globalThis, "fetch", async (_url, { headers }) => {
    const etag = `"g${generation}"`;
    if (headers.get("If-None-Match") === etag) return new Response(null, { status: 304, headers: { ETag: etag } });
    return Response.json({ generation }, { headers: { ETag: etag } });
  });

  const url = publicRoot + "/release/manifest.json?v=current";
  const first = await worker.fetch(new Request(url), env);
  assert.equal(first.headers.get("Cache-Control"), mutable);
  assert.deepEqual(await first.json(), { generation: 1 });
  const conditions = { headers: { "If-None-Match": first.headers.get("ETag") } };
  const same = await worker.fetch(new Request(url, conditions), env);
  assert.equal(same.status, 304);
  assert.equal(same.headers.get("Cache-Control"), mutable);
  assert.equal(same.body, null);
  generation++;
  const changed = await worker.fetch(new Request(url, conditions), env);
  assert.equal(changed.status, 200);
  assert.equal(changed.headers.get("ETag"), '"g2"');
  assert.deepEqual(await changed.json(), { generation: 2 });
});

test("forwards exact closed, open-ended and suffix ranges with identity encoding", async (t) => {
  let contentRange;
  const fetch = t.mock.method(globalThis, "fetch", async () => new Response("cd", {
    status: 206,
    headers: {
      "Content-Range": contentRange,
      "Content-Length": "2",
      "Accept-Ranges": "bytes",
      "Content-Type": "application/octet-stream",
      "Content-Encoding": "identity",
      ETag: '"object"',
    },
  }));
  const matrix = [
    [object, "bytes=2-3", "bytes 2-3/4", immutable],
    ["/release/segments/1.log?v=2", "bytes=2-", "bytes 2-3/4", mutable],
    [object, "bytes=-2", "bytes 2-3/4", immutable],
    [object, "bytes=2-99", "bytes 2-3/4", immutable],
  ];
  for (const [path, requested, partial, policy] of matrix) {
    contentRange = partial;
    const response = await worker.fetch(new Request(publicRoot + path, {
      headers: { Range: requested, "Accept-Encoding": "gzip", Authorization: "Bearer dummy", Cookie: "x=y" },
    }), env);
    const sent = fetch.mock.calls.at(-1).arguments[1].headers;
    assert.equal(sent.get("Range"), requested);
    assert.equal(sent.get("Accept-Encoding"), "identity");
    assert.equal(sent.get("Authorization"), null);
    assert.equal(sent.get("Cookie"), null);
    assert.equal(response.status, 206);
    assert.equal(response.headers.get("Cache-Control"), policy);
    assert.equal(response.headers.get("Content-Range"), partial);
    assert.equal(response.headers.get("Content-Length"), "2");
    assert.equal(response.headers.get("Accept-Ranges"), "bytes");
    assert.equal(response.headers.get("ETag"), '"object"');
    assert.equal(await response.text(), "cd");
  }
});

test("errors stay uncacheable even on a content-addressed key", async (t) => {
  let status;
  t.mock.method(globalThis, "fetch", async () => new Response("origin error", {
    status,
    headers: {
      "Cache-Control": immutable,
      "CDN-Cache-Control": immutable,
      ...(status === 416 ? { "Content-Range": "bytes */4" } : {}),
    },
  }));
  for (status of [403, 404, 416, 429, 500, 503]) {
    const response = await worker.fetch(new Request(publicRoot + object, {
      headers: { Range: "bytes=55-60" },
    }), env);
    assert.equal(response.status, status);
    assert.equal(response.headers.get("Cache-Control"), "no-store");
    assert.equal(response.headers.get("CDN-Cache-Control"), null);
    assert.equal(response.headers.get("Access-Control-Allow-Origin"), "*");
    if (status === 416) assert.equal(response.headers.get("Content-Range"), "bytes */4");
    assert.equal(await response.text(), "origin error");
  }
});

test("invalid upstream partials are canceled before a byte is read", async (t) => {
  const matrix = [
    [200, { "Content-Length": String(4 * 1024 ** 3) }, "bytes=2-3"],
    [206, { "Content-Range": "bytes 2-3/4", "Content-Encoding": "gzip" }, "bytes=2-3"],
    [206, {}, "bytes=2-3"],
    [206, { "Content-Range": "bytes 1-2/4" }, "bytes=2-3"],
    [206, { "Content-Range": "bytes 2-4/4" }, "bytes=2-3"],
    [206, { "Content-Range": "bytes 2-3/*" }, "bytes=2-3"],
    [206, { "Content-Range": "bytes 2-3/4", "Content-Length": "64" }, "bytes=2-3"],
    [206, { "Content-Range": "bytes 2-3/4" }, null],
  ];
  for (const [status, headers, requestRange] of matrix) {
    let canceled = false;
    const body = new ReadableStream({
      pull() { assert.fail("invalid origin body was read"); },
      cancel() { canceled = true; },
    }, { highWaterMark: 0 });
    const fetch = t.mock.method(globalThis, "fetch", async () => new Response(body, { status, headers }));
    try {
      const request = new Request(publicRoot + object, { headers: requestRange ? { Range: requestRange } : {} });
      const response = await worker.fetch(request, env);
      assert.equal(response.status, 502);
      assert.equal(response.headers.get("Cache-Control"), "no-store");
      assert.equal(response.headers.get("Content-Range"), null);
      assert.ok(canceled);
    } finally {
      fetch.mock.restore();
    }
  }
});

test("valid partials start streaming without buffering the origin body", async (t) => {
  let pullCount = 0;
  const body = new ReadableStream({
    pull(controller) {
      controller.enqueue(Uint8Array.of(++pullCount));
      if (pullCount === 2) controller.close();
    },
  }, { highWaterMark: 0 });
  t.mock.method(globalThis, "fetch", async () => new Response(body, {
    status: 206,
    headers: { "Content-Range": "bytes 0-1/10", "Content-Length": "2" },
  }));
  const response = await worker.fetch(new Request(publicRoot + object, {
    headers: { Range: "bytes=0-1" },
  }), env);
  assert.equal(response.status, 206);
  assert.equal(pullCount, 0);
  assert.equal(response.body, body);
  assert.deepEqual(new Uint8Array(await response.arrayBuffer()), Uint8Array.of(1, 2));
});

test("preflight, invalid requests and an unreachable origin all carry no-store", async (t) => {
  const fetch = t.mock.method(globalThis, "fetch", async () => { throw new Error("unreachable"); });
  const preflight = await worker.fetch(new Request(publicRoot + object, {
    method: "OPTIONS",
    headers: {
      Origin: "https://site.example.test",
      "Access-Control-Request-Method": "GET",
      "Access-Control-Request-Headers": "range, if-none-match",
    },
  }), env);
  assert.equal(preflight.status, 204);
  assert.equal(preflight.headers.get("Access-Control-Allow-Origin"), "*");
  assert.equal(preflight.headers.get("Access-Control-Allow-Methods"), "GET, HEAD, OPTIONS");
  assert.match(preflight.headers.get("Access-Control-Allow-Headers"), /range/i);
  assert.match(preflight.headers.get("Access-Control-Allow-Headers"), /if-none-match/i);
  assert.equal(preflight.headers.get("Cache-Control"), "no-store");
  assert.equal(preflight.body, null);

  const invalid = [
    [new Request(publicRoot + object, { method: "POST" }), env, 405],
    [new Request(publicRoot + object, { headers: { Range: "bytes=0-1,3-4" } }), env, 400],
    [new Request(publicRoot + "/release-other/manifest.json"), { ...env, PUBLIC_PREFIX: "/release" }, 404],
    [new Request(publicRoot + object), { ORIGIN_PREFIX: "ftp://example.test" }, 500],
  ];
  for (const [request, options, status] of invalid) {
    const response = await worker.fetch(request, options);
    assert.equal(response.status, status);
    assert.equal(response.headers.get("Cache-Control"), "no-store");
  }
  assert.equal(fetch.mock.callCount(), 0);
  const unavailable = await worker.fetch(new Request(publicRoot + object), env);
  assert.equal(unavailable.status, 502);
  assert.equal(unavailable.headers.get("Cache-Control"), "no-store");
  assert.equal(fetch.mock.callCount(), 1);
});

test("private R2 streams through the same cache and range checks", async () => {
  const bytes = new TextEncoder().encode("0123456789");
  const info = { size: 10, httpEtag: '"tag"', uploaded: new Date(0) };
  const bucket = {
    async head() { return info; },
    async get(key, options) {
      if (key === "missing") return null;
      if (key === "error") throw new Error("unavailable");
      if (key === "short") throw new Error("unsatisfiable (10039)");
      if (key === "ignored") return { ...info, body: bytes };
      assert.equal(key, object.slice(1));
      assert.equal(options.range.get("Range"), "bytes=5-9");
      return { ...info, body: bytes.slice(5), range: { offset: 5, length: 5 } };
    },
  };
  const config = { PUBLIC_PREFIX: "/release", SNAPSHOTS: bucket };
  function read(path, headers = { Range: "bytes=5-9" }, method = "GET") {
    return worker.fetch(new Request(publicRoot + "/release" + path, { method, headers }), config);
  }
  const r = await read(object);
  assert.equal(r.status, 206);
  assert.equal(r.headers.get("Content-Range"), "bytes 5-9/10");
  assert.equal(r.headers.get("Cache-Control"), immutable);
  assert.equal(await r.text(), "56789");
  const head = await read(object, {}, "HEAD");
  assert.equal(head.headers.get("Content-Length"), "10");
  assert.equal(head.body, null);
  assert.equal((await read(object, { "If-None-Match": 'W/"tag"' }, "HEAD")).status, 304);
  for (const [path, code] of [["/missing?v=1", 404], ["/error", 502], ["/ignored", 502], ["/short", 416]]) {
    const res = await read(path);
    assert.equal(res.status, code);
    assert.equal(res.headers.get("Cache-Control"), "no-store");
  }
  const conflict = await worker.fetch(new Request(publicRoot + object), { ...env, SNAPSHOTS: bucket });
  assert.equal(conflict.status, 500);
});

test("R2 decodes literal key bytes once after validating path separators", async () => {
  const keys = [];
  const bucket = { async get(key) { keys.push(key); return null; } };
  for (const [suffix, status] of [["%3F%23%25", 404], ["%252F", 404], ["%2F", 400],
    ["%5c", 400], ["%00", 400], ["%ff", 400], ["%", 400]]) {
    const response = await worker.fetch(new Request(publicRoot + "/objects/" + suffix + "/file"),
      { SNAPSHOTS: bucket });
    assert.equal(response.status, status);
    assert.equal(response.headers.get("Cache-Control"), "no-store");
  }
  assert.deepEqual(keys, ["objects/?#%/file", "objects/%2F/file"]);
});
