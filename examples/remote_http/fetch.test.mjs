import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { test } from "node:test";
import { gzipSync } from "node:zlib";
import worker from "./worker.mjs";

async function serve(t, handler) {
  const server = createServer(handler);
  t.after(() => {
    server.closeAllConnections();
    return new Promise((resolve) => server.close(resolve));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return `http://127.0.0.1:${server.address().port}`;
}

function serveWorker(t, env) {
  return serve(t, async (req, res) => {
    const request = new Request(`http://${req.headers.host}${req.url}`, {
      method: req.method,
      headers: req.headers,
    });
    const response = await worker.fetch(request, env);
    res.writeHead(response.status, Object.fromEntries(response.headers));
    if (response.body) await pipeline(Readable.fromWeb(response.body), res);
    else res.end();
  });
}

test("distinct-origin Fetch can preflight and read identity ranges", { timeout: 5000 }, async (t) => {
  const requests = [];
  const origin = await serve(t, (req, res) => {
    requests.push(req);
    switch (req.url) {
      case "/project/release/segments/1.log?v=1":
        res.writeHead(206, {
          "Content-Range": "bytes 2-3/4",
          "Content-Length": "2",
          ETag: '"r1"',
        }).end("cd");
        break;
      case "/project/release/segments/encoded.log":
        res.writeHead(206, {
          "Content-Range": "bytes 2-3/4",
          "Content-Encoding": "gzip",
          "Content-Length": "2",
        }).end("cd");
        break;
      case "/project/release/segments/ignored.log":
        res.writeHead(200, { "Content-Length": String(4 * 1024 ** 3) });
        res.flushHeaders();
        break;
      case "/project/release/manifest.json":
        res.writeHead(302, { Location: "/private" }).end();
        break;
      default:
        res.writeHead(404).end();
    }
  });
  const consumer = await serve(t, (_req, res) => res.end("browser page"));
  const mount = await serveWorker(t, {
    ORIGIN_PREFIX: origin + "/project/release",
    PUBLIC_PREFIX: "/release",
  });

  const segment = mount + "/release/segments/1.log?v=1";
  const preflight = await fetch(segment, {
    method: "OPTIONS",
    headers: {
      Origin: consumer,
      "Access-Control-Request-Method": "GET",
      "Access-Control-Request-Headers": "range,if-none-match",
    },
  });
  assert.equal(preflight.status, 204);
  assert.equal(preflight.headers.get("Access-Control-Allow-Origin"), "*");
  assert.match(preflight.headers.get("Access-Control-Allow-Headers"), /range/i);
  assert.equal(requests.length, 0);

  const headers = { Origin: consumer, Range: "bytes=2-3", "If-None-Match": '"r0"' };
  const actual = await fetch(segment, { headers });
  assert.equal(actual.status, 206);
  assert.equal(actual.headers.get("Access-Control-Allow-Origin"), "*");
  assert.equal(actual.headers.get("Access-Control-Expose-Headers"), "Accept-Ranges, Content-Range, ETag");
  assert.equal(actual.headers.get("Content-Range"), "bytes 2-3/4");
  assert.equal(actual.headers.get("ETag"), '"r1"');
  assert.equal(await actual.text(), "cd");
  assert.equal(requests[0].headers.range, headers.Range);
  assert.equal(requests[0].headers["if-none-match"], headers["If-None-Match"]);
  assert.match(requests[0].headers["accept-encoding"], /^identity(?:,\s*identity)*$/);
  assert.equal(requests[0].headers.origin, undefined);

  for (const name of ["encoded.log", "ignored.log"]) {
    const response = await fetch(mount + "/release/segments/" + name, { headers });
    assert.equal(response.status, 502);
    assert.equal(response.headers.get("Cache-Control"), "no-store");
    assert.equal(response.headers.get("Access-Control-Allow-Origin"), "*");
    assert.equal(response.headers.get("Content-Encoding"), null);
    assert.ok((await response.text()).length < 128);
  }

  const redirect = await fetch(mount + "/release/manifest.json");
  assert.equal(redirect.status, 502);
  assert.equal(redirect.headers.get("Cache-Control"), "no-store");
  await redirect.text();
  assert.equal(requests.length, 4);
});

test("legacy HEAD and full GET use the same representation as range GET", { timeout: 5000 }, async (t) => {
  const plain = Buffer.from("abcd");
  const compressed = gzipSync(plain);
  const encodings = [];
  const origin = await serve(t, (req, res) => {
    encodings.push(req.headers["accept-encoding"]);
    const range = req.headers.range === "bytes=2-3";
    const gzip = /\bgzip\b/i.test(req.headers["accept-encoding"]);
    const body = range ? plain.subarray(2) : gzip ? compressed : plain;
    res.writeHead(range ? 206 : 200, {
      "Content-Length": String(body.length),
      ETag: gzip ? '"gzipped"' : '"identity"',
      ...(gzip ? { "Content-Encoding": "gzip" } : {}),
      ...(range ? { "Content-Range": "bytes 2-3/4" } : {}),
    }).end(req.method === "HEAD" ? undefined : body);
  });
  const mount = await serveWorker(t, { ORIGIN_PREFIX: origin });
  const url = mount + "/release/segments/1.log?v=1";
  const options = { headers: { "Accept-Encoding": "gzip" } };
  const head = await fetch(url, { ...options, method: "HEAD" });
  assert.equal(head.status, 200);
  assert.equal(head.headers.get("Content-Length"), "4");
  assert.equal(head.headers.get("ETag"), '"identity"');

  const full = await fetch(url, options);
  assert.equal(full.status, 200);
  assert.equal(full.headers.get("Content-Encoding"), null);
  assert.equal(full.headers.get("Content-Length"), "4");
  assert.equal(full.headers.get("ETag"), head.headers.get("ETag"));
  assert.equal(await full.text(), "abcd");

  const partial = await fetch(url, { headers: { ...options.headers, Range: "bytes=2-3" } });
  assert.equal(partial.status, 206);
  assert.equal(partial.headers.get("Content-Range"), "bytes 2-3/4");
  assert.equal(partial.headers.get("ETag"), head.headers.get("ETag"));
  assert.equal(await partial.text(), "cd");
  assert.equal(encodings.length, 3);
  for (const encoding of encodings) assert.match(encoding, /^identity(?:,\s*identity)*$/);
  for (const response of [head, full, partial]) assert.match(response.headers.get("Cache-Control"), /no-transform/);
});
