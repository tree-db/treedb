import { createHash } from "node:crypto";
import assert from "node:assert/strict";
import http from "node:http";
import { readFile, mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const root =
  process.env.SNAPSHOT_DIST || (await mkdtemp(join(tmpdir(), "snapshot-")));
if (!process.env.SNAPSHOT_DIST)
  execFileSync(
    "sh",
    [fileURLToPath(new URL("build.sh", import.meta.url)), root],
    { stdio: "inherit" },
  );
// Extend the unused tail of each fixture segment so both logical reads
// exercise a full block. Recompute immutable identities for the test origin.
const fixture = JSON.parse(await readFile(join(root, "db/manifest.json")));
const objects = new Map();
for (const seg of fixture.remote_segments) {
  const payload = Buffer.alloc(256 * 1024);
  (await readFile(join(root, "db", seg.object_key))).copy(payload);
  seg.bytes = payload.length;
  seg.sha256 = createHash("sha256").update(payload).digest("hex");
  seg.object_key =
    "objects/" +
    seg.sha256.slice(0, 2) +
    "/" +
    seg.sha256 +
    "/" +
    seg.path.split("/").pop();
  objects.set("/db/" + seg.object_key, payload);
}
objects.set("/db/manifest.json", Buffer.from(JSON.stringify(fixture)));
let requests = 0,
  bytes = 0,
  metadata = 0,
  fault = "";
const serve = async (req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Expose-Headers", "Content-Range, ETag");
  if (req.url === "/favicon.ico") {
    res.writeHead(204).end();
    return;
  }
  try {
    if (req.url === "/") {
      res.setHeader("Content-Type", "text/html");
      res.end("<title>snapshot</title>");
      return;
    }
    if (!/^\/[a-zA-Z0-9_./-]+$/.test(req.url) || req.url.includes("..")) {
      res.writeHead(404).end();
      return;
    }
    const data = objects.get(req.url) ?? (await readFile(join(root, req.url)));
    res.setHeader("Cache-Control", "no-store");
    if (req.url.endsWith(".wasm"))
      res.setHeader("Content-Type", "application/wasm");
    if (req.url.endsWith(".js"))
      res.setHeader("Content-Type", "application/javascript");
    if (req.headers.range) {
      requests++;
      if (fault === "stale") {
        fault = "";
        res.writeHead(412).end();
        return;
      }
      if (fault === "miss") {
        fault = "";
        res.setHeader("Cache-Control", "public,max-age=31536000,immutable");
        res.writeHead(404).end();
        return;
      }
      if (fault === "stall") {
        res.writeHead(206, {
          "Content-Range": `bytes 0-131071/${data.length}`,
        });
        res.flushHeaders();
        return;
      }
      if (fault === "ignored") {
        res.writeHead(200, { "Content-Length": 2 ** 32 });
        res.flushHeaders();
        return;
      }
      const [, lo, hi] = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range);
      const end = Math.min(+hi, data.length - 1);
      const body = data.subarray(+lo, end + 1);
      bytes += body.length;
      res
        .writeHead(206, {
          "Content-Range": `bytes ${lo}-${end}/${data.length}`,
          ETag: '"v1"',
        })
        .end(body);
      return;
    }
    if (req.url.startsWith("/db/")) metadata += data.length;
    res.end(data);
  } catch (e) {
    res.writeHead(404).end();
  }
};
const server = http.createServer(serve),
  origin = http.createServer(serve);
await new Promise((resolve) => origin.listen(0, "127.0.0.1", resolve));
const url = "http://127.0.0.1:" + origin.address().port + "/db/manifest.json";
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
let browser;
try {
  browser = await chromium.launch({ executablePath: process.env.CHROME });
  const page = await browser.newPage();
  page.on("console", (m) => console.log(m.text()));
  await page.goto("http://127.0.0.1:" + server.address().port);
  async function run(store, mode = "", expected) {
    requests = bytes = metadata = 0;
    const result = await page.evaluate(
      ({ store, mode, url }) =>
        new Promise((resolve, reject) => {
          const worker = new Worker("/worker.js");
          const timer = setTimeout(() => {
            worker.terminate();
            reject(new Error("worker timeout"));
          }, 20000);
          worker.onerror = (e) => {
            clearTimeout(timer);
            worker.terminate();
            reject(new Error(e.message));
          };
          worker.onmessage = (e) => {
            clearTimeout(timer);
            worker.terminate();
            resolve(e.data);
          };
          worker.postMessage({ url, store, mode });
        }),
      { store, mode, url },
    );
    console.log({ store, mode, result, requests, bytes, metadata });
    if (expected) {
      assert.match(result.error, expected);
      return;
    }
    assert.equal(result?.error, undefined);
    assert.equal(result.wire, bytes + metadata);
    assert.equal(result.size, 4096);
    if (mode && mode !== "refresh") assert.equal(result.persistent, false);
    assert.equal(result.bytes, bytes);
    assert(bytes <= 262144);
    return result;
  }
  console.log("WASM bytes", (await stat(join(root, "app.wasm"))).size);
  await run("cold");
  assert.equal(requests, 2);
  assert.equal(bytes, 262144);
  await run("cold");
  assert.equal(requests, 0);
  if (process.argv.includes("--faults")) {
    fault = "miss";
    await run("retry");
    assert.equal(requests, 3);
    fault = "stale";
    await run("fresh", "refresh");
    assert.equal(requests, 3);
    await run("fallback", "unavailable");
    assert.equal(requests, 2);
    await run("quota", "quota");
    assert.equal(requests, 2);
    await page.evaluate(
      () =>
        new Promise((resolve) =>
          navigator.locks.request(
            "gomap-treedb-opfs-v1:locked",
            () =>
              new Promise((release) => {
                window.unlock = release;
                resolve();
              }),
          ),
        ),
    );
    await run("locked", "", /already has an owner/);
    await page.evaluate(() => window.unlock());
    fault = "ignored";
    await run("ignored", "", /HTTP 206/);
    assert.equal(requests, 1);
    fault = "stall";
    await run("stall", "stall", /deadline exceeded/);
    assert.equal(requests, 1);
  }
} finally {
  await browser?.close();
  server.close();
  origin.close();
  origin.closeAllConnections();
  if (!process.env.SNAPSHOT_DIST)
    await rm(root, { recursive: true, force: true });
}
