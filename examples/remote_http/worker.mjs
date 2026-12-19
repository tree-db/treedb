const methods = "GET, HEAD, OPTIONS";
const forwardedHeaders = ["Range", "If-None-Match", "If-Modified-Since"];
const representationHeaders = [
  "Accept-Ranges", "Content-Encoding", "Content-Length", "Content-Range",
  "Content-Type", "ETag", "Last-Modified", "Vary",
];
const mutable = "public, max-age=0, must-revalidate, no-transform";
const immutable = "public, max-age=31536000, immutable, no-transform";

function localResponse(message, status, headers) {
  const response = new Response(message, { status, headers });
  response.headers.set("Access-Control-Allow-Origin", "*");
  response.headers.set("Cache-Control", "no-store");
  return response;
}

function publicPrefix(input = "/") {
  const path = input.replace(/\/$/, "");
  if (path && !/^\/(?:[\w.~%-]+\/)*[\w.~%-]+$/.test(path)) {
    throw new Error("invalid public prefix");
  }
  return path;
}

function isContentAddressed(path) {
  const parts = /^\/objects\/([a-f0-9]{2})\/([a-f0-9]{64})\/[^/]+$/.exec(path);
  return parts !== null && parts[2].startsWith(parts[1]);
}

function parseRange(value) {
  const match = /^bytes=(\d*)-(\d*)$/i.exec(value);
  if (!match || (!match[1] && !match[2])) return null;
  const start = match[1] ? Number(match[1]) : null;
  const end = match[2] ? Number(match[2]) : null;
  if (start !== null && !Number.isSafeInteger(start)) return null;
  if (end !== null && !Number.isSafeInteger(end)) return null;
  if (start === null ? end === 0 : end !== null && end < start) return null;
  return { start, end };
}

function validPartial(headers, range) {
  if (/^multipart\/byteranges\b/i.test(headers.get("Content-Type"))) return false;
  const match = /^bytes (\d+)-(\d+)\/(\d+)$/i.exec(headers.get("Content-Range"));
  if (!match) return false;
  const [start, end, total] = match.slice(1).map(Number);
  if (![start, end, total].every(Number.isSafeInteger) || start > end || end >= total) {
    return false;
  }
  const length = headers.get("Content-Length");
  if (length !== null && (!/^\d+$/.test(length) || Number(length) !== end - start + 1)) {
    return false;
  }
  const expectedStart = range.start ?? Math.max(0, total - range.end);
  const expectedEnd = range.start === null ? total - 1 : Math.min(range.end ?? total - 1, total - 1);
  return start === expectedStart && end === expectedEnd;
}

function rejectUpstream(upstream, message) {
  // Release the origin stream without reading it or waiting for its producer.
  if (upstream.body) void upstream.body.cancel().catch(() => {});
  return localResponse(message, 502);
}

// Bind a dedicated bucket. Every key is publicly readable through this mount.
async function fromBucket(bucket, key, method, headers, range) {
  if (!key) return new Response(null, { status: 404 });
  let obj;
  try {
    obj = method === "HEAD" ? await bucket.head(key)
      : await bucket.get(key, range ? { range: headers } : {});
  } catch (err) {
    if (!range || !err.message?.endsWith("(10039)")) throw err;
    const info = await bucket.head(key);
    if (!info) return new Response(null, { status: 404 });
    return new Response(null, { status: 416, headers: { "Content-Range": "bytes */" + info.size } });
  }
  if (!obj) return new Response(null, { status: 404 });

  const modified = obj.uploaded.toUTCString();
  const out = new Headers({
    "Accept-Ranges": "bytes",
    "Last-Modified": modified,
    "ETag": obj.httpEtag,
    "Content-Type": key.endsWith(".json") ? "application/json" : "application/octet-stream",
  });
  const tags = headers.get("If-None-Match");
  const unchanged = tags !== null
    ? tags.split(",").some(tag => tag.trim() === "*" || tag.trim().replace(/^W\//, "") === obj.httpEtag)
    : Date.parse(modified) <= Date.parse(headers.get("If-Modified-Since") ?? "");
  if (unchanged) {
    if (obj.body) void obj.body.cancel().catch(() => {});
    return new Response(null, { status: 304, headers: out });
  }

  let status = 200;
  if (range && (obj.size === 0 || range.start >= obj.size)) {
    if (obj.body) void obj.body.cancel().catch(() => {});
    out.set("Content-Range", "bytes */" + obj.size);
    return new Response(null, { status: 416, headers: out });
  }
  if (range && obj.range) {
    const { offset, length } = obj.range;
    out.set("Content-Range", `bytes ${offset}-${offset + length - 1}/${obj.size}`);
    out.set("Content-Length", String(length));
    status = 206;
  } else {
    out.set("Content-Length", String(obj.size));
  }
  return new Response(obj.body ?? null, { status, headers: out });
}

export default {
  async fetch(request, env) {
    const incoming = new URL(request.url);
    let mount, target;
    try {
      mount = publicPrefix(env?.PUBLIC_PREFIX);
      if (env?.SNAPSHOTS) {
        if (env.ORIGIN_PREFIX !== undefined) throw new Error("multiple origins");
      } else {
        target = new URL(env?.ORIGIN_PREFIX);
        if (!/^https?:$/.test(target.protocol) || target.username || target.password || target.search || target.hash) {
          throw new Error("invalid origin prefix");
        }
      }
    } catch {
      return localResponse("Invalid release Worker configuration", 500);
    }

    if (incoming.pathname !== mount && !incoming.pathname.startsWith(mount + "/")) {
      return localResponse("Outside the release prefix", 404);
    }

    if (request.method === "OPTIONS") {
      return localResponse(null, 204, {
        Allow: methods,
        "Access-Control-Allow-Methods": methods,
        "Access-Control-Allow-Headers": forwardedHeaders.join(", "),
      });
    }
    if (request.method !== "GET" && request.method !== "HEAD") {
      return localResponse("Method not allowed", 405, { Allow: methods });
    }

    const path = incoming.pathname.slice(mount.length) || "/";
    if (/%(?:2f|5c|00)/i.test(path)) return localResponse("Invalid release path", 400);

    let key;
    if (!target) {
      try {
        key = decodeURIComponent(path.slice(1));
      } catch {
        return localResponse("Invalid release key encoding", 400);
      }
    }
    const addressed = isContentAddressed(path);
    const requestedRange = request.method === "GET" ? request.headers.get("Range") : null;
    const range = requestedRange === null ? null : parseRange(requestedRange);
    if (requestedRange !== null && !range) return localResponse("Invalid single byte range", 400);

    const headers = new Headers();
    for (const name of forwardedHeaders) {
      if (name !== "Range" && request.headers.has(name)) headers.set(name, request.headers.get(name));
    }
    if (range) headers.set("Range", requestedRange);
    headers.set("Accept-Encoding", "identity");

    let upstream;
    try {
      if (target) {
        target.pathname = target.pathname.replace(/\/$/, "") + path;
        target.search = incoming.search;
        upstream = await fetch(target, {
          method: request.method,
          headers,
          redirect: "manual",
          cache: "no-store",
          signal: request.signal,
        });
      } else {
        upstream = await fromBucket(env.SNAPSHOTS, key, request.method, headers, range);
      }
    } catch {
      return localResponse("Release origin fetch failed", 502);
    }

    const { status } = upstream;
    if (status >= 300 && status < 400 && status !== 304) {
      return rejectUpstream(upstream, "Unexpected release origin redirect");
    }
    const encoding = upstream.headers.get("Content-Encoding");
    if (status === 206 && (!range || !validPartial(upstream.headers, range))) {
      return rejectUpstream(upstream, "Invalid origin Content-Range");
    }
    if (status === 200 && range) return rejectUpstream(upstream, "Origin ignored the byte range");
    const sendsRepresentation = status === 200 || status === 206;
    if (sendsRepresentation && encoding && encoding.toLowerCase() !== "identity") {
      return rejectUpstream(upstream, "Origin supplied a non-identity encoding");
    }

    const out = new Headers();
    for (const name of representationHeaders) {
      const value = upstream.headers.get(name);
      if (value !== null) out.set(name, value);
    }
    out.set("Access-Control-Allow-Origin", "*");
    out.set("Access-Control-Expose-Headers", "Accept-Ranges, Content-Range, ETag");
    let policy = "no-store";
    if (sendsRepresentation || status === 304) {
      policy = sendsRepresentation && addressed && !incoming.search ? immutable : mutable;
    }
    out.set("Cache-Control", policy);
    return new Response(upstream.body, { status, headers: out });
  },
};
