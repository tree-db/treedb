const methods = "GET, HEAD, OPTIONS";
const forwardedHeaders = ["Range", "If-None-Match", "If-Modified-Since"];
const representationHeaders = [
  "Accept-Ranges", "Content-Encoding", "Content-Length", "Content-Range",
  "Content-Type", "ETag", "Last-Modified", "Vary",
];
const mutable = "public, max-age=0, must-revalidate";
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

export default {
  async fetch(request, env) {
    const incoming = new URL(request.url);
    let mount, target;
    try {
      mount = publicPrefix(env?.PUBLIC_PREFIX);
      target = new URL(env?.ORIGIN_PREFIX);
      if (!/^https?:$/.test(target.protocol) || target.username || target.password || target.search || target.hash) {
        throw new Error("invalid origin prefix");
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
    target.pathname = target.pathname.replace(/\/$/, "") + path;
    target.search = incoming.search;

    const addressed = isContentAddressed(path);
    const requestedRange = request.method === "GET" ? request.headers.get("Range") : null;
    const range = requestedRange === null ? null : parseRange(requestedRange);
    if (requestedRange !== null && !range) return localResponse("Invalid single byte range", 400);

    const headers = new Headers();
    for (const name of forwardedHeaders) {
      if (name !== "Range" && request.headers.has(name)) headers.set(name, request.headers.get(name));
    }
    if (range) headers.set("Range", requestedRange);
    if (range || addressed) headers.set("Accept-Encoding", "identity");

    let upstream;
    try {
      upstream = await fetch(target, {
        method: request.method,
        headers,
        redirect: "manual",
        cache: "no-store",
        signal: request.signal,
      });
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
    if ([200, 206].includes(status) && (range || addressed) && encoding && encoding.toLowerCase() !== "identity") {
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
    if (status === 200 || status === 206 || status === 304) {
      const success = status !== 304;
      policy = success && addressed && !incoming.search ? immutable : mutable;
      if (status === 206 && policy === mutable) policy += ", no-transform";
    }
    out.set("Cache-Control", policy);
    return new Response(upstream.body, { status, headers: out });
  },
};
