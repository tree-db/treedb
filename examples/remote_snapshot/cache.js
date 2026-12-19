// Opt-in fallback for disposable, read-only caches. Writable stores always
// use installOPFS directly and never switch persistence silently.
"use strict";
globalThis.installRemoteCache = async function (storeName, fallbackBytes) {
  let mount;
  try {
    mount = await installOPFS(storeName);
  } catch (error) {
    if (
      !["ENOSYS", "ENOSPC", "EACCES"].includes(error.code) ||
      !Number.isSafeInteger(fallbackBytes) ||
      fallbackBytes <= 0
    )
      throw error;
  }
  if (mount) {
    // A terminated worker cannot close its handles. We hold the exclusive
    // store lock and no handle in this worker has opened /cache yet.
    try {
      await discardStaging();
      return mount;
    } catch (error) {
      await mount.release();
      throw error;
    }
  }
  // Reuse the OPFS namespace implementation, substituting only file bytes.
  const files = new Map();
  let used = 0;
  function file() {
    let bytes = new Uint8Array(0),
      size = 0;
    function truncate(n) {
      const remaining = fallbackBytes - used + bytes.length;
      if (n > remaining)
        throw new DOMException("memory cache full", "QuotaExceededError");
      if (n > bytes.length || n === 0) {
        const next = new Uint8Array(
          n ? Math.min(remaining, Math.max(n, bytes.length * 2)) : 0,
        );
        next.set(bytes.subarray(0, Math.min(n, size)));
        used += next.length - bytes.length;
        bytes = next;
      }
      if (n < size) bytes.fill(0, n, size);
      size = n;
    }
    const handle = {
      truncate,
      getSize: () => size,
      close() {},
      flush() {},
      read(out, { at }) {
        const part = bytes.subarray(at, Math.min(size, at + out.length));
        out.set(part);
        return part.length;
      },
      write(input, { at }) {
        if (at + input.length > size) truncate(at + input.length);
        bytes.set(input, at);
        return input.length;
      },
    };
    return {
      createSyncAccessHandle: () => handle,
      getFile: () => ({ size, lastModified: Date.now() }),
    };
  }
  return installOPFS(storeName, {
    getFileHandle(name, { create } = {}) {
      if (!files.has(name)) {
        if (!create) throw new DOMException("missing file", "NotFoundError");
        files.set(name, file());
      }
      return files.get(name);
    },
    removeEntry(name) {
      files.get(name)?.createSyncAccessHandle().truncate(0);
      files.delete(name);
    },
  });
};

// /cache is private to remote.Open. Keep verified archives and blocks.
async function discardStaging() {
  const call = (method, path) =>
    new Promise((resolve, reject) =>
      globalThis.fs[method](path, (error, value) =>
        error ? reject(error) : resolve(value),
      ),
    );
  async function remove(path) {
    const info = await call("lstat", path);
    if (!info.isDirectory()) return call("unlink", path);
    for (const child of await call("readdir", path))
      await remove(path + "/" + child);
    await call("rmdir", path);
  }
  let names;
  try {
    names = await call("readdir", "/cache");
  } catch (e) {
    if (e.code === "ENOENT") return;
    throw e;
  }
  for (const name of names) {
    if (/^(snapshot-|\.archive-)\d+$/.test(name))
      await remove("/cache/" + name);
  }
}
