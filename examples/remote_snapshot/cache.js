// Opt-in fallback for disposable, read-only caches. Writable stores always
// use installOPFS directly and never switch persistence silently.
"use strict";
globalThis.installRemoteCache = async function (storeName, fallbackBytes) {
  try {
    return await installOPFS(storeName);
  } catch (error) {
    if (
      !["ENOSYS", "ENOSPC", "EACCES"].includes(error.code) ||
      !Number.isSafeInteger(fallbackBytes) ||
      fallbackBytes <= 0
    )
      throw error;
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
