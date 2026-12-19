importScripts("opfs.js", "cache.js");
onmessage = async ({ data }) => {
  let mount, result;
  try {
    if (data.mode === "unavailable")
      Object.defineProperty(navigator, "storage", { value: undefined });
    if (data.mode === "quota")
      Object.defineProperty(navigator, "storage", {
        value: {
          getDirectory() {
            throw new DOMException("quota", "QuotaExceededError");
          },
        },
      });
    mount = await installRemoteCache(data.store, 16 << 20);
    globalThis.locationURL = data.url;
    globalThis.refresh = data.mode === "refresh";
    globalThis.stall = data.mode === "stall";
    globalThis.report = (value) => {
      result = { ...value, persistent: mount.persistent ?? true };
    };
    importScripts("wasm_exec.js");
    const go = new Go();
    const { instance } = await WebAssembly.instantiateStreaming(
      fetch("app.wasm"),
      go.importObject,
    );
    await go.run(instance);
  } catch (e) {
    result = { error: String(e) };
  } finally {
    await mount?.release();
  }
  postMessage(result);
};
