//go:build js && wasm

package main

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"syscall/js"
	"time"
	"treedb.dev/readonly/remote"
)

func main() {
	timeout := 10 * time.Second
	if js.Global().Get("stall").Truthy() {
		timeout = time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	report := js.Global().Get("report")
	var wire atomic.Int64
	h, err := remote.Open(ctx, remote.Options{Transport: remote.FetchTransport{OnBytes: func(n int) { wire.Add(int64(n)) }}, ManifestURL: js.Global().Get("locationURL").String(), CacheDir: "/cache", RAMBytes: 4 << 20})
	if err != nil {
		report.Invoke(map[string]any{"error": err.Error()})
		return
	}
	v, err := h.DB.Get([]byte("key"))
	stats := h.Stats()
	closeErr := h.Close()
	if err != nil || closeErr != nil || !bytes.Equal(v, bytes.Repeat([]byte("a"), 4096)) {
		report.Invoke(map[string]any{"error": fmt.Sprint("query failed ", err, closeErr)})
		return
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	report.Invoke(map[string]any{"size": len(v), "bytes": stats.OriginBytesRead, "diskHits": stats.DiskHits, "heap": mem.HeapAlloc, "wire": wire.Load()})
}
