//go:build js && wasm

package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"syscall/js"
	"time"

	"treedb.dev/readonly"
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
	if _, err := os.Stat("/cache/snapshot-12345"); !os.IsNotExist(err) {
		report.Invoke(map[string]any{"error": "orphaned staging directory"})
		return
	}
	var wire atomic.Int64
	h, err := remote.OpenSession(ctx, remote.Options{Transport: remote.FetchTransport{OnBytes: func(n int) { wire.Add(int64(n)) }}, ManifestURL: js.Global().Get("locationURL").String(), CacheDir: "/cache", RAMBytes: 4 << 20})
	if err != nil {
		report.Invoke(map[string]any{"error": err.Error()})
		return
	}
	var v []byte
	if js.Global().Get("refresh").Truthy() {
		err = h.Read(ctx, func(db *readonly.DB) error {
			var e error
			v, e = db.Get([]byte("key"))
			return e
		})
	} else {
		// Pin tests the transport's attempt budget without session replay.
		var pin *remote.Snapshot
		pin, err = h.Pin()
		if err == nil {
			v, err = pin.DB.Get([]byte("key"))
			pin.Release()
		}
	}
	stats := h.Stats()
	closeErr := h.Close()
	if err != nil || closeErr != nil || !bytes.Equal(v, bytes.Repeat([]byte("a"), 4096)) {
		report.Invoke(map[string]any{"error": fmt.Sprint("query failed ", err, closeErr)})
		return
	}
	// Simulate a previous worker dying after creating its staging tree.
	if err := os.MkdirAll("/cache/snapshot-12345/db", 0700); err != nil {
		report.Invoke(map[string]any{"error": err.Error()})
		return
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	report.Invoke(map[string]any{"size": len(v), "bytes": stats.OriginBytesRead, "diskHits": stats.DiskHits, "heap": mem.HeapAlloc, "wire": wire.Load()})
}
