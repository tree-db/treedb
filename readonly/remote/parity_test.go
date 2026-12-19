package remote_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/readonly"
	"treedb.dev/readonly/remote"
)

// CI points both runners at the same exported fixture. For standalone go test
// create a tiny equivalent database. Match the zero padding in test.mjs.
func TestTwoBlock(t *testing.T) {
	root := os.Getenv("SNAPSHOT_FIXTURE")
	value := bytes.Repeat([]byte("a"), 4096)
	if root == "" {
		src := t.TempDir()
		opt := treedb.OptionsFor(treedb.ProfileNoWALFast, src)
		opt.ValueLog.PointerThreshold = 64
		db, err := treedb.Open(opt)
		if err != nil {
			t.Fatal(err)
		}
		if err = db.SetSync([]byte("key"), value); err != nil {
			t.Fatal(err)
		}
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
		root = filepath.Join(t.TempDir(), "db")
		if _, err = objstore.ExportStatic(t.Context(), src, root); err != nil {
			t.Fatal(err)
		}
	}
	read := func(path string) []byte {
		data, err := os.ReadFile(filepath.Join(root, path))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	var manifest map[string]any
	if err := json.Unmarshal(read("manifest.json"), &manifest); err != nil {
		t.Fatal(err)
	}
	objects := map[string][]byte{}
	for _, raw := range manifest["remote_segments"].([]any) {
		seg := raw.(map[string]any)
		data := make([]byte, 256<<10)
		copy(data, read(seg["object_key"].(string)))
		digest := fmt.Sprintf("%x", sha256.Sum256(data))
		key := "objects/" + digest[:2] + "/" + digest + "/" + filepath.Base(seg["path"].(string))
		seg["bytes"], seg["sha256"], seg["object_key"] = len(data), digest, key
		objects["/"+key] = data
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	meta := manifest["meta_file"].(string)
	objects["/manifest.json"] = raw
	objects["/"+meta] = read(meta)
	cache := t.TempDir()
	for _, tc := range []struct {
		name  string
		calls int64
		bad   bool
	}{{"cold", 2, false}, {"warm", 0, false}, {"miss", 3, false}, {"stale", 3, false}, {"ignored", 1, true}, {"stall", 1, true}} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, metadata atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, ok := objects[r.URL.Path]
				if !ok {
					http.NotFound(w, r)
					return
				}
				if r.URL.Path == "/manifest.json" || r.URL.Path == "/"+meta {
					metadata.Add(int64(len(data)))
					w.Write(data)
					return
				}
				n := calls.Add(1)
				if r.Header.Get("Range") != "bytes=0-131071" {
					t.Errorf("unexpected range %q", r.Header.Get("Range"))
					http.Error(w, "range", 400)
					return
				}
				switch tc.name {
				case "stale":
					if n == 1 {
						w.WriteHeader(412)
						return
					}
				case "miss":
					if n == 1 {
						w.Header().Set("Cache-Control", "public,max-age=31536000,immutable")
						http.NotFound(w, r)
						return
					}
					if n == 2 && r.Header.Get("Cache-Control") != "no-cache" {
						t.Error("retry must bypass cache")
					}
				case "ignored":
					w.Header().Set("Content-Length", "4294967296")
					w.WriteHeader(200)
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				case "stall":
					w.Header().Set("Content-Range", "bytes 0-131071/262144")
					w.WriteHeader(206)
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				http.ServeContent(w, r, "block", time.Time{}, bytes.NewReader(data))
			}))
			defer server.Close()
			dir := cache
			if tc.name != "cold" && tc.name != "warm" {
				dir = t.TempDir()
			}
			timeout := 10 * time.Second
			if tc.name == "stall" {
				timeout = time.Second
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			h, err := remote.OpenSession(ctx, remote.Options{ManifestURL: server.URL + "/manifest.json", CacheDir: dir, RAMBytes: 4 << 20})
			var got []byte
			var stats remote.Stats
			if err == nil {
				if tc.name == "stale" {
					err = h.Read(ctx, func(db *readonly.DB) error { var e error; got, e = db.Get([]byte("key")); return e })
				} else {
					pin, e := h.Pin()
					if e != nil {
						t.Fatal(e)
					}
					got, err = pin.DB.Get([]byte("key"))
					pin.Release()
				}
				stats = h.Stats().Stats
				if e := h.Close(); e != nil {
					t.Fatal(e)
				}
			}
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			t.Logf("%v calls=%d metadata=%d stats=%+v mallocs=%d allocated=%d err=%v", elapsed, calls.Load(), metadata.Load(), stats, after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc, err)
			if calls.Load() != tc.calls || (err != nil) != tc.bad {
				t.Fatal(calls.Load(), err)
			}
			if !tc.bad {
				want := int64(262144)
				if tc.name == "warm" {
					want = 0
				}
				if !bytes.Equal(got, value) || stats.OriginBytesRead != want {
					t.Fatal("parity mismatch", len(got), stats)
				}
			}
		})
	}
}
