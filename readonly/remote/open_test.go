package remote_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev"
	"treedb.dev/engine/page"
	"treedb.dev/objstore"
	"treedb.dev/readonly"
	"treedb.dev/readonly/remote"
)

func TestExportOpen(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	opt := treedb.OptionsFor(treedb.ProfileNoWALFast, src)
	opt.ValueLog.PointerThreshold = 64
	w, err := treedb.Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	for i := byte(1); i <= 4; i++ {
		if err := w.SetSync([]byte{i}, bytes.Repeat([]byte{i}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := objstore.ExportStatic(ctx, src, dst); err != nil {
		t.Fatal(err)
	}
	local, err := readonly.Open(readonly.Options{Dir: src, VerifyChecksums: true})
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	var calls, archives atomic.Int64
	files := http.FileServer(http.Dir(dst))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, ".zst") {
			archives.Add(1)
		}
		if r.Header.Get("Range") != "" {
			calls.Add(1)
		}
		files.ServeHTTP(w, r)
	}))
	defer server.Close()
	opts := remote.Options{ManifestURL: server.URL + "/manifest.json", CacheDir: t.TempDir()}
	for round := range 3 {
		if round == 2 {
			files, err := filepath.Glob(filepath.Join(opts.CacheDir, "meta-*"))
			if err != nil || len(files) != 1 {
				t.Fatal(files, err)
			}
			if err := os.WriteFile(files[0], []byte("bad"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		calls.Store(0)
		start := time.Now()
		h, err := remote.Open(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		func() {
			defer h.Close()
			if h.MetadataCached != (round == 1) || h.MetadataBytes <= 0 {
				t.Fatal("incorrect metadata status")
			}
			a, err := local.Iterator(nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			b, err := h.DB.Iterator(nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			count := 0
			for ; a.Valid(); a.Next() {
				v, err := h.DB.Get(a.Key())
				if err != nil || !b.Valid() || !bytes.Equal(a.Key(), b.Key()) || !bytes.Equal(a.Value(), b.Value()) || !bytes.Equal(v, a.Value()) {
					t.Fatalf("mismatch at %x: %v", a.Key(), err)
				}
				b.Next()
				count++
			}
			if count != 4 || b.Valid() || a.Error() != nil || b.Error() != nil {
				t.Fatal(count, a.Error(), b.Error())
			}
			t.Logf("round %d elapsed %v requests %d stats %+v", round, time.Since(start), calls.Load(), h.Stats())
			if archives.Load() != []int64{1, 1, 2}[round] {
				t.Fatal("metadata requests", archives.Load())
			}
			if (round == 0) != (calls.Load() > 0) {
				t.Fatal("unexpected network traffic", calls.Load())
			}
		}()
	}
}

func TestSnapshotDependencies(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	opt := treedb.OptionsFor(treedb.ProfileNoWALFast, src)
	opt.ValueLog.PointerThreshold = 64
	w, err := treedb.Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range [][]byte{[]byte("small"), bytes.Repeat([]byte("x"), 4096)} {
		if err := w.Set([]byte{byte(i)}, v); err != nil {
			t.Fatal(err)
		}
		if err := w.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := objstore.ExportStatic(ctx, src, dst); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dst, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"nested", "missing"} {
		t.Run(name, func(t *testing.T) {
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err != nil {
				t.Fatal(err)
			}
			var segments []any
			changed := false
			for _, item := range doc["remote_segments"].([]any) {
				seg := item.(map[string]any)
				path := seg["path"].(string)
				if name == "nested" && strings.HasPrefix(path, "leaf_vlog/") {
					seg["path"] = "leaf_vlog/archive/" + filepath.Base(path)
					changed = true
				}
				if name == "missing" && strings.HasPrefix(path, "value_vlog/") {
					changed = true
					continue
				}
				segments = append(segments, item)
			}
			if !changed {
				t.Fatal("missing fixture segment")
			}
			doc["remote_segments"] = segments
			files := http.FileServer(http.Dir(dst))
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/manifest.json" {
					json.NewEncoder(w).Encode(doc)
					return
				}
				files.ServeHTTP(w, r)
			}))
			defer srv.Close()
			cache := t.TempDir()
			h, err := remote.Open(ctx, remote.Options{ManifestURL: srv.URL + "/manifest.json", CacheDir: cache})
			if err == nil {
				defer h.Close()
			}
			if name == "missing" {
				if err == nil {
					v, e := h.DB.Get([]byte{1})
					t.Fatalf("accepted incomplete generation: got %d bytes, %v", len(v), e)
				}
				if !errors.Is(err, readonly.ErrNoValidMeta) {
					t.Fatal(err)
				}
				if files, e := filepath.Glob(filepath.Join(cache, "meta-*")); e != nil || len(files) != 0 {
					t.Fatal(files, e)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if v, e := h.DB.Get([]byte{1}); e != nil || len(v) != 4096 {
				t.Fatalf("nested leaf got %d bytes: %v", len(v), e)
			}
		})
	}
}

func TestStrictRootAndRelativeCache(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	opt := treedb.OptionsFor(treedb.ProfileNoWALFast, src)
	w, err := treedb.Open(opt)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"old", "new"} {
		if err := w.Set([]byte(k), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := w.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := objstore.ExportStatic(ctx, src, dst); err != nil {
		t.Fatal(err)
	}
	t.Run("relative", func(t *testing.T) {
		server := httptest.NewServer(http.FileServer(http.Dir(dst)))
		defer server.Close()
		base := t.TempDir()
		t.Chdir(base)
		h, err := remote.Open(ctx, remote.Options{ManifestURL: server.URL + "/manifest.json", CacheDir: "cache"})
		if err != nil {
			t.Fatal(err)
		}
		paths, err := filepath.Glob(filepath.Join(base, "cache", "snapshot-*"))
		if err != nil || len(paths) != 1 {
			t.Fatal(paths, err)
		}
		t.Chdir(t.TempDir())
		other := filepath.Join("cache", filepath.Base(paths[0]))
		if err := os.MkdirAll(other, 0700); err != nil {
			t.Fatal(err)
		}
		if err := h.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(other); err != nil {
			t.Error("unrelated directory removed", err)
		}
		if _, err := os.Stat(paths[0]); !os.IsNotExist(err) {
			t.Error("staging leaked", err)
		}
	})
	t.Run("root", func(t *testing.T) {
		name := filepath.Join(src, "maindb", "index.db")
		if _, err := os.Stat(name); os.IsNotExist(err) {
			name = filepath.Join(src, "index.db")
		}
		f, err := os.OpenFile(name, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		var latest page.DurableMetaV1
		for i := range 2 {
			buf := make([]byte, page.PageSize)
			if _, err := f.ReadAt(buf, int64(i*page.PageSize)); err != nil {
				t.Fatal(err)
			}
			m, err := page.DecodeDurableMetaV1(buf[page.PageHeaderSize:])
			if err != nil {
				t.Fatal(err)
			}
			if m.CommitSeq > latest.CommitSeq {
				latest = m
			}
		}
		if _, err := f.WriteAt(make([]byte, page.PageSize), int64(latest.RootRecordPageID)*page.PageSize); err != nil {
			t.Fatal(err)
		}
		db, err := readonly.Open(readonly.Options{Dir: src})
		if err != nil {
			t.Fatal(err)
		}
		v, err := db.Get([]byte("old"))
		if err != nil || string(v) != "v" {
			t.Fatal("older checkpoint unusable", err)
		}
		db.Close()
		db, err = readonly.Open(readonly.Options{Dir: src, RequireLatestRoot: true})
		if err == nil {
			db.Close()
			t.Fatal("strict open downgraded past damaged record")
		}
		if !errors.Is(err, readonly.ErrNoValidMeta) {
			t.Fatal(err)
		}
	})
}
