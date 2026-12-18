package remote_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev"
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
