package remote

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/remotereader"
	"treedb.dev/internal/snapshotmeta"
)

func TestFailedStaging(t *testing.T) {
	for _, name := range []string{"../index.db", "index.db"} {
		var b bytes.Buffer
		z := gzip.NewWriter(&b)
		tw := tar.NewWriter(z)
		if err := tw.WriteHeader(&tar.Header{Name: name, Size: 3, Mode: 0600}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte("bad")); err != nil {
			t.Fatal(err)
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		if err := snapshotmeta.Unpack(context.Background(), b.Bytes(), t.TempDir(), true, 2, metadataPath); err == nil {
			t.Fatal("accepted oversized metadata")
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/manifest.json" {
				fmt.Fprintf(w, `{"schema_version":1,"meta_file":"m","meta_bytes":%d,"meta_sha256":"%x"}`, b.Len(), sha256.Sum256(b.Bytes()))
				return
			}
			w.Write(b.Bytes())
		}))
		defer srv.Close()
		dir := t.TempDir()
		h, err := Open(context.Background(), Options{ManifestURL: srv.URL + "/manifest.json", CacheDir: dir})
		if err == nil {
			h.Close()
			t.Fatal("opened malformed archive")
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.Name() != "blocks" {
				t.Fatal("leaked staging", e.Name())
			}
		}
	}
}

func TestFullSegmentDigestBeforeCache(t *testing.T) {
	var calls atomic.Int64
	good := []byte("segment")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", "bytes 0-6/7")
		w.WriteHeader(206)
		if calls.Add(1) == 1 {
			w.Write([]byte("corrupt"))
			return
		}
		w.Write(good)
	}))
	defer srv.Close()
	disk, err := remotereader.NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	o := Options{Transport: http.DefaultTransport}
	seg := Object{URL: srv.URL, Bytes: int64(len(good)), SHA256: fmt.Sprintf("%x", sha256.Sum256(good))}
	for round := range 3 {
		r := o.segment(t.Context(), seg, 128<<10, remotereader.NewRAMCache(1<<20), disk)
		buf := make([]byte, len(good))
		_, err := r.ReadAt(buf, 0)
		if e := r.Close(); e != nil {
			t.Fatal(e)
		}
		if round == 0 {
			if err == nil {
				t.Fatal("accepted corrupt full segment")
			}
		} else if err != nil || !bytes.Equal(buf, good) {
			t.Fatalf("round %d got %q, %v", round, buf, err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("origin calls %d, want corrupt then corrected followed by disk hit", calls.Load())
	}
}
