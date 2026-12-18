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
	"testing"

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
