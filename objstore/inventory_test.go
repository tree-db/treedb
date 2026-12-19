package objstore_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"treedb.dev"
	"treedb.dev/objstore"
)

func TestSnapshotInventory(t *testing.T) {
	ctx := context.Background()
	src, dst := t.TempDir(), t.TempDir()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	d, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileNoWALFast, src))
	check(err)
	value := make([]byte, 8192)
	_, err = rand.New(rand.NewSource(1)).Read(value)
	check(err)
	check(d.SetSync([]byte("key"), value))
	check(d.Checkpoint())
	check(d.Close())
	for _, rel := range []string{"nested/wal/unused", "reader.Lock", "unfinished.TMP/file"} {
		p := filepath.Join(src, rel)
		check(os.MkdirAll(filepath.Dir(p), 0755))
		check(os.WriteFile(p, []byte("unused"), 0600))
	}
	var inventory objstore.SnapshotInventory
	_, err = treedb.PrepareSnapshot(ctx, src, treedb.SnapshotPolicy{Stage: func(ctx context.Context, s treedb.SnapshotPreparation) error {
		var err error
		inventory, err = objstore.CaptureSnapshotInventory(ctx, src)
		return err
	}})
	check(err)
	for _, f := range inventory.Files {
		if strings.HasPrefix(f.Path, "nested/") || f.Path == "reader.Lock" || strings.HasPrefix(f.Path, "unfinished.TMP/") {
			t.Fatalf("temporary path captured %s", f.Path)
		}
	}
	if inventory.CheckLimits(1, 0) == nil || inventory.CheckLimits(0, 1) == nil {
		t.Fatal("ignored limits")
	}
	publish := func(i objstore.SnapshotInventory) (*objstore.SnapshotManifest, error) {
		return objstore.ExportStaticWithOptions(ctx, src, dst, objstore.StaticOptions{Inventory: &i})
	}
	m, err := publish(inventory)
	check(err)
	if len(m.RemoteSegments) == 0 {
		t.Fatal("missing remote segments")
	}
	read := func(dir, rel string) []byte {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dir, rel))
		check(err)
		return b
	}
	pointer := read(dst, "manifest.json")
	backend, err := objstore.NewFSBackend(t.TempDir())
	check(err)
	stage := func() (*objstore.SnapshotManifest, error) {
		return objstore.StageSnapshot(ctx, nil, src, backend, "", objstore.PublishOptions{Inventory: &inventory})
	}
	other, err := stage()
	check(err)
	if m.MetaSHA256 != other.MetaSHA256 || len(m.RemoteSegments) != len(other.RemoteSegments) {
		t.Fatal("different metadata or layout")
	}
	server := httptest.NewServer(http.FileServer(http.Dir(dst)))
	defer server.Close()
	for j, ref := range m.RemoteSegments {
		want := read(src, ref.Path)
		got, err := backend.Get(ctx, ref.ObjectKey)
		check(err)
		if other.RemoteSegments[j].SHA256 != ref.SHA256 || !bytes.Equal(got, want) {
			t.Fatal("object mismatch")
		}
		if len(want) < 8 {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/"+ref.ObjectKey, nil)
		check(err)
		req.Header.Set("Range", "bytes=2-7")
		resp, err := server.Client().Do(req)
		check(err)
		part, err := io.ReadAll(resp.Body)
		check(err)
		check(resp.Body.Close())
		if resp.StatusCode != http.StatusPartialContent || !bytes.Equal(part, want[2:8]) {
			t.Fatal("range mismatch")
		}
	}
	for _, mode := range []string{"version", "digest", "duplicate", "missing", "stale", "unsafe"} {
		bad := inventory
		bad.Files = slices.Clone(inventory.Files)
		switch mode {
		case "version":
			bad.SchemaVersion++
		case "digest":
			bad.Files[0].SHA256 = strings.Repeat("0", 64)
		case "duplicate":
			bad.Files = append(bad.Files, bad.Files[0])
		case "missing":
			bad.Files = bad.Files[:len(bad.Files)-1]
		case "stale":
			extra := bad.Files[0]
			extra.Path = "value_vlog/value-l0-123456.log"
			bad.Files = append(bad.Files, extra)
		case "unsafe":
			bad.Files[0].Path = "../index.db"
		}
		if _, err := publish(bad); err == nil || !bytes.Equal(pointer, read(dst, "manifest.json")) {
			t.Fatal(mode)
		}
	}
	ref := m.RemoteSegments[0]
	corrupt := read(src, ref.Path)
	corrupt[0] ^= 1
	check(backend.Put(ctx, ref.ObjectKey, corrupt, "application/octet-stream"))
	if _, err := stage(); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("accepted corrupt reuse: %v", err)
	}
}
