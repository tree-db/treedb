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
	"runtime"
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

func TestSnapshotInventoryAndPublishExcludeLeafPackCopyScratch(t *testing.T) {
	ctx := context.Background()
	src, dst := t.TempDir(), t.TempDir()

	d, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileNoWALFast, src))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	val := bytes.Repeat([]byte("leaf-pack-inventory-"), 128)
	if err := d.SetSync([]byte("k1"), val); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Add a leftover engine leaf-pack scratch subtree directly under leaf_vlog/.
	packLeafDir := filepath.Join(src, "leaf_vlog", ".leaf-pack-copy-12345", "leaf_vlog")
	if err := os.MkdirAll(packLeafDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(packLeafDir, "value-l255-999999.log"), bytes.Repeat([]byte("s"), 64<<10), 0o600); err != nil {
		t.Fatalf("WriteFile scratch log: %v", err)
	}
	if err := os.WriteFile(filepath.Join(src, "leaf_vlog", ".leaf-pack-copy-12345", "scratch.meta"), []byte("scratch"), 0o600); err != nil {
		t.Fatalf("WriteFile scratch meta: %v", err)
	}

	// 1. CaptureSnapshotInventory excludes .leaf-pack-copy-* and SealedSegmentsSince skips it too.
	inventory, err := objstore.CaptureSnapshotInventory(ctx, src)
	if err != nil {
		t.Fatalf("CaptureSnapshotInventory: %v", err)
	}
	for _, f := range inventory.Files {
		if strings.Contains(f.Path, ".leaf-pack-copy-") {
			t.Fatalf("CaptureSnapshotInventory captured leaf-pack scratch file %q", f.Path)
		}
	}
	delta, err := objstore.SealedSegmentsSince(src, nil)
	if err != nil {
		t.Fatalf("SealedSegmentsSince: %v", err)
	}
	for _, seg := range delta.NewSegments {
		if strings.Contains(seg, ".leaf-pack-copy-") {
			t.Fatalf("SealedSegmentsSince captured leaf-pack scratch segment %q", seg)
		}
	}

	// 2. Inventory-backed publishing (both ExportStaticWithOptions and StageSnapshot)
	// succeeds cleanly on the unchanged snapshot containing the leftover scratch dir.
	mStatic, err := objstore.ExportStaticWithOptions(ctx, src, dst, objstore.StaticOptions{Inventory: &inventory})
	if err != nil {
		t.Fatalf("ExportStaticWithOptions with leaf-pack scratch: %v", err)
	}
	for _, ref := range mStatic.RemoteSegments {
		if strings.Contains(ref.Path, ".leaf-pack-copy-") {
			t.Fatalf("ExportStaticWithOptions published leaf-pack scratch segment %q", ref.Path)
		}
	}
	backend, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	mStage, err := objstore.StageSnapshot(ctx, nil, src, backend, "prefix", objstore.PublishOptions{Inventory: &inventory})
	if err != nil {
		t.Fatalf("StageSnapshot with leaf-pack scratch: %v", err)
	}
	if mStage.MetaSHA256 != mStatic.MetaSHA256 {
		t.Fatalf("inventory-backed static vs stage meta sha mismatch: %s vs %s", mStatic.MetaSHA256, mStage.MetaSHA256)
	}

	// 3. A forged inventory listing a .leaf-pack-copy-* path fails CheckLimits.
	forged := inventory
	forged.Files = append(slices.Clone(inventory.Files), objstore.SnapshotFile{
		Path:   "leaf_vlog/.leaf-pack-copy-12345/leaf_vlog/value-l255-999999.log",
		Bytes:  16,
		SHA256: strings.Repeat("a", 64),
	})
	if err := forged.CheckLimits(0, 0); err == nil {
		t.Fatal("expected CheckLimits to reject forged inventory containing .leaf-pack-copy-*")
	}

	// 4. A symlink at leaf_vlog/.leaf-pack-copy-sym is STILL rejected as a
	// nonregular file by BOTH CaptureSnapshotInventory and inventory-backed StageSnapshot.
	if runtime.GOOS != "windows" {
		outside := t.TempDir()
		symPath := filepath.Join(src, "leaf_vlog", ".leaf-pack-copy-sym")
		if err := os.Symlink(outside, symPath); err != nil {
			t.Fatalf("Symlink: %v", err)
		}
		t.Cleanup(func() { _ = os.Remove(symPath) })
		if _, err := objstore.CaptureSnapshotInventory(ctx, src); err == nil || !strings.Contains(err.Error(), "nonregular snapshot file") {
			t.Fatalf("expected nonregular snapshot file error from CaptureSnapshotInventory on symlink, got: %v", err)
		}
		if _, err := objstore.StageSnapshot(ctx, nil, src, backend, "prefix-sym", objstore.PublishOptions{Inventory: &inventory}); err == nil || !strings.Contains(err.Error(), "nonregular snapshot file") {
			t.Fatalf("expected nonregular snapshot file error from inventory-backed StageSnapshot on symlink, got: %v", err)
		}
	}
}
