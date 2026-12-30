package objstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev"
	"treedb.dev/objstore"
)

func TestStaticGenerations(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, src)
	opts.ValueLog.PointerThreshold = 64
	write := func(v byte) {
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SetSync([]byte("k"), bytes.Repeat([]byte{v}, 4096)); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	write('a')
	ctx := context.Background()
	if _, err := objstore.ExportStatic(ctx, src, filepath.Join(src, "site")); err == nil {
		t.Fatal("nested export")
	}
	if _, err := os.Stat(filepath.Join(src, "site")); !os.IsNotExist(err) {
		t.Fatal("created rejected output", err)
	}
	for _, name := range []string{"objects", "snapshots", "manifest.json"} {
		target := t.TempDir()
		if err := os.Symlink(src, filepath.Join(target, name)); err == nil {
			if _, err := objstore.ExportStatic(ctx, src, target); err == nil {
				t.Fatal("accepted destination link", name)
			}
		}
	}
	publish := func() (*objstore.SnapshotManifest, error) {
		return objstore.ExportStaticWithOptions(ctx, src, dst, objstore.StaticOptions{PublicFiles: true})
	}
	a, err := publish()
	if err != nil {
		t.Fatal(err)
	}
	if len(a.RemoteSegments) == 0 {
		t.Fatal("missing segment")
	}
	read := func(key string) []byte {
		b, err := os.ReadFile(filepath.Join(dst, key))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	pointer := read("manifest.json")
	segment := a.RemoteSegments[0].ObjectKey
	raw := read(segment)
	bad := bytes.Clone(raw)
	bad[0] ^= 1
	if err := os.WriteFile(filepath.Join(dst, segment), bad, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := publish(); err == nil {
		t.Fatal("accepted corrupt reuse")
	}
	if !bytes.Equal(pointer, read("manifest.json")) {
		t.Fatal("advanced on failure")
	}
	if err := os.WriteFile(filepath.Join(dst, segment), raw, 0600); err != nil {
		t.Fatal(err)
	}
	write('b')
	b, err := publish()
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"manifest.json", "snapshots/" + b.SnapshotID + "/manifest.json", b.MetaFile, segment} {
		info, err := os.Stat(filepath.Join(dst, key))
		if err != nil || info.Mode().Perm()&0044 != 0044 {
			t.Fatalf("private %q: %v %v", key, info, err)
		}
	}
	var current objstore.SnapshotManifest
	if err := json.Unmarshal(read("manifest.json"), &current); err != nil {
		t.Fatal(err)
	}
	if a.SnapshotID == b.SnapshotID || !bytes.Equal(pointer, read("snapshots/"+a.SnapshotID+"/manifest.json")) || !bytes.Equal(raw, read(segment)) || current.SnapshotID != b.SnapshotID || current.MetaSHA256 != b.MetaSHA256 {
		t.Fatal("generation mismatch")
	}
}

func TestStaticRejectsSymlinks(t *testing.T) {
	src, dst := t.TempDir(), t.TempDir()
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileNoWALFast, src))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	idx := filepath.Join(src, "index.db")
	target := filepath.Join(t.TempDir(), "index.db")
	if err := os.Rename(idx, target); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, idx); err != nil {
		t.Skip(err)
	}
	if _, err := objstore.ExportStatic(context.Background(), src, dst); err == nil {
		t.Fatal("published symlinked index")
	}
	if _, err := os.Stat(filepath.Join(dst, "manifest.json")); !os.IsNotExist(err) {
		t.Fatal("pointer touched", err)
	}
}

func TestStaticExport_ExplicitTempDir(t *testing.T) {
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing-tmpdir"))
	src, dst, scratch := t.TempDir(), t.TempDir(), t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, src)
	opts.ValueLog.PointerThreshold = 64
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetSync([]byte("k"), bytes.Repeat([]byte("z"), 4096)); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	m, err := objstore.ExportStaticWithOptions(context.Background(), src, dst, objstore.StaticOptions{
		TempDir: scratch,
	})
	if err != nil {
		t.Fatalf("ExportStaticWithOptions(TempDir): %v", err)
	}
	if len(m.RemoteSegments) == 0 {
		t.Fatal("expected remote segments")
	}
	entries, err := os.ReadDir(scratch)
	if err != nil {
		t.Fatalf("ReadDir(scratch): %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("leaked temp files in scratch: %v", entries)
	}
}
