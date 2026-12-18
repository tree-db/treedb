package main

import (
	"os"
	"path/filepath"
	"testing"

	"treedb.dev"
)

func TestSnapshotExportCommand(t *testing.T) {
	src, dst := t.TempDir(), filepath.Join(t.TempDir(), "release")
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileNoWALFast, src))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("k"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	runStaticExport(src, []string{"-output", dst})
	if _, err := os.Stat(filepath.Join(dst, "manifest.json")); err != nil {
		t.Fatal(err)
	}
}
