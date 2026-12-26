//go:build unix && !aix && !solaris

package objstore_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"treedb.dev/objstore"
)

func TestMetaCacheDir_FIFODoesNotBlockAndSelfHeals(t *testing.T) {
	rawBackend, prefix, manifest, wantKV, _ := publishColdMountFixture(t, false)
	counting := newCountingLatencyBackend(rawBackend, 0)
	metaKey := prefix + "/" + manifest.MetaFile

	cacheDir := filepath.Join(t.TempDir(), "fifo-cache")
	archivesDir := filepath.Join(cacheDir, "archives")
	if err := os.MkdirAll(archivesDir, 0o700); err != nil {
		t.Fatalf("MkdirAll archivesDir: %v", err)
	}
	cacheFile := filepath.Join(archivesDir, strings.ToLower(manifest.MetaSHA256)+".tar.zst")
	if err := syscall.Mkfifo(cacheFile, 0o600); err != nil {
		t.Skipf("mkfifo unsupported in this environment: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Mount must reject the FIFO non-blockingly via openRegularNoBlock, fall back
	// to object storage, and atomically replace the FIFO with the verified archive.
	h1, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "m1"), counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot with FIFO at cachePath: %v", err)
	}
	if got, err := h1.DB.Get([]byte("cold-kv-0000")); err != nil || !bytes.Equal(got, wantKV["cold-kv-0000"]) {
		_ = h1.Close()
		t.Fatalf("h1 Get mismatch: err=%v", err)
	}
	if err := h1.Close(); err != nil {
		t.Fatalf("h1 Close: %v", err)
	}
	if got := counting.GetCount(metaKey); got != 1 {
		t.Fatalf("expected GetCount == 1 after FIFO fallback, got %d", got)
	}

	info, err := os.Lstat(cacheFile)
	if err != nil {
		t.Fatalf("Lstat healed cacheFile: %v", err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("expected FIFO to be atomically replaced by regular file, got mode %v", info.Mode())
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected healed cacheFile mode 0600, got %04o", info.Mode().Perm())
	}

	// Second mount into fresh localIndexDir must hit the healed regular file.
	h2, err := objstore.OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "m2"), counting, prefix, objstore.OpenOptions{
		MetaCacheDir: cacheDir,
	})
	if err != nil {
		t.Fatalf("second OpenRemoteSnapshot after FIFO heal: %v", err)
	}
	if err := h2.Close(); err != nil {
		t.Fatalf("h2 Close: %v", err)
	}
	if got := counting.GetCount(metaKey); got != 1 {
		t.Fatalf("expected GetCount to remain 1 on healed cache hit, got %d", got)
	}
}
