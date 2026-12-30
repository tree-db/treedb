//go:build unix

package lockfile

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestAcquireShared_RejectsFIFOAndSymlinkWithoutBlocking(t *testing.T) {
	dir := t.TempDir()

	// (a) FIFO at LOCK must return promptly with an error instead of blocking.
	fifoPath := filepath.Join(dir, "FIFO.LOCK")
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		l, err := AcquireShared(fifoPath)
		if l != nil {
			_ = l.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected AcquireShared on FIFO to fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AcquireShared blocked on FIFO")
	}

	// (b) Symlink at LOCK must fail closed.
	target := filepath.Join(dir, "real.lock")
	if err := os.WriteFile(target, []byte("ok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	symPath := filepath.Join(dir, "SYM.LOCK")
	if err := os.Symlink(target, symPath); err != nil {
		t.Fatal(err)
	}
	if l, err := AcquireShared(symPath); err == nil {
		_ = l.Close()
		t.Fatal("expected AcquireShared on symlink to fail")
	}

	// (c) Missing LOCK preserves os.ErrNotExist.
	if l, err := AcquireShared(filepath.Join(dir, "MISSING.LOCK")); !errors.Is(err, os.ErrNotExist) {
		if l != nil {
			_ = l.Close()
		}
		t.Fatalf("expected os.ErrNotExist for missing lock, got %v", err)
	}
}
