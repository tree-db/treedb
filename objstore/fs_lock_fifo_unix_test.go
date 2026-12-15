//go:build unix && !aix && !solaris

package objstore

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestFSBackend_FIFONonRegularDoesNotBlock(t *testing.T) {
	root := t.TempDir()
	fb, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	fifoPath := filepath.Join(root, "pipe-obj")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Skipf("mkfifo unsupported in this environment: %v", err)
	}
	if err := fb.Put(context.Background(), "normal-obj", []byte("hello"), "text/plain"); err != nil {
		t.Fatalf("Put normal-obj: %v", err)
	}

	// Also plant a Unix domain socket when sun_path fits, verifying
	// openRegularNoBlock maps ENXIO / EOPNOTSUPP to errFSNonRegular.
	sockPath := filepath.Join(root, "u.sock")
	hasSocket := false
	if len(sockPath) < 95 {
		if ln, listenErr := net.Listen("unix", sockPath); listenErr == nil {
			defer func() { _ = ln.Close() }()
			hasSocket = true
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	nonRegularKeys := []string{"pipe-obj"}
	if hasSocket {
		nonRegularKeys = append(nonRegularKeys, "u.sock")
	}
	for _, key := range nonRegularKeys {
		// Stat, GetRangeVerified, and PutIfMatch must reject non-regular entries without blocking!
		if _, err := fb.Stat(ctx, key); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Stat(%q) err=%v, want ErrNotFound", key, err)
		}
		if _, err := fb.GetRangeVerified(ctx, key, 0, 4, -1, ""); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetRangeVerified(%q) err=%v, want ErrNotFound", key, err)
		}
		if _, err := fb.PutIfMatch(ctx, key, []byte("x"), "", `"etag"`); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("PutIfMatch(%q) err=%v, want ErrPreconditionFailed", key, err)
		}
	}

	page, err := fb.List(ctx, "", "", 100)
	if err != nil {
		t.Fatalf("List with FIFO/socket present: %v", err)
	}
	if len(page.Objects) != 1 || page.Objects[0].Key != "normal-obj" {
		t.Fatalf("List should skip FIFO/socket and return only normal-obj, got %+v", page.Objects)
	}
}
