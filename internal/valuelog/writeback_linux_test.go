//go:build linux

package valuelog

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestHintAsyncWritebackRangeLinux(t *testing.T) {
	path := filepath.Join(t.TempDir(), "writeback.log")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer func() { _ = f.Close() }()

	payload := bytes.Repeat([]byte("k"), 128<<10)
	if _, err := f.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}

	if err := hintAsyncWritebackRange(nil, 0, 4096); err != nil {
		t.Fatalf("nil file hint error=%v want nil", err)
	}
	if err := hintAsyncWritebackRange(f, -1, 4096); err != nil {
		t.Fatalf("negative offset hint error=%v want nil", err)
	}
	if err := hintAsyncWritebackRange(f, 0, 0); err != nil {
		t.Fatalf("zero length hint error=%v want nil", err)
	}
	if err := hintAsyncWritebackRange(f, 0, int64(len(payload)/2)); err != nil {
		t.Fatalf("first range hint error=%v", err)
	}
	if err := hintAsyncWritebackRange(f, int64(len(payload)/2), int64(len(payload)/2)); err != nil {
		t.Fatalf("second range hint error=%v", err)
	}

	// Non-regular fds (pipes) return ESPIPE/EINVAL from sync_file_range and must be ignored best-effort.
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer func() {
		_ = pr.Close()
		_ = pw.Close()
	}()
	if err := hintAsyncWritebackRange(pw, 0, 4096); err != nil {
		t.Fatalf("pipe best-effort hint error=%v want nil", err)
	}
}
