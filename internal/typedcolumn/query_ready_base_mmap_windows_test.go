package typedcolumn

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/stableio"
)

func TestQueryReadyWindowsMmapRange(t *testing.T) {
	if !QueryReadyGenerationFileOpenSupported() {
		t.Fatal("Windows must support query-ready mmap")
	}
	granularity := stableio.MmapOffsetGranularity()
	offset := 2*granularity - 3
	const length = 19
	data := make([]byte, 2*granularity+32)
	for i := range data {
		data[i] = byte(i % 251)
	}
	path := filepath.Join(t.TempDir(), "generation")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := os.Remove(path); err != nil {
			t.Error(err)
		}
	})

	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	view, mapping, err := mmapQueryReadyBaseFileRange(file, offset, length)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := munmapQueryReadyBaseFile(mapping); err != nil {
			t.Error(err)
		}
	})

	if len(view) != length || cap(view) != length || len(mapping) != int(granularity)-3+length {
		t.Fatalf("logical view length=%d capacity=%d, mapped length=%d", len(view), cap(view), len(mapping))
	}
	if !bytes.Equal(mapping, data[granularity:offset+length]) {
		t.Fatal("mapping did not start at the allocation-aligned offset")
	}
	if _, _, err := mmapQueryReadyBaseFileRange(file, int64(len(data))-1, 2); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("out-of-bounds mapping error=%v, want os.ErrInvalid", err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(view, data[offset:offset+length]) {
		t.Fatal("view did not retain the requested bytes after closing the file handle")
	}
}
