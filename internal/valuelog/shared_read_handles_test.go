package valuelog

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
)

func TestSharedReadHandlesDedupAndOrderIndependentClose(t *testing.T) {
	dir := t.TempDir()
	id := page.ValueLogFileID(1)
	segPath := SegmentPath(dir, id)
	wantVal := bytes.Repeat([]byte("shared-fd-payload-"), 16)

	w, err := NewWriter(segPath, id)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	ptr, err := w.Append(0, nil, 1, wantVal)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Writer.Close: %v", err)
	}

	registry := rootpublication.NewIdentityPinRegistry()
	defer registry.Close()

	m1, err := NewManagerWithStableResourcePinRegistry(dir, registry)
	if err != nil {
		t.Fatalf("m1 NewManager: %v", err)
	}
	m2, err := NewManagerForBoundedRecoveryWithStableResourcePinRegistry(dir, registry)
	if err != nil {
		_ = m1.Close()
		t.Fatalf("m2 NewManager: %v", err)
	}
	m2.ShareReadHandles(m1)
	if err := m2.Refresh(); err != nil {
		_ = m2.Close()
		_ = m1.Close()
		t.Fatalf("m2 Refresh: %v", err)
	}

	m1.mu.RLock()
	f1 := m1.files[id]
	pool := m1.readHandles
	m1.mu.RUnlock()
	m2.mu.RLock()
	f2 := m2.files[id]
	m2.mu.RUnlock()

	if f1 == nil || f2 == nil {
		t.Fatalf("missing registered files: f1=%v f2=%v", f1, f2)
	}
	if f1.sharedFile == nil || f1.sharedFile != f2.sharedFile {
		t.Fatalf("expected m1 and m2 to share SharedReadFile: f1=%p f2=%p", f1.sharedFile, f2.sharedFile)
	}
	if f1.File != f2.File {
		t.Fatalf("expected m1 and m2 to share identical *os.File: f1=%p f2=%p", f1.File, f2.File)
	}
	sf := f1.sharedFile
	underlyingFile := sf.File()
	if got := sf.Refs(); got != 2 {
		t.Fatalf("expected refs=2 across m1+m2, got %d", got)
	}

	// Acquire two StableResourceTokens (mirroring durable root slot 0 and slot 1).
	reg := StableResourceRegistration{
		Kind:           rootpublication.ResourceValueLog,
		LogicalLane:    "db/value-log",
		Generation:     uint64(id),
		DiagnosticPath: filepath.Join("value_vlog", filepath.Base(segPath)),
		Reachability:   rootpublication.ReachabilityValueLogPointer,
		Digest:         sha256.Sum256([]byte("seg-1")),
		MetadataOwner:  registry.MetadataOwner(),
	}
	tok1, err := m1.StableResourceToken(id, reg)
	if err != nil {
		_ = m2.Close()
		_ = m1.Close()
		t.Fatalf("StableResourceToken(1): %v", err)
	}
	tok2, err := m1.StableResourceToken(id, reg)
	if err != nil {
		_ = tok1.ReleaseWithError()
		_ = m2.Close()
		_ = m1.Close()
		t.Fatalf("StableResourceToken(2): %v", err)
	}

	unixSharedTokens := runtime.GOOS == "linux" || runtime.GOOS == "darwin" || runtime.GOOS == "freebsd" || runtime.GOOS == "netbsd" || runtime.GOOS == "openbsd"
	if unixSharedTokens {
		if got := sf.Refs(); got != 4 {
			t.Fatalf("expected refs=4 across m1+m2+tok1+tok2 on %s, got %d", runtime.GOOS, got)
		}
	}

	// Close m1 FIRST: m2 reads and both tokens must remain valid.
	if err := m1.Close(); err != nil {
		t.Fatalf("m1.Close: %v", err)
	}
	gotVal, err := m2.Read(ptr)
	if err != nil {
		t.Fatalf("m2.Read after m1.Close: %v", err)
	}
	if !bytes.Equal(gotVal, wantVal) {
		t.Fatalf("m2.Read mismatch after m1.Close")
	}

	// Close m2 SECOND: both tokens must still have live pinned files.
	if err := m2.Close(); err != nil {
		t.Fatalf("m2.Close: %v", err)
	}
	if err := tok1.WithPinnedFile(func(f *os.File) error {
		_, err := f.Stat()
		return err
	}); err != nil {
		t.Fatalf("tok1.WithPinnedFile after m1+m2 close: %v", err)
	}
	if err := tok1.ReleaseWithError(); err != nil {
		t.Fatalf("tok1.ReleaseWithError: %v", err)
	}
	if err := tok2.WithPinnedFile(func(f *os.File) error {
		_, err := f.Stat()
		return err
	}); err != nil {
		t.Fatalf("tok2.WithPinnedFile after tok1 release: %v", err)
	}
	if err := tok2.ReleaseWithError(); err != nil {
		t.Fatalf("tok2.ReleaseWithError: %v", err)
	}

	// After the final owner releases, refs must be 0, OS FD closed, and pool empty.
	if got := sf.Refs(); got != 0 {
		t.Fatalf("expected refs=0 after all releases, got %d", got)
	}
	if _, err := underlyingFile.Stat(); err == nil {
		t.Fatal("expected underlying *os.File to be closed after final release")
	}
	pool.mu.Lock()
	remaining := len(pool.entries)
	pool.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected sharedReadFilePool empty after final release, got %d entries", remaining)
	}
}

func TestSharedReadHandlesConcurrentLifecycle(t *testing.T) {
	dir := t.TempDir()
	const segCount = 6
	ptrs := make([]page.ValuePtr, segCount)
	ids := make([]uint32, segCount)
	paths := make([]string, segCount)
	want := bytes.Repeat([]byte("concurrent-shared-fd"), 8)
	for i := 0; i < segCount; i++ {
		id := page.ValueLogFileID(uint32(i + 1))
		ids[i] = id
		paths[i] = SegmentPath(dir, id)
		w, err := NewWriter(paths[i], id)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", i, err)
		}
		ptr, err := w.Append(0, nil, uint64(i+1), want)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append(%d): %v", i, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close(%d): %v", i, err)
		}
		ptrs[i] = ptr
	}

	for round := 0; round < 8; round++ {
		registry := rootpublication.NewIdentityPinRegistry()
		m1, err := NewManagerForBoundedRecoveryWithStableResourcePinRegistry(dir, registry)
		if err != nil {
			t.Fatalf("round %d m1: %v", round, err)
		}
		m2, err := NewManagerForBoundedRecoveryWithStableResourcePinRegistry(dir, registry)
		if err != nil {
			_ = m1.Close()
			t.Fatalf("round %d m2: %v", round, err)
		}
		m2.ShareReadHandles(m1)
		pool := m1.readHandles

		var wg sync.WaitGroup
		for i := 0; i < segCount; i++ {
			i := i
			wg.Add(2)
			go func() {
				defer wg.Done()
				if err := m1.RegisterSegment(paths[i], ids[i]); err != nil {
					t.Errorf("round %d m1.RegisterSegment(%d): %v", round, i, err)
					return
				}
				if got, err := m1.Read(ptrs[i]); err != nil || !bytes.Equal(got, want) {
					t.Errorf("round %d m1.Read(%d): err=%v", round, i, err)
				}
			}()
			go func() {
				defer wg.Done()
				if err := m2.RegisterSegment(paths[i], ids[i]); err != nil {
					t.Errorf("round %d m2.RegisterSegment(%d): %v", round, i, err)
					return
				}
				if got, err := m2.Read(ptrs[i]); err != nil || !bytes.Equal(got, want) {
					t.Errorf("round %d m2.Read(%d): err=%v", round, i, err)
				}
			}()
		}
		wg.Wait()

		// Alternate close order across rounds.
		if round%2 == 0 {
			if err := m1.Close(); err != nil {
				t.Fatalf("round %d m1.Close: %v", round, err)
			}
			if err := m2.Close(); err != nil {
				t.Fatalf("round %d m2.Close: %v", round, err)
			}
		} else {
			if err := m2.Close(); err != nil {
				t.Fatalf("round %d m2.Close: %v", round, err)
			}
			if err := m1.Close(); err != nil {
				t.Fatalf("round %d m1.Close: %v", round, err)
			}
		}
		pool.mu.Lock()
		remaining := len(pool.entries)
		pool.mu.Unlock()
		registry.Close()
		if remaining != 0 {
			t.Fatalf("round %d: expected empty pool after close, got %d", round, remaining)
		}
	}
}
