package valuelog

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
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

func TestSharedReadHandlesDuplicateCandidateCloseFailureNoDoubleClose(t *testing.T) {
	dir := t.TempDir()
	id := page.ValueLogFileID(1)
	segPath := SegmentPath(dir, id)
	wantVal := bytes.Repeat([]byte("close-failure-payload"), 8)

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
	defer func() { _ = m1.Close() }()

	m2, err := NewManagerForBoundedRecoveryWithStableResourcePinRegistry(dir, registry)
	if err != nil {
		t.Fatalf("m2 NewManager: %v", err)
	}
	m2.ShareReadHandles(m1)

	wantCloseErr := errors.New("injected duplicate candidate close failure")
	var closeAttempts atomic.Int32
	m1.readHandles.mu.Lock()
	m1.readHandles.closeCandidate = func(f *os.File) error {
		closeAttempts.Add(1)
		_ = f.Close()
		return wantCloseErr
	}
	m1.readHandles.mu.Unlock()

	regErr := m2.RegisterSegment(segPath, id)
	if regErr == nil {
		t.Fatal("expected RegisterSegment to fail when duplicate candidate Close fails")
	}
	if !errors.Is(regErr, wantCloseErr) {
		t.Fatalf("expected error wrapping %q, got %v", wantCloseErr, regErr)
	}
	if errors.Is(regErr, os.ErrClosed) {
		t.Fatalf("unexpected spurious os.ErrClosed (double-close) in error: %v", regErr)
	}
	if got := closeAttempts.Load(); got != 1 {
		t.Fatalf("expected exactly 1 candidate close attempt, got %d", got)
	}

	// Verify m1's shared handle rolled back cleanly to refs=1 and remains readable.
	m1.mu.RLock()
	f1 := m1.files[id]
	m1.mu.RUnlock()
	if f1 == nil || f1.sharedFile == nil || f1.sharedFile.Refs() != 1 {
		t.Fatalf("expected m1 sharedFile refs=1 after rollback, got f1=%v", f1)
	}
	gotVal, err := m1.Read(ptr)
	if err != nil || !bytes.Equal(gotVal, wantVal) {
		t.Fatalf("m1.Read after m2 rollback failed: err=%v", err)
	}

	// Verify acquireOrInsert also preserves rollback existing.Release() errors.
	pool := newSharedReadFilePool()
	origFile, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("open origFile: %v", err)
	}
	ident, err := rootpublication.StableIdentityFromFile(origFile)
	if err != nil {
		_ = origFile.Close()
		t.Fatalf("StableIdentityFromFile: %v", err)
	}
	sf, err := pool.acquireOrInsert(ident, origFile)
	if err != nil || sf == nil {
		_ = origFile.Close()
		t.Fatalf("initial acquireOrInsert: sf=%v err=%v", sf, err)
	}
	dupFile, err := os.Open(segPath)
	if err != nil {
		_ = sf.Release()
		t.Fatalf("open dupFile: %v", err)
	}
	pool.closeCandidate = func(f *os.File) error {
		_ = f.Close()
		// Close origFile and drop original ref so existing.Release() becomes the
		// final release and observes os.ErrClosed.
		_ = origFile.Close()
		_ = sf.Release()
		return wantCloseErr
	}
	_, rollbackErr := pool.acquireOrInsert(ident, dupFile)
	if !errors.Is(rollbackErr, wantCloseErr) || !errors.Is(rollbackErr, os.ErrClosed) {
		t.Fatalf("expected rollback error to preserve both candidate close error and existing.Release() error, got %v", rollbackErr)
	}
}

func TestSharedReadHandlesSharesHiddenUnpublishedSegments(t *testing.T) {
	dir := t.TempDir()
	registry := rootpublication.NewIdentityPinRegistry()
	defer registry.Close()

	m1, err := NewManagerWithStableResourcePinRegistry(dir, registry)
	if err != nil {
		t.Fatalf("m1 NewManager: %v", err)
	}
	defer func() { _ = m1.Close() }()
	m2, err := NewManagerForBoundedRecoveryWithStableResourcePinRegistry(dir, registry)
	if err != nil {
		t.Fatalf("m2 NewManager: %v", err)
	}
	defer func() { _ = m2.Close() }()

	// Pre-hide a segment on m2 before attaching to m1 to verify mergeFrom.
	preID, err := EncodeFileID(253, 99)
	if err != nil {
		t.Fatalf("EncodeFileID(preID): %v", err)
	}
	m2.HideUnpublishedSegment(preID)
	m2.ShareReadHandles(m1)
	if !m1.IsUnpublishedSegment(preID) || !m2.IsUnpublishedSegment(preID) {
		t.Fatalf("expected pre-existing hidden mark merged across managers")
	}
	m1.UnhideUnpublishedSegment(preID)
	if m1.IsUnpublishedSegment(preID) || m2.IsUnpublishedSegment(preID) {
		t.Fatalf("expected merged hidden mark released across managers")
	}

	// Simulate host185 value-l253-000012.log lifecycle:
	// hide on primary -> create unpublished -> layered reader Refresh skips ->
	// remove & unhide -> recreate new inode at same path/ID -> Refresh succeeds.
	id, err := EncodeFileID(253, 12)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 12): %v", err)
	}
	segPath := filepath.Join(dir, "value-l253-000012.log")

	m1.HideUnpublishedSegment(id)
	if !m2.IsUnpublishedSegment(id) {
		t.Fatalf("expected layered manager m2 to observe hidden mark from m1")
	}

	w1, err := NewWriter(segPath, id)
	if err != nil {
		t.Fatalf("NewWriter(unpublished): %v", err)
	}
	if _, err := w1.Append(0, nil, 1, bytes.Repeat([]byte("unpublished-"), 32)); err != nil {
		_ = w1.Close()
		t.Fatalf("Append(unpublished): %v", err)
	}
	if err := w1.Close(); err != nil {
		t.Fatalf("w1.Close: %v", err)
	}

	// Concurrent/layered Refresh must skip the hidden unpublished file.
	if err := m2.Refresh(); err != nil {
		t.Fatalf("m2.Refresh while unpublished hidden: %v", err)
	}
	m2.mu.RLock()
	_, leaked := m2.files[id]
	m2.mu.RUnlock()
	if leaked {
		t.Fatalf("m2.Refresh opened hidden unpublished segment %d", id)
	}

	// Abort cleanup: unlink and unhide.
	if err := os.Remove(segPath); err != nil {
		t.Fatalf("os.Remove(unpublished): %v", err)
	}
	m1.UnhideUnpublishedSegment(id)
	if m2.IsUnpublishedSegment(id) {
		t.Fatalf("expected hidden mark cleared on m2 after m1 unhide")
	}

	// Recreate a new segment (new inode) at the exact same lane/seq path.
	wantVal := bytes.Repeat([]byte("published-reused-seq-"), 24)
	w2, err := NewWriter(segPath, id)
	if err != nil {
		t.Fatalf("NewWriter(reused): %v", err)
	}
	ptr2, err := w2.Append(0, nil, 2, wantVal)
	if err != nil {
		_ = w2.Close()
		t.Fatalf("Append(reused): %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("w2.Close: %v", err)
	}

	if err := m2.Refresh(); err != nil {
		t.Fatalf("m2.Refresh after seq reuse: %v", err)
	}
	gotVal, err := m2.Read(ptr2)
	if err != nil {
		t.Fatalf("m2.Read(ptr2): %v", err)
	}
	if !bytes.Equal(gotVal, wantVal) {
		t.Fatalf("m2.Read(ptr2) mismatch after seq reuse")
	}

	// Verify reattaching m2 from m1's group to a different group m3 does not
	// copy m1's active hidden marks into m3.
	m3, err := NewManagerWithStableResourcePinRegistry(dir, registry)
	if err != nil {
		t.Fatalf("m3 NewManager: %v", err)
	}
	defer func() { _ = m3.Close() }()
	crossID, err := EncodeFileID(253, 14)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 14): %v", err)
	}
	m1.HideUnpublishedSegment(crossID)
	m2.ShareReadHandles(m3)
	if m3.IsUnpublishedSegment(crossID) {
		t.Fatalf("cross-group ShareReadHandles leaked m1 hidden mark into m3")
	}
	// Rejected m2.ShareReadHandles(m3) must leave m3 unattached so it can still
	// perform its first attachment to m1's group.
	m3.ShareReadHandles(m1)
	if !m3.IsUnpublishedSegment(crossID) {
		t.Fatalf("expected m3 to attach to m1 after rejected cross-group call")
	}
	m1.UnhideUnpublishedSegment(crossID)
	if m1.IsUnpublishedSegment(crossID) || m2.IsUnpublishedSegment(crossID) || m3.IsUnpublishedSegment(crossID) {
		t.Fatalf("expected hidden mark released cleanly across all managers")
	}

	// Concurrent hide -> create -> remove -> unhide on the same path/ID while
	// m2 repeatedly calls Refresh must never leak the unpublished file or
	// fail with path was rebound.
	raceID, err := EncodeFileID(253, 13)
	if err != nil {
		t.Fatalf("EncodeFileID(253, 13): %v", err)
	}
	racePath := filepath.Join(dir, "value-l253-000013.log")
	stop := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer close(stop)
		for i := 0; i < 32; i++ {
			m1.HideUnpublishedSegment(raceID)
			w, err := NewWriter(racePath, raceID)
			if err != nil {
				m1.UnhideUnpublishedSegment(raceID)
				errCh <- err
				return
			}
			_, appendErr := w.Append(0, nil, uint64(100+i), bytes.Repeat([]byte("race-"), 16))
			closeErr := w.Close()
			rmErr := os.Remove(racePath)
			m1.UnhideUnpublishedSegment(raceID)
			if err := errors.Join(appendErr, closeErr, rmErr); err != nil {
				errCh <- err
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := m2.Refresh(); err != nil {
				errCh <- err
				return
			}
			m2.mu.RLock()
			_, leaked := m2.files[raceID]
			m2.mu.RUnlock()
			if leaked {
				errCh <- errors.New("concurrent Refresh opened hidden unpublished race segment")
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent hide/create/remove/Refresh failed: %v", err)
	}
}
