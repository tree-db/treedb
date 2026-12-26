package valuelog

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
)

func TestReadCacheTracking_SynchronizesPausedMarkAndClearWithRetirement(t *testing.T) {
	if got := unsafe.Sizeof(File{}); got != 3128 {
		t.Fatalf("unsafe.Sizeof(File{}) = %d, want 3128", got)
	}

	writeGroupedSeg := func(dir string, rawSeq uint32) uint32 {
		id := page.ValueLogFileID(rawSeq)
		w, err := NewWriter(SegmentPath(dir, id), id)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", rawSeq, err)
		}
		w.SetBlockCompression(BlockCodecSnappy, false)
		records := []Record{
			{RID: uint64(rawSeq)*10 + 1, Value: bytes.Repeat([]byte{byte(0x30 + rawSeq)}, 512)},
			{RID: uint64(rawSeq)*10 + 2, Value: bytes.Repeat([]byte{byte(0x40 + rawSeq)}, 512)},
		}
		if _, err := w.AppendFrame(0, nil, records); err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame(%d): %v", rawSeq, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Writer.Close(%d): %v", rawSeq, err)
		}
		return id
	}

	dirtyFile := func(f *File) {
		f.scratchMu.Lock()
		f.decodeScratch = make([]byte, 1024)
		f.scratchMu.Unlock()
		f.markReadCacheDirty()
	}

	t.Run("paused_mark_racing_with_retirement_never_hides_other_dirty_file", func(t *testing.T) {
		dir := t.TempDir()
		id1 := writeGroupedSeg(dir, 1)
		id2 := writeGroupedSeg(dir, 2)

		registry := rootpublication.NewIdentityPinRegistry()
		m, err := NewManagerWithStableResourcePinRegistry(dir, registry)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()
		m.SetGroupedFrameCacheEntries(16)
		m.SetGroupedFrameCacheMaxBytes(4 << 20)

		f1 := m.files[id1]
		f2 := m.files[id2]
		if f1 == nil || f2 == nil {
			t.Fatalf("missing registered files: f1=%v f2=%v", f1, f2)
		}

		// Populate f2's decode scratch first so dirtyReadCacheFiles == 1.
		dirtyFile(f2)
		if got := m.dirtyReadCacheFiles.Load(); got != 1 {
			t.Fatalf("dirtyReadCacheFiles after dirtying f2 = %d, want 1", got)
		}

		// Pause f1 inside markReadCacheDirty while holding fileReadCacheLockBit,
		// then retire f1 concurrently and verify dirtyReadCacheFiles never drops
		// to 0 while f2 remains dirty.
		markEntered := make(chan struct{})
		markRelease := make(chan struct{})
		var hooked atomic.Bool
		hookFn := func() {
			if hooked.CompareAndSwap(false, true) {
				close(markEntered)
				<-markRelease
			}
		}
		readCacheMarkHookForTest.Store(&hookFn)
		defer readCacheMarkHookForTest.Store(nil)

		markDone := make(chan struct{})
		go func() {
			defer close(markDone)
			dirtyFile(f1)
		}()
		<-markEntered

		retireDone := make(chan error, 1)
		go func() {
			retireDone <- m.RemoveSegmentForce(id1)
		}()

		// Give RemoveSegmentForce time to acquire m.mu.Lock() and wait on f1's
		// lockReadCacheState inside detachSegmentLocked; dirtyReadCacheFiles (the
		// lock-free manager fast-path counter) must never dip below 1 while f2 is dirty.
		for i := 0; i < 20; i++ {
			if got := m.dirtyReadCacheFiles.Load(); got < 1 {
				close(markRelease)
				t.Fatalf("dirtyReadCacheFiles dipped to %d while f2 remained dirty", got)
			}
			time.Sleep(500 * time.Microsecond)
		}

		close(markRelease)
		<-markDone
		if err := <-retireDone; err != nil {
			t.Fatalf("RemoveSegmentForce(id1): %v", err)
		}

		if got := m.dirtyReadCacheFiles.Load(); got != 1 {
			t.Fatalf("dirtyReadCacheFiles after f1 retirement = %d, want 1 (f2 only)", got)
		}
		if !m.HasRetainedReadCaches() {
			t.Fatal("expected HasRetainedReadCaches() == true for f2 after f1 retirement")
		}
		m.ClearGroupedFrameCache()
		if got := m.dirtyReadCacheFiles.Load(); got != 0 {
			t.Fatalf("dirtyReadCacheFiles after ClearGroupedFrameCache = %d, want 0", got)
		}
		if m.HasRetainedReadCaches() {
			t.Fatal("expected HasRetainedReadCaches() == false after ClearGroupedFrameCache")
		}
	})

	t.Run("paused_purge_clear_racing_with_retirement_and_detach_producer_metadata", func(t *testing.T) {
		dir := t.TempDir()
		id1 := writeGroupedSeg(dir, 1)

		registry := rootpublication.NewIdentityPinRegistry()
		m, err := NewManagerWithStableResourcePinRegistry(dir, registry)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()
		m.SetGroupedFrameCacheEntries(16)
		m.SetGroupedFrameCacheMaxBytes(4 << 20)

		f1 := m.files[id1]
		if f1 == nil {
			t.Fatal("missing registered f1")
		}
		dirtyFile(f1)
		if got := m.dirtyReadCacheFiles.Load(); got != 1 {
			t.Fatalf("dirtyReadCacheFiles = %d, want 1", got)
		}

		clearEntered := make(chan struct{})
		clearRelease := make(chan struct{})
		var hooked atomic.Bool
		hookFn := func() {
			if hooked.CompareAndSwap(false, true) {
				close(clearEntered)
				<-clearRelease
			}
		}
		readCacheClearHookForTest.Store(&hookFn)
		defer readCacheClearHookForTest.Store(nil)

		clearDone := make(chan struct{})
		go func() {
			defer close(clearDone)
			m.ClearGroupedFrameCache()
		}()
		<-clearEntered

		retireDone := make(chan error, 1)
		go func() {
			retireDone <- m.RemoveSegmentForce(id1)
		}()
		time.Sleep(5 * time.Millisecond)

		close(clearRelease)
		<-clearDone
		if err := <-retireDone; err != nil {
			t.Fatalf("RemoveSegmentForce(id1): %v", err)
		}
		if got := m.dirtyReadCacheFiles.Load(); got != 0 {
			t.Fatalf("dirtyReadCacheFiles after concurrent clear+retire = %d, want 0", got)
		}
		if m.HasRetainedReadCaches() {
			t.Fatal("expected HasRetainedReadCaches() == false after concurrent clear+retire")
		}
	})
}
