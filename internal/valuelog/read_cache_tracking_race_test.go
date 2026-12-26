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

	t.Run("non_blocking_probe_and_purge_skip_busy_file_and_manager_locks", func(t *testing.T) {
		dir := t.TempDir()
		id1 := writeGroupedSeg(dir, 1)
		id2 := writeGroupedSeg(dir, 2)

		registry := rootpublication.NewIdentityPinRegistry()
		m, err := NewManagerWithStableResourcePinRegistry(dir, registry)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()

		f1 := m.files[id1]
		f2 := m.files[id2]
		dirtyFile(f1)
		dirtyFile(f2)

		// Hold f1.cacheMu (simulating an active reader on f1): HasRetainedReadCaches
		// and PurgeReadCachesNonBlocking must both return immediately while still
		// purging uncontended f2.
		f1.cacheMu.Lock()
		probeDone := make(chan bool, 1)
		go func() {
			probeDone <- m.HasRetainedReadCaches()
		}()
		select {
		case got := <-probeDone:
			if !got {
				f1.cacheMu.Unlock()
				t.Fatal("expected HasRetainedReadCaches() == true when f1 is dirty and cacheMu is held")
			}
		case <-time.After(2 * time.Second):
			f1.cacheMu.Unlock()
			t.Fatal("HasRetainedReadCaches() blocked on f1.cacheMu")
		}

		purgeDone := make(chan struct{})
		go func() {
			defer close(purgeDone)
			m.PurgeReadCachesNonBlocking()
		}()
		select {
		case <-purgeDone:
		case <-time.After(2 * time.Second):
			f1.cacheMu.Unlock()
			t.Fatal("PurgeReadCachesNonBlocking() blocked on f1.cacheMu")
		}
		if f2.hasRetainedReadCaches() {
			f1.cacheMu.Unlock()
			t.Fatal("expected uncontended f2 to be purged while f1.cacheMu was held")
		}
		if got := m.dirtyReadCacheFiles.Load(); got != 1 {
			f1.cacheMu.Unlock()
			t.Fatalf("expected dirtyReadCacheFiles == 1 (busy f1 retained), got %d", got)
		}
		f1.cacheMu.Unlock()

		// Hold m.mu.Lock() (simulating segment registration/retirement): both
		// HasRetainedReadCaches and PurgeReadCachesNonBlocking must return immediately.
		m.mu.Lock()
		mgrProbeDone := make(chan bool, 1)
		go func() {
			mgrProbeDone <- m.HasRetainedReadCaches()
		}()
		select {
		case got := <-mgrProbeDone:
			if !got {
				m.mu.Unlock()
				t.Fatal("expected HasRetainedReadCaches() == true when m.mu is write-locked and dirtyReadCacheFiles > 0")
			}
		case <-time.After(2 * time.Second):
			m.mu.Unlock()
			t.Fatal("HasRetainedReadCaches() blocked on m.mu")
		}

		mgrPurgeDone := make(chan struct{})
		go func() {
			defer close(mgrPurgeDone)
			m.PurgeReadCachesNonBlocking()
		}()
		select {
		case <-mgrPurgeDone:
		case <-time.After(2 * time.Second):
			m.mu.Unlock()
			t.Fatal("PurgeReadCachesNonBlocking() blocked on m.mu")
		}
		m.mu.Unlock()

		// Once locks release, PurgeReadCachesNonBlocking reclaims f1 completely.
		m.PurgeReadCachesNonBlocking()
		if got := m.dirtyReadCacheFiles.Load(); got != 0 {
			t.Fatalf("dirtyReadCacheFiles after final PurgeReadCachesNonBlocking = %d, want 0", got)
		}
		if m.HasRetainedReadCaches() {
			t.Fatal("expected HasRetainedReadCaches() == false after final PurgeReadCachesNonBlocking")
		}
	})

	t.Run("concurrent_scratch_stash_never_clears_dirty_bit_while_scratch_retained", func(t *testing.T) {
		dir := t.TempDir()
		id1 := writeGroupedSeg(dir, 1)

		registry := rootpublication.NewIdentityPinRegistry()
		m, err := NewManagerWithStableResourcePinRegistry(dir, registry)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()

		f1 := m.files[id1]
		var stop atomic.Bool
		stasherDone := make(chan struct{})
		go func() {
			defer close(stasherDone)
			for !stop.Load() {
				buf := getDecodeScratch(2048)
				f1.stashDecodeScratch(buf)
			}
		}()

		for i := 0; i < 400; i++ {
			m.PurgeReadCachesNonBlocking()
		}
		stop.Store(true)
		<-stasherDone

		// If the final stash happened after the last purge, HasRetainedReadCaches()
		// MUST still report true (dirty bit synchronized under cacheMu+scratchMu),
		// and a final uncontended PurgeReadCachesNonBlocking() must reclaim it to 0.
		f1.scratchMu.Lock()
		retainedBufs, _ := f1.decodeScratchRetainedLocked()
		f1.scratchMu.Unlock()
		if retainedBufs > 0 && !m.HasRetainedReadCaches() {
			t.Fatalf("file retained %d scratch buffers while HasRetainedReadCaches() returned false", retainedBufs)
		}
		m.PurgeReadCachesNonBlocking()
		f1.scratchMu.Lock()
		retainedAfter, _ := f1.decodeScratchRetainedLocked()
		f1.scratchMu.Unlock()
		if retainedAfter != 0 || m.HasRetainedReadCaches() || m.dirtyReadCacheFiles.Load() != 0 {
			t.Fatalf("after final purge: retainedBufs=%d hasRetained=%v dirtyFiles=%d",
				retainedAfter, m.HasRetainedReadCaches(), m.dirtyReadCacheFiles.Load())
		}
	})

	t.Run("non_blocking_purge_skips_busy_grouped_frame_cache_slot_and_preserves_tracking", func(t *testing.T) {
		dir := t.TempDir()
		id1 := page.ValueLogFileID(1)
		w, err := NewWriter(SegmentPath(dir, id1), id1)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		w.SetBlockCompression(BlockCodecSnappy, true)
		ptrs, _, err := w.AppendFrameWithStats(0, nil, []Record{
			{RID: 101, Value: bytes.Repeat([]byte("grouped-cache-slot-lock-"), 32)},
			{RID: 102, Value: bytes.Repeat([]byte("grouped-cache-slot-lock-"), 32)},
		})
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrameWithStats: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Writer.Close: %v", err)
		}

		registry := rootpublication.NewIdentityPinRegistry()
		m, err := NewManagerWithStableResourcePinRegistry(dir, registry)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()
		m.SetGroupedFrameCacheEntries(16)
		m.SetGroupedFrameCacheMaxBytes(4 << 20)

		if _, err := m.ReadAppend(ptrs[0], nil); err != nil {
			t.Fatalf("ReadAppend: %v", err)
		}
		f1 := m.files[id1]
		gfc := f1.groupedFrameCache.Load()
		if gfc == nil || !gfc.hasRetainedData() {
			t.Fatalf("expected populated groupedFrameCache, got %v", gfc)
		}

		// Find the populated slot and hold its RLock (simulating an active reader
		// copying from slot.raw) while calling PurgeReadCachesNonBlocking.
		var lockedSlot *groupedFrameCacheSlot
		for i := range gfc.shards {
			s := &gfc.shards[i]
			s.mu.Lock()
			for j := range s.slots {
				if s.slots[j].valid {
					lockedSlot = &s.slots[j]
					lockedSlot.mu.RLock()
					break
				}
			}
			s.mu.Unlock()
			if lockedSlot != nil {
				break
			}
		}
		if lockedSlot == nil {
			t.Fatal("failed to locate valid groupedFrameCache slot")
		}

		purgeDone := make(chan struct{})
		go func() {
			defer close(purgeDone)
			m.PurgeReadCachesNonBlocking()
		}()
		select {
		case <-purgeDone:
		case <-time.After(2 * time.Second):
			lockedSlot.mu.RUnlock()
			t.Fatal("PurgeReadCachesNonBlocking blocked on busy groupedFrameCache slot.mu")
		}

		if f1.groupedFrameCache.Load() == nil || !m.HasRetainedReadCaches() || m.dirtyReadCacheFiles.Load() != 1 {
			lockedSlot.mu.RUnlock()
			t.Fatalf("busy groupedFrameCache tracking lost: gfc=%v hasRetained=%v dirtyFiles=%d",
				f1.groupedFrameCache.Load(), m.HasRetainedReadCaches(), m.dirtyReadCacheFiles.Load())
		}
		lockedSlot.mu.RUnlock()

		m.PurgeReadCachesNonBlocking()
		if f1.groupedFrameCache.Load() != nil || m.HasRetainedReadCaches() || m.dirtyReadCacheFiles.Load() != 0 {
			t.Fatalf("after releasing slot lock + purge: gfc=%v hasRetained=%v dirtyFiles=%d",
				f1.groupedFrameCache.Load(), m.HasRetainedReadCaches(), m.dirtyReadCacheFiles.Load())
		}
	})
}
