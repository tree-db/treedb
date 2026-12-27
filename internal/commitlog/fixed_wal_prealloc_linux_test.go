//go:build linux

package commitlog

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"treedb.dev/internal/rootpublication"
)

func requireLinuxFallocateSupport(t *testing.T, dir string) {
	t.Helper()
	probePath := filepath.Join(dir, ".falloc-probe")
	pf, err := os.OpenFile(probePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("open probe: %v", err)
	}
	supported, preErr := preallocateFixedWAL(pf, 64<<10)
	_ = pf.Close()
	_ = os.Remove(probePath)
	if preErr != nil || !supported {
		t.Skipf("TempDir does not support fallocate: supported=%v err=%v", supported, preErr)
	}
}

func countProcSelfMappingsUnderDir(t *testing.T, dir string) int {
	t.Helper()
	cleanDir := filepath.Clean(dir)
	f, err := os.Open("/proc/self/maps")
	if err != nil {
		t.Fatalf("open /proc/self/maps: %v", err)
	}
	defer f.Close()
	count := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if strings.Contains(sc.Text(), cleanDir) {
			count++
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan /proc/self/maps: %v", err)
	}
	return count
}

func driveRelaxedUntilAheadReady(t *testing.T, j *CommandJournal) *fixedWALAheadSlot {
	t.Helper()
	val := bytes.Repeat([]byte("r"), 256)
	for i := 0; i < 4000; i++ {
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed, 0, RawKVOpSet,
			[]byte("k"), val, uint64(i+1), true, false, nil, nil,
		); err != nil {
			t.Fatalf("relaxed append %d: %v", i, err)
		}
		j.mu.Lock()
		slot := j.fixedAhead
		j.mu.Unlock()
		if slot != nil {
			aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
				return s == slot && s.ready
			})
			return slot
		}
	}
	t.Fatal("relaxed appends did not start ahead reserve")
	return nil
}

func TestFixedWALAhead_MixedModeDurableRejectsFreshFallocatedButAdoptsRecycledV4(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}

	t.Run("durable_rejects_fresh_fallocated_reserve", func(t *testing.T) {
		dir := t.TempDir()
		requireLinuxFallocateSupport(t, dir)

		j, err := OpenCommandJournal(dir, CommandJournalOptions{
			SegmentTargetBytes: 64 << 20,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal: %v", err)
		}
		defer func() {
			if err := j.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if leaked := countProcSelfMappingsUnderDir(t, dir); leaked != 0 {
				t.Fatalf("leaked %d mappings under %s after Close", leaked, dir)
			}
		}()
		if j.writer == nil || j.writer.fixed == nil {
			t.Skip("filesystem does not use fixed WAL containers")
		}

		// Relaxed appends prepare a fresh fallocated TDBWAL4 ahead reserve.
		slot := driveRelaxedUntilAheadReady(t, j)
		j.mu.Lock()
		if !slot.freshFallocated || slot.reserve == nil || slot.reserve.state == nil || !slot.reserve.state.v4 {
			j.mu.Unlock()
			t.Fatalf("expected fresh fallocated TDBWAL4 ahead slot, got freshFallocated=%v state=%+v", slot.freshFallocated, slot.reserve.state)
		}
		preparedInfo, statErr := slot.reserve.file.Stat()
		firstPath := j.Path()
		j.mu.Unlock()
		if statErr != nil {
			t.Fatalf("stat ahead reserve: %v", statErr)
		}

		beforeStats := j.WriterDurabilityStats().FixedRotation

		// Now switch to durable appends to trigger a durable pressure rotation.
		durFrame := fixedWALLifecycleFrame(t, 64<<10)
		durFrame.Version = CommandFrameVersionV2
		durFrame.DurabilityClass = CommandDurabilityDurable
		for i := 0; j.Path() == firstPath && i < 128; i++ {
			if _, err := j.AppendCommand(durFrame); err != nil {
				t.Fatalf("durable append %d: %v", i, err)
			}
			if err := j.Flush(); err != nil {
				t.Fatalf("durable flush %d: %v", i, err)
			}
		}
		if j.Path() == firstPath {
			t.Fatal("durable appends did not rotate")
		}

		j.mu.Lock()
		activeInfo, activeStatErr := j.writer.f.Stat()
		activeFixed := j.writer.fixed
		j.mu.Unlock()
		if activeStatErr != nil {
			t.Fatalf("stat active rotated file: %v", activeStatErr)
		}
		if os.SameFile(preparedInfo, activeInfo) {
			t.Fatal("durable pressure rotation adopted a fresh fallocated relaxed reserve")
		}
		if activeFixed == nil || activeFixed.v4 || !activeFixed.tailZeroed {
			t.Fatalf("expected durable rotation to create TDBWAL3 (v4=false, tailZeroed=true), got %+v", activeFixed)
		}
		afterStats := j.WriterDurabilityStats().FixedRotation
		if afterStats.AheadMismatches <= beforeStats.AheadMismatches {
			t.Fatalf("expected ahead mismatch when rejecting fresh fallocated reserve: before=%+v after=%+v", beforeStats, afterStats)
		}
	})

	t.Run("durable_still_adopts_recycled_tdbwal4_reserve", func(t *testing.T) {
		dir := t.TempDir()
		requireLinuxFallocateSupport(t, dir)

		j, err := OpenCommandJournal(dir, CommandJournalOptions{
			SegmentTargetBytes: 64 << 20,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal: %v", err)
		}
		defer func() {
			if err := j.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if leaked := countProcSelfMappingsUnderDir(t, dir); leaked != 0 {
				t.Fatalf("leaked %d mappings under %s after Close", leaked, dir)
			}
		}()
		if j.writer == nil || j.writer.fixed == nil {
			t.Skip("filesystem does not use fixed WAL containers")
		}

		// Seed the recycle pool with a recycled 4x default fixed-WAL segment
		// (matching the relaxed 16 MiB-class stepped plan) so the relaxed ahead
		// worker adopts it (freshFallocated=false, v4=true).
		const recycledCap = int64(4 * fixedWALDefaultCapacity)
		seedPath := filepath.Join(filepath.Dir(j.Path()), "wal-seed-recycle.log")
		seedFile, err := os.OpenFile(seedPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("create seed recycle file: %v", err)
		}
		if _, err := writeInitializedFixedWALCancelableWithStoreID(seedFile, recycledCap, 0, nil); err != nil {
			_ = seedFile.Close()
			t.Fatalf("init seed recycle file: %v", err)
		}
		seedID, idErr := rootpublication.StableIdentityFromFile(seedFile)
		seedInfo, statErr := seedFile.Stat()
		_ = seedFile.Close()
		if idErr != nil || statErr != nil {
			t.Fatalf("seed identity/stat: idErr=%v statErr=%v", idErr, statErr)
		}
		stage, staged, err := StageRecycledFixedWALSegment(seedPath, seedID, recycledCap)
		if err != nil || !staged {
			t.Fatalf("StageRecycledFixedWALSegment: staged=%v err=%v", staged, err)
		}
		stage.Publish()

		slot := driveRelaxedUntilAheadReady(t, j)
		j.mu.Lock()
		if slot.freshFallocated || slot.reserve == nil || slot.reserve.state == nil || !slot.reserve.state.v4 {
			j.mu.Unlock()
			t.Fatalf("expected recycled TDBWAL4 ahead slot (freshFallocated=false, v4=true), got freshFallocated=%v state=%+v", slot.freshFallocated, slot.reserve.state)
		}
		firstPath := j.Path()
		j.mu.Unlock()

		// Durable pressure rotation (which asks for 8 MiB <= 16 MiB) must still
		// adopt the recycled TDBWAL4 reserve.
		durFrame := fixedWALLifecycleFrame(t, 64<<10)
		durFrame.Version = CommandFrameVersionV2
		durFrame.DurabilityClass = CommandDurabilityDurable
		for i := 0; j.Path() == firstPath && i < 128; i++ {
			if _, err := j.AppendCommand(durFrame); err != nil {
				t.Fatalf("durable append %d: %v", i, err)
			}
			if err := j.Flush(); err != nil {
				t.Fatalf("durable flush %d: %v", i, err)
			}
		}
		if j.Path() == firstPath {
			t.Fatal("durable appends did not rotate")
		}

		j.mu.Lock()
		activeInfo, activeStatErr := j.writer.f.Stat()
		activeFixed := j.writer.fixed
		j.mu.Unlock()
		if activeStatErr != nil {
			t.Fatalf("stat active rotated file: %v", activeStatErr)
		}
		if !os.SameFile(seedInfo, activeInfo) {
			t.Fatal("durable pressure rotation rejected a recycled TDBWAL4 reserve")
		}
		if activeFixed == nil || !activeFixed.v4 || activeFixed.tailZeroed {
			t.Fatalf("expected recycled TDBWAL4 (v4=true, tailZeroed=false), got %+v", activeFixed)
		}
	})
}

func TestFixedWALAhead_RotationDoesNotWaitForPrefaultWarmup(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir := t.TempDir()
	requireLinuxFallocateSupport(t, dir)

	origPrefault := fixedWALPrefaultChunkFn
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	var prefaultCalls atomic.Int32
	fixedWALPrefaultChunkFn = func(chunk []byte) error {
		prefaultCalls.Add(1)
		enteredOnce.Do(func() { close(entered) })
		<-release
		return origPrefault(chunk)
	}
	defer func() {
		releaseOnce.Do(func() { close(release) })
		fixedWALPrefaultChunkFn = origPrefault
	}()

	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournal: %v", err)
	}
	if j.writer == nil || j.writer.fixed == nil {
		_ = j.Close()
		t.Skip("filesystem does not use fixed WAL containers")
	}

	val := bytes.Repeat([]byte("w"), 256)
	var slot *fixedWALAheadSlot
	for i := 0; i < 4000; i++ {
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed, 0, RawKVOpSet,
			[]byte("k"), val, uint64(i+1), true, false, nil, nil,
		); err != nil {
			_ = j.Close()
			t.Fatalf("relaxed append %d: %v", i, err)
		}
		j.mu.Lock()
		slot = j.fixedAhead
		j.mu.Unlock()
		if slot != nil {
			break
		}
	}
	if slot == nil {
		_ = j.Close()
		t.Fatal("relaxed appends did not start ahead reserve")
	}

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		_ = j.Close()
		t.Fatal("prefault worker did not enter chunk warmup")
	}

	// Reserve must already be ready (initDone closed) while prefault is blocked.
	select {
	case <-slot.initDone:
	default:
		_ = j.Close()
		t.Fatal("initDone was not closed before optional prefault warmup")
	}
	j.mu.Lock()
	ready := slot.ready
	preparedInfo, statErr := slot.reserve.file.Stat()
	firstPath := j.Path()
	j.mu.Unlock()
	if !ready || statErr != nil {
		_ = j.Close()
		t.Fatalf("expected slot.ready=true while prefault blocked: ready=%v statErr=%v", ready, statErr)
	}

	beforeStats := j.WriterDurabilityStats().FixedRotation

	// Drive relaxed appends to rotate WHILE prefault is still blocked.
	rotStart := time.Now()
	for i := 5000; j.Path() == firstPath && i < 30000; i++ {
		if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
			CommandDurabilityRelaxed, 0, RawKVOpSet,
			[]byte("k"), val, uint64(i), true, false, nil, nil,
		); err != nil {
			_ = j.Close()
			t.Fatalf("relaxed append %d: %v", i, err)
		}
	}
	rotElapsed := time.Since(rotStart)
	if j.Path() == firstPath {
		_ = j.Close()
		t.Fatal("relaxed appends did not rotate")
	}
	if rotElapsed >= fixedWALAheadWaitTimeout/2 {
		_ = j.Close()
		t.Fatalf("rotation waited %v for blocked prefault warmup (timeout=%v)", rotElapsed, fixedWALAheadWaitTimeout)
	}

	j.mu.Lock()
	activeInfo, activeStatErr := j.writer.f.Stat()
	activeMmapLen := len(j.writer.fixed.mmap)
	j.mu.Unlock()
	if activeStatErr != nil {
		_ = j.Close()
		t.Fatalf("stat active file: %v", activeStatErr)
	}
	if !os.SameFile(preparedInfo, activeInfo) {
		_ = j.Close()
		t.Fatal("rotation did not adopt already-initialized reserve during blocked prefault")
	}
	if !slot.prefaultStop.Load() {
		_ = j.Close()
		t.Fatal("expected claim to signal prefaultStop")
	}
	if activeMmapLen == 0 {
		_ = j.Close()
		t.Fatal("expected writer to fall back cleanly to tryMapWritable when prefault was in flight")
	}
	afterStats := j.WriterDurabilityStats().FixedRotation
	if afterStats.AheadClaims <= beforeStats.AheadClaims || afterStats.SyncReserves != beforeStats.SyncReserves {
		_ = j.Close()
		t.Fatalf("unexpected rotation stats: before=%+v after=%+v", beforeStats, afterStats)
	}

	// Unblock prefault worker: it must exit after the current chunk without
	// touching the writer's mapping and unmap its own VMA cleanly.
	releaseOnce.Do(func() { close(release) })
	if err := j.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := prefaultCalls.Load(); got != 1 {
		t.Fatalf("expected prefault worker to stop after 1 blocked chunk, got %d chunks", got)
	}
	if leaked := countProcSelfMappingsUnderDir(t, dir); leaked != 0 {
		t.Fatalf("leaked %d mappings under %s after Close", leaked, dir)
	}
}

func TestFixedWALAhead_PrefaultedMappingTransferredAndNoLeakedVMAs(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}

	t.Run("transfers_prefaulted_mapping_on_claim", func(t *testing.T) {
		dir := t.TempDir()
		requireLinuxFallocateSupport(t, dir)

		j, err := OpenCommandJournal(dir, CommandJournalOptions{
			SegmentTargetBytes: 64 << 20,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal: %v", err)
		}
		if j.writer == nil || j.writer.fixed == nil {
			_ = j.Close()
			t.Skip("filesystem does not use fixed WAL containers")
		}

		slot := driveRelaxedUntilAheadReady(t, j)

		// Wait for background prefaulting to publish its writable mapping.
		deadline := time.Now().Add(5 * time.Second)
		var prefaultAddr uintptr
		for time.Now().Before(deadline) {
			slot.reserve.prefaultMu.Lock()
			if len(slot.reserve.prefaultMapped) > 0 {
				prefaultAddr = uintptr(unsafe.Pointer(&slot.reserve.prefaultMapped[0]))
			}
			slot.reserve.prefaultMu.Unlock()
			if prefaultAddr != 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if prefaultAddr == 0 {
			_ = j.Close()
			t.Fatal("expected background prefault to publish writable mapping on reserve")
		}

		firstPath := j.Path()
		val := bytes.Repeat([]byte("m"), 256)
		for i := 5000; j.Path() == firstPath && i < 30000; i++ {
			if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
				CommandDurabilityRelaxed, 0, RawKVOpSet,
				[]byte("k"), val, uint64(i), true, false, nil, nil,
			); err != nil {
				_ = j.Close()
				t.Fatalf("relaxed append %d: %v", i, err)
			}
		}
		if j.Path() == firstPath {
			_ = j.Close()
			t.Fatal("relaxed appends did not rotate")
		}

		j.mu.Lock()
		activeFixed := j.writer.fixed
		var activeAddr uintptr
		if activeFixed != nil && len(activeFixed.mmap) > 0 {
			activeAddr = uintptr(unsafe.Pointer(&activeFixed.mmap[0]))
		}
		j.mu.Unlock()
		if activeAddr != prefaultAddr {
			_ = j.Close()
			t.Fatalf("writer mmap addr=%#x want transferred prefault addr=%#x", activeAddr, prefaultAddr)
		}

		// Verify direct-mmap appends on the transferred mapping work cleanly and
		// Close unmaps everything with zero leaked VMAs.
		for i := 0; i < 32; i++ {
			if _, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
				CommandDurabilityRelaxed, 0, RawKVOpDelete,
				[]byte("k"), nil, uint64(100000+i), true, false, nil, nil,
			); err != nil {
				_ = j.Close()
				t.Fatalf("post-transfer relaxed append %d: %v", i, err)
			}
		}
		if err := j.Sync(); err != nil {
			_ = j.Close()
			t.Fatalf("Sync: %v", err)
		}
		if err := j.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if leaked := countProcSelfMappingsUnderDir(t, dir); leaked != 0 {
			t.Fatalf("leaked %d mappings under %s after Close", leaked, dir)
		}
	})

	t.Run("unmaps_on_cancel_dispose_and_publication_failure", func(t *testing.T) {
		dir := t.TempDir()
		requireLinuxFallocateSupport(t, dir)

		// 1. Cancellation after prefault publishes must unmap cleanly.
		j, err := OpenCommandJournal(dir, CommandJournalOptions{
			SegmentTargetBytes: 64 << 20,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal: %v", err)
		}
		if j.writer == nil || j.writer.fixed == nil {
			_ = j.Close()
			t.Skip("filesystem does not use fixed WAL containers")
		}
		slot := driveRelaxedUntilAheadReady(t, j)
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			slot.reserve.prefaultMu.Lock()
			hasMapped := len(slot.reserve.prefaultMapped) > 0
			slot.reserve.prefaultMu.Unlock()
			if hasMapped {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err := j.Close(); err != nil {
			t.Fatalf("Close after cancel: %v", err)
		}
		if leaked := countProcSelfMappingsUnderDir(t, dir); leaked != 0 {
			t.Fatalf("leaked %d mappings after cancelled ahead Close", leaked)
		}

		// 2. Direct disposal / mismatched state (publication failure path) must
		// unmap the prefaulted VMA without transferring it to another state.
		pubDir := t.TempDir()
		path := filepath.Join(pubDir, "reserve.wal")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		const capBytes = int64(64 << 10)
		state, err := writeFallocatedFixedWALCancelableWithStoreID(f, capBytes, 0, nil)
		if err != nil {
			_ = f.Close()
			t.Fatalf("writeFallocated: %v", err)
		}
		mapped, err := mapFixedWALWritable(f, capBytes)
		if err != nil || len(mapped) < int(capBytes) {
			_ = f.Close()
			t.Fatalf("mapFixedWALWritable: len=%d err=%v", len(mapped), err)
		}
		r := &fixedWALAheadReserve{state: state}
		r.publishPrefaultedMmap(mapped)

		// Mismatched target state must not adopt r's mapping.
		otherState := &fixedWAL{capacity: capBytes}
		otherState.adoptPrefaultedMmap(r)
		if otherState.mmap != nil {
			otherState.closeMmap()
			r.discardPrefaultedMmap()
			_ = f.Close()
			t.Fatal("mismatched fixedWAL state adopted unrelated reserve mapping")
		}
		if got := countProcSelfMappingsUnderDir(t, pubDir); got == 0 {
			r.discardPrefaultedMmap()
			_ = f.Close()
			t.Fatal("expected mapping to remain owned by reserve before dispose")
		}
		r.discardPrefaultedMmap()
		_ = f.Close()
		if leaked := countProcSelfMappingsUnderDir(t, pubDir); leaked != 0 {
			t.Fatalf("leaked %d mappings after reserve discard", leaked)
		}
	})
}
