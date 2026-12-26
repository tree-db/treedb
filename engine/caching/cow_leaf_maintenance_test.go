package caching

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

type privateCOWLeafGCResult struct {
	packet <-chan struct{}
	stats  backenddb.LeafGenerationGCStats
}

// This adapter pauses the actual named backend operation immediately after its
// physical publication, before the cache can adopt that basis. Backend copy's
// own writeMu split is separately exercised by its maintained copy-hook tests.
type privateCOWPackHeldBackend struct {
	*backenddb.DB
	published       chan backenddb.LeafGenerationPackRunOnceStats
	release         chan struct{}
	failure         error
	gcFailure       error
	gcDeleted       int
	fallbackFailure error
	calls           int
	gcCalls         int
	last            backenddb.LeafGenerationPackRunOnceStats
	lastOpts        backenddb.LeafGenerationPackFromPlanOptions
	packPacket      chan (<-chan struct{})
	gcCompleted     chan privateCOWLeafGCResult
	forceNoop       bool
	hideRanOnError  bool
	overrideDebt    bool
	debtGenerations int
	debtBytes       int64
}

func (b *privateCOWPackHeldBackend) LeafGenerationSealedDebt() (int, int64) {
	if b.overrideDebt {
		return b.debtGenerations, b.debtBytes
	}
	return b.DB.LeafGenerationSealedDebt()
}

func (b *privateCOWPackHeldBackend) LeafGenerationSealedCount() int {
	if b.overrideDebt {
		return b.debtGenerations
	}
	return b.DB.LeafGenerationSealedCount()
}

func (b *privateCOWPackHeldBackend) LeafGenerationPackRunOnceForPrivateCOW(owner *transactionowner.Owner, ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
	b.calls++
	b.lastOpts = opts
	if b.forceNoop {
		b.last = backenddb.LeafGenerationPackRunOnceStats{SkipReason: "test: no remaining pack candidate"}
		return b.last, b.failure
	}
	stats, err := b.DB.LeafGenerationPackRunOnceForPrivateCOW(owner, ctx, opts)
	b.last = stats
	if b.packPacket != nil {
		b.packPacket <- ctx.Done()
	}
	if b.published != nil {
		b.published <- stats
		select {
		case <-b.release:
		case <-ctx.Done():
			return stats, errors.Join(err, ctx.Err())
		}
	}
	err = errors.Join(err, b.failure)
	if err != nil && b.hideRanOnError {
		// The real RunOnce wrapper can return before assigning Ran when the
		// selected pack accepted a root and then reported a finalization error.
		stats.Ran = false
	}
	return stats, err
}

func (b *privateCOWPackHeldBackend) CommandWALCheckpointFallbackNeedsRefresh(basis backenddb.StateToken) (bool, error) {
	if b.fallbackFailure != nil {
		return false, b.fallbackFailure
	}
	return b.DB.CommandWALCheckpointFallbackNeedsRefresh(basis)
}

func (b *privateCOWPackHeldBackend) LeafGenerationGC(ctx context.Context, opts backenddb.LeafGenerationGCOptions) (backenddb.LeafGenerationGCStats, error) {
	b.gcCalls++
	stats, err := b.DB.LeafGenerationGC(ctx, opts)
	if b.gcDeleted > 0 {
		stats.GenerationsDeleted = b.gcDeleted
	}
	err = errors.Join(err, b.gcFailure)
	if b.gcCompleted != nil {
		b.gcCompleted <- privateCOWLeafGCResult{packet: ctx.Done(), stats: stats}
	}
	return stats, err
}

func privateCOWPackFixture(t *testing.T) (*DB, *privateCOWPackHeldBackend) {
	t.Helper()
	return privateCOWPackFixtureWithOptions(t, false)
}

func privateCOWPackFixtureWithOptions(t *testing.T, disableTwigLog bool) (*DB, *privateCOWPackHeldBackend) {
	t.Helper()
	// No background work in the fixture; the actual periodic entrypoint below
	// is enabled only after all fixture setup has finished.
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	t.Setenv(envEnableLeafGenerationPackMaintenance, "0")
	dir := t.TempDir()
	// Handoff and retirement require multiple real leaf writers. Auto
	// admission otherwise caps workers at the detected physical core count.
	if prev := runtime.GOMAXPROCS(0); prev < 2 {
		runtime.GOMAXPROCS(2)
		t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	}
	native, err := backenddb.Open(backenddb.Options{
		Dir: filepath.Join(dir, "backend"), CommandWAL: true, Durability: backenddb.DurabilityWALOnRelaxed,
		DisableBackgroundPrune: true, IndexOuterLeavesInValueLog: true, FlushApplyConcurrency: 2,
		DisableTwigLog: disableTwigLog,
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := native.BindPrivateCOWOwner(owner); err != nil {
		t.Fatal(err)
	}
	cache, err := Open(dir, native, Options{TransactionOwner: owner, MemtableMode: "cow_ordered", ExternalCommandWAL: true,
		MemtableShards: 2, FlushThreshold: 1 << 30, IndexOuterLeavesInValueLog: true,
		ValueLogCompression: uint8(vlogCompressionOff), ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold), ValueLogGenerationLeafSegmentTargetBytes: 8 << 20})
	if err != nil {
		_ = native.Close()
		t.Fatal(err)
	}
	if err := native.BindNativeSemanticBridge(owner, cache); err != nil {
		t.Fatal(err)
	}
	cache.testSkipVlogCheckpointKick = true
	skipRetainedPrune(cache)
	held := &privateCOWPackHeldBackend{DB: native}
	cache.backend = held
	t.Cleanup(func() {
		if !cache.closing.Load() {
			_ = cache.Close()
		}
	})
	return cache, held
}

func privateCOWPackWrite(t *testing.T, cache *DB, disk *backenddb.DB, round, count int) {
	t.Helper()
	b := cache.NewBatchWithSize(4096)
	defer b.Close()
	for i := 0; i < count; i++ {
		if err := b.Set([]byte(fmt.Sprintf("pack-%05d", i)), bytes.Repeat([]byte{byte(round)}, 128)); err != nil {
			t.Fatal(err)
		}
	}
	// This is the maintained ordinary external-command-WAL public adapter seam,
	// including real revisions, command append, installed receipt and ACK.
	f := &cowPressureRolloverFixture{db: cache, backend: disk}
	if err := f.write(b, true, nil); err != nil {
		t.Fatal(err)
	}
}

func preparePrivateCOWPack(t *testing.T, cache *DB, disk *backenddb.DB) {
	t.Helper()
	privateCOWPackWrite(t, cache, disk, 1, 4096)
	if err := cache.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Seal one genuinely partly-live source rather than making every tiny
	// segment wholly live/dead by replacing alternating keys in every leaf.
	cache.leafLog.vlogMu.Lock()
	rotateErr := cache.rotateValueLogMuHeld(&cache.leafLog)
	cache.leafLog.vlogMu.Unlock()
	if rotateErr != nil {
		t.Fatal(rotateErr)
	}
	for round := 2; round <= 4; round++ {
		privateCOWPackWrite(t, cache, disk, round, 2048)
		if err := cache.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	t.Setenv(envDisableVlogGenerationLoop, "0")
}

func TestPrivateCOWLeafPackPreservesConcurrentWALWritesAndHeldCut(t *testing.T) {
	for _, frozen := range []bool{false, true} {
		t.Run(fmt.Sprintf("frozen=%t", frozen), func(t *testing.T) {
			testPrivateCOWLeafPackPreservesConcurrentWALWritesAndHeldCut(t, frozen)
		})
	}
}

func testPrivateCOWLeafPackPreservesConcurrentWALWritesAndHeldCut(t *testing.T, frozen bool) {
	requireLeafGenerationPackPromotionSupport(t)
	cache, backend := privateCOWPackFixture(t)
	preparePrivateCOWPack(t, cache, backend.DB)
	held := cache.AcquireSnapshot()
	if held == nil {
		t.Fatal("missing original COW snapshot")
	}
	defer held.Close()
	before := cache.cow.retainCut()
	if before == nil {
		t.Fatal("missing opening cut")
	}
	originalBasis := before.basis
	originalLogical := before.basis.logicalSeq
	originalState, _ := before.basis.snapshot.StateToken()
	if err := cache.cow.releaseCut(before); err != nil {
		t.Fatal(err)
	}
	backend.published = make(chan backenddb.LeafGenerationPackRunOnceStats, 1)
	backend.release = make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(backend.release) }) }
	done := make(chan error, 1)
	go func() { _, err := cache.runPrivateCOWLeafPackSlice(); done <- err }()
	joined := false
	var writer chan error
	writerJoined := false
	defer func() {
		release()
		if !joined {
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Error("maintenance did not join")
			}
		}
		if writer != nil && !writerJoined {
			select {
			case <-writer:
			case <-time.After(10 * time.Second):
				t.Error("foreground writer did not join")
			}
		}
	}()
	select {
	case stats := <-backend.published:
		if !stats.Ran || stats.Pack.BytesCopied == 0 {
			t.Fatalf("fixture did not physically pack: %+v", stats)
		}
	case err := <-done:
		joined = true
		t.Fatalf("maintenance exited before publication hold: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("no real pack publication")
	}
	if cache.maintenanceActive.Load() {
		t.Fatal("private copy acquired full cache admission fence")
	}
	writer = make(chan error, 1)
	go func() {
		b := cache.NewBatchWithSize(1)
		defer b.Close()
		if err := b.Set([]byte("new-during-pack"), []byte("retained")); err != nil {
			writer <- err
			return
		}
		f := &cowPressureRolloverFixture{db: cache, backend: backend.DB}
		writer <- f.write(b, true, nil)
	}()
	select {
	case err := <-writer:
		writerJoined = true
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ordinary COW/WAL writer blocked by private maintenance")
	}
	if frozen {
		if err := cache.rolloverCOWForFlush(); err != nil {
			t.Fatal(err)
		}
	}
	nextLSN := backend.DB.CommandWALNextLSN()
	release()
	select {
	case err := <-done:
		joined = true
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("basis adoption did not join")
	}
	current := cache.cow.retainCut()
	if current == nil {
		t.Fatal("missing successor cut")
	}
	if current.basis == originalBasis {
		t.Error("physically changed basis was not adopted")
	}
	if current.basis.logicalSeq != originalLogical {
		t.Errorf("physical adoption relabeled logical basis: got %d want %d", current.basis.logicalSeq, originalLogical)
	}
	if frozen && len(current.frozen) == 0 {
		t.Error("physical maintenance consumed frozen suffix")
	}
	if err := cache.cow.releaseCut(current); err != nil {
		t.Fatal(err)
	}
	if got, err := cache.Get([]byte("new-during-pack")); err != nil || string(got) != "retained" {
		t.Fatalf("new source lost: %q %v", got, err)
	}
	if got, err := held.Get([]byte("pack-00000")); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{4}, 128)) {
		t.Fatalf("old snapshot changed: %x %v", got, err)
	}
	state, live := backend.DB.StateToken()
	if !live || state.AppliedCommandLSN != originalState.AppliedCommandLSN || state.MaxEntryRevision != originalState.MaxEntryRevision || backend.DB.CommandWALNextLSN() != nextLSN {
		t.Fatalf("physical maintenance changed logical endpoint: %+v original=%+v next=%d want=%d", state, originalState, backend.DB.CommandWALNextLSN(), nextLSN)
	}
	needed, err := backend.DB.CommandWALCheckpointFallbackNeedsRefresh(state)
	if err != nil || needed != frozen {
		t.Fatalf("post-pack fallback needs refresh=%t err=%v want=%t before another checkpoint", needed, err, frozen)
	}
	if err := cache.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if got, err := backend.DB.Get([]byte("new-during-pack")); err != nil || string(got) != "retained" {
		t.Fatalf("post-pack checkpoint: %q %v", got, err)
	}
}

func TestPrivateCOWLeafPackDefaultsOptOutAndNoProgressBackoff(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	} // restore is already registered by the fixture
	if !cache.privateCOWLeafPackEnabled() {
		t.Fatal("eligible ordinary WAL-on private COW path not enabled")
	}
	for _, mode := range []string{"0", "false"} {
		t.Setenv(envEnableLeafGenerationPackMaintenance, mode)
		if cache.privateCOWLeafPackEnabled() {
			t.Fatalf("explicit opt-out %q ignored", mode)
		}
	}
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	cache.SetMaintenancePhase(MaintenancePhaseRestore)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); attempted || err != nil || backend.calls != 0 {
		t.Fatalf("restore admitted maintenance: %t %v calls%d", attempted, err, backend.calls)
	}
	cache.SetMaintenancePhase(MaintenancePhaseSteady)
	pause := filepath.Join(t.TempDir(), "pause")
	if err := os.WriteFile(pause, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(envVlogGenerationMaintenancePauseFile, pause)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); attempted || err != nil || backend.calls != 0 {
		t.Fatalf("explicit pause ignored: %t %v", attempted, err)
	}
	if err := os.Remove(pause); err != nil {
		t.Fatal(err)
	}
	if reached := cache.maybeRunPeriodicVlogGenerationMaintenance(false); !reached || backend.calls != 1 {
		t.Fatalf("default periodic route missed named owner: reached%t calls%d", reached, backend.calls)
	}
	if backend.last.Ran || backend.gcCalls != 1 {
		t.Fatalf("no-op planner did not reach actual GC: ran%t GC%d", backend.last.Ran, backend.gcCalls)
	}
	calls := backend.calls
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); attempted || err != nil || backend.calls != calls {
		t.Fatalf("no-progress pass did not back off: %t %v calls%d", attempted, err, backend.calls)
	}
	cache.flushMu.Lock()
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	attempted, err := cache.runPrivateCOWLeafPackSlice()
	cache.flushMu.Unlock()
	if attempted || err != nil {
		t.Fatalf("background work queued behind flush owner: %t %v", attempted, err)
	}
	t.Setenv(envDisableVlogGenerationLoop, "1")
	if cache.privateCOWLeafPackEnabled() {
		t.Fatal("global loop disable ignored")
	}
}

func TestPrivateCOWLeafPackAcceptedErrorStillAdoptsBasis(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	cache, backend := privateCOWPackFixture(t)
	preparePrivateCOWPack(t, cache, backend.DB)
	failure := errors.New("report after actual durable leaf pack")
	backend.failure = failure
	attempted, err := cache.runPrivateCOWLeafPackSlice()
	if !backend.last.Ran || backend.last.Pack.BytesCopied == 0 {
		t.Fatalf("fixture did not physically pack before error: %+v", backend.last)
	}
	if !attempted || !errors.Is(err, failure) || cache.cow.refreshRequired.Load() {
		t.Fatalf("accepted-error handoff: attempted%t err%v refresh%t", attempted, err, cache.cow.refreshRequired.Load())
	}
	cut := cache.cow.retainCut()
	if cut == nil {
		t.Fatal("accepted-error handoff lost current cut")
	}
	adopted, live := cut.basis.snapshot.StateToken()
	actual, actualLive := backend.DB.StateToken()
	if !live || !actualLive || adopted != actual {
		t.Errorf("accepted-error handoff did not install exact backend Snapshot: adopted=%+v actual=%+v", adopted, actual)
	}
	if err := cache.cow.releaseCut(cut); err != nil {
		t.Fatal(err)
	}
	if got, err := cache.Get([]byte("pack-03000")); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{1}, 128)) {
		t.Fatalf("old live value lost: %x %v", got, err)
	}
}

// A logical capacity reservation is deliberately sparse: this exercises the
// whole-input admission cliff without allocating or reading four GiB of data.
// The existing live leaf fixture still has to pack and reach its real GC.
func TestPrivateCOWLeafPackLargeInputDoesNotDisableDefaultMaintenance(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	cache, backend := privateCOWPackFixture(t)
	preparePrivateCOWPack(t, cache, backend.DB)
	reservation := filepath.Join(backend.DB.Dir(), "capacity-reservation.test")
	f, err := os.OpenFile(reservation, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	truncateErr := f.Truncate((4 << 30) + 1)
	closeErr := f.Close()
	if truncateErr != nil || closeErr != nil {
		t.Fatal(errors.Join(truncateErr, closeErr))
	}
	// Corroborate that this exact input exceeds the old diagnostic-style cap.
	_, err = backend.DB.LeafGenerationPlan(context.Background(), backenddb.LeafGenerationPlanOptions{
		MaintenanceLimits: backenddb.LeafGenerationMaintenanceLimits{NativeEntries: 8192, NativeBytes: 4 << 30, PagerPages: 1 << 20},
	})
	if !errors.Is(err, backenddb.ErrLeafGenerationMaintenanceLimit) {
		t.Fatalf("large-input fixture did not exceed the old admission ceiling: %v", err)
	}
	attempted, err := cache.runPrivateCOWLeafPackSlice()
	if err != nil || !attempted || !backend.last.Ran || backend.last.Pack.BytesCopied == 0 || backend.gcCalls != 1 {
		t.Fatalf("large input disabled real default maintenance: attempted%t ran%t copied%d GC%d err%v", attempted, backend.last.Ran, backend.last.Pack.BytesCopied, backend.gcCalls, err)
	}
	if got, err := cache.Get([]byte("pack-03000")); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{1}, 128)) {
		t.Fatalf("large-input maintenance lost live value: %x %v", got, err)
	}
}

// Exercise the real automatic slice rather than a public explicit Pack wrapper:
// those wrappers checkpoint first and can hide fallback-only source retention.
func TestPrivateCOWLeafPackConvergesBeforeGCAndUnlinksAfterReaderRelease(t *testing.T) {
	for _, closed := range []bool{false, true} {
		t.Run(fmt.Sprintf("closed=%t", closed), func(t *testing.T) {
			testPrivateCOWLeafPackSourceRetirement(t, closed)
		})
	}
}

func testPrivateCOWLeafPackSourceRetirement(t *testing.T, closed bool) {
	requireLeafGenerationPackPromotionSupport(t)
	// For closed=false, disable Twig-Log so round 1's dense overwrite flushes
	// enter applySpanNativeWithPrepared (rather than hitting twig_log bypass)
	// and deterministically fan out across per-worker leaf-log lanes inside the
	// same writable generation as lane 0 before lane 0 rotates.
	cache, backend := privateCOWPackFixtureWithOptions(t, !closed)
	preparePrivateCOWPack(t, cache, backend.DB)
	// With same-epoch multi-lane co-grouping, rounds 2..4 share one writable
	// generation across all active lanes. For the active-source retirement
	// case, rotate lane 0 once more and commit round 5 so that multi-file
	// generation seals while the unrotated lanes remain open active writers
	// and lane 0 sits on a separate unrelated writable generation.
	if !closed {
		// Write enough spans/bytes (>=32 spans, >=4 MiB in a flush) across two
		// passes BEFORE rotating lane 0 so per-worker leaf-log lanes exceed
		// spanNativeMinOpBytesForPerWorkerLeafLogLane and open inside the same
		// writable generation as lane 0; rotating lane 0 then seals that
		// generation while the unrotated lanes stay open as active writers on it.
		f := &cowPressureRolloverFixture{db: cache, backend: backend.DB}
		for round := 0; round < 2; round++ {
			for start := 0; start < 24576; start += 4096 {
				b := cache.NewBatchWithSize(4096)
				for i := start; i < start+4096; i++ {
					if err := b.Set([]byte(fmt.Sprintf("lane-%016d", i)), bytes.Repeat([]byte{byte(5 + round)}, 250)); err != nil {
						_ = b.Close()
						t.Fatal(err)
					}
				}
				if err := f.write(b, true, nil); err != nil {
					_ = b.Close()
					t.Fatal(err)
				}
				_ = b.Close()
			}
			if err := cache.Checkpoint(); err != nil {
				t.Fatal(err)
			}
		}
		// Overwrite half of lane-* on lane 0 after rotating it so the sealed
		// multi-lane generation has ~50% dead bytes and ages past
		// minPublishedAgeCommits while worker lanes stay open on it.
		cache.leafLog.vlogMu.Lock()
		rotateErr := cache.rotateValueLogMuHeld(&cache.leafLog)
		cache.leafLog.vlogMu.Unlock()
		if rotateErr != nil {
			t.Fatal(rotateErr)
		}
		for start := 0; start < 12288; start += 4096 {
			b := cache.NewBatchWithSize(4096)
			for i := start; i < start+4096; i++ {
				if err := b.Set([]byte(fmt.Sprintf("lane-%016d", i)), bytes.Repeat([]byte{byte(7)}, 250)); err != nil {
					_ = b.Close()
					t.Fatal(err)
				}
			}
			if err := f.write(b, true, nil); err != nil {
				_ = b.Close()
				t.Fatal(err)
			}
			_ = b.Close()
		}
		if err := cache.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		privateCOWPackWrite(t, cache, backend.DB, 4, 2048)
		if err := cache.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	// Keep the already-closed source control as well as the actual active
	// source workload. Production must close only the selected active sources.
	if closed {
		for _, lane := range cache.leafLogAppendLanesSnapshot() {
			lane.vlogMu.Lock()
			err := cache.rotateValueLogMuHeld(lane)
			lane.vlogMu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	held := cache.AcquireSnapshot()
	if held == nil {
		t.Fatal("missing retained public reader")
	}
	defer func() {
		if held != nil {
			_ = held.Close()
		}
	}()
	plan, err := backend.DB.LeafGenerationPlan(context.Background(), backenddb.LeafGenerationPlanOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cache.leafLog.vlogMu.Lock()
	leafDir := filepath.Dir(cache.leafLog.vlogPath)
	cache.leafLog.vlogMu.Unlock()
	currentWriterPaths := make(map[string]*lane)
	rotations := make(map[*lane]uint64)
	for _, lane := range cache.leafLogAppendLanesSnapshot() {
		lane.vlogMu.Lock()
		currentWriterPaths[lane.vlogPath] = lane
		rotations[lane] = lane.vlogRotateTotal.Load()
		lane.vlogMu.Unlock()
	}
	type sourceFile struct {
		path string
		info os.FileInfo
	}
	sources := make(map[uint64][]sourceFile)
	for _, gen := range plan.Generations {
		for _, id := range gen.FileIDs {
			path := valuelog.SegmentPath(leafDir, id)
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			sources[gen.GenerationID] = append(sources[gen.GenerationID], sourceFile{path, info})
		}
	}
	before, live := backend.DB.StateToken()
	next, checkpoints := backend.DB.CommandWALNextLSN(), cache.checkpointRuns.Load()
	if !live {
		t.Fatal("missing initial backend state")
	}
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); err != nil || !attempted || !backend.last.Ran {
		t.Fatalf("automatic pack: attempted=%t stats=%+v err=%v", attempted, backend.last, err)
	}
	state, live := backend.DB.StateToken()
	needed, err := backend.DB.CommandWALCheckpointFallbackNeedsRefresh(state)
	if !live || err != nil || needed || state.AppliedCommandLSN != before.AppliedCommandLSN || state.MaxEntryRevision != before.MaxEntryRevision || backend.DB.CommandWALNextLSN() != next || cache.checkpointRuns.Load() != checkpoints {
		t.Fatalf("pack did not converge original physical cut without checkpoint/append: before=%+v after=%+v needed=%t err=%v", before, state, needed, err)
	}
	var selected []sourceFile
	for _, id := range backend.last.Selection.GenerationIDs {
		files := sources[id]
		if len(files) == 0 {
			t.Fatalf("missing original file identity for selected generation %d", id)
		}
		selected = append(selected, files...)
	}
	if len(selected) == 0 {
		t.Fatal("no real packed source")
	}
	selectedPaths := make(map[string]bool)
	activeSelected, unselected := 0, 0
	for _, source := range selected {
		selectedPaths[source.path] = true
	}
	for path, lane := range currentWriterPaths {
		lane.vlogMu.Lock()
		currentPath, rotation := lane.vlogPath, lane.vlogRotateTotal.Load()
		lane.vlogMu.Unlock()
		if selectedPaths[path] {
			activeSelected++
			if currentPath == path || rotation != rotations[lane]+1 {
				t.Fatalf("selected active source not handed off once: %s -> %s rotations=%d -> %d", path, currentPath, rotations[lane], rotation)
			}
		} else {
			unselected++
			if currentPath != path || rotation != rotations[lane] {
				t.Fatalf("unselected lane changed: %s -> %s rotations=%d -> %d", path, currentPath, rotations[lane], rotation)
			}
		}
	}
	if !closed && (activeSelected == 0 || unselected == 0) {
		t.Fatalf("fixture must include selected and unrelated active writers: selected=%d unrelated=%d (selectedGens=%v writers=%v gens=%+v)", activeSelected, unselected, backend.last.Selection.GenerationIDs, func() []string {
			out := make([]string, 0, len(currentWriterPaths))
			for p := range currentWriterPaths {
				out = append(out, filepath.Base(p))
			}
			return out
		}(), plan.Generations)
	}
	for _, source := range selected {
		info, err := os.Stat(source.path)
		if err != nil || !os.SameFile(source.info, info) {
			t.Fatalf("held reader lost original source inode %s: %v", source.path, err)
		}
	}
	if got, err := held.Get([]byte("pack-03000")); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{1}, 128)) {
		t.Fatalf("retained source read: %x %v", got, err)
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	held = nil
	var gcStats backenddb.LeafGenerationGCStats
	// This is the maintained GC/fence only, with skipCheckpoint=true. It does
	// not advance logical coverage or invoke explicit fallback convergence.
	if err := cache.RunBackendMaintenance(func() error {
		var err error
		gcStats, _, err = cache.runVlogGenerationLeafGC(context.Background())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if backend.DB.CommandWALNextLSN() != next || cache.checkpointRuns.Load() != checkpoints {
		t.Fatal("reader-release GC appended or checkpointed")
	}
	// Retirement can precede unlink: the collector's own pre-retirement
	// Snapshot releases after the first pass. A second normal GC reports and
	// prunes that deletion; neither pass checkpoints or republishes fallback.
	t.Logf("first reader-release GC: %+v", gcStats)
	if err := cache.RunBackendMaintenance(func() error {
		var err error
		gcStats, _, err = cache.runVlogGenerationLeafGC(context.Background())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if backend.DB.CommandWALNextLSN() != next || cache.checkpointRuns.Load() != checkpoints {
		t.Fatal("second reader-release GC appended or checkpointed")
	}
	for _, source := range selected {
		if _, err := os.Stat(source.path); !os.IsNotExist(err) {
			t.Fatalf("packed source inode still named after reader release and maintained GC: %s err=%v GC=%+v", source.path, err, gcStats)
		}
	}
	if gcStats.FilesDeleted == 0 {
		t.Fatalf("no actual deletion reported: %+v", gcStats)
	}
	t.Logf("selected closed source files=%d; post-release GC=%+v", len(selected), gcStats)
	// Reopen only after the measured unlink assertions, so Close cannot mask
	// failure to reclaim at the normal maintenance boundary.
	dir := backend.DB.Dir()
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, Durability: backenddb.DurabilityWALOnRelaxed, DisableBackgroundPrune: true, IndexOuterLeavesInValueLog: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	for _, key := range []string{"pack-00000", "pack-03000"} {
		want := byte(4)
		if key == "pack-03000" {
			want = 1
		}
		if got, err := reopened.Get([]byte(key)); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{want}, 128)) {
			t.Fatalf("reopened %s: %x %v", key, got, err)
		}
	}
}

func TestPrivateCOWLeafPackFallbackFailureDoesNotCollect(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	cache, backend := privateCOWPackFixture(t)
	preparePrivateCOWPack(t, cache, backend.DB)
	held := cache.AcquireSnapshot()
	if held == nil {
		t.Fatal("missing original reader")
	}
	defer held.Close()
	next := backend.DB.CommandWALNextLSN()
	failure := errors.New("fallback custody refused after accepted pack")
	backend.fallbackFailure = failure
	attempted, err := cache.runPrivateCOWLeafPackSlice()
	if !attempted || !backend.last.Ran || !errors.Is(err, failure) || backend.gcCalls != 0 || backend.DB.CommandWALNextLSN() != next {
		t.Fatalf("fallback refusal did not stop collection: attempted=%t pack=%+v GC=%d next=%d err=%v", attempted, backend.last, backend.gcCalls, backend.DB.CommandWALNextLSN(), err)
	}
	cut := cache.cow.retainCut()
	if cut == nil {
		t.Fatal("missing reconciled pack basis")
	}
	adopted, live := cut.basis.snapshot.StateToken()
	actual, actualLive := backend.DB.StateToken()
	if !live || !actualLive || adopted != actual {
		t.Errorf("fallback refusal lost adopted exact Snapshot: adopted=%+v actual=%+v", adopted, actual)
	}
	if err := cache.cow.releaseCut(cut); err != nil {
		t.Fatal(err)
	}
	if needed, err := backend.DB.CommandWALCheckpointFallbackNeedsRefresh(actual); err != nil || !needed {
		t.Fatalf("refused fallback did not retain old recovery slot: needed=%t err=%v", needed, err)
	}
	if got, err := held.Get([]byte("pack-03000")); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{1}, 128)) {
		t.Fatalf("reader after fallback refusal: %x %v", got, err)
	}
	backend.fallbackFailure = nil
}

func TestPrivateCOWLeafPackDeferredFallbackResumesOnNoop(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	for _, hideRan := range []bool{false, true} {
		t.Run(fmt.Sprintf("accepted-error-ran-hidden-%v", hideRan), func(t *testing.T) {
			cache, backend := privateCOWPackFixture(t)
			preparePrivateCOWPack(t, cache, backend.DB)
			held := cache.AcquireSnapshot()
			if held == nil {
				t.Fatal("missing original reader")
			}
			defer held.Close()
			next := backend.DB.CommandWALNextLSN()
			failure := errors.New("finalization failed after durable pack")
			backend.failure, backend.hideRanOnError = failure, hideRan
			attempted, err := cache.runPrivateCOWLeafPackSlice()
			if !attempted || !backend.last.Ran || !errors.Is(err, failure) || cache.cow.refreshRequired.Load() || backend.gcCalls != 0 {
				t.Fatalf("accepted pack must retain its error and adopt: attempted=%v actual=%+v err=%v", attempted, backend.last, err)
			}
			cut := cache.cow.retainCut()
			if cut == nil {
				t.Fatal("missing accepted replacement")
			}
			basis, live := cut.basis.snapshot.StateToken()
			through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq, CanonicalLSN: basis.AppliedCommandLSN}
			if err := cache.cow.releaseCut(cut); err != nil || !live {
				t.Fatalf("captured basis: live=%v err=%v", live, err)
			}
			if needed, err := backend.DB.CommandWALCheckpointFallbackNeedsRefresh(basis); err != nil || !needed {
				t.Fatalf("expected lawful pending convergence: needed=%v err=%v", needed, err)
			}
			if err := cache.cow.prefix.WaitAccepted(context.Background(), through); err != nil {
				t.Fatal(err)
			}
			// Already accepted custody must not let an expired optional slice
			// enter the synchronous physical build. No native I/O is abandoned.
			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancel()
			before, _ := backend.DB.StateToken()
			cache.flushMu.Lock()
			err = cache.refreshCOWAutomaticCheckpointFallback(ctx, through)
			cache.flushMu.Unlock()
			after, _ := backend.DB.StateToken()
			if !errors.Is(err, context.DeadlineExceeded) || after != before || backend.DB.CommandWALNextLSN() != next {
				t.Fatalf("expired fallback published: before=%+v after=%+v err=%v", before, after, err)
			}
			backend.failure, backend.forceNoop = nil, true
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
			if attempted, err = cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil || backend.last.Ran || backend.gcCalls != 1 {
				t.Fatalf("no-op slice did not resume convergence and GC: attempted=%v ran=%v GC=%d err=%v", attempted, backend.last.Ran, backend.gcCalls, err)
			}
			after, _ = backend.DB.StateToken()
			if needed, err := backend.DB.CommandWALCheckpointFallbackNeedsRefresh(after); err != nil || needed || backend.DB.CommandWALNextLSN() != next || after.AppliedCommandLSN != basis.AppliedCommandLSN {
				t.Fatalf("no-op failed original-cut convergence: needed=%v state=%+v err=%v", needed, after, err)
			}
			if got, err := held.Get([]byte("pack-03000")); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{1}, 128)) {
				t.Fatalf("held reader lost after resumed convergence: %x %v", got, err)
			}
			// Once converged, repeated healthy no-op slices must not manufacture
			// another root publication or command. They still run maintained GC.
			for range 2 {
				before, _ = backend.DB.StateToken()
				cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
				if attempted, err = cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
					t.Fatalf("healthy no-op: attempted=%v err=%v", attempted, err)
				}
				after, _ = backend.DB.StateToken()
				if after != before || backend.DB.CommandWALNextLSN() != next {
					t.Fatalf("healthy no-op published: before=%+v after=%+v", before, after)
				}
			}
		})
	}
}

func TestPrivateCOWLeafPackDebtResponsivePolicyAndBackoff(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	t.Setenv(envDisableVlogGenerationLoop, "0")
	backend.forceNoop = true

	// Below debt watermark: default 30s interval and 2-generation / 32 MiB limits.
	backend.overrideDebt = true
	backend.debtGenerations = 2
	backend.debtBytes = 8 << 20
	interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy()
	if interval != privateCOWLeafPackInterval || maxGens != privateCOWLeafPackGenerations || maxCopy != privateCOWLeafPackCopyBytes {
		t.Fatalf("default policy=(%v, %d, %d) want (%v, %d, %d)", interval, maxGens, maxCopy, privateCOWLeafPackInterval, privateCOWLeafPackGenerations, privateCOWLeafPackCopyBytes)
	}

	// Sealed-generation count crossing watermark tightens interval to 3s and
	// expands batch limits to 6 generations / 64 MiB.
	backend.debtGenerations = privateCOWLeafPackDebtGenerations
	backend.debtBytes = 8 << 20
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	cache.storeVlogGenerationLeafPackLastSkipReason("")
	interval, maxGens, maxCopy = cache.privateCOWLeafPackPolicy()
	if interval != privateCOWLeafPackDebtInterval || maxGens != privateCOWLeafPackDebtGenerationsBatch || maxCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("generation debt policy=(%v, %d, %d) want (%v, %d, %d)", interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
	}

	// Verify runPrivateCOWLeafPackSlice enters after 5s (< 30s default) and
	// forwards the expanded batch limits to LeafGenerationPackRunOnceForPrivateCOW.
	attempted, err := cache.runPrivateCOWLeafPackSlice()
	if err != nil || !attempted {
		t.Fatalf("debt-responsive slice did not enter: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.MaxGenerations != privateCOWLeafPackDebtGenerationsBatch {
		t.Fatalf("MaxGenerations=%d want %d under debt", backend.lastOpts.MaxGenerations, privateCOWLeafPackDebtGenerationsBatch)
	}
	if backend.lastOpts.MaxBytesToCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("MaxBytesToCopy=%d want %d under debt", backend.lastOpts.MaxBytesToCopy, privateCOWLeafPackDebtCopyBytes)
	}

	// Verify backoff on selection skip/error is preserved even under high debt:
	// 5s after a selection skip must NOT re-enter before 30s.
	callsBefore := backend.calls
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	cache.vlogGenerationLeafPackGCLastDeletedGenerations.Store(0)
	cache.storeVlogGenerationLeafPackLastSkipReason("selection:below_threshold")
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); attempted || err != nil || backend.calls != callsBefore {
		t.Fatalf("debt cadence bypassed no-progress backoff: attempted=%v err=%v calls=%d->%d", attempted, err, callsBefore, backend.calls)
	}

	// Verify transitioning from idle/no_candidates into high debt wakes up at 3s.
	cache.storeVlogGenerationLeafPackLastSkipReason("plan_admission:no_candidates")
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil || backend.calls != callsBefore+1 {
		t.Fatalf("debt cadence failed to wake from no_candidates: attempted=%v err=%v calls=%d->%d", attempted, err, callsBefore, backend.calls)
	}

	// Verify flushMu.TryLock() never blocks foreground writers under debt.
	callsBefore = backend.calls
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	cache.storeVlogGenerationLeafPackLastSkipReason("")
	cache.flushMu.Lock()
	attempted, err = cache.runPrivateCOWLeafPackSlice()
	cache.flushMu.Unlock()
	if attempted || err != nil || backend.calls != callsBefore {
		t.Fatalf("debt cadence blocked or entered under held flushMu: attempted=%v err=%v", attempted, err)
	}

	// Verify byte-threshold debt trigger (even with < 6 sealed generations).
	backend.debtGenerations = 2
	backend.debtBytes = privateCOWLeafPackDebtBytes
	interval, maxGens, maxCopy = cache.privateCOWLeafPackPolicy()
	if interval != privateCOWLeafPackDebtInterval || maxGens != privateCOWLeafPackDebtGenerationsBatch || maxCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("byte debt policy=(%v, %d, %d) want (%v, %d, %d)", interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
	}

	// Verify explicit env disable still takes precedence.
	t.Setenv(envEnableLeafGenerationPackMaintenance, "0")
	if cache.privateCOWLeafPackEnabled() {
		t.Fatal("explicit env disable ignored under debt")
	}
}

func TestPrivateCOWLeafPackDebtResponsiveMultiGenerationPack(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	cache, backend := privateCOWPackFixture(t)
	writeRange := func(prefix string, start, end int, fill byte) {
		t.Helper()
		b := cache.NewBatchWithSize(end - start)
		defer b.Close()
		val := bytes.Repeat([]byte{fill}, 128)
		for i := start; i < end; i++ {
			if err := b.Set([]byte(fmt.Sprintf("%s-%05d", prefix, i)), val); err != nil {
				t.Fatal(err)
			}
		}
		f := &cowPressureRolloverFixture{db: cache, backend: backend.DB}
		if err := f.write(b, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	rotateAllLeafLanes := func() {
		t.Helper()
		for _, l := range cache.leafLogAppendLanesSnapshot() {
			l.vlogMu.Lock()
			rotateErr := cache.rotateValueLogMuHeld(l)
			l.vlogMu.Unlock()
			if rotateErr != nil {
				t.Fatal(rotateErr)
			}
		}
	}

	// Build 6 distinct sealed generations, each holding its own sorted key range
	// (`gen-01-*` .. `gen-06-*`), then overwrite 75% of each range in a final
	// generation so all 6 sealed generations are deterministically ~75% dead /
	// ~25% live (~3,000,000 PPM reclaim-per-copy) and cross the debt watermark.
	const numGenerations = 6
	const keysPerGen = 1024
	const overwritePerGen = 768
	for round := 1; round <= numGenerations; round++ {
		writeRange(fmt.Sprintf("gen-%02d", round), 0, keysPerGen, byte(round))
		if err := cache.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		rotateAllLeafLanes()
	}
	for round := 1; round <= numGenerations; round++ {
		writeRange(fmt.Sprintf("gen-%02d", round), 0, overwritePerGen, byte(0x80+round))
	}
	if err := cache.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	t.Setenv(envDisableVlogGenerationLoop, "0")

	sealedGens, sealedBytes := backend.DB.LeafGenerationSealedDebt()
	if sealedGens < privateCOWLeafPackDebtGenerations {
		t.Fatalf("expected >= %d sealed generations for debt fixture, got %d (bytes=%d)", privateCOWLeafPackDebtGenerations, sealedGens, sealedBytes)
	}

	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	cache.storeVlogGenerationLeafPackLastSkipReason("")

	attempted, err := cache.runPrivateCOWLeafPackSlice()
	if err != nil || !attempted || !backend.last.Ran {
		t.Fatalf("debt-responsive slice did not run: attempted=%v stats=%+v err=%v", attempted, backend.last, err)
	}
	if backend.lastOpts.MaxGenerations != privateCOWLeafPackDebtGenerationsBatch {
		t.Fatalf("MaxGenerations=%d want %d under debt", backend.lastOpts.MaxGenerations, privateCOWLeafPackDebtGenerationsBatch)
	}
	if len(backend.last.Selection.GenerationIDs) <= privateCOWLeafPackGenerations {
		t.Fatalf("expected > %d generations packed under debt, got %d (%v)", privateCOWLeafPackGenerations, len(backend.last.Selection.GenerationIDs), backend.last.Selection.GenerationIDs)
	}
}

func TestPrivateCOWLeafPackPeriodicWriteBurstGateAndRecovery(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	// Unset envEnableLeafGenerationPackMaintenance to exercise standalone COW default mode.
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	backend.forceNoop = true
	backend.overrideDebt = true
	backend.debtGenerations = privateCOWLeafPackDebtGenerations
	backend.debtBytes = privateCOWLeafPackDebtBytes

	// 1. Periodic write-burst skip: active write suppresses periodic pack and
	// records telemetry even when TREEDB_ENABLE_LEAF_GENERATION_PACK_MAINTENANCE is unset.
	cache.noteWrite()
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); ran || backend.calls != 0 {
		t.Fatalf("periodic write-burst skip failed: ran=%v calls=%d", ran, backend.calls)
	}
	if got := cache.vlogGenerationLeafPackSkipWriteBurst.Load(); got != 1 {
		t.Fatalf("skip.write_burst=%d want 1", got)
	}
	if got := cache.Stats()["treedb.cache.vlog_generation.leaf_pack.skip.write_burst"]; got != "1" {
		t.Fatalf("stats skip.write_burst=%q want %q", got, "1")
	}
	if got := atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason); got != "write_burst" {
		t.Fatalf("lastSkipReason=%q want %q", got, "write_burst")
	}
	// Transient admission skips must not poison privateCOWLeafPackPolicy() into 30s backoff.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	for _, reason := range []string{"write_burst", "foreground_iterators", "queue_pressure"} {
		cache.storeVlogGenerationLeafPackLastSkipReason(reason)
		if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval {
			t.Fatalf("transient skip %q poisoned debt interval: got %v want %v", reason, interval, privateCOWLeafPackDebtInterval)
		}
	}

	// 2. Quiet recovery: once lastForegroundWriteUnixNano is past private-COW
	// write-burst grace, periodic maintenance runs normally.
	cache.storeVlogGenerationLeafPackLastSkipReason("write_burst")
	grace := privateCOWLeafPackWriteBurstGrace()
	// Still inside private-COW write-burst grace (e.g. 500ms < 2s) must keep skipping.
	cache.lastForegroundWriteUnixNano.Store(time.Now().Add(-500 * time.Millisecond).UnixNano())
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); ran || backend.calls != 0 {
		t.Fatalf("sub-grace write burst ran periodic pack: ran=%v calls=%d", ran, backend.calls)
	}
	cache.lastForegroundWriteUnixNano.Store(time.Now().Add(-grace - time.Second).UnixNano())
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); !ran || backend.calls != 1 {
		t.Fatalf("quiet recovery failed: ran=%v calls=%d", ran, backend.calls)
	}

	// 3a. Dense raw sealedBytes >= 256 MiB (e.g. 5.95 GiB dense DB) without
	// observed reclaimable dead bytes or emergency generation count MUST NOT
	// bypass write-burst gating.
	skipsBefore := cache.vlogGenerationLeafPackSkipWriteBurst.Load()
	backend.debtBytes = 6 << 30
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	cache.noteWrite()
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); ran || backend.calls != 1 {
		t.Fatalf("dense sealedBytes bypassed write_burst: ran=%v calls=%d", ran, backend.calls)
	}
	if got := cache.vlogGenerationLeafPackSkipWriteBurst.Load(); got != skipsBefore+1 {
		t.Fatalf("dense sealedBytes did not record skip.write_burst: %d -> %d", skipsBefore, got)
	}

	// 3b. Emergency debt override: under an active write burst with observed
	// reclaimable dead bytes >= 256 MiB, periodic maintenance overrides
	// write-burst gating.
	skipsBefore = cache.vlogGenerationLeafPackSkipWriteBurst.Load()
	cache.vlogGenerationLeafPackLastPlanReclaimBytes.Store(privateCOWLeafPackEmergencyDebtBytes)
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	cache.noteWrite()
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); !ran || backend.calls != 2 {
		t.Fatalf("emergency reclaimable debt override failed: ran=%v calls=%d", ran, backend.calls)
	}
	if got := cache.vlogGenerationLeafPackSkipWriteBurst.Load(); got != skipsBefore {
		t.Fatalf("emergency reclaimable debt override incremented skip.write_burst: %d -> %d", skipsBefore, got)
	}

	// 3c. Emergency generation-count override: >= 64 sealed generations also
	// overrides write-burst gating even when lastPlanReclaimBytes is zero.
	cache.vlogGenerationLeafPackLastPlanReclaimBytes.Store(0)
	backend.debtBytes = 0
	backend.debtGenerations = privateCOWLeafPackEmergencyDebtGenerations
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	cache.noteWrite()
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); !ran || backend.calls != 3 {
		t.Fatalf("emergency generation-count override failed: ran=%v calls=%d", ran, backend.calls)
	}
}

func TestPrivateCOWLeafPackPeriodicGateSuppressedDuringMaintenanceAndClosing(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	backend.forceNoop = true
	cache.noteWrite()

	// Restore maintenance phase must suppress without incrementing skip.write_burst.
	cache.SetMaintenancePhase(MaintenancePhaseRestore)
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); ran || backend.calls != 0 {
		t.Fatalf("restore phase ran periodic pack: ran=%v calls=%d", ran, backend.calls)
	}
	cache.SetMaintenancePhase(MaintenancePhaseSteady)

	// maintenanceActive must suppress without incrementing skip.write_burst.
	cache.maintenanceActive.Store(true)
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); ran || backend.calls != 0 {
		t.Fatalf("maintenanceActive ran periodic pack: ran=%v calls=%d", ran, backend.calls)
	}
	cache.maintenanceActive.Store(false)

	// vlogGenerationMaintenanceActive must suppress without incrementing skip.write_burst.
	cache.vlogGenerationMaintenanceActive.Store(true)
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); ran || backend.calls != 0 {
		t.Fatalf("vlogGenerationMaintenanceActive ran periodic pack: ran=%v calls=%d", ran, backend.calls)
	}
	cache.vlogGenerationMaintenanceActive.Store(false)

	// closing must suppress without incrementing skip.write_burst.
	cache.closing.Store(true)
	if ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false); ran || backend.calls != 0 {
		t.Fatalf("closing ran periodic pack: ran=%v calls=%d", ran, backend.calls)
	}
	cache.closing.Store(false)

	if got := cache.vlogGenerationLeafPackSkipWriteBurst.Load(); got != 0 {
		t.Fatalf("suppressed states incremented skip.write_burst=%d want 0", got)
	}
}

func TestPrivateCOWLeafPackErrorBackoffPreserved(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	backend.forceNoop = true
	backend.overrideDebt = true
	backend.debtGenerations = privateCOWLeafPackDebtGenerations
	backend.debtBytes = privateCOWLeafPackDebtBytes

	// 1. Pack slice returning ErrLeafGenerationMaintenanceLimit returns (true, nil)
	// but MUST set error backoff and preserve the 30s interval even under debt
	// and even if a later write_burst admission skip overwrites lastSkipReason.
	backend.failure = backenddb.ErrLeafGenerationMaintenanceLimit
	attempted, err := cache.runPrivateCOWLeafPackSlice()
	if !attempted || err != nil {
		t.Fatalf("limit pack slice: attempted=%v err=%v want true, nil", attempted, err)
	}
	if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("limit pack slice did not mark LastAttemptErrored")
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	cache.observeVlogGenerationLeafPackAdmissionSkip("write_burst")
	if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
		t.Fatalf("limit error backoff overridden after write_burst skip: got %v want %v", interval, privateCOWLeafPackInterval)
	}

	// 2. Pack error with lastDeleted > 0 from a prior GC (e.g. failure before
	// line 156 clears lastDeleted, or GC failure after deleting generations)
	// MUST preserve the 30s backoff instead of dropping to 3s.
	backend.failure = nil
	backend.gcFailure = backenddb.ErrLeafGenerationMaintenanceLimit
	backend.gcDeleted = 2
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	attempted, err = cache.runPrivateCOWLeafPackSlice()
	if !attempted || err != nil {
		t.Fatalf("limit GC slice: attempted=%v err=%v want true, nil", attempted, err)
	}
	if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("limit GC slice did not mark LastAttemptErrored")
	}
	if got := cache.vlogGenerationLeafPackGCLastDeletedGenerations.Load(); got != 2 {
		t.Fatalf("lastDeleted=%d want 2", got)
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
		t.Fatalf("GC limit error backoff overridden by lastDeleted>0: got %v want %v", interval, privateCOWLeafPackInterval)
	}

	// 3. Hard error during slice (e.g., refreshRequired before line 156 clears lastDeleted,
	// or packErr != nil) sets LastAttemptErrored and preserves 30s backoff even with lastDeleted > 0.
	backend.gcFailure = nil
	backend.gcDeleted = 0
	cache.vlogGenerationLeafPackLastAttemptErrored.Store(false)
	cache.vlogGenerationLeafPackGCLastDeletedGenerations.Store(3)
	cache.cow.refreshRequired.Store(true)
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	attempted, err = cache.runPrivateCOWLeafPackSlice()
	cache.cow.refreshRequired.Store(false)
	if attempted || !errors.Is(err, backenddb.ErrRecoveryRequired) {
		t.Fatalf("refreshRequired slice: attempted=%v err=%v", attempted, err)
	}
	if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("pre-defer error did not mark LastAttemptErrored")
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
		t.Fatalf("pre-defer error backoff overridden by lastDeleted>0: got %v want %v", interval, privateCOWLeafPackInterval)
	}

	// Hard packErr != nil also preserves 30s backoff.
	backend.failure = errors.New("synthetic pack error")
	cache.vlogGenerationLeafPackLastAttemptErrored.Store(false)
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	attempted, err = cache.runPrivateCOWLeafPackSlice()
	if !attempted || !errors.Is(err, backend.failure) {
		t.Fatalf("hard pack error slice: attempted=%v err=%v", attempted, err)
	}
	if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("hard pack error did not mark LastAttemptErrored")
	}
	cache.vlogGenerationLeafPackGCLastDeletedGenerations.Store(1)
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
		t.Fatalf("hard pack error backoff overridden by lastDeleted>0: got %v want %v", interval, privateCOWLeafPackInterval)
	}

	// 4. Clean non-error completion clears LastAttemptErrored and restores 3s debt interval.
	backend.failure = nil
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	attempted, err = cache.runPrivateCOWLeafPackSlice()
	if !attempted || err != nil {
		t.Fatalf("clean recovery slice: attempted=%v err=%v", attempted, err)
	}
	if cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("clean slice did not clear LastAttemptErrored")
	}
	cache.storeVlogGenerationLeafPackLastSkipReason("")
	if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval {
		t.Fatalf("clean recovery did not restore debt interval: got %v want %v", interval, privateCOWLeafPackDebtInterval)
	}
}

func TestPrivateCOWCheckpointReclaimsDeadSealedGenerations(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	rotateAllLeafLanes := func() {
		t.Helper()
		for _, ln := range cache.leafLogAppendLanesSnapshot() {
			if ln == nil {
				continue
			}
			ln.vlogMu.Lock()
			err := cache.rotateValueLogMuHeld(ln)
			ln.vlogMu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	writeRange := func(prefix string, start, count int, fill byte) {
		t.Helper()
		b := cache.NewBatchWithSize(count)
		defer b.Close()
		val := bytes.Repeat([]byte{fill}, 128)
		for i := start; i < start+count; i++ {
			if err := b.Set([]byte(fmt.Sprintf("%s-%05d", prefix, i)), val); err != nil {
				t.Fatal(err)
			}
		}
		f := &cowPressureRolloverFixture{db: cache, backend: backend.DB}
		if err := f.write(b, true, nil); err != nil {
			t.Fatal(err)
		}
	}

	// Clean single-generation load with private COW leaf pack enabled must NOT
	// trigger leaf pack during explicit Checkpoint().
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	t.Setenv(envDisableVlogGenerationLoop, "0")
	writeRange("clean", 0, 512, 0x11)
	if err := cache.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if backend.calls != 0 {
		t.Fatalf("clean single-generation Checkpoint triggered leaf pack: calls=%d want 0", backend.calls)
	}

	// Build moderate sealed debt (>= 2 gens, < 8 gens even after registering the
	// last rotation across lanes) with heavy overwrites (disabled during setup,
	// then enabled before checkpoint assertions).
	t.Setenv(envDisableVlogGenerationLoop, "1")
	const (
		numGenerations  = 3
		keysPerGen      = 1024
		overwritePerGen = 768
	)
	for round := 1; round <= numGenerations; round++ {
		writeRange(fmt.Sprintf("gen-%02d", round), 0, keysPerGen, byte(round))
		if err := cache.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		rotateAllLeafLanes()
	}
	for round := 1; round <= numGenerations; round++ {
		writeRange(fmt.Sprintf("gen-%02d", round), 0, overwritePerGen, byte(0x80+round))
	}

	sealedBefore, bytesBefore := backend.DB.LeafGenerationSealedDebt()
	if sealedBefore < privateCOWCheckpointLeafPackDebtGenerations {
		t.Fatalf("expected >= %d sealed generations before checkpoint, got %d (bytes=%d)", privateCOWCheckpointLeafPackDebtGenerations, sealedBefore, bytesBefore)
	}
	if bytesBefore >= privateCOWCheckpointDirtyLeafPackDebtBytes {
		t.Fatalf("expected moderate sealed byte debt below dirty threshold, got %d gens / %d bytes", sealedBefore, bytesBefore)
	}

	t.Setenv(envDisableVlogGenerationLoop, "0")
	// 1. Dirty explicit Checkpoint() with sealed bytes below 96 MiB must flush
	// dirty writes without running synchronous leaf-pack+GC, even when multiple
	// append lanes create many small sealed generations.
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("dirty Checkpoint with moderate sealed debt: %v", err)
	}
	if backend.calls != 0 || backend.gcCalls != 0 {
		sAfter, bAfter := backend.DB.LeafGenerationSealedDebt()
		t.Fatalf("dirty Checkpoint below heavy debt threshold triggered leaf pack: calls=%d gcCalls=%d want 0,0 (sealedBefore=%d bytesBefore=%d sealedAfter=%d bytesAfter=%d)", backend.calls, backend.gcCalls, sealedBefore, bytesBefore, sAfter, bAfter)
	}

	// 2. Internal pressure checkpoint must NEVER trigger leaf-pack+GC even when
	// sealed debt exceeds both idle and dirty thresholds.
	backend.overrideDebt = true
	backend.debtGenerations = 12
	backend.debtBytes = privateCOWCheckpointDirtyLeafPackDebtBytes + (16 << 20)
	if err := cache.checkpointCOWPressure(context.Background(), nil); err != nil {
		t.Fatalf("checkpointCOWPressure with heavy sealed debt: %v", err)
	}
	if backend.calls != 0 || backend.gcCalls != 0 {
		t.Fatalf("internal pressure checkpoint triggered leaf pack: calls=%d gcCalls=%d want 0,0", backend.calls, backend.gcCalls)
	}

	// 3. Dirty explicit Checkpoint() above heavy sealed byte debt (>= 96 MiB)
	// MUST run cheap zero-copy LeafGenerationGC and skip synchronous
	// copy-packing (.leaf-pack-copy) so burst checkpoints stay fast.
	canPromotePack := rootpublication.StableRelativeNamespaceSupported()
	writeRange("heavy-dirty", 0, 128, 0x55)
	if !canPromotePack {
		backend.forceNoop = true
	}
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("dirty Checkpoint with heavy sealed debt: %v", err)
	}
	if backend.calls != 0 || backend.gcCalls < 1 {
		t.Fatalf("dirty Checkpoint above heavy debt threshold should run zero-copy GC without copy-packing: calls=%d gcCalls=%d want 0,>=1 (last=%+v skip=%q)", backend.calls, backend.gcCalls, backend.last, atomicValueString(&cache.vlogGenerationLeafPackLastSkipReason))
	}
	backend.overrideDebt = false

	// 4. Clean/idle explicit Checkpoint() (!flushedDirty) with moderate sealed debt
	// (>= 2 gens or >= 32 MiB) reclaims dead sealed generations cleanly.
	if !canPromotePack {
		if err := cache.Checkpoint(); err != nil {
			t.Fatalf("idle Checkpoint with sealed debt (unsupported namespace): %v", err)
		}
		if backend.calls != 1 || backend.gcCalls < 2 {
			t.Fatalf("idle Checkpoint did not invoke pack+GC hook on sealed debt: calls=%d gcCalls=%d want 1,>=2", backend.calls, backend.gcCalls)
		}
		if backend.lastOpts.MaxGenerations < privateCOWLeafPackDebtGenerationsBatch {
			t.Fatalf("Checkpoint pack MaxGenerations=%d want >= %d", backend.lastOpts.MaxGenerations, privateCOWLeafPackDebtGenerationsBatch)
		}
		return
	}
	// On Linux step 3 ran only zero-copy GC and skipped synchronous copy-pack;
	// verify an immediate follow-up clean/idle Checkpoint() packs and GCs all
	// partially-dead sealed generations end-to-end.
	callsBeforeIdle := backend.calls
	gcCallsBeforeIdle := backend.gcCalls
	sealedBeforeIdle, bytesBeforeIdle := backend.DB.LeafGenerationSealedDebt()
	if sealedBeforeIdle < privateCOWCheckpointLeafPackDebtGenerations {
		t.Fatalf("expected >= %d sealed generations before idle checkpoint, got %d", privateCOWCheckpointLeafPackDebtGenerations, sealedBeforeIdle)
	}
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("idle Checkpoint with sealed debt: %v", err)
	}
	if backend.calls != callsBeforeIdle+1 || !backend.last.Ran {
		t.Fatalf("idle Checkpoint did not pack dead sealed generations: calls=%d ran=%v skip=%q", backend.calls, backend.last.Ran, backend.last.SkipReason)
	}
	if backend.gcCalls < gcCallsBeforeIdle+1 {
		t.Fatalf("idle Checkpoint did not run LeafGenerationGC after pack: gcCalls=%d want >= %d", backend.gcCalls, gcCallsBeforeIdle+1)
	}
	sealedAfter, bytesAfter := backend.DB.LeafGenerationSealedDebt()
	if sealedAfter >= sealedBeforeIdle || bytesAfter >= bytesBeforeIdle {
		t.Fatalf("idle Checkpoint did not reduce sealed debt: before=(%d gens, %d bytes) after=(%d gens, %d bytes)", sealedBeforeIdle, bytesBeforeIdle, sealedAfter, bytesAfter)
	}
	// Verify overwritten and untouched keys remain readable after pack + GC.
	gotOverwritten, err := cache.Get([]byte("gen-01-00000"))
	if err != nil || !bytes.Equal(gotOverwritten, bytes.Repeat([]byte{0x81}, 128)) {
		t.Fatalf("overwritten key mismatch after checkpoint pack: err=%v len=%d", err, len(gotOverwritten))
	}
	gotLive, err := cache.Get([]byte("gen-01-01023"))
	if err != nil || !bytes.Equal(gotLive, bytes.Repeat([]byte{0x01}, 128)) {
		t.Fatalf("live key mismatch after checkpoint pack: err=%v len=%d", err, len(gotLive))
	}

	// 5. Rebuild moderate sealed debt and verify explicit CompactStorageFull
	// still reclaims dead sealed generations cleanly while dirty Checkpoint()
	// remains copy-pack-free.
	t.Setenv(envDisableVlogGenerationLoop, "1")
	for round := 1; round <= 3; round++ {
		writeRange(fmt.Sprintf("compact-gen-%02d", round), 0, keysPerGen, byte(0x30+round))
		if err := cache.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		rotateAllLeafLanes()
	}
	for round := 1; round <= 3; round++ {
		writeRange(fmt.Sprintf("compact-gen-%02d", round), 0, overwritePerGen, byte(0x90+round))
	}
	t.Setenv(envDisableVlogGenerationLoop, "0")
	backend.overrideDebt = true
	backend.debtGenerations = 12
	backend.debtBytes = privateCOWCheckpointDirtyLeafPackDebtBytes + (64 << 20)
	callsBeforeDirty := backend.calls
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("dirty flush Checkpoint before CompactStorageFull: %v", err)
	}
	if backend.calls != callsBeforeDirty {
		t.Fatalf("dirty Checkpoint with high sealed bytes unexpectedly invoked copy-pack: calls=%d want %d", backend.calls, callsBeforeDirty)
	}
	backend.overrideDebt = false
	sealedBeforeCompact, bytesBeforeCompact := backend.DB.LeafGenerationSealedDebt()
	if sealedBeforeCompact < privateCOWCheckpointLeafPackDebtGenerations {
		t.Fatalf("expected >= %d sealed generations before CompactStorageFull, got %d", privateCOWCheckpointLeafPackDebtGenerations, sealedBeforeCompact)
	}
	// Run explicit CompactStorageFull through cache.CompactStorage (same path as kv.DB.CompactStorage).
	if _, err := cache.CompactStorage(context.Background(), backenddb.CompactStorageOptions{
		Mode:                                  backenddb.CompactStorageFull,
		LeafGenerationProtectedRootIDPairFunc: cache.ProtectedLeafGenerationRootIDPair,
		ReserveRIDs:                           cache.ReserveValueLogRIDs,
	}, nil); err != nil {
		t.Fatalf("CompactStorageFull: %v", err)
	}
	sealedAfterCompact, bytesAfterCompact := backend.DB.LeafGenerationSealedDebt()
	if sealedAfterCompact >= sealedBeforeCompact || bytesAfterCompact >= bytesBeforeCompact {
		t.Fatalf("CompactStorageFull did not reduce sealed debt: before=(%d gens, %d bytes) after=(%d gens, %d bytes)",
			sealedBeforeCompact, bytesBeforeCompact, sealedAfterCompact, bytesAfterCompact)
	}
	gotCompactOverwritten, err := cache.Get([]byte("compact-gen-01-00000"))
	if err != nil || !bytes.Equal(gotCompactOverwritten, bytes.Repeat([]byte{0x91}, 128)) {
		t.Fatalf("overwritten key mismatch after CompactStorageFull: err=%v len=%d", err, len(gotCompactOverwritten))
	}
	gotCompactLive, err := cache.Get([]byte("compact-gen-01-01023"))
	if err != nil || !bytes.Equal(gotCompactLive, bytes.Repeat([]byte{0x31}, 128)) {
		t.Fatalf("live key mismatch after CompactStorageFull: err=%v len=%d", err, len(gotCompactLive))
	}
}

func TestPrivateCOWCheckpointUnlinksWholeGenerationGCZombiesBeforeClose(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	rotateAllLeafLanes := func() {
		t.Helper()
		for _, ln := range cache.leafLogAppendLanesSnapshot() {
			if ln == nil {
				continue
			}
			ln.vlogMu.Lock()
			err := cache.rotateValueLogMuHeld(ln)
			ln.vlogMu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	writeRange := func(prefix string, start, count int, fill byte) {
		t.Helper()
		b := cache.NewBatchWithSize(count)
		defer b.Close()
		val := bytes.Repeat([]byte{fill}, 128)
		for i := start; i < start+count; i++ {
			if err := b.Set([]byte(fmt.Sprintf("%s-%05d", prefix, i)), val); err != nil {
				t.Fatal(err)
			}
		}
		f := &cowPressureRolloverFixture{db: cache, backend: backend.DB}
		if err := f.write(b, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	leafDirBytes := func() (int, int64) {
		t.Helper()
		entries, err := os.ReadDir(backenddb.LeafLogDirPath(backend.DB.Dir()))
		if err != nil {
			t.Fatal(err)
		}
		var count int
		var total int64
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				t.Fatal(err)
			}
			count++
			total += info.Size()
		}
		return count, total
	}

	// Build 3 sealed generations and overwrite 100% of all keys across two later
	// generations so the old generations are whole-generation GC eligible on
	// every platform (including macOS without pack promotion).
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	t.Setenv(envDisableVlogGenerationLoop, "1")
	const keys = 512
	for round := 1; round <= 4; round++ {
		writeRange("k", 0, keys, byte(round))
		if err := cache.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		rotateAllLeafLanes()
	}
	// One more commit on the latest generation so both dual-meta slots point
	// exclusively to post-overwrite roots.
	writeRange("k", 0, keys, 0x55)
	if err := cache.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	writeRange("k", 0, keys, 0x66)
	if err := cache.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	filesBefore, bytesBefore := leafDirBytes()
	sealedBefore, sealedBytesBefore := backend.DB.LeafGenerationSealedDebt()
	t.Logf("before idle checkpoint: files=%d bytes=%d sealedGens=%d sealedBytes=%d", filesBefore, bytesBefore, sealedBefore, sealedBytesBefore)

	t.Setenv(envDisableVlogGenerationLoop, "0")
	backend.forceNoop = true
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("idle Checkpoint: %v", err)
	}

	filesAfterCP, bytesAfterCP := leafDirBytes()
	sealedAfterCP, sealedBytesAfterCP := backend.DB.LeafGenerationSealedDebt()
	deletedFiles := cache.vlogGenerationLeafPackGCLastDeletedFiles.Load()
	deletedGens := cache.vlogGenerationLeafPackGCLastDeletedGenerations.Load()
	deletedBytes := cache.vlogGenerationLeafPackGCLastDeletedBytes.Load()
	t.Logf("after idle checkpoint (BEFORE Close): files=%d bytes=%d sealedGens=%d sealedBytes=%d calls=%d gcCalls=%d deletedFiles=%d deletedGens=%d deletedBytes=%d",
		filesAfterCP, bytesAfterCP, sealedAfterCP, sealedBytesAfterCP,
		backend.calls, backend.gcCalls, deletedFiles, deletedGens, deletedBytes)

	if deletedFiles == 0 || deletedGens == 0 || deletedBytes == 0 {
		t.Fatalf("expected immediate GC unlink and manifest prune during Checkpoint: deletedFiles=%d deletedGens=%d deletedBytes=%d",
			deletedFiles, deletedGens, deletedBytes)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	filesAfterClose, bytesAfterClose := leafDirBytes()
	t.Logf("after Close: files=%d bytes=%d", filesAfterClose, bytesAfterClose)

	if filesAfterCP != filesAfterClose || bytesAfterCP != bytesAfterClose {
		t.Fatalf("zombie leaf files stayed on disk until Close(): afterCheckpoint=(%d files, %d bytes) afterClose=(%d files, %d bytes)",
			filesAfterCP, bytesAfterCP, filesAfterClose, bytesAfterClose)
	}
	if filesAfterCP >= filesBefore || bytesAfterCP >= bytesBefore {
		t.Fatalf("idle Checkpoint did not unlink dead leaf segments before Close(): before=(%d files, %d bytes) afterCP=(%d files, %d bytes)",
			filesBefore, bytesBefore, filesAfterCP, bytesAfterCP)
	}
}

func TestPrivateCOWLeafPackNoWALFastEnabledOptOutAndReclaim(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	t.Setenv(envEnableLeafGenerationPackMaintenance, "0")

	dir := t.TempDir()
	backendDir := filepath.Join(dir, "backend")
	native, err := backenddb.Open(backenddb.Options{
		Dir:                        backendDir,
		Durability:                 backenddb.DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		ValueLog: backenddb.ValueLogOptions{
			CurrentWritableMmap: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := native.BindPrivateCOWOwner(owner); err != nil {
		_ = native.Close()
		t.Fatal(err)
	}
	cache, err := Open(dir, native, Options{
		TransactionOwner:                         owner,
		MemtableMode:                             "cow_ordered",
		DisableWAL:                               true,
		RelaxedSync:                              true,
		AllowUnsafe:                              true,
		ExternalCommandWAL:                       false,
		MemtableShards:                           2,
		FlushThreshold:                           1 << 30,
		IndexOuterLeavesInValueLog:               true,
		ValueLogCurrentWritableMmap:              true,
		ValueLogCompression:                      uint8(vlogCompressionOff),
		ValueLogGenerationPolicy:                 uint8(backenddb.ValueLogGenerationHotWarmCold),
		ValueLogGenerationLeafSegmentTargetBytes: 8 << 20,
	})
	if err != nil {
		_ = native.Close()
		t.Fatal(err)
	}
	if err := native.BindNativeSemanticBridge(owner, cache); err != nil {
		_ = cache.Close()
		t.Fatal(err)
	}
	cache.testSkipVlogCheckpointKick = true
	skipRetainedPrune(cache)
	held := &privateCOWPackHeldBackend{DB: native}
	cache.backend = held
	t.Cleanup(func() {
		if !cache.closing.Load() {
			_ = cache.Close()
		}
	})

	// 1. Default enabled for NoWALFast private COW, respecting explicit opt-outs.
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	if !cache.privateCOWLeafPackEnabled() {
		t.Fatal("NoWALFast private COW did not enable privateCOWLeafPackEnabled by default")
	}
	if got := cache.Stats()["treedb.cache.vlog_generation.leaf_pack.private_cow_default"]; got != "true" {
		t.Fatalf("private_cow_default stat = %q, want %q", got, "true")
	}
	for _, mode := range []string{"0", "false"} {
		t.Setenv(envEnableLeafGenerationPackMaintenance, mode)
		if cache.privateCOWLeafPackEnabled() {
			t.Fatalf("NoWALFast ignored explicit opt-out %q", mode)
		}
	}
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	t.Setenv(envDisableVlogGenerationLoop, "1")
	if cache.privateCOWLeafPackEnabled() {
		t.Fatal("NoWALFast ignored TREEDB_DISABLE_VLOG_GENERATION_LOOP=1")
	}

	writeRange := func(prefix string, start, count int, fill byte) {
		t.Helper()
		b := cache.NewBatchWithSize(count)
		defer b.Close()
		val := bytes.Repeat([]byte{fill}, 128)
		for i := start; i < start+count; i++ {
			if err := b.Set([]byte(fmt.Sprintf("%s-%05d", prefix, i)), val); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatal(err)
		}
	}
	rotateAllLeafLanes := func() {
		t.Helper()
		for _, ln := range cache.leafLogAppendLanesSnapshot() {
			if ln == nil {
				continue
			}
			ln.vlogMu.Lock()
			rotateErr := cache.rotateValueLogMuHeld(ln)
			ln.vlogMu.Unlock()
			if rotateErr != nil {
				t.Fatal(rotateErr)
			}
		}
	}
	leafDirBytes := func() (int, int64) {
		t.Helper()
		entries, err := os.ReadDir(backenddb.LeafLogDirPath(backendDir))
		if err != nil {
			t.Fatal(err)
		}
		var count int
		var total int64
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				t.Fatal(err)
			}
			count++
			total += info.Size()
		}
		return count, total
	}

	// 2. Build 4 sealed generations, then overwrite 100% of keys on a single
	// final generation. Leave only 1 Checkpoint() after the overwrite so the
	// alternate durable meta slot still points to the old root — proving NoWAL
	// fallback convergence + GC unlinks dead leaf files immediately before Close().
	const keys = 512
	for round := 1; round <= 4; round++ {
		writeRange("nowal", 0, keys, byte(round))
		if err := cache.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		rotateAllLeafLanes()
	}
	writeRange("nowal", 0, keys, 0x77)
	if err := cache.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	filesBefore, bytesBefore := leafDirBytes()
	sealedBefore, sealedBytesBefore := held.DB.LeafGenerationSealedDebt()
	if sealedBefore < privateCOWCheckpointLeafPackDebtGenerations {
		t.Fatalf("expected >= %d sealed generations before reclaim, got %d (bytes=%d)", privateCOWCheckpointLeafPackDebtGenerations, sealedBefore, sealedBytesBefore)
	}

	// Enable default private COW leaf maintenance and run an idle Checkpoint().
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("NoWALFast idle Checkpoint: %v", err)
	}

	filesAfterCP, bytesAfterCP := leafDirBytes()
	sealedAfterCP, sealedBytesAfterCP := held.DB.LeafGenerationSealedDebt()
	t.Logf("NoWALFast reclaim: before=(%d files, %d bytes, %d sealed/%d B) afterCP=(%d files, %d bytes, %d sealed/%d B) calls=%d gcCalls=%d",
		filesBefore, bytesBefore, sealedBefore, sealedBytesBefore,
		filesAfterCP, bytesAfterCP, sealedAfterCP, sealedBytesAfterCP,
		held.calls, held.gcCalls)
	if held.gcCalls == 0 {
		t.Fatalf("NoWALFast idle Checkpoint did not invoke private COW leaf GC: calls=%d gcCalls=%d", held.calls, held.gcCalls)
	}
	if filesAfterCP >= filesBefore || bytesAfterCP >= bytesBefore {
		t.Fatalf("NoWALFast idle Checkpoint did not shrink leaf-log footprint before Close: before=(%d files, %d bytes) after=(%d files, %d bytes)",
			filesBefore, bytesBefore, filesAfterCP, bytesAfterCP)
	}

	// Verify repeated no-op slice does not manufacture redundant fallback writes
	// when root is unchanged.
	stateBeforeNoop, _ := held.DB.StateToken()
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); err != nil || !attempted {
		t.Fatalf("NoWALFast healthy no-op slice: attempted=%v err=%v", attempted, err)
	}
	stateAfterNoop, _ := held.DB.StateToken()
	if stateAfterNoop.CommitSeq != stateBeforeNoop.CommitSeq {
		t.Fatalf("NoWALFast healthy no-op slice published unexpected commit: before=%+v after=%+v", stateBeforeNoop, stateAfterNoop)
	}

	// 3. Close and reopen, verifying 100% data integrity with CurrentWritableMmap.
	if err := cache.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := backenddb.Open(backenddb.Options{
		Dir:                        backendDir,
		Durability:                 backenddb.DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		ValueLog: backenddb.ValueLogOptions{
			CurrentWritableMmap: true,
		},
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	wantVal := bytes.Repeat([]byte{0x77}, 128)
	for i := 0; i < keys; i++ {
		k := []byte(fmt.Sprintf("nowal-%05d", i))
		got, err := reopened.Get(k)
		if err != nil || !bytes.Equal(got, wantVal) {
			t.Fatalf("reopened Get(%q): len=%d err=%v", k, len(got), err)
		}
	}
}

func TestPrivateCOWLeafPackQuietCodecUpgradeGatesAndCheckpointExclusion(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	t.Setenv(envDisableVlogGenerationLoop, "0")
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	backend.forceNoop = true

	// 0. Non-ZSTD stores (vlogCompressionOff, BlockCodecLZ4, BlockCodecSnappy,
	//    auto/throughput) must NOT enable RepackCodecUpgradeToZSTD even when quiet.
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)
	for _, tc := range []struct {
		name   string
		mode   vlogCompressionMode
		policy vlogAutoPolicy
		codec  valuelog.BlockCodec
	}{
		{name: "compression_off", mode: vlogCompressionOff, codec: valuelog.BlockCodecZSTD},
		{name: "block_lz4", mode: vlogCompressionBlock, codec: valuelog.BlockCodecLZ4},
		{name: "block_snappy", mode: vlogCompressionBlock, codec: valuelog.BlockCodecSnappy},
		{name: "block_minlz", mode: vlogCompressionBlock, codec: valuelog.BlockCodecMinLZ},
		{name: "auto_throughput_snappy", mode: vlogCompressionAuto, policy: vlogAutoThroughput, codec: valuelog.BlockCodecSnappy},
		{name: "auto_balanced_lz4", mode: vlogCompressionAuto, policy: vlogAutoBalanced, codec: valuelog.BlockCodecLZ4},
	} {
		cache.valueLogCompressionMode = uint8(tc.mode)
		cache.valueLogAutoPolicy = uint8(tc.policy)
		cache.valueLogBlockCodec = tc.codec
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); err != nil || !attempted {
			t.Fatalf("%s quiet slice: attempted=%v err=%v", tc.name, attempted, err)
		}
		if backend.lastOpts.RepackCodecUpgradeToZSTD {
			t.Fatalf("%s: expected RepackCodecUpgradeToZSTD=false on non-ZSTD target", tc.name)
		}
		if backend.lastOpts.MaxBytesToCopy != privateCOWLeafPackCopyBytes {
			t.Fatalf("%s: MaxBytesToCopy=%d want %d (must not enlarge copy cap on non-ZSTD target)", tc.name, backend.lastOpts.MaxBytesToCopy, privateCOWLeafPackCopyBytes)
		}
	}

	// Enable ZSTD target codec for remaining quiet/burst/checkpoint gate checks.
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogAutoPolicy = uint8(vlogAutoBalanced)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD

	// 1. Quiet window admits RepackCodecUpgradeToZSTD=true.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); err != nil || !attempted {
		t.Fatalf("quiet slice: attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=true in quiet periodic slice")
	}

	// 2. Active write burst (emergency debt path) must NOT enable RepackCodecUpgradeToZSTD.
	cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); err != nil || !attempted {
		t.Fatalf("write-burst slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false during active write burst")
	}

	// 3. Active read burst must NOT enable RepackCodecUpgradeToZSTD.
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); err != nil || !attempted {
		t.Fatalf("read-burst slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false during active read burst")
	}

	// 4. Clean Checkpoint() leaf-pack path must NOT enable RepackCodecUpgradeToZSTD.
	cache.lastForegroundReadUnixNano.Store(quietAt)
	backend.overrideDebt = true
	backend.debtGenerations = privateCOWCheckpointLeafPackDebtGenerations
	backend.debtBytes = privateCOWCheckpointLeafPackDebtBytes
	backend.lastOpts = backenddb.LeafGenerationPackFromPlanOptions{}
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false during Checkpoint()")
	}
}

func TestPrivateCOWLeafPackQuietCodecUpgradeFitsDefaultSizedSealedMinLZGeneration(t *testing.T) {
	cache, backend := privateCOWPackFixture(t)
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	t.Setenv(envDisableVlogGenerationLoop, "0")
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	backend.forceNoop = true
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD

	const oneFullDefaultGenBytes = (32 << 20) + (64 << 10)
	cache.valueLogGenerationLeafTarget = 32 << 20
	backend.overrideDebt = true
	backend.debtGenerations = 1
	backend.debtBytes = oneFullDefaultGenBytes

	// Base policy stays 32 MiB when sealed debt is below the 64 MiB / 6-gen watermark.
	if _, _, baseCopy := cache.privateCOWLeafPackPolicy(); baseCopy != privateCOWLeafPackCopyBytes {
		t.Fatalf("base policy MaxCopyBytes=%d want %d", baseCopy, privateCOWLeafPackCopyBytes)
	}

	// Active write burst (allowCodecUpgrade=false) keeps the 32 MiB copy cap unchanged.
	cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); err != nil || !attempted {
		t.Fatalf("write-burst slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false during active write burst")
	}
	if backend.lastOpts.MaxBytesToCopy != privateCOWLeafPackCopyBytes {
		t.Fatalf("write-burst MaxBytesToCopy=%d want %d", backend.lastOpts.MaxBytesToCopy, privateCOWLeafPackCopyBytes)
	}

	// Quiet window on a non-ZSTD (BlockCodecLZ4) store keeps allowCodecUpgrade=false
	// and retains the original 32 MiB copy cap.
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)
	cache.valueLogBlockCodec = valuelog.BlockCodecLZ4
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); err != nil || !attempted {
		t.Fatalf("quiet lz4 slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false for quiet BlockCodecLZ4 store")
	}
	if backend.lastOpts.MaxBytesToCopy != privateCOWLeafPackCopyBytes {
		t.Fatalf("quiet lz4 MaxBytesToCopy=%d want %d", backend.lastOpts.MaxBytesToCopy, privateCOWLeafPackCopyBytes)
	}

	// Quiet window on a ZSTD-target store (allowCodecUpgrade=true) raises MaxBytesToCopy
	// to at least 64 MiB so a single 100%-live default-sized sealed MinLZ generation
	// (32 MiB + overshoot) fits.
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); err != nil || !attempted {
		t.Fatalf("quiet slice: attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=true in quiet slice")
	}
	if backend.lastOpts.MaxBytesToCopy < oneFullDefaultGenBytes || backend.lastOpts.MaxBytesToCopy != privateCOWLeafPackCodecUpgradeMinCopyBytes {
		t.Fatalf("quiet MaxBytesToCopy=%d want %d (>= %d)", backend.lastOpts.MaxBytesToCopy, privateCOWLeafPackCodecUpgradeMinCopyBytes, oneFullDefaultGenBytes)
	}

	// Verify custom large target (96 MiB) gets 96 MiB + 4 MiB overshoot headroom,
	// and huge targets (math.MaxInt64) cap cleanly at 256 MiB without int64 overflow.
	cache.valueLogGenerationLeafTarget = 96 << 20
	if got, want := cache.privateCOWLeafPackCodecUpgradeCopyBytes(privateCOWLeafPackCopyBytes), int64((96<<20)+(4<<20)); got != want {
		t.Fatalf("96 MiB leaf target copy bytes=%d want %d", got, want)
	}
	cache.valueLogGenerationLeafTarget = math.MaxInt64
	if got, want := cache.privateCOWLeafPackCodecUpgradeCopyBytes(privateCOWLeafPackCopyBytes), int64(privateCOWLeafPackCodecUpgradeMaxCopyBytes); got != want {
		t.Fatalf("MaxInt64 leaf target copy bytes=%d want %d", got, want)
	}
}

func TestPrivateCOWLeafPackQuietUpgradesSealedMinLZToZSTDAndReopenConverges(t *testing.T) {
	if !rootpublication.StableRelativeNamespaceSupported() {
		t.Skip("online leaf-generation pack promotion requires relative namespace support")
	}
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "10")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "10")

	dir := t.TempDir()
	backendDir := filepath.Join(dir, "backend")
	openPair := func() (*DB, *backenddb.DB) {
		native, err := backenddb.Open(backenddb.Options{
			Dir:                        backendDir,
			CommandWAL:                 false,
			Durability:                 backenddb.DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			ValueLog: backenddb.ValueLogOptions{
				Compression:        backenddb.ValueLogCompressionBlock,
				BlockCodec:         backenddb.ValueLogBlockZSTD,
				AllowOuterLeafZSTD: false,
				PointerThreshold:   512,
				Generational: backenddb.ValueLogGenerationConfig{
					Policy:                 backenddb.ValueLogGenerationHotWarmCold,
					HotLeafBlockCodecMinLZ: true,
					LeafSegmentTargetBytes: 64 << 10,
				},
			},
		})
		if err != nil {
			t.Fatalf("backend Open: %v", err)
		}
		owner := transactionowner.New()
		if err := native.BindPrivateCOWOwner(owner); err != nil {
			_ = native.Close()
			t.Fatalf("BindPrivateCOWOwner: %v", err)
		}
		cache, err := Open(dir, native, Options{
			TransactionOwner:                         owner,
			MemtableMode:                             "cow_ordered",
			DisableWAL:                               true,
			AllowUnsafe:                              true,
			ExternalCommandWAL:                       false,
			MemtableShards:                           2,
			FlushThreshold:                           1 << 30,
			IndexOuterLeavesInValueLog:               true,
			ValueLogPointerThreshold:                 512,
			ValueLogCompression:                      uint8(vlogCompressionBlock),
			ValueLogBlockCodec:                       uint8(backenddb.ValueLogBlockZSTD),
			ValueLogAllowOuterLeafZSTD:               false,
			ValueLogGenerationPolicy:                 uint8(backenddb.ValueLogGenerationHotWarmCold),
			ValueLogGenerationHotLeafBlockCodecMinLZ: true,
			ValueLogGenerationLeafSegmentTargetBytes: 64 << 10,
		})
		if err != nil {
			_ = native.Close()
			t.Fatalf("caching Open: %v", err)
		}
		if err := native.BindNativeSemanticBridge(owner, cache); err != nil {
			_ = cache.Close()
			t.Fatalf("BindNativeSemanticBridge: %v", err)
		}
		cache.testSkipVlogCheckpointKick = true
		skipRetainedPrune(cache)
		return cache, native
	}

	leafDir := backenddb.LeafLogDirPath(backendDir)
	countFastAndZSTD := func() (minlzFiles, lz4Files, zstdFiles int) {
		entries, err := os.ReadDir(leafDir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", leafDir, err)
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
				continue
			}
			f, err := os.Open(filepath.Join(leafDir, e.Name()))
			if err != nil {
				t.Fatalf("open %s: %v", e.Name(), err)
			}
			info, err := f.Stat()
			if err != nil {
				_ = f.Close()
				t.Fatalf("stat %s: %v", e.Name(), err)
			}
			if valuelog.ReaderAtHasBlockCodecFrames(f, info.Size(), valuelog.BlockCodecMinLZ) {
				minlzFiles++
			}
			if valuelog.ReaderAtHasBlockCodecFrames(f, info.Size(), valuelog.BlockCodecLZ4) {
				lz4Files++
			}
			if valuelog.ReaderAtHasBlockCodecFrames(f, info.Size(), valuelog.BlockCodecZSTD) {
				zstdFiles++
			}
			_ = f.Close()
		}
		return minlzFiles, lz4Files, zstdFiles
	}

	// Write inline-valued keys across multiple checkpoints, rotating the leaf
	// lane between checkpoints so we deterministically create multiple 100%-live
	// sealed MinLZ leaf_vlog generations, then close BEFORE maintenance to test
	// reopen-before-maintenance as well.
	cache, _ := openPair()
	rotateAllLeafLanes := func(c *DB) {
		t.Helper()
		for _, l := range c.leafLogAppendLanesSnapshot() {
			l.vlogMu.Lock()
			rotateErr := c.rotateValueLogMuHeld(l)
			l.vlogMu.Unlock()
			if rotateErr != nil {
				t.Fatalf("rotateValueLogMuHeld: %v", rotateErr)
			}
		}
	}
	const totalKeys = 3000
	expected := make(map[string][]byte, totalKeys)
	for batchIdx := 0; batchIdx < 6; batchIdx++ {
		start := batchIdx * (totalKeys / 6)
		end := start + (totalKeys / 6)
		for i := start; i < end; i++ {
			k := fmt.Sprintf("quiet-leaf-%06d", i)
			v := []byte(fmt.Sprintf(`{"doc":%06d,"payload":"compressible-outer-leaf-minlz-to-zstd-payload-repeated-segment-%04d"}`, i, i%32))
			expected[k] = v
			if err := cache.Set([]byte(k), v); err != nil {
				t.Fatalf("Set(%q): %v", k, err)
			}
		}
		if err := cache.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint(%d): %v", batchIdx, err)
		}
		if batchIdx < 4 {
			rotateAllLeafLanes(cache)
		}
	}
	beforeMinLZ, beforeLZ4, beforeZSTD := countFastAndZSTD()
	if beforeMinLZ < 2 || beforeLZ4 != 0 || beforeZSTD != 0 {
		_ = cache.Close()
		t.Fatalf("expected >=2 MinLZ leaf_vlog files (0 LZ4, 0 ZSTD) before quiet pack, got minlz=%d lz4=%d zstd=%d",
			beforeMinLZ, beforeLZ4, beforeZSTD)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Reopen before maintenance, mark quiet, and run quiet privateCOWLeafPack slices
	// until all sealed MinLZ generations are upgraded to ZSTD and converged.
	cache2, _ := openPair()
	defer func() {
		if !cache2.closing.Load() {
			_ = cache2.Close()
		}
	}()
	t.Setenv(envDisableVlogGenerationLoop, "0")
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache2.lastForegroundWriteUnixNano.Store(quietAt)
	cache2.lastForegroundReadUnixNano.Store(quietAt)

	var packsRan uint64
	for step := 0; step < 8; step++ {
		cache2.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		beforeRuns := cache2.vlogGenerationLeafPackRuns.Load()
		attempted, err := cache2.runPrivateCOWLeafPackSlice()
		if err != nil {
			t.Fatalf("runPrivateCOWLeafPackSlice(%d): %v", step, err)
		}
		if !attempted {
			t.Fatalf("runPrivateCOWLeafPackSlice(%d): attempted=false", step)
		}
		if cache2.vlogGenerationLeafPackRuns.Load() == beforeRuns {
			break
		}
		packsRan++
	}
	if packsRan == 0 {
		t.Fatalf("expected quiet privateCOWLeafPack to upgrade sealed MinLZ leaf generations, skip=%q",
			atomicValueString(&cache2.vlogGenerationLeafPackLastSkipReason))
	}
	afterMinLZ, afterLZ4, afterZSTD := countFastAndZSTD()
	if afterZSTD == 0 || afterLZ4 != 0 {
		t.Fatalf("expected ZSTD leaf_vlog files after quiet privateCOWLeafPack, got minlz=%d lz4=%d zstd=%d",
			afterMinLZ, afterLZ4, afterZSTD)
	}
	if afterMinLZ >= beforeMinLZ {
		t.Fatalf("expected sealed MinLZ leaf_vlog files to decrease after quiet privateCOWLeafPack: before=%d after=%d zstd=%d",
			beforeMinLZ, afterMinLZ, afterZSTD)
	}

	// Verify convergence: two consecutive extra slices do 0 additional packs (0 rewrite loops).
	runsAtConverge := cache2.vlogGenerationLeafPackRuns.Load()
	for i := 0; i < 2; i++ {
		cache2.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache2.runPrivateCOWLeafPackSlice(); err != nil || !attempted {
			t.Fatalf("converged slice(%d): attempted=%v err=%v", i, attempted, err)
		}
		if got := cache2.vlogGenerationLeafPackRuns.Load(); got != runsAtConverge {
			t.Fatalf("rewrite loop detected on converged slice(%d): runs %d -> %d", i, runsAtConverge, got)
		}
	}

	// Verify 100% read parity.
	for k, want := range expected {
		got, err := cache2.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("Get(%q): err=%v len=%d want=%d", k, err, len(got), len(want))
		}
	}
}
