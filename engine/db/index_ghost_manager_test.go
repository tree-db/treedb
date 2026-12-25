package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/retainedalloc"
	"treedb.dev/internal/rootpublication"
)

func indexGenCloseCompleted(g *indexGen) bool {
	g.wrapperMu.Lock()
	done := g.closeCompleted
	g.wrapperMu.Unlock()
	return done
}

func newUnpinnedTestIndexGen(t *testing.T, id uint64, owner *retainedalloc.Owner) *indexGen {
	t.Helper()
	g, err := newIndexGenWithMetadata(id, nil, nil, nil, owner)
	if err != nil {
		t.Fatal(err)
	}
	if rem := g.release(); rem != 0 {
		t.Fatalf("expected refs=0 after release, got %d", rem)
	}
	return g
}

func TestIndexGhostManager_BoundsUnpinnedCountAndEvictsOldest(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{ghostManager: m}
	m.db = db

	gens := make([]*indexGen, 4)
	for i := range gens {
		gens[i] = newUnpinnedTestIndexGen(t, uint64(i+1), &owner)
		metadata, charge, addErr := m.add(gens[i])
		if addErr != nil || metadata != nil || charge != 0 {
			t.Fatalf("add(%d)=(%p,%d,%v)", i+1, metadata, charge, addErr)
		}
		if i == 0 && gens[0].closeCompleted {
			t.Fatal("single small retired generation should remain inside grace window")
		}
		if i > 0 && !gens[i-1].closeCompleted {
			t.Fatalf("expected older generation %d to be evicted on add(%d)", i, i+1)
		}
		if gens[i].closeCompleted {
			t.Fatalf("expected newest small generation %d to remain open", i+1)
		}
		m.mu.Lock()
		gotLen := len(m.ghosts)
		m.mu.Unlock()
		if gotLen != defaultIndexGhostMaxCount {
			t.Fatalf("after add(%d): len(ghosts)=%d, want %d", i+1, gotLen, defaultIndexGhostMaxCount)
		}
	}

	db.closeGhostManagerCompletionV6(true)
	if !gens[len(gens)-1].closeCompleted {
		t.Fatal("expected newest generation closed on manager teardown")
	}
	if owner.Bytes() != 0 {
		t.Fatalf("retained bytes after teardown=%d, want 0", owner.Bytes())
	}
}

func TestIndexGhostManager_BoundsUnpinnedBytes(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{ghostManager: m}
	m.db = db

	g1 := newUnpinnedTestIndexGen(t, 1, &owner)
	g2 := newUnpinnedTestIndexGen(t, 2, &owner)
	g3 := newUnpinnedTestIndexGen(t, 3, &owner)

	now := time.Now()
	m.mu.Lock()
	m.nextSeq = 3
	m.ghosts = []ghostIndex{
		{gen: g1, retiredAt: now, mappedBytes: 5 << 20, seq: 1, growthQuiesced: true},
		{gen: g2, retiredAt: now, mappedBytes: 5 << 20, seq: 2, growthQuiesced: true},
		{gen: g3, retiredAt: now, mappedBytes: 5 << 20, seq: 3, growthQuiesced: true},
	}
	m.mu.Unlock()

	// Cap at 4 generations but only 8 MiB: g1 and g2 must be evicted so only g3 remains.
	m.scavengeWithCaps(5*time.Second, 4, 8<<20)
	if !g1.closeCompleted || !g2.closeCompleted {
		t.Fatalf("expected g1,g2 evicted: g1=%t g2=%t", g1.closeCompleted, g2.closeCompleted)
	}
	if g3.closeCompleted {
		t.Fatal("expected newest g3 retained under byte cap")
	}

	// Oversized single unpinned generation must be evicted immediately even with count cap 1.
	g4 := newUnpinnedTestIndexGen(t, 4, &owner)
	m.mu.Lock()
	m.nextSeq = 4
	m.ghosts = append(m.ghosts, ghostIndex{gen: g4, retiredAt: time.Now(), mappedBytes: defaultIndexGhostMaxBytes + 4096, seq: 4, growthQuiesced: true})
	m.mu.Unlock()
	m.scavengeWithCaps(5*time.Second, defaultIndexGhostMaxCount, defaultIndexGhostMaxBytes)
	if !g3.closeCompleted || !g4.closeCompleted {
		t.Fatalf("expected g3,g4 evicted under default byte cap: g3=%t g4=%t", g3.closeCompleted, g4.closeCompleted)
	}

	db.closeGhostManagerCompletionV6(true)
	if owner.Bytes() != 0 {
		t.Fatalf("retained bytes after teardown=%d, want 0", owner.Bytes())
	}
}

func TestIndexGhostManager_RechecksPinAfterSnapshotAcquireDrain(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{ghostManager: m}
	m.db = db

	g1 := newUnpinnedTestIndexGen(t, 1, &owner)
	g2 := newUnpinnedTestIndexGen(t, 2, &owner)
	if metadata, charge, err := m.add(g1); err != nil || metadata != nil || charge != 0 {
		t.Fatalf("add(g1)=(%p,%d,%v)", metadata, charge, err)
	}

	// Simulate a lock-free reader that already entered beginSnapshotAcquire and
	// loaded g1 from snapshotViewRO, before registering in g1.registry.
	shard := snapshotAcquireShard()
	phase := db.beginSnapshotAcquire(shard)

	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, _, err := m.add(g2); err != nil {
			t.Errorf("add(g2): %v", err)
		}
	}()

	// Give m.add(g2) a moment to block inside drainSnapshotAcquiresForRetirement.
	time.Sleep(25 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("m.add(g2) returned before in-flight snapshot acquire drained")
	default:
	}

	// Reader registers its pin before releasing its acquire phase.
	pinID, err := g1.registry.Register(42)
	if err != nil {
		t.Fatal(err)
	}
	db.endSnapshotAcquire(shard, phase)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for m.add(g2) after snapshot acquire ended")
	}

	if g1.closeCompleted {
		t.Fatal("g1 was closed despite being pinned during snapshot acquire drain")
	}
	if g2.closeCompleted {
		t.Fatal("g2 should remain retained")
	}

	// Releasing the pin allows explicit scavenge to reclaim both generations.
	g1.registry.Unregister(pinID)
	m.scavenge(0)
	if !g1.closeCompleted || !g2.closeCompleted {
		t.Fatalf("expected g1,g2 closed after unpin+scavenge: g1=%t g2=%t", g1.closeCompleted, g2.closeCompleted)
	}

	db.closeGhostManagerCompletionV6(true)
	if owner.Bytes() != 0 {
		t.Fatalf("retained bytes after teardown=%d, want 0", owner.Bytes())
	}
}

func TestIndexGhostManager_BackToBackOnlineVacuumsBoundGhosts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	for i := 0; i < 64; i++ {
		if err := d.Set([]byte(fmt.Sprintf("k-%03d", i)), []byte("initial-value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	pinnedSnap := d.AcquireSnapshot()
	if pinnedSnap == nil {
		t.Fatal("expected snapshot")
	}
	pinnedGen := pinnedSnap.idx

	var retired []*indexGen
	for i := 0; i < 5; i++ {
		if err := d.Set([]byte(fmt.Sprintf("k-%03d", i)), []byte(fmt.Sprintf("updated-%d", i))); err != nil {
			t.Fatal(err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		prev := d.idx.Load()
		if err := d.VacuumIndexOnline(context.Background()); err != nil {
			t.Fatal(err)
		}
		if d.idx.Load() == prev {
			t.Fatalf("vacuum %d did not rotate index generation", i)
		}
		if i > 0 {
			retired = append(retired, prev)
		}
	}

	// Pinned generation must stay open and readable across all subsequent vacuums.
	if indexGenCloseCompleted(pinnedGen) {
		t.Fatal("pinned generation was closed while snapshot remained live")
	}
	if got, err := pinnedSnap.Get([]byte("k-000")); err != nil || string(got) != "initial-value" {
		t.Fatalf("pinned snapshot read=(%q,%v), want initial-value", got, err)
	}

	deadline := time.Now().Add(2 * time.Second)
	var unpinnedGhosts int
	allOlderClosed := false
	for time.Now().Before(deadline) {
		d.ghostManager.mu.Lock()
		unpinnedGhosts = 0
		for _, ghost := range d.ghostManager.ghosts {
			if ghostUnpinned(ghost.gen) {
				unpinnedGhosts++
			}
		}
		d.ghostManager.mu.Unlock()
		allOlderClosed = true
		for i := 0; i < len(retired)-1; i++ {
			if !indexGenCloseCompleted(retired[i]) {
				allOlderClosed = false
				break
			}
		}
		if unpinnedGhosts <= defaultIndexGhostMaxCount && allOlderClosed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if unpinnedGhosts > defaultIndexGhostMaxCount {
		t.Fatalf("unpinned ghost count=%d exceeds cap %d", unpinnedGhosts, defaultIndexGhostMaxCount)
	}
	for i := 0; i < len(retired)-1; i++ {
		if !indexGenCloseCompleted(retired[i]) {
			t.Fatalf("older retired generation %d was not closed promptly", i)
		}
	}

	if err := pinnedSnap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if !pinnedGen.closeCompleted {
		t.Fatal("pinned generation not closed on DB close")
	}
}

func TestIndexGhostManager_CloseRetiredSnapshotInAdmissionCallbackNoDeadlock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	retiredSnap := d.AcquireSnapshot()
	if retiredSnap == nil {
		t.Fatal("expected snapshot")
	}
	retiredGen := retiredSnap.idx

	// Rotate twice so retiredGen is retired while pinned, and a second unpinned
	// generation already sits in ghostManager.
	for _, v := range []string{"v2", "v3"} {
		if err := d.Set([]byte("key"), []byte(v)); err != nil {
			t.Fatal(err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if err := d.VacuumIndexOnline(context.Background()); err != nil {
			t.Fatal(err)
		}
	}

	callbackDone := make(chan error, 1)
	newSnapCh := make(chan *Snapshot, 1)
	go func() {
		s, acquireErr := d.AcquireSnapshotWithAllocationAdmission(func(SnapshotAllocationSizes) error {
			// Closing retiredSnap enters maybeReleaseRetiredIndex -> addAsync
			// while AcquireSnapshotWithAllocationAdmission still holds an active
			// beginSnapshotAcquire phase; this must not self-deadlock.
			closeErr := retiredSnap.Close()
			callbackDone <- closeErr
			return closeErr
		})
		if acquireErr != nil {
			callbackDone <- acquireErr
		}
		newSnapCh <- s
	}()

	select {
	case err := <-callbackDone:
		if err != nil {
			t.Fatalf("admission callback close failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock closing retired snapshot inside AcquireSnapshotWithAllocationAdmission callback")
	}

	var newSnap *Snapshot
	select {
	case newSnap = <-newSnapCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for AcquireSnapshotWithAllocationAdmission to return")
	}
	if newSnap != nil {
		defer newSnap.Close()
	}

	// Background loop should be woken promptly via scavengeCh and enforce the cap.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		d.ghostManager.mu.Lock()
		unpinned := 0
		for _, ghost := range d.ghostManager.ghosts {
			if ghostUnpinned(ghost.gen) {
				unpinned++
			}
		}
		d.ghostManager.mu.Unlock()
		if unpinned <= defaultIndexGhostMaxCount {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	d.ghostManager.mu.Lock()
	unpinned := 0
	for _, ghost := range d.ghostManager.ghosts {
		if ghostUnpinned(ghost.gen) {
			unpinned++
		}
	}
	d.ghostManager.mu.Unlock()
	if unpinned > defaultIndexGhostMaxCount {
		t.Fatalf("unpinned ghost count=%d exceeds cap %d after async scavenge", unpinned, defaultIndexGhostMaxCount)
	}
	if retiredGen.refs.Load() != 0 {
		t.Fatalf("expected retired generation refs=0, got %d", retiredGen.refs.Load())
	}
}

func TestIndexGhostManager_ByteCapUsesPagerMappingCapacity(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{ghostManager: m}
	m.db = db

	const chunkSize = int64(32 << 20) // > defaultIndexGhostMaxBytes (16 MiB)
	p, err := pager.OpenWithOptions(filepath.Join(t.TempDir(), "index.db"), chunkSize, pager.OpenOptions{
		DisablePreGrow: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Allocate a single logical page while the underlying chunk maps 32 MiB.
	if err := p.GrowTo(1); err != nil {
		_ = p.Close()
		t.Fatal(err)
	}
	logicalBytes := p.PageCount() * page.PageSize
	mappedBytes := p.MappingCapacityBytes()
	if logicalBytes >= defaultIndexGhostMaxBytes {
		_ = p.Close()
		t.Fatalf("expected logical bytes (%d) < defaultIndexGhostMaxBytes (%d)", logicalBytes, defaultIndexGhostMaxBytes)
	}
	if mappedBytes <= defaultIndexGhostMaxBytes {
		_ = p.Close()
		t.Fatalf("expected mapped capacity (%d) > defaultIndexGhostMaxBytes (%d)", mappedBytes, defaultIndexGhostMaxBytes)
	}

	g, err := newIndexGenWithMetadata(1, p, nil, nil, &owner)
	if err != nil {
		_ = p.Close()
		t.Fatal(err)
	}
	if got := ghostIndexMappedBytes(g); got != mappedBytes {
		_ = g.close()
		t.Fatalf("ghostIndexMappedBytes=%d, want MappingCapacityBytes=%d", got, mappedBytes)
	}
	if rem := g.release(); rem != 0 {
		_ = g.close()
		t.Fatalf("expected refs=0, got %d", rem)
	}
	if metadata, charge, err := m.add(g); err != nil || metadata != nil || charge != 0 {
		t.Fatalf("add(g)=(%p,%d,%v)", metadata, charge, err)
	}
	if !g.closeCompleted {
		t.Fatal("expected retired generation with 32 MiB mapped capacity and 4 KiB logical extent to be evicted immediately")
	}

	db.closeGhostManagerCompletionV6(true)
	if owner.Bytes() != 0 {
		t.Fatalf("retained bytes after teardown=%d, want 0", owner.Bytes())
	}
}

func TestIndexGhostManager_QuiescesGrowthBeforeCachingMappingCapacity(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{ghostManager: m}
	m.db = db

	const chunkSize = int64(16 << 20) // == defaultIndexGhostMaxBytes
	p, err := pager.OpenWithOptions(filepath.Join(t.TempDir(), "index.db"), chunkSize, pager.OpenOptions{
		DisablePreGrow: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Grow near the chunk boundary so async pre-growth may schedule a second
	// 16 MiB chunk (32 MiB total > defaultIndexGhostMaxBytes).
	if err := p.GrowTo(uint64(chunkSize/page.PageSize) - 8); err != nil {
		_ = p.Close()
		t.Fatal(err)
	}

	g, err := newIndexGenWithMetadata(1, p, nil, nil, &owner)
	if err != nil {
		_ = p.Close()
		t.Fatal(err)
	}
	if rem := g.release(); rem != 0 {
		_ = g.close()
		t.Fatalf("expected refs=0, got %d", rem)
	}
	if metadata, charge, err := m.add(g); err != nil || metadata != nil || charge != 0 {
		t.Fatalf("add(g)=(%p,%d,%v)", metadata, charge, err)
	}

	// If async pre-growth already installed a second chunk before quiescence,
	// g must have been evicted immediately. Otherwise, background growth must be
	// stopped so a retained ghost cannot later exceed defaultIndexGhostMaxBytes.
	if !g.closeCompleted {
		time.Sleep(50 * time.Millisecond)
		gotCap := p.MappingCapacityBytes()
		if gotCap > defaultIndexGhostMaxBytes {
			t.Fatalf("retained ghost grew to %d bytes > defaultIndexGhostMaxBytes (%d) after enqueue", gotCap, defaultIndexGhostMaxBytes)
		}
		m.mu.Lock()
		cached := m.ghosts[0].mappedBytes
		m.mu.Unlock()
		if cached != gotCap {
			t.Fatalf("cached mappedBytes=%d != post-quiesce MappingCapacityBytes=%d", cached, gotCap)
		}
	}

	db.closeGhostManagerCompletionV6(true)
	if owner.Bytes() != 0 {
		t.Fatalf("retained bytes after teardown=%d, want 0", owner.Bytes())
	}
}

func TestIndexGhostManager_QuiesceRetiredGenerationGrowthConcurrentSwapRace(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{
		ghostManager: m,
		idxAll:       make(map[uint64]*indexGen),
	}
	m.db = db

	for i := 0; i < 64; i++ {
		cur, err := newIndexGenWithMetadata(uint64(i*2+1), nil, nil, nil, &owner)
		if err != nil {
			t.Fatal(err)
		}
		retired, err := newIndexGenWithMetadata(uint64(i*2+2), nil, nil, nil, &owner)
		if err != nil {
			t.Fatal(err)
		}
		_ = retired.release()
		db.trackIndex(cur)
		db.idx.Store(cur)

		done := make(chan struct{})
		go func() {
			defer close(done)
			quiesceRetiredGenerationGrowth(db, retired)
		}()
		// Concurrently swap away cur and immediately retire/detach it.
		next, err := newIndexGenWithMetadata(uint64(i*2+1000), nil, nil, nil, &owner)
		if err != nil {
			<-done
			t.Fatal(err)
		}
		db.idxMu.Lock()
		db.idx.Store(next)
		db.idxMu.Unlock()
		db.releaseIndex(cur)
		m.scavenge(0)
		<-done

		db.idxMu.Lock()
		db.idx.Store(nil)
		db.idxMu.Unlock()
		db.releaseIndex(next)
		_, _, _ = retired.closeWithCompletionV6()
		m.scavenge(0)
	}
	db.closeGhostManagerCompletionV6(true)
}

func TestIndexGhostManager_ConcurrentScavengeAndAdmissionCallbackNoDeadlock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	retiredSnap := d.AcquireSnapshot()
	if retiredSnap == nil {
		t.Fatal("expected snapshot")
	}
	retiredGen := retiredSnap.idx

	// Rotate twice so retiredGen is retired while pinned, and an unpinned gen2
	// sits in ghostManager.
	var expiredGen *indexGen
	for _, v := range []string{"v2", "v3"} {
		prev := d.idx.Load()
		if err := d.Set([]byte("key"), []byte(v)); err != nil {
			t.Fatal(err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if err := d.VacuumIndexOnline(context.Background()); err != nil {
			t.Fatal(err)
		}
		if v == "v3" {
			expiredGen = prev
		}
	}

	// Let the background loop settle any async addAsync wakeup from vacuum
	// before backdating expiredGen, so this test deterministically exercises
	// the explicit concurrent scavenge against an active admission callback.
	settleDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(settleDeadline) {
		d.ghostManager.mu.Lock()
		unquiesced := false
		for i := range d.ghostManager.ghosts {
			if !d.ghostManager.ghosts[i].growthQuiesced && ghostUnpinned(d.ghostManager.ghosts[i].gen) {
				unquiesced = true
				break
			}
		}
		d.ghostManager.mu.Unlock()
		if !unquiesced {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Mark expiredGen past maxAge so scavenge must drain snapshot acquisitions.
	d.ghostManager.mu.Lock()
	foundExpired := false
	for i := range d.ghostManager.ghosts {
		if d.ghostManager.ghosts[i].gen == expiredGen {
			d.ghostManager.ghosts[i].retiredAt = time.Now().Add(-10 * time.Second)
			foundExpired = true
		}
	}
	d.ghostManager.mu.Unlock()
	if !foundExpired {
		t.Fatal("expected expiredGen to remain in ghostManager before concurrent scavenge")
	}

	scavengeDone := make(chan struct{})
	callbackDone := make(chan error, 1)
	newSnapCh := make(chan *Snapshot, 1)
	go func() {
		s, acquireErr := d.AcquireSnapshotWithAllocationAdmission(func(SnapshotAllocationSizes) error {
			// Start blocking scavenge while this acquisition phase is active.
			go func() {
				defer close(scavengeDone)
				d.ghostManager.scavenge(defaultIndexGhostMaxAge)
			}()
			time.Sleep(25 * time.Millisecond)
			select {
			case <-scavengeDone:
				return fmt.Errorf("scavenge returned before active admission callback finished")
			default:
			}
			// Must acquire retirementMu and enqueue retiredGen without deadlocking
			// against the scavenger blocked in drainSnapshotAcquiresForRetirement.
			err := retiredSnap.Close()
			callbackDone <- err
			return err
		})
		if acquireErr != nil {
			callbackDone <- acquireErr
		}
		newSnapCh <- s
	}()

	select {
	case err := <-callbackDone:
		if err != nil {
			t.Fatalf("admission callback failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock between concurrent scavenge and closing retired snapshot in admission callback")
	}
	select {
	case newSnap := <-newSnapCh:
		if newSnap != nil {
			defer newSnap.Close()
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for AcquireSnapshotWithAllocationAdmission")
	}
	select {
	case <-scavengeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for concurrent scavenge to finish")
	}

	if !expiredGen.closeCompleted {
		t.Fatal("expected expired generation covered by drain to be closed")
	}
	if retiredGen.refs.Load() != 0 {
		t.Fatalf("expected retired generation refs=0, got %d", retiredGen.refs.Load())
	}
}

func TestIndexGhostManager_ExplicitDrainWaitsForInFlightDisposalError(t *testing.T) {
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	lease, err := d.AcquireStableResourceCaptureLease()
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()

	// Simulate a scavenger that already removed the last ghost from m.ghosts
	// and is mid-way through closeOriginalGeneration while holding retirementMu.
	d.ghostManager.retirementMu.Lock()
	released := false
	defer func() {
		if !released {
			d.ghostManager.retirementMu.Unlock()
		}
	}()

	drainErrCh := make(chan error, 1)
	go func() {
		drainErrCh <- d.DrainRetiredIndexGenerations(lease)
	}()

	time.Sleep(25 * time.Millisecond)
	select {
	case err := <-drainErrCh:
		t.Fatalf("DrainRetiredIndexGenerations returned before in-flight disposal finished: %v", err)
	default:
	}

	d.retainOriginalCleanupError(os.ErrClosed)
	released = true
	d.ghostManager.retirementMu.Unlock()

	select {
	case err := <-drainErrCh:
		if !errors.Is(err, os.ErrClosed) || !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("DrainRetiredIndexGenerations err=%v, want os.ErrClosed + ErrRecoveryRequired", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for DrainRetiredIndexGenerations after disposal completed")
	}
}

func TestIndexGhostManager_ExplicitDrainIncludesDeferredGeneration(t *testing.T) {
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	lease, err := d.AcquireStableResourceCaptureLease()
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()

	var owner retainedalloc.Owner
	owner.Initialize(0)
	deferredGen := newUnpinnedTestIndexGen(t, 999, &owner)

	// Simulate an active disposal batch with an empty ghosts queue.
	d.ghostManager.retirementMu.Lock()
	d.ghostManager.mu.Lock()
	d.ghostManager.disposing = true
	d.ghostManager.mu.Unlock()

	if metadata, charge, err := d.ghostManager.addAsync(deferredGen); err != nil || metadata != nil || charge != 0 {
		d.ghostManager.mu.Lock()
		d.ghostManager.disposing = false
		d.ghostManager.mu.Unlock()
		d.ghostManager.retirementMu.Unlock()
		t.Fatalf("addAsync=(%p,%d,%v)", metadata, charge, err)
	}
	d.ghostManager.mu.Lock()
	gotDeferred := d.ghostManager.deferredLen
	d.ghostManager.mu.Unlock()
	if gotDeferred != 1 {
		d.ghostManager.mu.Lock()
		d.ghostManager.disposing = false
		d.ghostManager.mu.Unlock()
		d.ghostManager.retirementMu.Unlock()
		t.Fatalf("expected 1 deferred generation, got %d", gotDeferred)
	}

	drainErrCh := make(chan error, 1)
	go func() {
		drainErrCh <- d.DrainRetiredIndexGenerations(lease)
	}()

	time.Sleep(25 * time.Millisecond)
	select {
	case err := <-drainErrCh:
		d.ghostManager.mu.Lock()
		d.ghostManager.disposing = false
		d.ghostManager.mu.Unlock()
		d.ghostManager.retirementMu.Unlock()
		t.Fatalf("DrainRetiredIndexGenerations returned before in-flight disposal finished: %v", err)
	default:
	}

	d.ghostManager.mu.Lock()
	d.ghostManager.disposing = false
	d.ghostManager.mu.Unlock()
	d.ghostManager.retirementMu.Unlock()

	select {
	case err := <-drainErrCh:
		if err != nil {
			t.Fatalf("DrainRetiredIndexGenerations failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for DrainRetiredIndexGenerations")
	}

	if !indexGenCloseCompleted(deferredGen) {
		t.Fatal("expected deferred generation retired before DrainRetiredIndexGenerations to be closed before drain returned")
	}
	d.ghostManager.mu.Lock()
	gotDeferred = d.ghostManager.deferredLen
	d.ghostManager.mu.Unlock()
	if gotDeferred != 0 {
		t.Fatalf("expected deferred queue empty after drain, got %d", gotDeferred)
	}
	if owner.Bytes() != 0 {
		t.Fatalf("expected all retained metadata refunded, got %d", owner.Bytes())
	}
}

type refuseAboveBudget struct {
	limit uint64
	used  uint64
}

func (b *refuseAboveBudget) AcquireRetention(n uint64) (retainedalloc.Lease, error) {
	if n > b.limit {
		return nil, retainedalloc.ErrCapacity
	}
	b.used = n
	return &refuseAboveLease{budget: b, bytes: n}, nil
}

type refuseAboveLease struct {
	budget *refuseAboveBudget
	bytes  uint64
}

func (l *refuseAboveLease) Resize(n uint64) error {
	if n > l.budget.limit {
		return retainedalloc.ErrCapacity
	}
	l.bytes = n
	l.budget.used = n
	return nil
}

func (l *refuseAboveLease) Close() {}

func TestIndexGhostManager_ExplicitDrainClosesDeferredWhenGhostGrowthRefused(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{ghostManager: m}
	m.db = db

	// Fill m.ghosts to cap=4 with pinned generations so flushing m.deferred
	// requires growing m.ghosts to cap=8.
	pinned := make([]*indexGen, 4)
	pinIDs := make([]int64, 4)
	for i := range pinned {
		pinned[i] = newUnpinnedTestIndexGen(t, uint64(i+1), &owner)
		pinIDs[i], err = pinned[i].registry.Register(uint64(i + 1))
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := m.add(pinned[i]); err != nil {
			t.Fatal(err)
		}
	}

	// Freeze retained metadata at its current usage (zero headroom) so neither
	// m.ghosts nor any auxiliary slice can grow; addAsync must still preserve
	// ownership via the allocation-free intrusive deferred queue.
	deferredGen := newUnpinnedTestIndexGen(t, 100, &owner)
	budget := &refuseAboveBudget{limit: ^uint64(0)}
	capture, err := owner.Enroll(budget)
	if err != nil {
		t.Fatal(err)
	}
	defer capture.Close()
	budget.limit = budget.used

	m.mu.Lock()
	m.disposing = true
	m.mu.Unlock()
	if _, _, err := m.addAsync(deferredGen); err != nil {
		t.Fatalf("expected intrusive deferred enqueue to succeed with zero metadata headroom, got %v", err)
	}
	m.mu.Lock()
	m.disposing = false
	m.mu.Unlock()

	m.scavenge(0)
	if !indexGenCloseCompleted(deferredGen) {
		t.Fatal("expected explicit drain to close deferred generation even when m.ghosts cannot grow")
	}
	m.mu.Lock()
	remDeferred := m.deferredLen
	m.mu.Unlock()
	if remDeferred != 0 {
		t.Fatalf("expected deferred queue empty, got %d", remDeferred)
	}

	for i := range pinned {
		pinned[i].registry.Unregister(pinIDs[i])
	}
	db.closeGhostManagerCompletionV6(true)
}

func TestIndexGhostManager_ExplicitDrainPreservesSeqAcrossDeferredPromotion(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{ghostManager: m}
	m.db = db

	// Fill m.ghosts to cap=4 with pinned generations so flushing m.deferred
	// requires growing m.ghosts to cap=8.
	pinned := make([]*indexGen, 4)
	pinIDs := make([]int64, 4)
	for i := range pinned {
		pinned[i] = newUnpinnedTestIndexGen(t, uint64(i+1), &owner)
		pinIDs[i], err = pinned[i].registry.Register(uint64(i + 1))
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := m.add(pinned[i]); err != nil {
			t.Fatal(err)
		}
	}

	deferredGen := newUnpinnedTestIndexGen(t, 200, &owner)
	budget := &refuseAboveBudget{limit: ^uint64(0)}
	capture, err := owner.Enroll(budget)
	if err != nil {
		t.Fatal(err)
	}
	defer capture.Close()
	budget.limit = budget.used

	// Enqueue deferredGen while disposing=true; verify it receives seq=5.
	m.mu.Lock()
	m.disposing = true
	m.mu.Unlock()
	if _, _, err := m.addAsync(deferredGen); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	m.disposing = false
	origSeq := m.deferredHead.ghostSeq
	origRetiredAt := m.deferredHead.ghostRetiredAt
	m.mu.Unlock()

	// Hold an active snapshot acquire phase so explicitDrain blocks after
	// capturing drainCutoffSeq (== origSeq).
	shard := snapshotAcquireShard()
	phase := db.beginSnapshotAcquire(shard)
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		m.scavenge(0)
	}()
	time.Sleep(25 * time.Millisecond)

	// Concurrently free a slot in m.ghosts and promote deferredGen before
	// ending the snapshot acquire phase. Its seq and retiredAt must be preserved.
	pinned[3].registry.Unregister(pinIDs[3])
	m.mu.Lock()
	m.ghosts = m.ghosts[:3]
	m.flushDeferredLocked()
	var promotedSeq uint64
	var promotedRetiredAt time.Time
	for _, g := range m.ghosts {
		if g.gen == deferredGen {
			promotedSeq = g.seq
			promotedRetiredAt = g.retiredAt
		}
	}
	m.mu.Unlock()
	if promotedSeq != origSeq || !promotedRetiredAt.Equal(origRetiredAt) {
		db.endSnapshotAcquire(shard, phase)
		<-drainDone
		t.Fatalf("promotion rewrote metadata: seq=%d (want %d), retiredAt=%v (want %v)", promotedSeq, origSeq, promotedRetiredAt, origRetiredAt)
	}

	db.endSnapshotAcquire(shard, phase)
	<-drainDone

	if !indexGenCloseCompleted(deferredGen) {
		t.Fatal("expected concurrently promoted deferred generation to be closed by explicit drain")
	}
	for i := 0; i < 3; i++ {
		pinned[i].registry.Unregister(pinIDs[i])
	}
	_, _, _ = pinned[3].closeWithCompletionV6()
	db.closeGhostManagerCompletionV6(true)
}

func TestIndexGhostManager_SyncAddWithQueuedPagerWriterNoDeadlock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	const chunkSize = int64(32 << 20)
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ChunkSize:              chunkSize,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	snapA := d.AcquireSnapshot()
	genA := snapA.idx

	if err := d.Set([]byte("key"), []byte("v2")); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	snapB := d.AcquireSnapshot()
	genB := snapB.idx

	if err := d.Set([]byte("key"), []byte("v3")); err != nil {
		_ = snapA.Close()
		_ = snapB.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = snapA.Close()
		_ = snapB.Close()
		t.Fatal(err)
	}
	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		_ = snapA.Close()
		_ = snapB.Close()
		t.Fatal(err)
	}

	// Queue a pager writer while holding genA's read lock, start synchronous
	// retirement of genA in another goroutine, then close retired snapB from
	// inside the callback (which must acquire m.mu without deadlocking).
	writerDone := make(chan error, 1)
	syncAddDone := make(chan error, 1)
	callbackDone := make(chan error, 1)
	go func() {
		callbackDone <- genA.pager.WithStableResourceFile(func(*os.File) error {
			targetPages := genA.pager.PageCount() + uint64(chunkSize/page.PageSize)
			go func() {
				writerDone <- genA.pager.GrowTo(targetPages)
			}()
			time.Sleep(20 * time.Millisecond)
			go func() {
				_, _, err := d.ghostManager.add(genA)
				syncAddDone <- err
			}()
			time.Sleep(20 * time.Millisecond)
			return snapB.Close()
		})
	}()

	select {
	case err := <-callbackDone:
		if err != nil {
			t.Fatalf("WithStableResourceFile callback failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock between synchronous add, queued pager writer, and closing retired snapB inside WithStableResourceFile")
	}
	<-writerDone
	if err := <-syncAddDone; err != nil {
		t.Fatalf("sync add failed: %v", err)
	}
	_ = snapA.Close()
	if !indexGenCloseCompleted(genB) {
		lease, err := d.AcquireStableResourceCaptureLease()
		if err != nil {
			t.Fatal(err)
		}
		defer lease.Release()
		_ = d.DrainRetiredIndexGenerations(lease)
	}
}

func TestIndexGhostManager_ExclusiveRetirementClaimBetweenReleaseAndSnapshotClose(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	var owner retainedalloc.Owner
	owner.Initialize(0)
	const chunkSize = int64(32 << 20) // > defaultIndexGhostMaxBytes so addAsync evicts immediately
	p, err := pager.OpenWithOptions(filepath.Join(t.TempDir(), "index.db"), chunkSize, pager.OpenOptions{
		DisablePreGrow: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.GrowTo(1); err != nil {
		_ = p.Close()
		t.Fatal(err)
	}
	oldGen, err := newIndexGenWithMetadata(d.nextIndexID(), p, nil, nil, &owner)
	if err != nil {
		_ = p.Close()
		t.Fatal(err)
	}
	d.trackIndex(oldGen)

	pinID, err := oldGen.registry.Register(1)
	if err != nil {
		t.Fatal(err)
	}

	paused := make(chan struct{})
	resume := make(chan struct{})
	prevHook := testAfterReleaseIndexRefZeroHook
	testAfterReleaseIndexRefZeroHook = func(g *indexGen) {
		if g == oldGen {
			close(paused)
			<-resume
		}
	}
	defer func() { testAfterReleaseIndexRefZeroHook = prevHook }()

	releaseDone := make(chan struct{})
	go func() {
		defer close(releaseDone)
		d.releaseIndex(oldGen)
	}()

	<-paused
	// Last snapshot unregisters its pin and triggers maybeReleaseRetiredIndex -> addAsync.
	oldGen.registry.Unregister(pinID)
	d.maybeReleaseRetiredIndex(oldGen)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if indexGenCloseCompleted(oldGen) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !indexGenCloseCompleted(oldGen) {
		close(resume)
		<-releaseDone
		t.Fatal("expected oversized oldGen to be claimed and closed promptly by background scavenger after addAsync")
	}

	// Resuming releaseIndex must observe oldGen already absent from idxAll and
	// return without touching detached metadata or re-enqueuing oldGen.
	close(resume)
	<-releaseDone

	d.idxMu.Lock()
	_, tracked := d.idxAll[oldGen.id]
	d.idxMu.Unlock()
	if tracked {
		t.Fatal("oldGen should not remain in idxAll")
	}
	d.ghostManager.mu.Lock()
	for _, ghost := range d.ghostManager.ghosts {
		if ghost.gen == oldGen {
			d.ghostManager.mu.Unlock()
			t.Fatal("oldGen was double-enqueued into ghostManager")
		}
	}
	d.ghostManager.mu.Unlock()
	if owner.Bytes() != 0 {
		t.Fatalf("expected all retained metadata refunded after exclusive close, got %d", owner.Bytes())
	}
}

func TestIndexGhostManager_CloseOversizedRetiredSnapshotInWithStableResourceFileNoDeadlock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	const chunkSize = int64(32 << 20) // > defaultIndexGhostMaxBytes (16 MiB)
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ChunkSize:              chunkSize,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	retiredSnap := d.AcquireSnapshot()
	if retiredSnap == nil {
		t.Fatal("expected snapshot")
	}
	retiredGen := retiredSnap.idx

	if err := d.Set([]byte("key"), []byte("v2")); err != nil {
		_ = retiredSnap.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = retiredSnap.Close()
		t.Fatal(err)
	}
	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		_ = retiredSnap.Close()
		t.Fatal(err)
	}
	if retiredGen.pager.MappingCapacityBytes() <= defaultIndexGhostMaxBytes {
		_ = retiredSnap.Close()
		t.Fatalf("expected retired pager mapped capacity (%d) > defaultIndexGhostMaxBytes (%d)", retiredGen.pager.MappingCapacityBytes(), defaultIndexGhostMaxBytes)
	}

	writerDone := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		// WithStableResourceFile holds retiredGen.pager's read lock; queue a
		// pager writer (mu.Lock) before calling retiredSnap.Close() so any
		// nested RLock in addAsync would deadlock behind the pending writer.
		done <- retiredGen.pager.WithStableResourceFile(func(*os.File) error {
			targetPages := retiredGen.pager.PageCount() + uint64(chunkSize/page.PageSize)
			go func() {
				writerDone <- retiredGen.pager.GrowTo(targetPages)
			}()
			time.Sleep(25 * time.Millisecond)
			return retiredSnap.Close()
		})
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WithStableResourceFile close failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock closing oversized retired snapshot inside WithStableResourceFile with queued pager writer")
	}

	select {
	case <-writerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for queued pager writer to complete after WithStableResourceFile returned")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if indexGenCloseCompleted(retiredGen) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected background scavenger to close oversized retired generation promptly after WithStableResourceFile returned")
}

func TestIndexGhostManager_CloseTwoRetiredSnapshotsInWithStableResourceFileNoDeadlock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	const chunkSize = int64(32 << 20) // > defaultIndexGhostMaxBytes (16 MiB)
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ChunkSize:              chunkSize,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	snapA := d.AcquireSnapshot()
	genA := snapA.idx

	if err := d.Set([]byte("key"), []byte("v2")); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	snapB := d.AcquireSnapshot()
	genB := snapB.idx

	if err := d.Set([]byte("key"), []byte("v3")); err != nil {
		_ = snapA.Close()
		_ = snapB.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = snapA.Close()
		_ = snapB.Close()
		t.Fatal(err)
	}
	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		_ = snapA.Close()
		_ = snapB.Close()
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		// Hold genA's pager read lock, close snapA (waking the scavenger which
		// blocks on genA's write lock while holding retirementMu), then close
		// snapB (whose addAsync must route to deferred under m.mu without
		// blocking on retirementMu).
		done <- genA.pager.WithStableResourceFile(func(*os.File) error {
			if err := snapA.Close(); err != nil {
				return err
			}
			// Wait for the scavenger to enter disposing state on genA's pager
			// lock before closing snapB so snapB routes deterministically to
			// m.deferred and activates disposal backpressure.
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				d.ghostManager.mu.Lock()
				disposing := d.ghostManager.disposing
				d.ghostManager.mu.Unlock()
				if disposing {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			if err := snapB.Close(); err != nil {
				return err
			}
			// Trigger a non-noop VacuumIndexOnline while holding genA's pager
			// read lock and with disposal backpressure active; admission must
			// return ErrVacuumInProgress immediately instead of waiting.
			if err := d.Set([]byte("key"), []byte("v4")); err != nil {
				return err
			}
			if err := d.Checkpoint(); err != nil {
				return err
			}
			if vacErr := d.VacuumIndexOnline(context.Background()); !errors.Is(vacErr, ErrVacuumInProgress) {
				return fmt.Errorf("expected ErrVacuumInProgress under disposal backpressure inside WithStableResourceFile, got %v", vacErr)
			}
			return nil
		})
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WithStableResourceFile dual close failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock closing two oversized retired snapshots inside WithStableResourceFile")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		d.ghostManager.mu.Lock()
		deferredLen := d.ghostManager.deferredLen
		d.ghostManager.mu.Unlock()
		if indexGenCloseCompleted(genA) && deferredLen == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !indexGenCloseCompleted(genA) {
		t.Fatal("expected oversized genA closed promptly after WithStableResourceFile returned")
	}
	d.ghostManager.mu.Lock()
	deferredLen := d.ghostManager.deferredLen
	d.ghostManager.mu.Unlock()
	if deferredLen != 0 {
		t.Fatalf("expected deferred inbox drained, got len=%d", deferredLen)
	}
	lease, err := d.AcquireStableResourceCaptureLease()
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	if err := d.DrainRetiredIndexGenerations(lease); err != nil {
		t.Fatal(err)
	}
	if !indexGenCloseCompleted(genB) {
		t.Fatal("expected genB closed after explicit DrainRetiredIndexGenerations")
	}
}

func TestIndexGhostManager_BackpressureWhileRetiredPagerReadLockHeld(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Simulate an active disposal batch holding retirementMu while one
	// unpinned generation is already deferred.
	var owner retainedalloc.Owner
	owner.Initialize(0)
	d.ghostManager.retirementMu.Lock()
	d.ghostManager.mu.Lock()
	d.ghostManager.disposing = true
	d.ghostManager.mu.Unlock()
	deferredGen := newUnpinnedTestIndexGen(t, 777, &owner)
	if _, _, err := d.ghostManager.addAsync(deferredGen); err != nil {
		d.ghostManager.mu.Lock()
		d.ghostManager.disposing = false
		d.ghostManager.mu.Unlock()
		d.ghostManager.retirementMu.Unlock()
		t.Fatal(err)
	}
	if !d.ghostManager.disposalBackpressureActive() {
		d.ghostManager.mu.Lock()
		d.ghostManager.disposing = false
		d.ghostManager.mu.Unlock()
		d.ghostManager.retirementMu.Unlock()
		t.Fatal("expected disposalBackpressureActive while disposing with deferred entry")
	}
	if err := d.Set([]byte("bp"), []byte("1")); err != nil {
		d.ghostManager.mu.Lock()
		d.ghostManager.disposing = false
		d.ghostManager.mu.Unlock()
		d.ghostManager.retirementMu.Unlock()
		t.Fatal(err)
	}

	// Vacuum admission must fail fast with ErrVacuumInProgress instead of
	// waiting indefinitely (e.g., when called from a retired pager callback).
	vacDone := make(chan error, 1)
	go func() {
		vacDone <- d.VacuumIndexOnline(context.Background())
	}()
	select {
	case err := <-vacDone:
		if !errors.Is(err, ErrVacuumInProgress) {
			d.ghostManager.mu.Lock()
			d.ghostManager.disposing = false
			d.ghostManager.mu.Unlock()
			d.ghostManager.retirementMu.Unlock()
			t.Fatalf("expected ErrVacuumInProgress under disposal backpressure, got %v", err)
		}
	case <-time.After(5 * time.Second):
		d.ghostManager.mu.Lock()
		d.ghostManager.disposing = false
		d.ghostManager.mu.Unlock()
		d.ghostManager.retirementMu.Unlock()
		t.Fatal("VacuumIndexOnline blocked under disposal backpressure instead of returning ErrVacuumInProgress")
	}

	// AcquireStableSnapshot must remain unblocked while disposal is stalled.
	snapDone := make(chan *Snapshot, 1)
	go func() {
		snapDone <- d.AcquireStableSnapshot()
	}()
	select {
	case s := <-snapDone:
		if s != nil {
			_ = s.Close()
		}
	case <-time.After(5 * time.Second):
		d.ghostManager.mu.Lock()
		d.ghostManager.disposing = false
		d.ghostManager.mu.Unlock()
		d.ghostManager.retirementMu.Unlock()
		t.Fatal("AcquireStableSnapshot deadlocked under disposal backpressure")
	}

	d.ghostManager.mu.Lock()
	d.ghostManager.disposing = false
	d.ghostManager.mu.Unlock()
	d.ghostManager.retirementMu.Unlock()
	if d.ghostManager.disposalBackpressureActive() {
		t.Fatal("expected disposalBackpressureActive to clear after disposal finished")
	}
}

func TestIndexGhostManager_SingleRetiredSnapshotCallbackVacuumNoDeadlock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	const chunkSize = int64(32 << 20) // > defaultIndexGhostMaxBytes (16 MiB)
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ChunkSize:              chunkSize,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	snapA := d.AcquireSnapshot()
	genA := snapA.idx

	if err := d.Set([]byte("key"), []byte("v2")); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	genB := d.idx.Load()

	// Prepare a non-noop workload before entering genA's pager callback so
	// VacuumIndexOnline does real rotation work without growing genA.
	if err := d.Set([]byte("key"), []byte("v3")); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = snapA.Close()
		t.Fatal(err)
	}

	cbDone := make(chan error, 1)
	go func() {
		cbDone <- genA.pager.WithStableResourceFile(func(*os.File) error {
			// Close the ONLY oversized retired snapshot so the scavenger enters
			// disposing state on genA's pager lock with an empty deferred queue.
			if err := snapA.Close(); err != nil {
				return err
			}
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				d.ghostManager.mu.Lock()
				disposing := d.ghostManager.disposing
				deferredLen := d.ghostManager.deferredLen
				d.ghostManager.mu.Unlock()
				if disposing {
					if deferredLen != 0 {
						return fmt.Errorf("expected empty deferred queue, got %d", deferredLen)
					}
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			// VacuumIndexOnline passes disposalBackpressureActive (deferred is
			// empty) and MUST retire genB asynchronously without waiting on
			// retirementMu held by the blocked scavenger.
			return d.VacuumIndexOnline(context.Background())
		})
	}()

	select {
	case err := <-cbDone:
		if err != nil {
			t.Fatalf("WithStableResourceFile single-snapshot vacuum failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock running VacuumIndexOnline from single retired snapshot callback while disposal is blocked")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		d.ghostManager.mu.Lock()
		deferredLen := d.ghostManager.deferredLen
		d.ghostManager.mu.Unlock()
		if indexGenCloseCompleted(genA) && deferredLen == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !indexGenCloseCompleted(genA) {
		t.Fatal("expected oversized genA closed promptly after WithStableResourceFile returned")
	}
	lease, err := d.AcquireStableResourceCaptureLease()
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	if err := d.DrainRetiredIndexGenerations(lease); err != nil {
		t.Fatal(err)
	}
	if !indexGenCloseCompleted(genB) {
		t.Fatal("expected genB closed after explicit DrainRetiredIndexGenerations")
	}
}

func TestIndexGhostManager_CurrentOversizedPagerCallbackVacuumNoDeadlock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	const chunkSize = int64(32 << 20) // > defaultIndexGhostMaxBytes (16 MiB)
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ChunkSize:              chunkSize,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	curGen := d.idx.Load()
	if curGen.pager.MappingCapacityBytes() <= defaultIndexGhostMaxBytes {
		t.Fatalf("expected curGen mapped capacity (%d) > defaultIndexGhostMaxBytes (%d)", curGen.pager.MappingCapacityBytes(), defaultIndexGhostMaxBytes)
	}

	cbDone := make(chan error, 1)
	go func() {
		cbDone <- curGen.pager.WithStableResourceFile(func(*os.File) error {
			// Vacuuming while borrowing the current oversized pager must
			// retire curGen asynchronously so disposal waits until after the
			// callback releases its read lock.
			return d.VacuumIndexOnline(context.Background())
		})
	}()

	select {
	case err := <-cbDone:
		if err != nil {
			t.Fatalf("WithStableResourceFile current-pager vacuum failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock running VacuumIndexOnline while borrowing current oversized pager")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if indexGenCloseCompleted(curGen) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected oversized curGen closed promptly after WithStableResourceFile returned")
}

func TestIndexGhostManager_ConcurrentCloseDuringVacuumNoRace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	oldGen := d.idx.Load()

	enteredHook := make(chan struct{})
	releaseHook := make(chan struct{})
	var once sync.Once
	prevHook := testAfterReleaseIndexRefZeroHook
	testAfterReleaseIndexRefZeroHook = func(g *indexGen) {
		if prevHook != nil {
			prevHook(g)
		}
		if g == oldGen {
			once.Do(func() {
				close(enteredHook)
				<-releaseHook
			})
		}
	}
	defer func() { testAfterReleaseIndexRefZeroHook = prevHook }()

	vacDone := make(chan error, 1)
	go func() {
		vacDone <- d.VacuumIndexOnline(context.Background())
	}()

	select {
	case <-enteredHook:
	case <-time.After(5 * time.Second):
		close(releaseHook)
		<-vacDone
		_ = d.Close()
		t.Fatal("timed out waiting for vacuum releaseIndex hook")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- d.Close()
	}()

	// DB.Close must wait at maintenanceMu until vacuum finishes enqueueing
	// oldGen into ghostManager so teardown never races with db.ghostManager.
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-closeDone:
		close(releaseHook)
		<-vacDone
		t.Fatalf("DB.Close completed while vacuum retirement still paused inside releaseIndex: %v", err)
	default:
	}

	close(releaseHook)
	if err := <-vacDone; err != nil {
		<-closeDone
		t.Fatalf("VacuumIndexOnline failed: %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("DB.Close failed: %v", err)
	}
	if !indexGenCloseCompleted(oldGen) {
		t.Fatal("expected oldGen closed by teardown")
	}
}

func TestIndexGhostManager_ConcurrentCloseDuringPreAdmissionVacuumNoRace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}

	vacDone := make(chan error, 1)
	go func() {
		vacDone <- d.VacuumIndexOnline(context.Background())
	}()
	// Concurrently close during pre-admission vacuum startup; the backpressure
	// check reads db.ghostManager under maintenanceMu so no race or nil panic
	// can occur with DB.Close clearing db.ghostManager.
	closeErr := d.Close()
	vacErr := <-vacDone
	if closeErr != nil {
		t.Fatalf("DB.Close failed: %v", closeErr)
	}
	if vacErr != nil && !errors.Is(vacErr, ErrClosed) && !errors.Is(vacErr, ErrVacuumInProgress) && !errors.Is(vacErr, context.Canceled) {
		// Any teardown-induced error is acceptable; only panics/races fail.
		t.Logf("VacuumIndexOnline returned during concurrent close: %v", vacErr)
	}
}

func TestDrainVacuumPublicationOutsideWriteMuAfterClose(t *testing.T) {
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	_, coordinator := d.loadRootPublicationRuntimeV1()
	if coordinator == nil {
		_ = d.Close()
		t.Fatal("expected active root publication coordinator")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulates a pre-admission vacuum goroutine that sampled coordinator
	// before DB.Close ran ReleasePhysicalMetadata (which clears c.clock).
	err = drainVacuumPublicationOutsideWriteMu(context.Background(), coordinator)
	if !errors.Is(err, rootpublication.ErrClosed) {
		t.Fatalf("drainVacuumPublicationOutsideWriteMu after close err = %v, want %v", err, rootpublication.ErrClosed)
	}
}

func TestIndexGhostManager_BackgroundScavengeHandlesDeferredWhenGhostAllocRefused(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{ghostManager: m}
	m.start(db)
	defer db.closeGhostManagerCompletionV6(true)

	// Create both generations before freezing retained metadata so their own
	// birth charges fit, leaving zero headroom for growing m.ghosts.
	pinnedGen := newUnpinnedTestIndexGen(t, 301, &owner)
	pinID, err := pinnedGen.registry.Register(1)
	if err != nil {
		t.Fatal(err)
	}
	unpinnedGen := newUnpinnedTestIndexGen(t, 302, &owner)

	// Freeze retained metadata at its current usage (zero headroom) while
	// m.ghosts is completely empty, so addAsync falls back to the intrusive
	// deferred queue.
	budget := &refuseAboveBudget{limit: ^uint64(0)}
	capture, err := owner.Enroll(budget)
	if err != nil {
		pinnedGen.registry.Unregister(pinID)
		t.Fatal(err)
	}
	defer capture.Close()
	budget.limit = budget.used

	// Enqueue a pinned generation first; background scavenging must leave it
	// open and must not spin.
	if _, _, err := m.addAsync(pinnedGen); err != nil {
		pinnedGen.registry.Unregister(pinID)
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if indexGenCloseCompleted(pinnedGen) {
		pinnedGen.registry.Unregister(pinID)
		t.Fatal("pinned deferred generation closed while still pinned")
	}

	// Enqueue an unpinned generation with m.ghosts still empty; the background
	// scavenger must close it promptly without any explicit drain call.
	if _, _, err := m.addAsync(unpinnedGen); err != nil {
		pinnedGen.registry.Unregister(pinID)
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if indexGenCloseCompleted(unpinnedGen) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !indexGenCloseCompleted(unpinnedGen) {
		pinnedGen.registry.Unregister(pinID)
		t.Fatal("expected background scavenger to close unpinned deferred generation with empty m.ghosts and refused growth")
	}
	if indexGenCloseCompleted(pinnedGen) {
		pinnedGen.registry.Unregister(pinID)
		t.Fatal("pinned deferred generation closed while unpinned entry was scavenged")
	}

	m.mu.Lock()
	remDeferred := m.deferredLen
	remGhosts := len(m.ghosts)
	m.mu.Unlock()
	if remDeferred+remGhosts != 1 {
		pinnedGen.registry.Unregister(pinID)
		t.Fatalf("expected only pinned generation retained (deferred=%d ghosts=%d)", remDeferred, remGhosts)
	}
	pinnedGen.registry.Unregister(pinID)
}

func TestIndexGhostManager_PruneInsideWithStableResourceFileAfterVacuumNoDeadlock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	const chunkSize = int64(32 << 20) // > defaultIndexGhostMaxBytes (16 MiB)
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ChunkSize:              chunkSize,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	// Simulate Prune having borrowed oldGen before a concurrent vacuum rotated
	// it and dropped the DB-held reference, then releasing its final ref inside
	// oldGen.pager.WithStableResourceFile.
	oldGen := d.acquireIndexWithWrapperBorrow()
	if oldGen == nil {
		t.Fatal("expected current generation")
	}
	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		d.releaseIndexWithDrain(oldGen, false)
		_, _, _ = oldGen.releaseWrapperBorrowCompletionV6(nil, nil)
		t.Fatal(err)
	}
	if indexGenCloseCompleted(oldGen) {
		d.releaseIndexWithDrain(oldGen, false)
		_, _, _ = oldGen.releaseWrapperBorrowCompletionV6(nil, nil)
		t.Fatal("expected oldGen kept alive while Prune holds physical ref")
	}

	cbDone := make(chan error, 1)
	go func() {
		cbDone <- oldGen.pager.WithStableResourceFile(func(*os.File) error {
			d.releaseIndexWithDrain(oldGen, false)
			_, _, err := oldGen.releaseWrapperBorrowCompletionV6(nil, nil)
			return err
		})
	}()

	select {
	case err := <-cbDone:
		if err != nil {
			t.Fatalf("Prune-style release inside WithStableResourceFile failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock releasing final oversized Prune ref inside WithStableResourceFile")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if indexGenCloseCompleted(oldGen) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected oversized oldGen closed promptly after WithStableResourceFile returned")
}

func TestIndexGhostManager_SystemReadFallbackPinsGenerationAcrossVacuum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	const chunkSize = int64(32 << 20) // > defaultIndexGhostMaxBytes (16 MiB)
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ChunkSize:              chunkSize,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.Set([]byte("key"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	idx, sysRoot, err := d.acquireSystemReadRootFallback()
	if err != nil {
		t.Fatalf("acquireSystemReadRootFallback failed: %v", err)
	}
	if idx == nil || idx.pager == nil {
		t.Fatalf("expected live idx and pager, got idx=%v sysRoot=%d", idx, sysRoot)
	}

	// Rotate and attempt disposal while the fallback read retains idx.
	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		d.releaseIndexWithDrain(idx, false)
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if indexGenCloseCompleted(idx) {
		d.releaseIndexWithDrain(idx, false)
		t.Fatal("retired generation was closed while system-read fallback held its reference")
	}

	// Release the fallback reference; the oversized retired generation must
	// then close promptly via the background scavenger.
	d.releaseIndexWithDrain(idx, false)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if indexGenCloseCompleted(idx) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected oversized generation closed promptly after system-read fallback released")
}

func TestIndexGhostManager_ConcurrentGettersAndOversizedVacuums(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	const chunkSize = int64(32 << 20)
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ChunkSize:              chunkSize,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	stop := make(chan struct{})
	readersDone := make(chan struct{})
	go func() {
		defer close(readersDone)
		for {
			select {
			case <-stop:
				return
			default:
				if d.Pager() == nil || d.Zipper() == nil {
					t.Errorf("unexpected nil Pager/Zipper from live DB")
					return
				}
			}
		}
	}()

	for i := 0; i < 4; i++ {
		if err := d.Set([]byte("k"), []byte(fmt.Sprintf("v-%d", i))); err != nil {
			close(stop)
			<-readersDone
			t.Fatal(err)
		}
		if err := d.Checkpoint(); err != nil {
			close(stop)
			<-readersDone
			t.Fatal(err)
		}
		if err := d.VacuumIndexOnline(context.Background()); err != nil {
			close(stop)
			<-readersDone
			t.Fatal(err)
		}
	}
	close(stop)
	<-readersDone
}

func TestIndexGhostManager_InlineScavengePinnedGhostArmsBackgroundLoop(t *testing.T) {
	var owner retainedalloc.Owner
	owner.Initialize(0)
	m, err := newIndexGhostManager(&owner)
	if err != nil {
		t.Fatal(err)
	}
	db := &DB{ghostManager: m}
	m.start(db)
	defer func() {
		db.closeGhostManagerCompletionV6(true)
	}()

	// Manager starts parked at 0 Hz with 0 ghosts.
	m.mu.Lock()
	if m.loopRunning {
		m.mu.Unlock()
		t.Fatal("expected ghostManager loop parked at 0 Hz when empty")
	}
	m.mu.Unlock()

	// Create an oversized unpinned generation (> defaultIndexGhostMaxBytes) so
	// addWithDrain sees needsScavenge == true and enters inline scavengeWithCaps
	// without calling signalScavengeLocked beforehand.
	p, err := pager.Open(filepath.Join(t.TempDir(), "oversize.db"), 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Alloc(1); err != nil {
		_ = p.Close()
		t.Fatal(err)
	}
	gen, err := newIndexGenWithMetadata(1, p, nil, nil, &owner)
	if err != nil {
		_ = p.Close()
		t.Fatal(err)
	}
	if rem := gen.release(); rem != 0 {
		t.Fatalf("expected refs=0, got %d", rem)
	}

	// Hold an in-flight lock-free snapshot acquire so inline scavengeWithCaps
	// blocks in drainSnapshotAcquiresForRetirement, then register a snapshot pin
	// on gen before ending the acquire phase.
	shard := snapshotAcquireShard()
	phase := db.beginSnapshotAcquire(shard)

	added := make(chan struct{})
	go func() {
		defer close(added)
		if _, _, addErr := m.add(gen); addErr != nil {
			t.Errorf("m.add: %v", addErr)
		}
	}()

	time.Sleep(25 * time.Millisecond)
	pinID, err := gen.registry.Register(1)
	if err != nil {
		t.Fatal(err)
	}
	db.endSnapshotAcquire(shard, phase)

	select {
	case <-added:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for m.add to complete")
	}

	if indexGenCloseCompleted(gen) {
		t.Fatal("pinned generation closed prematurely")
	}
	m.mu.Lock()
	loopRunning := m.loopRunning
	ghostCount := len(m.ghosts)
	m.mu.Unlock()
	if !loopRunning || ghostCount != 1 {
		t.Fatalf("expected background scavenger loop armed for retained pinned ghost: loopRunning=%t ghosts=%d", loopRunning, ghostCount)
	}

	// Unpinning without any explicit scavenge/addAsync call must still reclaim
	// the oversized ghost on the background loop's timer and then park at 0 Hz.
	gen.registry.Unregister(pinID)

	deadline := time.Now().Add(5 * time.Second)
	for !indexGenCloseCompleted(gen) {
		if time.Now().After(deadline) {
			t.Fatal("background scavenger did not reclaim unpinned ghost retained by inline scavenge")
		}
		time.Sleep(15 * time.Millisecond)
	}

	deadline = time.Now().Add(3 * time.Second)
	for {
		m.mu.Lock()
		running := m.loopRunning
		remGhosts := len(m.ghosts)
		m.mu.Unlock()
		if !running && remGhosts == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected ghostManager loop to return to 0-Hz parked state: loopRunning=%t ghosts=%d", running, remGhosts)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func BenchmarkIndexGhostManager_ScavengeDeferredBacklog(b *testing.B) {
	const backlog = 2048
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		var owner retainedalloc.Owner
		owner.Initialize(0)
		m, err := newIndexGhostManager(&owner)
		if err != nil {
			b.Fatal(err)
		}
		db := &DB{ghostManager: m}
		m.db = db
		now := time.Now()
		ghosts := make([]ghostIndex, backlog)
		for j := range ghosts {
			g, err := newIndexGenWithMetadata(uint64(j+1), nil, nil, nil, &owner)
			if err != nil {
				b.Fatal(err)
			}
			_ = g.release()
			ghosts[j] = ghostIndex{
				gen:         g,
				retiredAt:   now,
				mappedBytes: 256 << 10,
				seq:         uint64(j + 1),
			}
		}
		m.mu.Lock()
		m.ghosts = ghosts
		m.nextSeq = backlog
		m.mu.Unlock()
		b.StartTimer()
		m.scavenge(defaultIndexGhostMaxAge)
		b.StopTimer()
		if len(m.ghosts) != defaultIndexGhostMaxCount {
			b.Fatalf("len(ghosts)=%d, want %d", len(m.ghosts), defaultIndexGhostMaxCount)
		}
		db.closeGhostManagerCompletionV6(true)
	}
}
