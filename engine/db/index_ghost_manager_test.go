package db

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"treedb.dev/internal/retainedalloc"
)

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
	m.ghosts = []ghostIndex{
		{gen: g1, retiredAt: now, mappedBytes: 5 << 20, seq: 1},
		{gen: g2, retiredAt: now, mappedBytes: 5 << 20, seq: 2},
		{gen: g3, retiredAt: now, mappedBytes: 5 << 20, seq: 3},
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
	m.ghosts = append(m.ghosts, ghostIndex{gen: g4, retiredAt: time.Now(), mappedBytes: defaultIndexGhostMaxBytes + 4096, seq: 4})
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
	if pinnedGen.closeCompleted {
		t.Fatal("pinned generation was closed while snapshot remained live")
	}
	if got, err := pinnedSnap.Get([]byte("k-000")); err != nil || string(got) != "initial-value" {
		t.Fatalf("pinned snapshot read=(%q,%v), want initial-value", got, err)
	}

	d.ghostManager.mu.Lock()
	unpinnedGhosts := 0
	for _, ghost := range d.ghostManager.ghosts {
		if ghostUnpinned(ghost.gen) {
			unpinnedGhosts++
		}
	}
	d.ghostManager.mu.Unlock()
	if unpinnedGhosts > defaultIndexGhostMaxCount {
		t.Fatalf("unpinned ghost count=%d exceeds cap %d", unpinnedGhosts, defaultIndexGhostMaxCount)
	}
	for i := 0; i < len(retired)-1; i++ {
		if !retired[i].closeCompleted {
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
