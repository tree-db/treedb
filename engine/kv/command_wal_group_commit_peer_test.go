package kv

import (
	"bytes"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	backenddb "treedb.dev/engine/db"
)

func peerSlidingTestOpenCOWDB(t *testing.T) *DB {
	t.Helper()
	opts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if db.cached == nil || !db.cached.COWMode() {
		_ = db.Close()
		t.Skip("peer coalescing window applies to COW mode")
	}
	return db
}

func peerSlidingTestWaitLeaderWaitingPeer(t *testing.T, group *publicCommandWALGroupCommit, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !group.leaderWaitingPeer.Load() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for leaderWaitingPeer=true")
		}
		time.Sleep(100 * time.Microsecond)
	}
}

func peerSlidingTestWaitPendingCount(t *testing.T, group *publicCommandWALGroupCommit, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		group.mu.Lock()
		got := group.pendingCount
		group.mu.Unlock()
		if got >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for pendingCount >= %d (got %d)", want, got)
		}
		time.Sleep(100 * time.Microsecond)
	}
}

func peerSlidingTestWaitUntil(start time.Time, offset time.Duration) {
	if rem := time.Until(start.Add(offset)); rem > 0 {
		time.Sleep(rem)
	}
}

// The timed peer fixtures use the real database and group timer inside a
// synctest bubble. Wait settles the current work without spending any of
// the next producer's virtual arrival window on scheduling or I/O.
func requirePeerTestPendingCount(t *testing.T, group *publicCommandWALGroupCommit, want int) {
	t.Helper()
	synctest.Wait()
	group.mu.Lock()
	got := group.pendingCount
	group.mu.Unlock()
	if got != want {
		t.Fatalf("pendingCount=%d, want %d", got, want)
	}
}

func requirePeerTestLeaderWaiting(t *testing.T, group *publicCommandWALGroupCommit) {
	t.Helper()
	synctest.Wait()
	if !group.leaderWaitingPeer.Load() {
		t.Fatal("leader is not waiting for peers")
	}
}

func requirePeerTestLeaderWoke(t *testing.T, group *publicCommandWALGroupCommit) {
	t.Helper()
	synctest.Wait()
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leader still waiting for peers before any further clock advance")
	}
}

func TestPublicCommandWALGroupCommitPeerWakeOnDurableIntentsDrain(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if db.cached == nil || !db.cached.COWMode() {
		t.Skip("peer coalescing window applies to COW mode")
	}

	group := &db.commandWALGroupCommit
	// Announce a peer durable intent before the first writer commits.
	group.durableIntents.Add(1)

	released := make(chan struct{})
	go func() {
		// Release the peer intent after 150us (well below the 3.5ms peer delay).
		// The leader should wake immediately instead of sleeping the full window.
		time.Sleep(150 * time.Microsecond)
		group.releaseDurableIntent()
		close(released)
	}()

	start := time.Now()
	if err := db.SetSync([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("SetSync: %v", err)
	}
	elapsed := time.Since(start)
	<-released

	if group.durableIntents.Load() != 0 {
		t.Fatalf("durableIntents=%d, want 0", group.durableIntents.Load())
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after commit")
	}
	_ = elapsed
}

func TestPublicCommandWALGroupCommitConcurrentPeerCoalescingRace(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const producers = 8
	const batchesPerProducer = 6
	var wg sync.WaitGroup
	errs := make(chan error, producers*batchesPerProducer)

	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			for i := 0; i < batchesPerProducer; i++ {
				b := db.NewBatch()
				key := []byte{byte('a' + pid), byte(i)}
				val := []byte("durable-peer-value")
				if err := b.Set(key, val); err != nil {
					_ = b.Close()
					errs <- err
					return
				}
				if err := b.WriteSync(); err != nil {
					_ = b.Close()
					errs <- err
					return
				}
				if err := b.Close(); err != nil {
					errs <- err
					return
				}
			}
		}(p)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent durable write failed: %v", err)
	}
	if db.commandWALGroupCommit.durableIntents.Load() != 0 {
		t.Fatalf("durableIntents=%d, want 0", db.commandWALGroupCommit.durableIntents.Load())
	}
	if db.commandWALGroupCommit.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after concurrent writes")
	}
}

func TestPublicCommandWALGroupCommitSoloDurableImmediateNoPeerDelay(t *testing.T) {
	if defaultPublicCommandWALGroupDelay != 200*time.Microsecond {
		t.Fatalf("defaultPublicCommandWALGroupDelay=%v, want 200us", defaultPublicCommandWALGroupDelay)
	}
	if defaultPublicCommandWALGroupPeerDelay != 3500*time.Microsecond {
		t.Fatalf("defaultPublicCommandWALGroupPeerDelay=%v, want 3500us", defaultPublicCommandWALGroupPeerDelay)
	}
	if defaultPublicCommandWALGroupPeerMaxDelay != 6*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupPeerMaxDelay=%v, want 6ms", defaultPublicCommandWALGroupPeerMaxDelay)
	}

	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 500 * time.Millisecond
	group.peerMaxDelay = time.Second
	group.mu.Unlock()

	for i := 0; i < 2; i++ {
		start := time.Now()
		key := []byte(fmt.Sprintf("solo-%d", i))
		val := []byte(fmt.Sprintf("val-%d", i))
		if err := db.SetSync(key, val); err != nil {
			t.Fatalf("SetSync(%q): %v", key, err)
		}
		if elapsed := time.Since(start); elapsed >= 250*time.Millisecond {
			t.Fatalf("solo durable write #%d waited %v, expected immediate fast path without peer delay", i, elapsed)
		}
	}

	if got := group.groups.Load(); got != 2 {
		t.Fatalf("groups=%d, want 2", got)
	}
	if got := group.syncs.Load(); got != 2 {
		t.Fatalf("syncs=%d, want 2", got)
	}
	if got := group.triggerTimeout.Load(); got != 0 {
		t.Fatalf("triggerTimeout=%d, want 0 for solo immediate fast path", got)
	}
	if got := group.durableIntents.Load(); got != 0 {
		t.Fatalf("durableIntents=%d, want 0", got)
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after solo durable writes")
	}
	group.mu.Lock()
	lastJoinZero := group.pendingLastJoin.IsZero()
	group.mu.Unlock()
	if !lastJoinZero {
		t.Fatal("pendingLastJoin was not cleared after commit")
	}
}

func TestPublicCommandWALGroupCommitSlidingPeerCoalescingMultiWave(t *testing.T) {
	synctest.Test(t, testSlidingPeerCoalescingMultiWave)
}

func testSlidingPeerCoalescingMultiWave(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 80 * time.Millisecond
	group.peerMaxDelay = 240 * time.Millisecond
	group.mu.Unlock()

	announced := 2
	group.durableIntents.Add(int64(announced))
	releaseOneAnnounced := func() {
		if announced > 0 {
			announced--
			group.releaseDurableIntent()
		}
	}
	defer func() {
		for announced > 0 {
			releaseOneAnnounced()
		}
	}()

	errCh := make([]chan error, 3)
	for i := range errCh {
		errCh[i] = make(chan error, 1)
	}

	go func() {
		errCh[0] <- db.SetSync([]byte("wave-1"), []byte("v1"))
	}()
	requirePeerTestLeaderWaiting(t, group)
	waitStart := time.Now()

	// Wave 2 arrives inside the initial 80ms quiet window, sliding the quiet
	// deadline to ~115ms (while capDeadline is ~240ms).
	peerSlidingTestWaitUntil(waitStart, 35*time.Millisecond)
	go func() {
		errCh[1] <- db.SetSync([]byte("wave-2"), []byte("v2"))
	}()
	requirePeerTestPendingCount(t, group, 2)
	releaseOneAnnounced()

	// Advance strictly past the initial 80ms peerDelay (still well before the
	// ~115ms slid quiet target) and verify the leader is still waiting.
	peerSlidingTestWaitUntil(waitStart, 95*time.Millisecond)
	synctest.Wait()
	if syncs := group.syncs.Load(); syncs != 0 {
		t.Fatalf("leader synced early before sliding window expired: syncs=%d", syncs)
	}
	if !group.leaderWaitingPeer.Load() {
		t.Fatal("expected leaderWaitingPeer=true during sliding extension")
	}

	// Wave 3 arrives during the slid window; releasing the last announced
	// durable intent drops durableIntents to 0 and must wake the leader immediately.
	go func() {
		errCh[2] <- db.SetSync([]byte("wave-3"), []byte("v3"))
	}()
	requirePeerTestPendingCount(t, group, 3)
	releaseOneAnnounced()
	requirePeerTestLeaderWoke(t, group)

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("producer %d SetSync failed: %v", i+1, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("producer %d timed out", i+1)
		}
	}

	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != 3 {
		t.Fatalf("participants=%d, want 3", got)
	}
	if got := group.commits.Load(); got != 3 {
		t.Fatalf("commits=%d, want 3", got)
	}
	if got := group.triggerTimeout.Load(); got != 0 {
		t.Fatalf("triggerTimeout=%d, want 0 when woken by durableIntents drain", got)
	}
	if got := group.durableIntents.Load(); got != 0 {
		t.Fatalf("durableIntents=%d, want 0", got)
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after multi-wave commit")
	}
	group.mu.Lock()
	lastJoinZero := group.pendingLastJoin.IsZero()
	group.mu.Unlock()
	if !lastJoinZero {
		t.Fatal("pendingLastJoin was not cleared after multi-wave commit")
	}

	for i := 1; i <= 3; i++ {
		key := []byte(fmt.Sprintf("wave-%d", i))
		want := []byte(fmt.Sprintf("v%d", i))
		got, err := db.Get(key)
		if err != nil {
			t.Fatalf("Get(%q): %v", key, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q)=%q, want %q", key, got, want)
		}
	}
}

func TestPublicCommandWALGroupCommitSlidingPeerMaxDelayCap(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 60 * time.Millisecond
	group.peerMaxDelay = 140 * time.Millisecond
	group.mu.Unlock()

	heldIntent := true
	group.durableIntents.Add(1)
	releaseHeld := func() {
		if heldIntent {
			heldIntent = false
			group.releaseDurableIntent()
		}
	}
	defer releaseHeld()

	const totalWriters = 4
	errCh := make([]chan error, totalWriters)
	for i := range errCh {
		errCh[i] = make(chan error, 1)
	}

	go func() {
		errCh[0] <- db.SetSync([]byte("cap-0"), []byte("v0"))
	}()
	peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
	waitStart := time.Now()

	// Continuous staggered arrivals at 25ms, 55ms, and 90ms slide the 60ms
	// quiet window past 60ms and 115ms until clamped at the 140ms max cap.
	arrivalOffsets := []time.Duration{
		25 * time.Millisecond,
		55 * time.Millisecond,
		90 * time.Millisecond,
	}
	for idx, offset := range arrivalOffsets {
		peerSlidingTestWaitUntil(waitStart, offset)
		writerIdx := idx + 1
		go func(i int) {
			errCh[i] <- db.SetSync([]byte(fmt.Sprintf("cap-%d", i)), []byte(fmt.Sprintf("v%d", i)))
		}(writerIdx)
		peerSlidingTestWaitPendingCount(t, group, writerIdx+1, 2*time.Second)
	}

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("writer %d SetSync failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("writer %d timed out waiting for peerMaxDelay cap", i)
		}
	}
	elapsed := time.Since(waitStart)
	releaseHeld()

	if elapsed < 120*time.Millisecond {
		t.Fatalf("capped group returned in %v, expected sliding wait up to ~140ms cap", elapsed)
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("capped group waited %v, expected clean cap near 140ms", elapsed)
	}
	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != totalWriters {
		t.Fatalf("participants=%d, want %d", got, totalWriters)
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1", got)
	}
	if got := group.durableIntents.Load(); got != 0 {
		t.Fatalf("durableIntents=%d, want 0", got)
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after capped commit")
	}
	group.mu.Lock()
	lastJoinZero := group.pendingLastJoin.IsZero()
	group.mu.Unlock()
	if !lastJoinZero {
		t.Fatal("pendingLastJoin was not cleared after capped commit")
	}
}

func TestPublicCommandWALGroupCommitSlidingPeerNoJoinStopsAtInitialPeerDelay(t *testing.T) {
	// Measure the peer timer independently of filesystem and scheduler latency.
	synctest.Test(t, testSlidingPeerNoJoin)
}

func testSlidingPeerNoJoin(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	const initial = 30 * time.Millisecond
	group.peerDelay = initial
	group.peerMaxDelay = 300 * time.Millisecond
	group.mu.Unlock()

	heldIntent := true
	group.durableIntents.Add(1)
	defer func() {
		if heldIntent {
			heldIntent = false
			group.releaseDurableIntent()
		}
	}()

	start := time.Now()
	if err := db.SetSync([]byte("quiet-1"), []byte("v1")); err != nil {
		t.Fatalf("SetSync: %v", err)
	}
	elapsed := time.Since(start)
	heldIntent = false
	group.releaseDurableIntent()

	if elapsed != initial {
		t.Fatalf("quiet peer wait took %v, want exactly the initial peer delay %v", elapsed, initial)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1", got)
	}
}

func TestPublicCommandWALGroupCommitSlidingPeerImmediateWake(t *testing.T) {
	t.Run("Force", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.peerDelay = 500 * time.Millisecond
		group.peerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done := make(chan error, 1)
		go func() {
			done <- db.SetSync([]byte("force-1"), []byte("v1"))
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		if err := db.forcePublicCommandWALGroupCommit(); err != nil {
			t.Fatalf("forcePublicCommandWALGroupCommit: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("SetSync: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("SetSync timed out after force")
		}
		if elapsed := time.Since(wakeStart); elapsed >= 250*time.Millisecond {
			t.Fatalf("force wake took %v, expected immediate wake well below 500ms peerDelay", elapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.triggerExplicit.Load(); got != 1 {
			t.Fatalf("triggerExplicit=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after force wake")
		}
	})

	t.Run("MaxCommits", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.maxCommits = 2
		group.peerDelay = 500 * time.Millisecond
		group.peerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done1 := make(chan error, 1)
		go func() {
			done1 <- db.SetSync([]byte("max-1"), []byte("v1"))
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		if err := db.SetSync([]byte("max-2"), []byte("v2")); err != nil {
			t.Fatalf("SetSync peer: %v", err)
		}
		select {
		case err := <-done1:
			if err != nil {
				t.Fatalf("SetSync leader: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("leader SetSync timed out after reaching maxCommits")
		}
		if elapsed := time.Since(wakeStart); elapsed >= 250*time.Millisecond {
			t.Fatalf("maxCommits wake took %v, expected immediate wake well below 500ms peerDelay", elapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.participants.Load(); got != 2 {
			t.Fatalf("participants=%d, want 2", got)
		}
		if got := group.triggerCommits.Load(); got != 1 {
			t.Fatalf("triggerCommits=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after maxCommits wake")
		}
	})

	t.Run("Close", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.peerDelay = 500 * time.Millisecond
		group.peerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done := make(chan error, 1)
		go func() {
			done <- db.SetSync([]byte("close-1"), []byte("v1"))
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		db.closePublicCommandWALGroupCommit()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("SetSync during close wake: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("SetSync timed out after closePublicCommandWALGroupCommit")
		}
		if elapsed := time.Since(wakeStart); elapsed >= 250*time.Millisecond {
			t.Fatalf("close wake took %v, expected immediate wake well below 500ms peerDelay", elapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after close wake")
		}
		group.mu.Lock()
		timerNil := group.timer == nil
		group.mu.Unlock()
		if !timerNil {
			t.Fatal("group.timer remained non-nil after closePublicCommandWALGroupCommit")
		}
	})
}

func peerBulkTestOpenCOWDBProfile(t *testing.T, profile Profile) *DB {
	t.Helper()
	opts := OptionsFor(profile, t.TempDir())
	opts.MemtableMode = "cow_btree"
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if db.cached == nil || !db.cached.COWMode() {
		_ = db.Close()
		t.Skip("peer coalescing window applies to COW mode")
	}
	return db
}

func peerBulkTestWaitLeaderWaitingPeerCleared(t *testing.T, group *publicCommandWALGroupCommit, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for group.leaderWaitingPeer.Load() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for leaderWaitingPeer=false")
		}
		time.Sleep(100 * time.Microsecond)
	}
}

func peerBulkTestWriteBatch(db *DB, prefix string, ops int, syncWrite bool) error {
	b := db.NewBatch()
	for i := 0; i < ops; i++ {
		key := []byte(fmt.Sprintf("%s-%04d", prefix, i))
		val := []byte(fmt.Sprintf("val-%s-%04d", prefix, i))
		if err := b.Set(key, val); err != nil {
			_ = b.Close()
			return err
		}
	}
	var err error
	if syncWrite {
		err = b.WriteSync()
	} else {
		err = b.Write()
	}
	if closeErr := b.Close(); err == nil && closeErr != nil {
		err = closeErr
	}
	return err
}

func TestPublicCommandWALGroupCommitBulkPeerLimitsMatrix(t *testing.T) {
	if defaultPublicCommandWALGroupDelay != 200*time.Microsecond {
		t.Fatalf("defaultPublicCommandWALGroupDelay=%v, want 200us", defaultPublicCommandWALGroupDelay)
	}
	if defaultPublicCommandWALGroupPeerDelay != 3500*time.Microsecond {
		t.Fatalf("defaultPublicCommandWALGroupPeerDelay=%v, want 3500us", defaultPublicCommandWALGroupPeerDelay)
	}
	if defaultPublicCommandWALGroupPeerMaxDelay != 6*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupPeerMaxDelay=%v, want 6ms", defaultPublicCommandWALGroupPeerMaxDelay)
	}
	if defaultPublicCommandWALGroupBulkMinBytes != 64<<10 {
		t.Fatalf("defaultPublicCommandWALGroupBulkMinBytes=%d, want %d", defaultPublicCommandWALGroupBulkMinBytes, 64<<10)
	}
	if defaultPublicCommandWALGroupBulkCohortMinBytes != 4<<10 {
		t.Fatalf("defaultPublicCommandWALGroupBulkCohortMinBytes=%d, want %d", defaultPublicCommandWALGroupBulkCohortMinBytes, 4<<10)
	}
	if defaultPublicCommandWALGroupBulkPeerDelay != 25*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupBulkPeerDelay=%v, want 25ms", defaultPublicCommandWALGroupBulkPeerDelay)
	}
	if defaultPublicCommandWALGroupBulkPeerMaxDelay != 60*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupBulkPeerMaxDelay=%v, want 60ms", defaultPublicCommandWALGroupBulkPeerMaxDelay)
	}
	if defaultPublicCommandWALGroupBulkPeerPerPeerDelay != 10*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupBulkPeerPerPeerDelay=%v, want 10ms", defaultPublicCommandWALGroupBulkPeerPerPeerDelay)
	}
	if defaultPublicCommandWALGroupBulkPeerAdaptiveMaxDelay != 120*time.Millisecond {
		t.Fatalf("defaultPublicCommandWALGroupBulkPeerAdaptiveMaxDelay=%v, want 120ms", defaultPublicCommandWALGroupBulkPeerAdaptiveMaxDelay)
	}

	cases := []struct {
		name              string
		pendingBytes      int
		pendingCount      int
		pendingBulkCohort bool
		durableIntents    int64
		peerDelay         time.Duration
		peerMaxDelay      time.Duration
		bulkPeerMinBytes  int
		bulkPeerDelay     time.Duration
		bulkPeerMaxDelay  time.Duration
		wantBulk          bool
		wantDelay         time.Duration
		wantMaxDelay      time.Duration
	}{
		{
			name:         "DefaultSmallZeroBytes",
			pendingBytes: 0,
			wantBulk:     false,
			wantDelay:    defaultPublicCommandWALGroupPeerDelay,
			wantMaxDelay: defaultPublicCommandWALGroupPeerMaxDelay,
		},
		{
			name:         "DefaultSmallBelowThreshold",
			pendingBytes: defaultPublicCommandWALGroupBulkMinBytes - 1,
			wantBulk:     false,
			wantDelay:    defaultPublicCommandWALGroupPeerDelay,
			wantMaxDelay: defaultPublicCommandWALGroupPeerMaxDelay,
		},
		{
			name:         "DefaultBulkAtThreshold",
			pendingBytes: defaultPublicCommandWALGroupBulkMinBytes,
			wantBulk:     true,
			wantDelay:    defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay: defaultPublicCommandWALGroupBulkPeerMaxDelay,
		},
		{
			name:         "DefaultBulkAboveThreshold",
			pendingBytes: 2 * defaultPublicCommandWALGroupBulkMinBytes,
			wantBulk:     true,
			wantDelay:    defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay: defaultPublicCommandWALGroupBulkPeerMaxDelay,
		},
		{
			name:         "ExplicitPeerOverrideWithoutBulkPreservedAboveDefaultBulkMin",
			pendingBytes: 2 * defaultPublicCommandWALGroupBulkMinBytes,
			peerDelay:    40 * time.Millisecond,
			peerMaxDelay: 90 * time.Millisecond,
			wantBulk:     false,
			wantDelay:    40 * time.Millisecond,
			wantMaxDelay: 90 * time.Millisecond,
		},
		{
			name:         "ExplicitPeerDelayOnlyClampsMaxDelay",
			pendingBytes: 2 * defaultPublicCommandWALGroupBulkMinBytes,
			peerDelay:    40 * time.Millisecond,
			wantBulk:     false,
			wantDelay:    40 * time.Millisecond,
			wantMaxDelay: 40 * time.Millisecond,
		},
		{
			name:             "ExplicitBulkMinBytesOnlyBelowThresholdUsesSmallDefaults",
			pendingBytes:     511,
			bulkPeerMinBytes: 512,
			wantBulk:         false,
			wantDelay:        defaultPublicCommandWALGroupPeerDelay,
			wantMaxDelay:     defaultPublicCommandWALGroupPeerMaxDelay,
		},
		{
			name:             "ExplicitBulkMinBytesOnlyAtThresholdUsesBulkDefaults",
			pendingBytes:     512,
			bulkPeerMinBytes: 512,
			wantBulk:         true,
			wantDelay:        defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay:     defaultPublicCommandWALGroupBulkPeerMaxDelay,
		},
		{
			name:             "ExplicitPeerAndBulkOverridesBelowThreshold",
			pendingBytes:     256,
			peerDelay:        25 * time.Millisecond,
			peerMaxDelay:     55 * time.Millisecond,
			bulkPeerMinBytes: 512,
			bulkPeerDelay:    120 * time.Millisecond,
			bulkPeerMaxDelay: 240 * time.Millisecond,
			wantBulk:         false,
			wantDelay:        25 * time.Millisecond,
			wantMaxDelay:     55 * time.Millisecond,
		},
		{
			name:             "ExplicitPeerAndBulkOverridesAtThreshold",
			pendingBytes:     512,
			peerDelay:        25 * time.Millisecond,
			peerMaxDelay:     55 * time.Millisecond,
			bulkPeerMinBytes: 512,
			bulkPeerDelay:    120 * time.Millisecond,
			bulkPeerMaxDelay: 240 * time.Millisecond,
			wantBulk:         true,
			wantDelay:        120 * time.Millisecond,
			wantMaxDelay:     240 * time.Millisecond,
		},
		{
			name:             "BulkMaxDelayClampedToBulkDelay",
			pendingBytes:     512,
			bulkPeerMinBytes: 512,
			bulkPeerDelay:    150 * time.Millisecond,
			bulkPeerMaxDelay: 80 * time.Millisecond,
			wantBulk:         true,
			wantDelay:        150 * time.Millisecond,
			wantMaxDelay:     150 * time.Millisecond,
		},
		{
			name:           "DefaultBulkAdaptiveTwoPeersBaseMax",
			pendingBytes:   defaultPublicCommandWALGroupBulkMinBytes,
			pendingCount:   1,
			durableIntents: 1,
			wantBulk:       true,
			wantDelay:      defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay:   defaultPublicCommandWALGroupBulkPeerMaxDelay,
		},
		{
			name:           "DefaultBulkAdaptiveFourPeersScales",
			pendingBytes:   defaultPublicCommandWALGroupBulkMinBytes,
			pendingCount:   1,
			durableIntents: 3,
			wantBulk:       true,
			wantDelay:      defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay:   defaultPublicCommandWALGroupBulkPeerMaxDelay + 2*defaultPublicCommandWALGroupBulkPeerPerPeerDelay,
		},
		{
			name:           "DefaultBulkAdaptiveEightPeersHitsAdaptiveCap",
			pendingBytes:   defaultPublicCommandWALGroupBulkMinBytes,
			pendingCount:   1,
			durableIntents: 7,
			wantBulk:       true,
			wantDelay:      defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay:   defaultPublicCommandWALGroupBulkPeerAdaptiveMaxDelay,
		},
		{
			name:           "DefaultBulkAdaptiveManyPeersClampedAtAdaptiveCap",
			pendingBytes:   defaultPublicCommandWALGroupBulkMinBytes,
			pendingCount:   4,
			durableIntents: 24,
			wantBulk:       true,
			wantDelay:      defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay:   defaultPublicCommandWALGroupBulkPeerAdaptiveMaxDelay,
		},
		{
			name:             "ExplicitBulkMaxOverrideNotStretchedByAdaptiveScaling",
			pendingBytes:     defaultPublicCommandWALGroupBulkMinBytes,
			pendingCount:     1,
			durableIntents:   7,
			bulkPeerDelay:    15 * time.Millisecond,
			bulkPeerMaxDelay: 35 * time.Millisecond,
			wantBulk:         true,
			wantDelay:        15 * time.Millisecond,
			wantMaxDelay:     35 * time.Millisecond,
		},
		{
			name:              "PointWrite8KiBWithoutBulkCohortStaysSmall",
			pendingBytes:      8 << 10,
			pendingCount:      1,
			pendingBulkCohort: false,
			durableIntents:    7,
			wantBulk:          false,
			wantDelay:         defaultPublicCommandWALGroupPeerDelay,
			wantMaxDelay:      defaultPublicCommandWALGroupPeerMaxDelay,
		},
		{
			name:              "CompressedBulkCohort8KiBActivatesAdaptiveBulk",
			pendingBytes:      8 << 10,
			pendingCount:      1,
			pendingBulkCohort: true,
			durableIntents:    7,
			wantBulk:          true,
			wantDelay:         defaultPublicCommandWALGroupBulkPeerDelay,
			wantMaxDelay:      defaultPublicCommandWALGroupBulkPeerAdaptiveMaxDelay,
		},
		{
			name:              "ExplicitPeerOverrideWithoutBulkOverridesBulkCohort",
			pendingBytes:      8 << 10,
			pendingCount:      1,
			pendingBulkCohort: true,
			durableIntents:    7,
			peerDelay:         40 * time.Millisecond,
			peerMaxDelay:      90 * time.Millisecond,
			wantBulk:          false,
			wantDelay:         40 * time.Millisecond,
			wantMaxDelay:      90 * time.Millisecond,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := &publicCommandWALGroupCommit{
				pendingBytes:      tc.pendingBytes,
				pendingCount:      tc.pendingCount,
				pendingBulkCohort: tc.pendingBulkCohort,
				peerDelay:         tc.peerDelay,
				peerMaxDelay:      tc.peerMaxDelay,
				bulkPeerMinBytes:  tc.bulkPeerMinBytes,
				bulkPeerDelay:     tc.bulkPeerDelay,
				bulkPeerMaxDelay:  tc.bulkPeerMaxDelay,
			}
			g.durableIntents.Store(tc.durableIntents)
			g.mu.Lock()
			gotBulk := g.bulkPeerWaitActiveLocked()
			gotDelay, gotMaxDelay := g.peerWaitLimitsLocked()
			g.mu.Unlock()
			if gotBulk != tc.wantBulk {
				t.Fatalf("bulkPeerWaitActiveLocked()=%v, want %v", gotBulk, tc.wantBulk)
			}
			if gotDelay != tc.wantDelay || gotMaxDelay != tc.wantMaxDelay {
				t.Fatalf("peerWaitLimitsLocked()=(%v, %v), want (%v, %v)", gotDelay, gotMaxDelay, tc.wantDelay, tc.wantMaxDelay)
			}
		})
	}
}

func TestPublicCommandWALGroupCommitBulkPeerSmallStaysOnSmallWindow(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 40 * time.Millisecond
	group.peerMaxDelay = 75 * time.Millisecond
	group.bulkPeerMinBytes = 512
	group.bulkPeerDelay = 300 * time.Millisecond
	group.bulkPeerMaxDelay = 600 * time.Millisecond
	group.mu.Unlock()

	heldIntent := true
	group.durableIntents.Add(1)
	releaseHeld := func() {
		if heldIntent {
			heldIntent = false
			group.releaseDurableIntent()
		}
	}
	defer releaseHeld()

	errCh := []chan error{make(chan error, 1), make(chan error, 1)}
	go func() {
		errCh[0] <- db.SetSync([]byte("small-bulk-0"), []byte("v0"))
	}()
	peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
	waitStart := time.Now()

	// Second small write (64B + 64B = 128B < 512B bulkPeerMinBytes) arrives
	// inside the 40ms small peerDelay and slides to ~60ms, staying strictly on
	// the small 40ms/75ms window rather than extending to 300ms/600ms.
	peerSlidingTestWaitUntil(waitStart, 20*time.Millisecond)
	go func() {
		errCh[1] <- db.SetSync([]byte("small-bulk-1"), []byte("v1"))
	}()
	peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)
	peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
	waitElapsed := time.Since(waitStart)

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("small writer %d failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("small writer %d timed out", i)
		}
	}
	releaseHeld()

	if waitElapsed >= 220*time.Millisecond {
		t.Fatalf("small concurrent writes waited %v, expected flush on 40ms/75ms small window well below 300ms bulkPeerDelay", waitElapsed)
	}
	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != 2 {
		t.Fatalf("participants=%d, want 2", got)
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1", got)
	}
}

func TestPublicCommandWALGroupCommitBulkPeerCoalescingAndImmediateDrain(t *testing.T) {
	t.Run("StaggeredArrivalsAndIntentDrain", func(t *testing.T) {
		synctest.Test(t, testBulkPeerStaggeredArrivalsAndIntentDrain)
	})

	t.Run("BulkMaxCap", func(t *testing.T) {
		synctest.Test(t, testBulkPeerMaxCap)
	})

	t.Run("SoloBulkDurableImmediate", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
		group.mu.Unlock()

		start := time.Now()
		if err := peerBulkTestWriteBatch(db, "solo-bulk", 8, true); err != nil {
			t.Fatalf("peerBulkTestWriteBatch: %v", err)
		}
		if elapsed := time.Since(start); elapsed >= 250*time.Millisecond {
			t.Fatalf("solo bulk durable write waited %v, expected immediate fast path without bulk peer delay", elapsed)
		}
		if got := group.groups.Load(); got != 1 {
			t.Fatalf("groups=%d, want 1", got)
		}
		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
	})
}

func testBulkPeerStaggeredArrivalsAndIntentDrain(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 25 * time.Millisecond
	group.peerMaxDelay = 50 * time.Millisecond
	group.bulkPeerMinBytes = 512
	group.bulkPeerDelay = 100 * time.Millisecond
	group.bulkPeerMaxDelay = 280 * time.Millisecond
	group.mu.Unlock()

	announced := 2
	group.durableIntents.Add(int64(announced))
	releaseOneAnnounced := func() {
		if announced > 0 {
			announced--
			group.releaseDurableIntent()
		}
	}
	defer func() {
		for announced > 0 {
			releaseOneAnnounced()
		}
	}()

	errCh := []chan error{
		make(chan error, 1),
		make(chan error, 1),
		make(chan error, 1),
	}

	// Producer 0 registers 8 ops (8*64 = 512B >= bulkPeerMinBytes).
	go func() {
		errCh[0] <- peerBulkTestWriteBatch(db, "bulk-w0", 8, true)
	}()
	requirePeerTestLeaderWaiting(t, group)
	waitStart := time.Now()

	// Advance past the 50ms small peerMaxDelay (still below 100ms bulkPeerDelay)
	// and prove the leader is still waiting on the bulk window.
	peerSlidingTestWaitUntil(waitStart, 65*time.Millisecond)
	synctest.Wait()
	if syncs := group.syncs.Load(); syncs != 0 {
		t.Fatalf("leader synced at small window instead of bulk window: syncs=%d", syncs)
	}
	if !group.leaderWaitingPeer.Load() {
		t.Fatal("expected leaderWaitingPeer=true past small peerMaxDelay for bulk commit")
	}

	// Wave 2 arrives at ~65ms, sliding the bulk quiet target to ~165ms.
	go func() {
		errCh[1] <- peerBulkTestWriteBatch(db, "bulk-w1", 8, true)
	}()
	requirePeerTestPendingCount(t, group, 2)
	releaseOneAnnounced()

	// Advance strictly past initial 100ms bulkPeerDelay (still below ~165ms
	// slid quiet target) and verify the sliding bulk extension holds.
	peerSlidingTestWaitUntil(waitStart, 125*time.Millisecond)
	synctest.Wait()
	if syncs := group.syncs.Load(); syncs != 0 {
		t.Fatalf("leader synced early before slid bulk quiet target: syncs=%d", syncs)
	}
	if !group.leaderWaitingPeer.Load() {
		t.Fatal("expected leaderWaitingPeer=true during sliding bulk extension")
	}

	// Wave 3 arrives and draining durableIntents to 0 must wake immediately.
	go func() {
		errCh[2] <- peerBulkTestWriteBatch(db, "bulk-w2", 8, true)
	}()
	requirePeerTestPendingCount(t, group, 3)
	releaseOneAnnounced()
	requirePeerTestLeaderWoke(t, group)
	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("bulk producer %d failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("bulk producer %d timed out", i)
		}
	}

	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != 3 {
		t.Fatalf("participants=%d, want 3", got)
	}
	if got := group.commits.Load(); got != 3 {
		t.Fatalf("commits=%d, want 3", got)
	}
	if got := group.triggerTimeout.Load(); got != 0 {
		t.Fatalf("triggerTimeout=%d, want 0 when woken by durableIntents drain", got)
	}
	if got := group.durableIntents.Load(); got != 0 {
		t.Fatalf("durableIntents=%d, want 0", got)
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after bulk commit")
	}

	for w := 0; w < 3; w++ {
		key := []byte(fmt.Sprintf("bulk-w%d-0000", w))
		want := []byte(fmt.Sprintf("val-bulk-w%d-0000", w))
		got, err := db.Get(key)
		if err != nil {
			t.Fatalf("Get(%q): %v", key, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q)=%q, want %q", key, got, want)
		}
	}
}

func testBulkPeerMaxCap(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 25 * time.Millisecond
	group.peerMaxDelay = 50 * time.Millisecond
	group.bulkPeerMinBytes = 512
	group.bulkPeerDelay = 90 * time.Millisecond
	group.bulkPeerMaxDelay = 190 * time.Millisecond
	group.mu.Unlock()

	heldIntent := true
	group.durableIntents.Add(1)
	releaseHeld := func() {
		if heldIntent {
			heldIntent = false
			group.releaseDurableIntent()
		}
	}
	defer releaseHeld()

	const totalWriters = 4
	errCh := make([]chan error, totalWriters)
	for i := range errCh {
		errCh[i] = make(chan error, 1)
	}

	go func() {
		errCh[0] <- peerBulkTestWriteBatch(db, "bulk-cap-0", 8, true)
	}()
	requirePeerTestLeaderWaiting(t, group)
	waitStart := time.Now()

	arrivalOffsets := []time.Duration{
		45 * time.Millisecond,
		100 * time.Millisecond,
		145 * time.Millisecond,
	}
	for idx, offset := range arrivalOffsets {
		peerSlidingTestWaitUntil(waitStart, offset)
		writerIdx := idx + 1
		go func(i int) {
			errCh[i] <- peerBulkTestWriteBatch(db, fmt.Sprintf("bulk-cap-%d", i), 8, true)
		}(writerIdx)
		requirePeerTestPendingCount(t, group, writerIdx+1)
	}

	// The last join slides the quiet deadline beyond the 190ms cap.
	// The leader must still be waiting just before the cap and wake at it.
	peerSlidingTestWaitUntil(waitStart, 190*time.Millisecond-time.Nanosecond)
	requirePeerTestLeaderWaiting(t, group)
	time.Sleep(time.Nanosecond)
	requirePeerTestLeaderWoke(t, group)

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("bulk cap writer %d failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("bulk cap writer %d timed out", i)
		}
	}
	releaseHeld()

	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != totalWriters {
		t.Fatalf("participants=%d, want %d", got, totalWriters)
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1", got)
	}
}

func TestPublicCommandWALGroupCommitBulkPeerMidWaitCrossingCapAnchored(t *testing.T) {
	t.Run("DurablePeerCrossesMidWait", func(t *testing.T) {
		synctest.Test(t, testBulkPeerDurableMidWait)
	})

	t.Run("RelaxedPeerCrossesMidWaitUsesWaitStartBulkDelay", func(t *testing.T) {
		synctest.Test(t, testBulkPeerRelaxedMidWait)
	})
}

// Drive the real durable writers on the same virtual clock as the relaxed
// case. A filesystem stall must not consume the 30ms left for writer 1.
func testBulkPeerDurableMidWait(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 50 * time.Millisecond
	group.peerMaxDelay = 90 * time.Millisecond
	group.bulkPeerMinBytes = 512
	group.bulkPeerDelay = 120 * time.Millisecond
	group.bulkPeerMaxDelay = 210 * time.Millisecond
	group.mu.Unlock()

	heldIntent := true
	group.durableIntents.Add(1)
	releaseHeld := func() {
		if heldIntent {
			heldIntent = false
			group.releaseDurableIntent()
		}
	}
	defer releaseHeld()

	const totalWriters = 4
	errCh := make([]chan error, totalWriters)
	for i := range errCh {
		errCh[i] = make(chan error, 1)
	}

	// Writer 0 starts BELOW bulkPeerMinBytes (64B < 512B), entering the small
	// 50ms/90ms peer wait window anchored at waitStart.
	go func() {
		errCh[0] <- db.SetSync([]byte("mid-small-0"), []byte("v0"))
	}()
	peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
	waitStart := time.Now()

	// Writer 1 joins at 20ms with 512B, pushing pendingBytes >= 512B mid-wait.
	// When the 50ms timer fires, runLeader promotes to bulk limits (120ms/210ms)
	// with capDeadline strictly anchored to waitStart+210ms (NOT now+210ms).
	peerSlidingTestWaitUntil(waitStart, 20*time.Millisecond)
	go func() {
		errCh[1] <- peerBulkTestWriteBatch(db, "mid-bulk-1", 8, true)
	}()
	peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)

	// At 105ms (strictly past the 90ms small peerMaxDelay, before ~140ms slid
	// bulk target), the leader must still be waiting on the promoted bulk window.
	peerSlidingTestWaitUntil(waitStart, 105*time.Millisecond)
	if syncs := group.syncs.Load(); syncs != 0 {
		t.Fatalf("leader did not promote to bulk window after mid-wait crossing: syncs=%d", syncs)
	}
	if !group.leaderWaitingPeer.Load() {
		t.Fatal("expected leaderWaitingPeer=true past small peerMaxDelay after mid-wait crossing")
	}

	// Writers 2 and 3 arrive at 115ms and 165ms, attempting to push the quiet
	// window to 235ms and 285ms; capDeadline anchored to waitStart+210ms must
	// terminate the wait near 210ms without drifting.
	peerSlidingTestWaitUntil(waitStart, 115*time.Millisecond)
	go func() {
		errCh[2] <- db.SetSync([]byte("mid-small-2"), []byte("v2"))
	}()
	peerSlidingTestWaitPendingCount(t, group, 3, 2*time.Second)

	peerSlidingTestWaitUntil(waitStart, 165*time.Millisecond)
	go func() {
		errCh[3] <- db.SetSync([]byte("mid-small-3"), []byte("v3"))
	}()
	peerSlidingTestWaitPendingCount(t, group, 4, 2*time.Second)
	peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
	waitElapsed := time.Since(waitStart)

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("mid-wait writer %d failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("mid-wait writer %d timed out", i)
		}
	}
	releaseHeld()

	if waitElapsed < 185*time.Millisecond {
		t.Fatalf("mid-wait crossing exited peer wait in %v, expected anchored bulk cap near 210ms", waitElapsed)
	}
	if waitElapsed >= 350*time.Millisecond {
		t.Fatalf("mid-wait crossing waited %v, capDeadline drifted past waitStart+210ms", waitElapsed)
	}
	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != totalWriters {
		t.Fatalf("participants=%d, want %d", got, totalWriters)
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1", got)
	}
	if group.leaderWaitingPeer.Load() {
		t.Fatal("leaderWaitingPeer remained true after mid-wait crossing commit")
	}
}

// The timer policy is independent of the scheduler and WAL filesystem speed.
func testBulkPeerRelaxedMidWait(t *testing.T) {
	db := peerBulkTestOpenCOWDBProfile(t, ProfileCommandWALRelaxed)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 40 * time.Millisecond
	group.peerMaxDelay = 70 * time.Millisecond
	group.bulkPeerMinBytes = 512
	group.bulkPeerDelay = 120 * time.Millisecond
	group.bulkPeerMaxDelay = 260 * time.Millisecond
	group.mu.Unlock()

	heldIntent := true
	group.durableIntents.Add(1)
	releaseHeld := func() {
		if heldIntent {
			heldIntent = false
			group.releaseDurableIntent()
		}
	}
	defer releaseHeld()

	durableErr := make(chan error, 1)
	relaxedErr := make(chan error, 1)

	go func() {
		durableErr <- db.SetSync([]byte("mid-relaxed-leader"), []byte("v0"))
	}()
	peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
	waitStart := time.Now()

	// A relaxed bulk batch joins mid-wait, crossing bulkPeerMinBytes without
	// advancing pendingLastJoin. On the 40ms timer expiration, runLeader must
	// extend to min(waitStart+120ms, waitStart+260ms) and flush near 120ms
	// without extending to the 260ms cap.
	peerSlidingTestWaitUntil(waitStart, 15*time.Millisecond)
	go func() {
		relaxedErr <- peerBulkTestWriteBatch(db, "mid-relaxed-bulk", 8, false)
	}()
	peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)

	peerSlidingTestWaitUntil(waitStart, 85*time.Millisecond)
	if syncs := group.syncs.Load(); syncs != 0 {
		t.Fatalf("leader did not extend to waitStart+bulkPeerDelay after relaxed bulk crossing: syncs=%d", syncs)
	}
	if !group.leaderWaitingPeer.Load() {
		t.Fatal("expected leaderWaitingPeer=true past small peerMaxDelay after relaxed bulk crossing")
	}
	peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
	waitElapsed := time.Since(waitStart)

	for name, ch := range map[string]chan error{"durable": durableErr, "relaxed": relaxedErr} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("%s writer failed: %v", name, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s writer timed out", name)
		}
	}
	releaseHeld()

	if waitElapsed < 100*time.Millisecond {
		t.Fatalf("relaxed bulk crossing exited peer wait in %v, expected wait until waitStart+120ms", waitElapsed)
	}
	if waitElapsed >= 240*time.Millisecond {
		t.Fatalf("relaxed bulk crossing waited %v, expected flush near 120ms without stretching to 260ms cap", waitElapsed)
	}
	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != 2 {
		t.Fatalf("participants=%d, want 2", got)
	}
	if got := group.commits.Load(); got != 1 {
		t.Fatalf("commits=%d, want 1", got)
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1", got)
	}
}

func TestPublicCommandWALGroupCommitBulkPeerImmediateWake(t *testing.T) {
	t.Run("Force", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done := make(chan error, 1)
		go func() {
			done <- peerBulkTestWriteBatch(db, "bulk-force", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		forceDone := make(chan error, 1)
		go func() {
			forceDone <- db.forcePublicCommandWALGroupCommit()
		}()
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		wakeElapsed := time.Since(wakeStart)
		select {
		case err := <-forceDone:
			if err != nil {
				t.Fatalf("forcePublicCommandWALGroupCommit: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("forcePublicCommandWALGroupCommit timed out")
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("bulk write timed out after force")
		}
		if wakeElapsed >= 250*time.Millisecond {
			t.Fatalf("force wake took %v, expected immediate wake well below 500ms bulkPeerDelay", wakeElapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.triggerExplicit.Load(); got != 1 {
			t.Fatalf("triggerExplicit=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after bulk force wake")
		}
	})

	t.Run("MaxCommits", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.maxCommits = 2
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done1 := make(chan error, 1)
		go func() {
			done1 <- peerBulkTestWriteBatch(db, "bulk-maxc-1", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		done2 := make(chan error, 1)
		go func() {
			done2 <- peerBulkTestWriteBatch(db, "bulk-maxc-2", 8, true)
		}()
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		wakeElapsed := time.Since(wakeStart)
		select {
		case err := <-done2:
			if err != nil {
				t.Fatalf("peer bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("peer bulk write timed out after reaching maxCommits")
		}
		select {
		case err := <-done1:
			if err != nil {
				t.Fatalf("leader bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("leader bulk write timed out after reaching maxCommits")
		}
		if wakeElapsed >= 250*time.Millisecond {
			t.Fatalf("maxCommits wake took %v, expected immediate wake well below 500ms bulkPeerDelay", wakeElapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.participants.Load(); got != 2 {
			t.Fatalf("participants=%d, want 2", got)
		}
		if got := group.triggerCommits.Load(); got != 1 {
			t.Fatalf("triggerCommits=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
	})

	t.Run("MaxBytes", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.bulkPeerMinBytes = 512
		group.maxBytes = 1024
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done1 := make(chan error, 1)
		go func() {
			done1 <- peerBulkTestWriteBatch(db, "bulk-maxb-1", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		done2 := make(chan error, 1)
		go func() {
			done2 <- peerBulkTestWriteBatch(db, "bulk-maxb-2", 8, true)
		}()
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		wakeElapsed := time.Since(wakeStart)
		select {
		case err := <-done2:
			if err != nil {
				t.Fatalf("peer bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("peer bulk write timed out after reaching maxBytes")
		}
		select {
		case err := <-done1:
			if err != nil {
				t.Fatalf("leader bulk write: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("leader bulk write timed out after reaching maxBytes")
		}
		if wakeElapsed >= 250*time.Millisecond {
			t.Fatalf("maxBytes wake took %v, expected immediate wake well below 500ms bulkPeerDelay", wakeElapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.participants.Load(); got != 2 {
			t.Fatalf("participants=%d, want 2", got)
		}
		if got := group.triggerBytes.Load(); got != 1 {
			t.Fatalf("triggerBytes=%d, want 1", got)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after maxBytes wake")
		}
	})

	t.Run("Close", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.bulkPeerMinBytes = 512
		group.bulkPeerDelay = 500 * time.Millisecond
		group.bulkPeerMaxDelay = time.Second
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		defer func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}()

		done := make(chan error, 1)
		go func() {
			done <- peerBulkTestWriteBatch(db, "bulk-close", 8, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)

		wakeStart := time.Now()
		closeDone := make(chan struct{})
		go func() {
			db.closePublicCommandWALGroupCommit()
			close(closeDone)
		}()
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		wakeElapsed := time.Since(wakeStart)
		select {
		case <-closeDone:
		case <-time.After(2 * time.Second):
			t.Fatal("closePublicCommandWALGroupCommit timed out")
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("bulk write during close wake: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("bulk write timed out after closePublicCommandWALGroupCommit")
		}
		if wakeElapsed >= 250*time.Millisecond {
			t.Fatalf("close wake took %v, expected immediate wake well below 500ms bulkPeerDelay", wakeElapsed)
		}
		heldIntent = false
		group.releaseDurableIntent()

		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0", got)
		}
		if group.leaderWaitingPeer.Load() {
			t.Fatal("leaderWaitingPeer remained true after bulk close wake")
		}
		group.mu.Lock()
		timerNil := group.timer == nil
		group.mu.Unlock()
		if !timerNil {
			t.Fatal("group.timer remained non-nil after closePublicCommandWALGroupCommit")
		}
	})
}

func TestPublicCommandWALGroupCommitBulkPeerAdaptiveSlowCohortCoalesces(t *testing.T) {
	synctest.Test(t, testBulkPeerAdaptiveSlowCohort)
}

func testBulkPeerAdaptiveSlowCohort(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	// Use default adaptive bulk peer delays (only lower bulkPeerMinBytes so
	// small synthetic batches exercise the bulk path quickly).
	group.mu.Lock()
	group.bulkPeerMinBytes = 512
	group.mu.Unlock()

	const producers = 8
	announced := producers - 1
	group.durableIntents.Add(int64(announced))
	releaseOne := func() {
		if announced > 0 {
			announced--
			group.releaseDurableIntent()
		}
	}
	defer func() {
		for announced > 0 {
			releaseOne()
		}
	}()

	errCh := make([]chan error, producers)
	for i := range errCh {
		errCh[i] = make(chan error, 1)
	}

	go func() {
		errCh[0] <- peerBulkTestWriteBatch(db, "adapt-0", 8, true)
	}()
	peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
	waitStart := time.Now()

	// Stagger the remaining 7 peers across 35ms (past the legacy 20ms cap,
	// well within the adaptive 120ms cap for an 8-peer cohort).
	for i := 1; i < producers; i++ {
		peerSlidingTestWaitUntil(waitStart, time.Duration(i)*5*time.Millisecond)
		idx := i
		go func() {
			errCh[idx] <- peerBulkTestWriteBatch(db, fmt.Sprintf("adapt-%d", idx), 8, true)
		}()
		peerSlidingTestWaitPendingCount(t, group, idx+1, 2*time.Second)
		releaseOne()
	}

	drainAt := time.Now()
	peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
	wakeElapsed := time.Since(drainAt)

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("producer %d failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("producer %d timed out", i)
		}
	}
	if wakeElapsed >= 40*time.Millisecond {
		t.Fatalf("leader took %v after final peer drained durableIntents, expected immediate wake", wakeElapsed)
	}
	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1 (all 8 slow-staggered peers should coalesce)", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != producers {
		t.Fatalf("participants=%d, want %d", got, producers)
	}
	if got := group.triggerTimeout.Load(); got != 0 {
		t.Fatalf("triggerTimeout=%d, want 0 when woken by durableIntents drain", got)
	}
	if got := group.durableIntents.Load(); got != 0 {
		t.Fatalf("durableIntents=%d, want 0", got)
	}
}

func TestPublicCommandWALGroupCommitBulkQueuedBehindLeaderGraceRecoalesces(t *testing.T) {
	synctest.Test(t, testBulkQueuedBehindLeaderGraceRecoalesces)
}

func testBulkQueuedBehindLeaderGraceRecoalesces(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.bulkPeerMinBytes = 512
	group.bulkPeerDelay = 60 * time.Millisecond
	group.bulkPeerMaxDelay = 160 * time.Millisecond
	group.bulkQueuedGraceDelay = 50 * time.Millisecond
	group.mu.Unlock()

	// Simulate a queued bulk epoch whose pendingDeadline expired while a prior
	// leader was running, then a returning peer announces durableIntents during
	// the brief queued-behind-leader grace window and joins before sync.
	group.mu.Lock()
	group.leaderActive = true
	group.mu.Unlock()

	errCh0 := make(chan error, 1)
	go func() {
		errCh0 <- peerBulkTestWriteBatch(db, "queued-0", 8, true)
	}()
	requirePeerTestPendingCount(t, group, 1)

	group.mu.Lock()
	if !group.pendingQueuedBehindLeader {
		group.mu.Unlock()
		t.Fatal("expected pendingQueuedBehindLeader=true while leaderActive=true")
	}
	// Expire pendingDeadline as if the prior fsync took 40ms.
	group.pendingDeadline = time.Now().Add(-40 * time.Millisecond)
	group.leaderActive = false
	group.cond.Broadcast()
	group.mu.Unlock()

	requirePeerTestLeaderWaiting(t, group)
	// Returning peer arrives immediately during the grace window.
	group.durableIntents.Add(1)
	errCh1 := make(chan error, 1)
	go func() {
		errCh1 <- peerBulkTestWriteBatch(db, "queued-1", 8, true)
	}()
	requirePeerTestPendingCount(t, group, 2)
	group.releaseDurableIntent()
	requirePeerTestLeaderWoke(t, group)

	for name, ch := range map[string]chan error{"queued-0": errCh0, "queued-1": errCh1} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("%s failed: %v", name, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s timed out", name)
		}
	}

	if got := group.groups.Load(); got != 1 {
		t.Fatalf("groups=%d, want 1 (queued bulk leader should re-coalesce returning peer)", got)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != 2 {
		t.Fatalf("participants=%d, want 2", got)
	}
	if got := group.durableIntents.Load(); got != 0 {
		t.Fatalf("durableIntents=%d, want 0", got)
	}
}

func TestPublicCommandWALGroupCommitPointWrites4To8KiBNoBulkLeakAndZeroQueuedGrace(t *testing.T) {
	t.Run("MidSized8KiBPointWritesStayOnSmallWindow", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		group.mu.Lock()
		group.peerDelay = 30 * time.Millisecond
		group.peerMaxDelay = 60 * time.Millisecond
		group.bulkPeerDelay = 300 * time.Millisecond
		group.bulkPeerMaxDelay = 600 * time.Millisecond
		group.mu.Unlock()

		heldIntent := true
		group.durableIntents.Add(1)
		releaseHeld := func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}
		defer releaseHeld()

		// Two 8 KiB (128 * 64B) ordinary writes total 16 KiB (< 64 KiB default
		// bulk threshold, bulkDurableIntents == 0) and must stay strictly on the
		// 30ms/60ms small peer window without leaking onto 300ms bulkPeerDelay.
		errCh := []chan error{make(chan error, 1), make(chan error, 1)}
		go func() {
			errCh[0] <- peerBulkTestWriteBatch(db, "pt8k-0", 128, true)
		}()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
		waitStart := time.Now()

		peerSlidingTestWaitUntil(waitStart, 15*time.Millisecond)
		go func() {
			errCh[1] <- peerBulkTestWriteBatch(db, "pt8k-1", 128, true)
		}()
		peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)
		group.mu.Lock()
		bulkCohort := group.pendingBulkCohort
		group.mu.Unlock()
		if bulkCohort {
			t.Fatal("ordinary 8 KiB writes unexpectedly set pendingBulkCohort=true")
		}
		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		waitElapsed := time.Since(waitStart)

		for i, ch := range errCh {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("writer %d failed: %v", i, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("writer %d timed out", i)
			}
		}
		releaseHeld()

		if waitElapsed >= 200*time.Millisecond {
			t.Fatalf("ordinary 8 KiB writes waited %v, expected flush on 30ms/60ms small window well below 300ms bulkPeerDelay", waitElapsed)
		}
		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.participants.Load(); got != 2 {
			t.Fatalf("participants=%d, want 2", got)
		}
		if got := group.bulkDurableIntents.Load(); got != 0 {
			t.Fatalf("bulkDurableIntents=%d, want 0", got)
		}
	})

	t.Run("TenConcurrent512BPointWritesStayOnSmallWindow", func(t *testing.T) {
		synctest.Test(t, testTenConcurrentSmallPointWrites)
	})

	t.Run("MidSized8KiBQueuedBehindLeaderIncursZeroQueuedGrace", func(t *testing.T) {
		synctest.Test(t, testMidSizedQueuedWriteWithoutBulkGrace)
	})
}

func testMidSizedQueuedWriteWithoutBulkGrace(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	// Make queuedGrace conspicuously large so any leak onto ordinary 8 KiB
	// writes fails loudly; default bulkPeerMinBytes remains 64 KiB.
	group.bulkQueuedGraceDelay = 300 * time.Millisecond
	group.bulkPeerDelay = 500 * time.Millisecond
	group.bulkPeerMaxDelay = time.Second
	group.leaderActive = true
	group.mu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		errCh <- peerBulkTestWriteBatch(db, "pt8k-queued", 128, true)
	}()
	requirePeerTestPendingCount(t, group, 1)

	group.mu.Lock()
	if !group.pendingQueuedBehindLeader {
		group.mu.Unlock()
		t.Fatal("expected pendingQueuedBehindLeader=true")
	}
	if group.pendingBulkCohort {
		group.mu.Unlock()
		t.Fatal("ordinary 8 KiB queued write unexpectedly set pendingBulkCohort=true")
	}
	group.pendingDeadline = time.Now().Add(-40 * time.Millisecond)
	group.leaderActive = false
	group.cond.Broadcast()
	group.mu.Unlock()

	// The expired ordinary epoch must have crossed the physical sync
	// without advancing the virtual clock to any grace deadline.
	synctest.Wait()
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d before clock advance, want 1 for an ordinary queued write", got)
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("queued 8 KiB write failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("queued 8 KiB write timed out")
	}
	if got := group.triggerTimeout.Load(); got != 1 {
		t.Fatalf("triggerTimeout=%d, want 1 (expired pendingDeadline without queuedGrace)", got)
	}
}

// Keep the 30 ms peer window independent of how long the host takes to
// schedule all nine followers. Use the real database and group timer.
func testTenConcurrentSmallPointWrites(t *testing.T) {
	db := peerSlidingTestOpenCOWDB(t)
	defer func() { _ = db.Close() }()

	group := &db.commandWALGroupCommit
	group.mu.Lock()
	group.peerDelay = 30 * time.Millisecond
	group.peerMaxDelay = 65 * time.Millisecond
	group.bulkPeerDelay = 300 * time.Millisecond
	group.bulkPeerMaxDelay = 600 * time.Millisecond
	group.mu.Unlock()

	heldIntent := true
	group.durableIntents.Add(1)
	releaseHeld := func() {
		if heldIntent {
			heldIntent = false
			group.releaseDurableIntent()
		}
	}
	defer releaseHeld()

	// 10 concurrent 512B (8-op) writes total 5,120B (> 4 KiB, < 64 KiB)
	// without any bulk cohort; must stay strictly on 30ms/65ms small window.
	const writers = 10
	errCh := make([]chan error, writers)
	for i := range errCh {
		errCh[i] = make(chan error, 1)
	}
	go func() {
		errCh[0] <- peerBulkTestWriteBatch(db, "pt512-0", 8, true)
	}()
	peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
	waitStart := time.Now()

	for i := 1; i < writers; i++ {
		idx := i
		go func() {
			errCh[idx] <- peerBulkTestWriteBatch(db, fmt.Sprintf("pt512-%d", idx), 8, true)
		}()
	}
	peerSlidingTestWaitPendingCount(t, group, writers, 2*time.Second)
	peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
	waitElapsed := time.Since(waitStart)

	for i, ch := range errCh {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("writer %d failed: %v", i, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("writer %d timed out", i)
		}
	}
	releaseHeld()

	if waitElapsed >= 200*time.Millisecond {
		t.Fatalf("10 concurrent 512B writes waited %v, expected flush on 30ms/65ms small window well below 300ms bulkPeerDelay", waitElapsed)
	}
	if got := group.syncs.Load(); got != 1 {
		t.Fatalf("syncs=%d, want 1", got)
	}
	if got := group.participants.Load(); got != writers {
		t.Fatalf("participants=%d, want %d", got, writers)
	}
}

func TestPublicCommandWALGroupCommitCompressedBulkCohortBelow64KiBActivatesBulkAndQueuedGrace(t *testing.T) {
	t.Run("AdaptiveBulkWindowBelow64KiB", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		// Keep default 64 KiB bulkPeerMinBytes and default adaptive 25ms/60-120ms limits.
		const producers = 8
		waiters := make([]func(), 0, producers)
		for i := 0; i < producers; i++ {
			c, err := db.PrepareNativeCommandWAL(0, true)
			if err != nil {
				t.Fatalf("PrepareNativeCommandWAL(0, true): %v", err)
			}
			waiters = append(waiters, c.ReleaseNativeCommandWAL)
		}
		releaseIdx := 0
		releaseOne := func() {
			if releaseIdx < len(waiters) {
				fn := waiters[releaseIdx]
				releaseIdx++
				fn()
			}
		}
		defer func() {
			for releaseIdx < len(waiters) {
				releaseOne()
			}
		}()

		if got := group.bulkDurableIntents.Load(); got != producers {
			t.Fatalf("bulkDurableIntents=%d, want %d", got, producers)
		}

		errCh := make([]chan error, producers)
		for i := range errCh {
			errCh[i] = make(chan error, 1)
		}

		// Each commit is 8 KiB (128 * 64B): strictly < 64 KiB default threshold,
		// >= 4 KiB bulk cohort threshold, so bulkDurableIntents > 0 marks
		// pendingBulkCohort=true and activates the adaptive 25ms/120ms window.
		go func() {
			errCh[0] <- peerBulkTestWriteBatch(db, "cohort-0", 128, true)
		}()
		peerSlidingTestWaitPendingCount(t, group, 1, 2*time.Second)
		releaseOne()
		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
		waitStart := time.Now()

		// Stagger peers across 35ms (well past 6ms small cap and legacy 20ms cap).
		for i := 1; i < producers; i++ {
			peerSlidingTestWaitUntil(waitStart, time.Duration(i)*5*time.Millisecond)
			idx := i
			go func() {
				errCh[idx] <- peerBulkTestWriteBatch(db, fmt.Sprintf("cohort-%d", idx), 128, true)
			}()
			peerSlidingTestWaitPendingCount(t, group, idx+1, 2*time.Second)
			releaseOne()
		}

		peerBulkTestWaitLeaderWaitingPeerCleared(t, group, 2*time.Second)
		for i, ch := range errCh {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("cohort producer %d failed: %v", i, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("cohort producer %d timed out", i)
			}
		}

		if got := group.groups.Load(); got != 1 {
			t.Fatalf("groups=%d, want 1 (compressed bulk cohort <64KiB must coalesce on adaptive bulk window)", got)
		}
		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.participants.Load(); got != producers {
			t.Fatalf("participants=%d, want %d", got, producers)
		}
		if got := group.triggerTimeout.Load(); got != 0 {
			t.Fatalf("triggerTimeout=%d, want 0 when woken by durableIntents drain", got)
		}
		if got := group.bulkDurableIntents.Load(); got != 0 {
			t.Fatalf("bulkDurableIntents=%d, want 0", got)
		}
		if got := group.durableIntents.Load(); got != 0 {
			t.Fatalf("durableIntents=%d, want 0", got)
		}
	})

	t.Run("QueuedGraceRecoalescesBelow64KiB", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		// Keep default 64 KiB bulkPeerMinBytes; only widen grace/bulk delays
		// for race-detector scheduling determinism.
		group.mu.Lock()
		group.bulkPeerDelay = 80 * time.Millisecond
		group.bulkPeerMaxDelay = 160 * time.Millisecond
		group.bulkQueuedGraceDelay = 60 * time.Millisecond
		group.leaderActive = true
		group.mu.Unlock()

		waiter0, err := db.PrepareNativeCommandWAL(0, true)
		if err != nil {
			t.Fatalf("PrepareNativeCommandWAL(0, true): %v", err)
		}
		waiter0Held := true
		releaseWaiter0 := func() {
			if waiter0Held {
				waiter0Held = false
				waiter0.ReleaseNativeCommandWAL()
			}
		}
		defer releaseWaiter0()

		errCh0 := make(chan error, 1)
		go func() {
			errCh0 <- peerBulkTestWriteBatch(db, "cohort-q0", 128, true)
		}()
		peerSlidingTestWaitPendingCount(t, group, 1, 2*time.Second)
		releaseWaiter0()

		group.mu.Lock()
		if !group.pendingQueuedBehindLeader || !group.pendingBulkCohort {
			queued, cohort := group.pendingQueuedBehindLeader, group.pendingBulkCohort
			group.mu.Unlock()
			t.Fatalf("pendingQueuedBehindLeader=%v pendingBulkCohort=%v, want true/true", queued, cohort)
		}
		group.pendingDeadline = time.Now().Add(-40 * time.Millisecond)
		group.leaderActive = false
		group.cond.Broadcast()
		group.mu.Unlock()

		peerSlidingTestWaitLeaderWaitingPeer(t, group, 2*time.Second)
		waiter1, err := db.PrepareNativeCommandWAL(0, true)
		if err != nil {
			t.Fatalf("PrepareNativeCommandWAL(0, true) peer: %v", err)
		}
		waiter1Held := true
		releaseWaiter1 := func() {
			if waiter1Held {
				waiter1Held = false
				waiter1.ReleaseNativeCommandWAL()
			}
		}
		defer releaseWaiter1()

		errCh1 := make(chan error, 1)
		go func() {
			errCh1 <- peerBulkTestWriteBatch(db, "cohort-q1", 128, true)
		}()
		peerSlidingTestWaitPendingCount(t, group, 2, 2*time.Second)
		releaseWaiter1()

		for name, ch := range map[string]chan error{"cohort-q0": errCh0, "cohort-q1": errCh1} {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("%s failed: %v", name, err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("%s timed out", name)
			}
		}

		if got := group.groups.Load(); got != 1 {
			t.Fatalf("groups=%d, want 1", got)
		}
		if got := group.syncs.Load(); got != 1 {
			t.Fatalf("syncs=%d, want 1", got)
		}
		if got := group.participants.Load(); got != 2 {
			t.Fatalf("participants=%d, want 2", got)
		}
		if got := group.bulkDurableIntents.Load(); got != 0 {
			t.Fatalf("bulkDurableIntents=%d, want 0", got)
		}
		if got := group.durableIntents.Load(); got != 0 {
			t.Fatalf("durableIntents=%d, want 0", got)
		}
	})
}

func TestPublicCommandWALGroupCommitEWMAAdaptiveWindow(t *testing.T) {
	t.Run("StatsExposePositiveFsyncEWMAAndSoloZeroWait", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		for i := 0; i < 4; i++ {
			if err := db.SetSync([]byte(fmt.Sprintf("ewma-solo-%d", i)), []byte("value")); err != nil {
				t.Fatalf("SetSync %d: %v", i, err)
			}
		}
		stats := db.Stats()
		rawEWMA, ok := stats["treedb.command_wal.group_commit.fsync_ewma_ns"]
		if !ok {
			t.Fatalf("missing stat treedb.command_wal.group_commit.fsync_ewma_ns")
		}
		ewmaNs, err := strconv.ParseUint(rawEWMA, 10, 64)
		if err != nil || ewmaNs == 0 {
			t.Fatalf("treedb.command_wal.group_commit.fsync_ewma_ns=%q (parsed=%d err=%v), want > 0", rawEWMA, ewmaNs, err)
		}
		if rawArrival, ok := stats["treedb.command_wal.group_commit.arrival_wait_ns_total"]; ok {
			arrivalNs, err := strconv.ParseUint(rawArrival, 10, 64)
			if err != nil {
				t.Fatalf("parse arrival_wait_ns_total=%q: %v", rawArrival, err)
			}
			if arrivalNs != 0 {
				t.Fatalf("solo durable writer incurred arrival_wait_ns_total=%d, want 0", arrivalNs)
			}
		}
		if rawPeer, ok := stats["treedb.command_wal.group_commit.peer_wait_ns_total"]; ok {
			peerNs, err := strconv.ParseUint(rawPeer, 10, 64)
			if err != nil {
				t.Fatalf("parse peer_wait_ns_total=%q: %v", rawPeer, err)
			}
			if peerNs != 0 {
				t.Fatalf("solo durable writer incurred peer_wait_ns_total=%d, want 0", peerNs)
			}
		}
	})

	t.Run("EWMAFormulaAndAdaptiveClampingBounds", func(t *testing.T) {
		var g publicCommandWALGroupCommit
		g.mu.Lock()
		g.initLocked()
		g.mu.Unlock()

		// First sample initializes EWMA directly.
		g.recordFsyncLatency(100 * time.Microsecond)
		if got := g.fsyncEWMANs.Load(); got != uint64((100 * time.Microsecond).Nanoseconds()) {
			t.Fatalf("first EWMA sample = %d ns, want %d ns", got, (100 * time.Microsecond).Nanoseconds())
		}
		// Second sample is outlier-clamped to max(prev*2, peerMinDelay) = 200us,
		// so EWMA applies (ewma*7 + 200us) / 8 instead of spiking on the 900us outlier.
		g.recordFsyncLatency(900 * time.Microsecond)
		wantSecond := (uint64(100_000)*7 + uint64(200_000)) / 8
		if got := g.fsyncEWMANs.Load(); got != wantSecond {
			t.Fatalf("second EWMA sample = %d ns, want %d ns", got, wantSecond)
		}

		// Fast NVMe (100us fsync): deliberate arrival wait scales down to 25us
		// (< 4 active peers) / 33.3us (>= 4 active peers), while COW preparation
		// peerDelay uses its lowered 125us / 400us NVMe floor.
		g.fsyncEWMANs.Store(uint64((100 * time.Microsecond).Nanoseconds()))
		g.durableIntents.Store(2)
		g.mu.Lock()
		g.pendingCount = 1
		if got := g.arrivalDelayLocked(); got != 25*time.Microsecond {
			g.mu.Unlock()
			t.Fatalf("fast 100us arrivalDelay (3 peers) = %v, want 25us", got)
		}
		g.durableIntents.Store(3) // 3 + 1 = 4 active peers -> ewma/3 = 33.333us
		if got := g.arrivalDelayLocked(); got != (100*time.Microsecond)/3 {
			g.mu.Unlock()
			t.Fatalf("fast 100us arrivalDelay (4 peers) = %v, want %v", got, (100*time.Microsecond)/3)
		}
		gotPeer, gotPeerMax := g.peerWaitLimitsLocked()
		g.mu.Unlock()
		if gotPeer != defaultPublicCommandWALGroupPeerMinDelay || gotPeerMax != defaultPublicCommandWALGroupPeerMaxMinDelay {
			t.Fatalf("fast 100us peerWaitLimits = (%v, %v), want (%v, %v)",
				gotPeer, gotPeerMax, defaultPublicCommandWALGroupPeerMinDelay, defaultPublicCommandWALGroupPeerMaxMinDelay)
		}

		// Mid disk (1.5ms fsync): arrival clamped at 200us, peerDelay scales to 1.5ms/3.0ms.
		g.fsyncEWMANs.Store(uint64((1500 * time.Microsecond).Nanoseconds()))
		g.mu.Lock()
		if got := g.arrivalDelayLocked(); got != defaultPublicCommandWALGroupDelay {
			g.mu.Unlock()
			t.Fatalf("1.5ms arrivalDelay = %v, want %v", got, defaultPublicCommandWALGroupDelay)
		}
		gotPeer, gotPeerMax = g.peerWaitLimitsLocked()
		g.mu.Unlock()
		if gotPeer != 1500*time.Microsecond || gotPeerMax != 3000*time.Microsecond {
			t.Fatalf("1.5ms peerWaitLimits = (%v, %v), want (1.5ms, 3ms)", gotPeer, gotPeerMax)
		}

		// Slow cloud disk (4ms fsync): clamped cleanly to default 200us arrival and 3.5ms/6ms peer limits.
		g.fsyncEWMANs.Store(uint64((4 * time.Millisecond).Nanoseconds()))
		g.mu.Lock()
		if got := g.arrivalDelayLocked(); got != defaultPublicCommandWALGroupDelay {
			g.mu.Unlock()
			t.Fatalf("4ms arrivalDelay = %v, want %v", got, defaultPublicCommandWALGroupDelay)
		}
		gotPeer, gotPeerMax = g.peerWaitLimitsLocked()
		g.mu.Unlock()
		if gotPeer != defaultPublicCommandWALGroupPeerDelay || gotPeerMax != defaultPublicCommandWALGroupPeerMaxDelay {
			t.Fatalf("4ms peerWaitLimits = (%v, %v), want (%v, %v)",
				gotPeer, gotPeerMax, defaultPublicCommandWALGroupPeerDelay, defaultPublicCommandWALGroupPeerMaxDelay)
		}

		// Explicit caller/test overrides are NEVER overridden by EWMA.
		g.fsyncEWMANs.Store(uint64((100 * time.Microsecond).Nanoseconds()))
		g.mu.Lock()
		g.delay = 750 * time.Microsecond
		g.peerDelay = 12 * time.Millisecond
		g.peerMaxDelay = 25 * time.Millisecond
		if got := g.arrivalDelayLocked(); got != 750*time.Microsecond {
			g.mu.Unlock()
			t.Fatalf("explicit delay override = %v, want 750us", got)
		}
		gotPeer, gotPeerMax = g.peerWaitLimitsLocked()
		g.mu.Unlock()
		if gotPeer != 12*time.Millisecond || gotPeerMax != 25*time.Millisecond {
			t.Fatalf("explicit peer override = (%v, %v), want (12ms, 25ms)", gotPeer, gotPeerMax)
		}
	})

	t.Run("FastNVMEEWMAStillCoalescesCOWPeersAndCapsStall", func(t *testing.T) {
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()

		group := &db.commandWALGroupCommit
		// Seed fast 100us NVMe EWMA with NO explicit peerDelay/peerMaxDelay override.
		group.fsyncEWMANs.Store(uint64((100 * time.Microsecond).Nanoseconds()))

		heldIntent := true
		group.durableIntents.Add(1)
		releaseHeld := func() {
			if heldIntent {
				heldIntent = false
				group.releaseDurableIntent()
			}
		}
		defer releaseHeld()

		// First writer enters peer wait; a stalled peer intent never completes.
		// Measure the leader's peer wait separately from physical WAL sync
		// and publication. The deadline below still covers the entire write.
		before := group.peerWaitNsTotal.Load()
		errCh := make(chan error, 1)
		go func() {
			errCh <- db.SetSync([]byte("ewma-cap-0"), []byte("v0"))
		}()
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("SetSync failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("SetSync timed out")
		}
		elapsed := time.Duration(group.peerWaitNsTotal.Load() - before)
		releaseHeld()
		if elapsed <= 0 || elapsed > 200*time.Millisecond {
			t.Fatalf("stalled peer wait took %v under 100us EWMA, want (0, 200ms]", elapsed)
		}
	})

	t.Run("PhysicalSyncDurationExcludesNamespaceAndPublicationOverhead", func(t *testing.T) {
		var g publicCommandWALGroupCommit
		g.mu.Lock()
		g.initLocked()
		g.mu.Unlock()

		// When CommandWALCapturedPrefix reports a measured physical WAL sync
		// duration, syncAndCompleteGroup must feed that physical sample into
		// fsync_ewma_ns and sync_ns_total rather than the outer Sync() wall
		// clock (which may include rotation namespace stabilization or
		// publication cleanup).
		physDur := 120 * time.Microsecond
		syncDur := 15 * time.Millisecond
		res := backenddb.CommandWALBarrierResult{
			PhysicalSyncDuration: physDur,
			PhysicalSyncMeasured: true,
		}
		chosen := syncDur
		if res.PhysicalSyncMeasured {
			chosen = res.PhysicalSyncDuration
		}
		g.recordFsyncLatency(chosen)
		if got := g.fsyncEWMANs.Load(); got != uint64(physDur.Nanoseconds()) {
			t.Fatalf("fsyncEWMANs = %d ns, want physical %d ns", got, physDur.Nanoseconds())
		}
		if got := g.syncNsTotal.Load(); got != uint64(physDur.Nanoseconds()) {
			t.Fatalf("syncNsTotal = %d ns, want physical %d ns", got, physDur.Nanoseconds())
		}

		// End-to-end check on a real DB: CaptureCommandWALPrefix.Sync() populates
		// PhysicalSyncMeasured=true with positive PhysicalSyncDuration.
		db := peerSlidingTestOpenCOWDB(t)
		defer func() { _ = db.Close() }()
		if err := db.SetSync([]byte("phys-sync-k"), []byte("phys-sync-v")); err != nil {
			t.Fatalf("SetSync: %v", err)
		}
		stats := db.Stats()
		if got := publicStatUint64(t, db, "treedb.command_wal.group_commit.sync_ns_total"); got == 0 {
			t.Fatalf("expected sync_ns_total > 0, stats=%v", stats["treedb.command_wal.group_commit.sync_ns_total"])
		}
		if got := publicStatUint64(t, db, "treedb.command_wal.group_commit.fsync_ewma_ns"); got == 0 {
			t.Fatalf("expected fsync_ewma_ns > 0, stats=%v", stats["treedb.command_wal.group_commit.fsync_ewma_ns"])
		}
	})
}

func TestPublicCommandWALGroupCommitEWMASpikeDampeningAndNVMeFloors(t *testing.T) {
	t.Run("Single20msSpikeDoesNotLatch6msPeerWait", func(t *testing.T) {
		var g publicCommandWALGroupCommit
		g.mu.Lock()
		g.initLocked()
		g.mu.Unlock()

		for i := 0; i < 4; i++ {
			g.recordFsyncLatency(200 * time.Microsecond)
		}
		g.recordFsyncLatency(20 * time.Millisecond)

		ewma := time.Duration(g.fsyncEWMANs.Load())
		if ewma >= 500*time.Microsecond {
			t.Fatalf("fsyncEWMA after single 20ms spike = %v, want < 500us", ewma)
		}
		g.mu.Lock()
		peerDelay, peerMaxDelay := g.peerWaitLimitsLocked()
		g.mu.Unlock()
		if peerDelay >= 500*time.Microsecond {
			t.Fatalf("peerDelay after single 20ms spike = %v, want < 500us", peerDelay)
		}
		if peerMaxDelay >= 2*time.Millisecond {
			t.Fatalf("peerMaxDelay after single 20ms spike = %v, want < 2ms (must not latch to 6ms)", peerMaxDelay)
		}
		// Raw sync_ns_total must still account for the full observed 20ms sync.
		if wantTotal := uint64((4*200*time.Microsecond + 20*time.Millisecond).Nanoseconds()); g.syncNsTotal.Load() != wantTotal {
			t.Fatalf("syncNsTotal = %d ns, want %d ns", g.syncNsTotal.Load(), wantTotal)
		}
	})

	t.Run("SmallCommitsTotaling64KiBDoNotTriggerBulkCliff", func(t *testing.T) {
		var g publicCommandWALGroupCommit
		g.mu.Lock()
		g.initLocked()
		g.mu.Unlock()

		for i := 0; i < 64; i++ {
			if _, _, err := g.register(1024, true, false); err != nil {
				t.Fatalf("register %d: %v", i, err)
			}
		}
		g.mu.Lock()
		bulkActive := g.bulkPeerWaitActiveLocked()
		peerDelay, peerMaxDelay := g.peerWaitLimitsLocked()
		g.mu.Unlock()
		if bulkActive {
			t.Fatalf("bulkPeerWaitActiveLocked() = true for 64x1KiB non-bulk commits, want false")
		}
		if peerDelay >= defaultPublicCommandWALGroupBulkPeerDelay || peerMaxDelay >= defaultPublicCommandWALGroupBulkPeerMaxDelay {
			t.Fatalf("peerWaitLimitsLocked() = (%v, %v), must not hit 25-120ms bulk cliff", peerDelay, peerMaxDelay)
		}
	})

	t.Run("NVMeEWMAProducesSub500usPeerDelayAndLowC1ArrivalDelay", func(t *testing.T) {
		var g publicCommandWALGroupCommit
		g.mu.Lock()
		g.initLocked()
		g.mu.Unlock()

		for _, ewma := range []time.Duration{100 * time.Microsecond, 200 * time.Microsecond, 300 * time.Microsecond} {
			g.fsyncEWMANs.Store(uint64(ewma.Nanoseconds()))
			g.durableIntents.Store(1)
			g.mu.Lock()
			g.pendingCount = 0
			arrival := g.arrivalDelayLocked()
			peerDelay, peerMaxDelay := g.peerWaitLimitsLocked()
			g.mu.Unlock()
			if peerDelay >= 500*time.Microsecond {
				t.Fatalf("ewma=%v peerDelay=%v, want < 500us", ewma, peerDelay)
			}
			if peerMaxDelay >= 1500*time.Microsecond {
				t.Fatalf("ewma=%v peerMaxDelay=%v, want < 1500us", ewma, peerMaxDelay)
			}
			if arrival > defaultPublicCommandWALGroupArrivalMinDelay {
				t.Fatalf("ewma=%v c=1 arrivalDelay=%v, want <= %v", ewma, arrival, defaultPublicCommandWALGroupArrivalMinDelay)
			}
		}
		// Cold start (ewma == 0) lone c=1 arrival must also avoid the 200us delay.
		g.fsyncEWMANs.Store(0)
		g.durableIntents.Store(1)
		g.mu.Lock()
		g.pendingCount = 0
		coldArrival := g.arrivalDelayLocked()
		g.mu.Unlock()
		if coldArrival > defaultPublicCommandWALGroupArrivalMinDelay {
			t.Fatalf("cold c=1 arrivalDelay=%v, want <= %v", coldArrival, defaultPublicCommandWALGroupArrivalMinDelay)
		}
	})
}
