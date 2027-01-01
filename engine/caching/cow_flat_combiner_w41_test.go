package caching

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/transactionowner"
)

type w41TestWaveBridge struct {
	mu       sync.Mutex
	nextLSN  uint64
	nextTick uint64
}

func (b *w41TestWaveBridge) PrepareNativeCommandWAL(_ int, _ bool) (backenddb.NativeCommandWALCompletion, error) {
	return &w41TestWaveCompletion{bridge: b}, nil
}

func (b *w41TestWaveBridge) NativeCommandWALCompletionBytes() uint64 { return 64 }

type w41TestWaveCompletion struct {
	bridge         *w41TestWaveBridge
	ticket         uint64
	completeCalled atomic.Bool
}

var (
	_ backenddb.NativeCommandWALCompletion     = (*w41TestWaveCompletion)(nil)
	_ backenddb.NativeCommandWALWaveCompletion = (*w41TestWaveCompletion)(nil)
	_ backenddb.NativeCommandWALTicketProvider = (*w41TestWaveCompletion)(nil)
)

func (c *w41TestWaveCompletion) RegisterNativeCommandWAL(appendFn func(bool) (uint64, error)) error {
	_, err := appendFn(false)
	return err
}

func (c *w41TestWaveCompletion) RegisterNativeCommandWALWave(members []backenddb.NativeCommandWALWaveMember) (int, func(), error) {
	assigned := 0
	for _, m := range members {
		if m.Spare.Valid() {
			if err := m.Spare.CancelAccepted(); err != nil {
				return assigned, func() {}, err
			}
		}
		lsn, err := m.AppendFrame(false)
		if err != nil {
			return assigned, func() {}, err
		}
		if lsn == 0 {
			c.bridge.mu.Lock()
			c.bridge.nextLSN++
			c.bridge.mu.Unlock()
		}
		c.bridge.mu.Lock()
		c.bridge.nextTick++
		tick := c.bridge.nextTick
		c.bridge.mu.Unlock()
		if wc, ok := m.Completion.(*w41TestWaveCompletion); ok {
			wc.ticket = tick
		}
		assigned++
	}
	return assigned, func() {}, nil
}

func (c *w41TestWaveCompletion) CompleteNativeCommandWAL(err error) (backenddb.NativeCommandWALCompletionResult, error) {
	c.completeCalled.Store(true)
	return backenddb.NativeCommandWALCompletionResult{
		AssignedLSN:       c.ticket,
		WaitAttempted:     true,
		PhysicalCompleted: err == nil,
	}, err
}

func (c *w41TestWaveCompletion) ReleaseNativeCommandWAL() {}

func (c *w41TestWaveCompletion) NativeCommandWALTicket() uint64 { return c.ticket }

func TestW41_2_ConcurrentFlatCombinerWakeBeforeDrainRace(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                    filepath.Join(dir, "backend"),
		CommandWAL:             true,
		Durability:             backenddb.DurabilityWALOnRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	cache, err := Open(dir, backend, Options{
		TransactionOwner:         owner,
		MemtableMode:             "cow_btree",
		DisableWAL:               false,
		AllowUnsafe:              true,
		ExternalCommandWAL:       true,
		MemtableShards:           2,
		FlushThreshold:           1 << 30,
		ValueLogPointerThreshold: 1,
		ValueLogCompression:      uint8(vlogCompressionOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	if err := backend.BindNativeSemanticBridge(owner, cache); err != nil {
		_ = cache.Close()
		_ = backend.Close()
		t.Fatal(err)
	}
	bridge := &w41TestWaveBridge{}
	if err := backend.BindNativeCommandWALCompletion(owner, bridge); err != nil {
		_ = cache.Close()
		_ = backend.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !cache.closing.Load() {
			_ = cache.Close()
		}
		_ = backend.Close()
	})

	w10_5_SeedSemanticRoot(t, cache, backend)

	fc := &cache.cowCombiner
	teardownEntered := make(chan struct{})
	releaseTeardown := make(chan struct{})
	followerDurableWait := make(chan struct{})
	var teardownOnce sync.Once
	var durableOnce sync.Once
	var combinedCalls, standaloneCalls atomic.Int64

	fc.onNativeWaveBeforeTeardownForTest = func() {
		teardownOnce.Do(func() { close(teardownEntered) })
		<-releaseTeardown
	}
	t.Cleanup(func() {
		fc.onNativeWaveBeforeTeardownForTest = nil
	})

	txLeader, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txLeader.Close() }()
	txFollower, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txFollower.Close() }()

	pubLeader, _ := w10_5_NewNativePub(t, cache, txLeader, "w41-leader", nil, &combinedCalls, &standaloneCalls)
	pubFollower, _ := w10_5_NewNativePub(t, cache, txFollower, "w41-follower", nil, &combinedCalls, &standaloneCalls)
	pubFollower.BeforeDurableWait = func() {
		durableOnce.Do(func() { close(followerDurableWait) })
	}
	intentLeader := w10_5_NativeIntent(t, backend, "w41-leader")
	intentFollower := w10_5_NativeIntent(t, backend, "w41-follower")

	groupsBefore := fc.nativeGroups.Load()
	coalescedBefore := fc.nativeCoalescedCommits.Load()

	// Hold writerMu while launching the leader so the leader claims fc.active
	// and pauses at writerMu.Lock(), guaranteeing the follower queues into the
	// exact same wave (>= 2 members) through executeNativeCOWFlatCombinerGroup.
	cache.cow.writerMu.Lock()

	leaderErr := make(chan error, 1)
	go func() {
		res, err := txLeader.CommitNative(pubLeader, intentLeader, true)
		if err != nil {
			leaderErr <- fmt.Errorf("leader CommitNative: %w", err)
			return
		}
		if !res.LogicalInstalled {
			leaderErr <- fmt.Errorf("leader LogicalInstalled=false: %+v", res)
			return
		}
		leaderErr <- nil
	}()

	deadline := time.Now().Add(3 * time.Second)
	for {
		fc.mu.Lock()
		active := fc.active
		fc.mu.Unlock()
		if active {
			break
		}
		if time.Now().After(deadline) {
			cache.cow.writerMu.Unlock()
			close(releaseTeardown)
			t.Fatal("leader did not become active in cowCombiner")
		}
		time.Sleep(1 * time.Millisecond)
	}

	followerErr := make(chan error, 1)
	go func() {
		res, err := txFollower.CommitNative(pubFollower, intentFollower, true)
		if err != nil {
			followerErr <- fmt.Errorf("follower CommitNative: %w", err)
			return
		}
		if !res.LogicalInstalled {
			followerErr <- fmt.Errorf("follower LogicalInstalled=false: %+v", res)
			return
		}
		followerErr <- nil
	}()

	deadline = time.Now().Add(3 * time.Second)
	for fc.queued.Load() < 1 {
		if time.Now().After(deadline) {
			cache.cow.writerMu.Unlock()
			close(releaseTeardown)
			t.Fatal("follower did not enqueue behind leader in cowCombiner")
		}
		time.Sleep(1 * time.Millisecond)
	}

	// Release writerMu so leader executes the 2-member native wave and pauses
	// right after wakeFollowers(), before oldCut.drain() / scratch teardown.
	cache.cow.writerMu.Unlock()

	select {
	case <-teardownEntered:
	case <-time.After(3 * time.Second):
		close(releaseTeardown)
		t.Fatal("leader did not reach teardown start hook")
	}

	// While leader is paused at teardown start, follower must wake and reach
	// durable wait (BeforeDurableWait) and complete CommitNative.
	select {
	case <-followerDurableWait:
	case <-time.After(3 * time.Second):
		close(releaseTeardown)
		t.Fatal("follower did not wake and reach durable wait while leader was paused at teardown start")
	}
	select {
	case err := <-followerErr:
		if err != nil {
			close(releaseTeardown)
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		close(releaseTeardown)
		t.Fatal("follower CommitNative did not return while leader was paused at teardown start")
	}

	close(releaseTeardown)
	if err := <-leaderErr; err != nil {
		t.Fatal(err)
	}
	if gotGroups, gotCoalesced := fc.nativeGroups.Load()-groupsBefore, fc.nativeCoalescedCommits.Load()-coalescedBefore; gotGroups != 1 || gotCoalesced != 2 {
		t.Fatalf("expected 1 native coalesced wave of 2 members, got groups=%d coalesced=%d (combined=%d standalone=%d)",
			gotGroups, gotCoalesced, combinedCalls.Load(), standaloneCalls.Load())
	}
}
