package collections

import (
	"bytes"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
)

type captureIntentCore2443 struct {
	backenddb.NativeConditionalTxn
	onCommit func(*backenddb.CommandWALIntent)
}

func (c *captureIntentCore2443) CommitNative(native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (backenddb.NativePublicationResult, error) {
	if c.onCommit != nil {
		c.onCommit(intent)
	}
	return c.NativeConditionalTxn.CommitNative(native, intent, sync)
}

func openTest2443Manager(t *testing.T, names ...string) *CollectionManager {
	t.Helper()
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	for _, name := range names {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	return mgr
}

func TestCommittedWaveRebasedCountConcurrentReads(t *testing.T) {
	if got := ((*NativeJSONTxn)(nil)).CommittedWaveRebasedCount(); got != 0 {
		t.Fatalf("nil CommittedWaveRebasedCount()=%d, want 0", got)
	}

	// Direct concurrent store/reset vs getter polling under -race.
	var tx NativeJSONTxn
	var stop atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			_ = tx.CommittedWaveRebasedCount()
		}
	}()
	for i := uint32(1); i <= 2000; i++ {
		tx.committedWaveRebasedCount.Store(0)
		tx.committedWaveRebasedCount.Store(i)
	}
	stop.Store(true)
	<-done
	if got := tx.CommittedWaveRebasedCount(); got != 2000 {
		t.Fatalf("CommittedWaveRebasedCount()=%d, want 2000", got)
	}

	// Real commit path polling CommittedWaveRebasedCount concurrently.
	mgr := openTest2443Manager(t, "c2443_rc_a", "c2443_rc_b")
	for round := 0; round < 20; round++ {
		ptx, err := mgr.nativeJSON.beginPooled("c2443_rc_a", "c2443_rc_b")
		if err != nil {
			t.Fatalf("beginPooled(%d): %v", round, err)
		}
		if err := ptx.InsertBatchInto("c2443_rc_a",
			[][]byte{[]byte(fmt.Sprintf("a-%d", round))},
			[][]byte{[]byte(`{"v":1}`)},
		); err != nil {
			_ = ptx.releasePooled()
			t.Fatalf("insert a(%d): %v", round, err)
		}
		if err := ptx.InsertBatchInto("c2443_rc_b",
			[][]byte{[]byte(fmt.Sprintf("b-%d", round))},
			[][]byte{[]byte(`{"v":2}`)},
		); err != nil {
			_ = ptx.releasePooled()
			t.Fatalf("insert b(%d): %v", round, err)
		}
		ptx.committedWaveRebasedCount.Store(uint32(round + 1))

		stopPoll := make(chan struct{})
		pollDone := make(chan struct{})
		go func() {
			defer close(pollDone)
			for {
				select {
				case <-stopPoll:
					return
				default:
					_ = ptx.CommittedWaveRebasedCount()
				}
			}
		}()
		commitErr := ptx.Commit()
		close(stopPoll)
		<-pollDone
		if commitErr != nil {
			_ = ptx.releasePooled()
			t.Fatalf("Commit(%d): %v", round, commitErr)
		}
		if got := ptx.CommittedWaveRebasedCount(); got != 0 {
			_ = ptx.releasePooled()
			t.Fatalf("round %d: CommittedWaveRebasedCount()=%d after non-rebased commit, want 0", round, got)
		}
		if err := ptx.releasePooled(); err != nil {
			t.Fatalf("releasePooled(%d): %v", round, err)
		}
	}
}

func Test2443VisitSortedBatchAndTrackReadsEarlyStopDeps(t *testing.T) {
	mgr := openTest2443Manager(t, "c2443_visit")

	seed := func(id, doc string) {
		t.Helper()
		tx, err := mgr.nativeJSON.Begin("c2443_visit")
		if err != nil {
			t.Fatalf("seed Begin: %v", err)
		}
		if err := tx.InsertBatchInto("c2443_visit", [][]byte{[]byte(id)}, [][]byte{[]byte(doc)}); err != nil {
			_ = tx.Close()
			t.Fatalf("seed insert %s: %v", id, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("seed Commit: %v", err)
		}
	}
	updateExternal := func(id, doc string) {
		t.Helper()
		tx, err := mgr.nativeJSON.Begin("c2443_visit")
		if err != nil {
			t.Fatalf("ext Begin: %v", err)
		}
		if err := tx.replaceBatchIntoNoResult("c2443_visit", [][]byte{[]byte(id)}, [][]byte{[]byte(doc)}); err != nil {
			_ = tx.Close()
			t.Fatalf("ext replace %s: %v", id, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("ext Commit: %v", err)
		}
	}

	for _, id := range []string{"k0", "k1", "k2", "k3", "k4"} {
		seed(id, fmt.Sprintf(`{"k":%q,"v":1}`, id))
	}
	batchIDs := [][]byte{[]byte("k1"), []byte("k2"), []byte("k3")}
	sentinel := errors.New("stop-early")

	for _, stopIdx := range []int{0, 1} {
		t.Run(fmt.Sprintf("stop_at_%d_no_conflict_on_later_key", stopIdx), func(t *testing.T) {
			tx, err := mgr.nativeJSON.Begin("c2443_visit")
			if err != nil {
				t.Fatalf("Begin: %v", err)
			}
			// Pre-track k0 so we confirm earlier deps are never truncated.
			if _, err := tx.GetFromInto("c2443_visit", []byte("k0"), nil); err != nil {
				_ = tx.Close()
				t.Fatalf("GetFromInto(k0): %v", err)
			}
			depBefore := len(tx.dependencies)

			visited := 0
			visitErr := tx.VisitSortedBatchAndTrackReads("c2443_visit", batchIDs, nil, func(idx int, id, doc []byte, found bool) error {
				visited++
				if idx == stopIdx {
					return sentinel
				}
				return nil
			})
			if !errors.Is(visitErr, sentinel) {
				_ = tx.Close()
				t.Fatalf("VisitSortedBatchAndTrackReads err=%v, want %v", visitErr, sentinel)
			}
			if visited != stopIdx+1 {
				_ = tx.Close()
				t.Fatalf("visited=%d, want %d", visited, stopIdx+1)
			}
			if tx.failure != nil {
				_ = tx.Close()
				t.Fatalf("expected tx.failure==nil after visitor error, got %v", tx.failure)
			}
			wantLen := depBefore + stopIdx + 1
			if len(tx.dependencies) != wantLen {
				_ = tx.Close()
				t.Fatalf("len(tx.dependencies)=%d, want %d", len(tx.dependencies), wantLen)
			}
			// Verify retained keys match k0 + batchIDs[:stopIdx+1].
			for i := 0; i <= stopIdx; i++ {
				gotKey := tx.dependencies[depBefore+i].Key
				if !bytes.Equal(gotKey, batchIDs[i]) {
					_ = tx.Close()
					t.Fatalf("dep[%d]=%q, want %q", depBefore+i, gotKey, batchIDs[i])
				}
			}
			// Verify cleared tail does not retain unread key slice headers.
			tail := tx.dependencies[len(tx.dependencies):cap(tx.dependencies)]
			for i, d := range tail {
				if d.Key != nil || d.End != nil {
					_ = tx.Close()
					t.Fatalf("truncated tail[%d] not cleared: %+v", i, d)
				}
			}

			// Mutating an unread trailing key (k3) must NOT conflict.
			updateExternal("k3", fmt.Sprintf(`{"k":"k3","v":%d}`, 10+stopIdx))
			if err := tx.replaceBatchIntoNoResult("c2443_visit", [][]byte{[]byte("k4")}, [][]byte{fmt.Appendf(nil, `{"k":"k4","v":%d}`, 20+stopIdx)}); err != nil {
				_ = tx.Close()
				t.Fatalf("ReplaceBatchInto(k4): %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit conflicted on unread trailing key k3: %v", err)
			}
		})
	}

	t.Run("visited_prefix_still_conflicts", func(t *testing.T) {
		tx, err := mgr.nativeJSON.Begin("c2443_visit")
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		visitErr := tx.VisitSortedBatchAndTrackReads("c2443_visit", batchIDs, nil, func(idx int, id, doc []byte, found bool) error {
			return sentinel
		})
		if !errors.Is(visitErr, sentinel) {
			_ = tx.Close()
			t.Fatalf("VisitSortedBatchAndTrackReads err=%v, want %v", visitErr, sentinel)
		}
		updateExternal("k1", `{"k":"k1","v":99}`)
		if err := tx.replaceBatchIntoNoResult("c2443_visit", [][]byte{[]byte("k4")}, [][]byte{[]byte(`{"k":"k4","v":99}`)}); err != nil {
			_ = tx.Close()
			t.Fatalf("ReplaceBatchInto(k4): %v", err)
		}
		if err := tx.Commit(); err == nil {
			t.Fatal("expected conflict when visited key k1 changed concurrently, got nil")
		}
	})
}

func Test2443CompositeWALPayloadBufBudgetCharge(t *testing.T) {
	mgr := openTest2443Manager(t, "c2443_wal_a", "c2443_wal_b")

	stagePair := func(tx *NativeJSONTxn, key string) {
		t.Helper()
		if err := tx.InsertBatchInto("c2443_wal_a", [][]byte{[]byte("a-" + key)}, [][]byte{[]byte(`{"v":1}`)}); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("insert a(%s): %v", key, err)
		}
		if err := tx.InsertBatchInto("c2443_wal_b", [][]byte{[]byte("b-" + key)}, [][]byte{[]byte(`{"v":2}`)}); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("insert b(%s): %v", key, err)
		}
	}

	computePlannedCap := func(key string) int {
		t.Helper()
		mA, err := commitlog.EncodeCollectionUpdateBatchByIDPayload("c2443_wal_a", []commitlog.CollectionDocument{{ID: []byte("a-" + key), Document: []byte(`{"v":1}`)}})
		if err != nil {
			t.Fatalf("encode member a: %v", err)
		}
		mB, err := commitlog.EncodeCollectionUpdateBatchByIDPayload("c2443_wal_b", []commitlog.CollectionDocument{{ID: []byte("b-" + key), Document: []byte(`{"v":2}`)}})
		if err != nil {
			t.Fatalf("encode member b: %v", err)
		}
		planned, err := commitlog.PlanCompositeMutationPayloadTrusted([]commitlog.CompositeMutationMember{
			{Kind: commitlog.CommandKindCollectionUpdateBatchByID, Incarnation: 1, PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1, Payload: mA},
			{Kind: commitlog.CommandKindCollectionUpdateBatchByID, Incarnation: 2, PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1, Payload: mB},
		})
		if err != nil {
			t.Fatalf("PlanCompositeMutationPayloadTrusted: %v", err)
		}
		return planned
	}

	// 1. Reused compositeWALPayloadBuf charges full cap(oldBuf), not just planned capacity.
	t.Run("reused_buffer_charges_full_cap", func(t *testing.T) {
		const reuseCap = 32 << 10
		tx, err := mgr.nativeJSON.beginPooled("c2443_wal_a", "c2443_wal_b")
		if err != nil {
			t.Fatalf("beginPooled: %v", err)
		}
		tx.compositeWALPayloadBuf = make([]byte, 0, reuseCap)
		stagePair(tx, "reuse")
		chargeBefore := tx.charge
		var chargeDuring uint64
		tx.core = &captureIntentCore2443{
			NativeConditionalTxn: tx.core,
			onCommit: func(*backenddb.CommandWALIntent) {
				chargeDuring = tx.charge
			},
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("Commit: %v", err)
		}
		wantMin := memtable.COWAllocationCharge(reuseCap)
		if got := chargeDuring - chargeBefore; got < wantMin {
			_ = tx.releasePooled()
			t.Fatalf("reused buffer charge delta=%d, want >= %d (cap=%d)", got, wantMin, reuseCap)
		}
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("releasePooled: %v", err)
		}
	})

	// 2. Borrowed buffer larger than allocCap charges cap(borrowed).
	// Use a payload whose allocCap is 32 KiB (AllocationCharge = 32768) and seed a
	// 40 KiB pooled buffer (within get's 1.25x upper bound; AllocationCharge = 40960)
	// so charging allocCap instead of cap(borrowed) would strictly fail this test.
	t.Run("borrowed_larger_buffer_charges_actual_cap", func(t *testing.T) {
		tx, err := mgr.nativeJSON.beginPooled("c2443_wal_a", "c2443_wal_b")
		if err != nil {
			t.Fatalf("beginPooled: %v", err)
		}
		tx.compositeWALPayloadBuf = nil
		pad := bytes.Repeat([]byte("x"), 10<<10)
		bigDoc := append(append([]byte(`{"p":"`), pad...), []byte(`"}`)...)
		if err := tx.InsertBatchInto("c2443_wal_a", [][]byte{[]byte("a-borrow")}, [][]byte{bigDoc}); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("insert a(borrow): %v", err)
		}
		if err := tx.InsertBatchInto("c2443_wal_b", [][]byte{[]byte("b-borrow")}, [][]byte{bigDoc}); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("insert b(borrow): %v", err)
		}

		drained := nativeByteChunkStrongPool.drain()
		defer func() {
			for _, b := range drained {
				_ = nativeByteChunkStrongPool.put(b[:0])
			}
		}()
		seeded := make([]byte, 0, 40<<10)
		borrowedCap := cap(seeded)
		allocCap := 32 << 10
		if borrowedCap <= allocCap || borrowedCap > allocCap+(allocCap>>2) {
			_ = tx.releasePooled()
			t.Fatalf("test setup invalid: borrowedCap=%d outside (%d, %d]", borrowedCap, allocCap, allocCap+(allocCap>>2))
		}
		if memtable.COWAllocationCharge(uint64(borrowedCap)) <= memtable.COWAllocationCharge(uint64(allocCap)) {
			_ = tx.releasePooled()
			t.Fatalf("test setup invalid: borrowed charge must strictly exceed allocCap charge")
		}
		if !nativeByteChunkStrongPool.put(seeded) {
			_ = tx.releasePooled()
			t.Fatalf("failed to seed %d-byte buffer in nativeByteChunkStrongPool", borrowedCap)
		}

		chargeBefore := tx.charge
		var chargeDuring uint64
		tx.core = &captureIntentCore2443{
			NativeConditionalTxn: tx.core,
			onCommit: func(*backenddb.CommandWALIntent) {
				chargeDuring = tx.charge
			},
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("Commit: %v", err)
		}
		wantMin := memtable.COWAllocationCharge(uint64(borrowedCap))
		if got := chargeDuring - chargeBefore; got < wantMin {
			_ = tx.releasePooled()
			t.Fatalf("borrowed buffer charge delta=%d, want >= %d (cap=%d)", got, wantMin, borrowedCap)
		}
		if cap(tx.compositeWALPayloadBuf) != borrowedCap {
			_ = tx.releasePooled()
			t.Fatalf("expected borrowed cap=%d attached after clean commit, got %d", borrowedCap, cap(tx.compositeWALPayloadBuf))
		}
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("releasePooled: %v", err)
		}
	})

	// 3. Pool miss charges allocCap (rounded up to nativeJSONTxnByteChunkStrongMinCap) before allocation.
	t.Run("pool_miss_charges_alloc_cap", func(t *testing.T) {
		tx, err := mgr.nativeJSON.beginPooled("c2443_wal_a", "c2443_wal_b")
		if err != nil {
			t.Fatalf("beginPooled: %v", err)
		}
		tx.compositeWALPayloadBuf = nil
		stagePair(tx, "miss")

		drained := nativeByteChunkStrongPool.drain()
		defer func() {
			for _, b := range drained {
				_ = nativeByteChunkStrongPool.put(b[:0])
			}
		}()

		chargeBefore := tx.charge
		var chargeDuring uint64
		tx.core = &captureIntentCore2443{
			NativeConditionalTxn: tx.core,
			onCommit: func(*backenddb.CommandWALIntent) {
				chargeDuring = tx.charge
			},
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("Commit: %v", err)
		}
		wantMin := memtable.COWAllocationCharge(nativeJSONTxnByteChunkStrongMinCap)
		if got := chargeDuring - chargeBefore; got < wantMin {
			_ = tx.releasePooled()
			t.Fatalf("pool-miss charge delta=%d, want >= %d", got, wantMin)
		}
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("releasePooled: %v", err)
		}
	})

	// 4. When COW budget admits exact planned capacity but rejects the larger borrowed
	//    pooled buffer, return the borrowed buffer to nativeByteChunkStrongPool and
	//    fall back to an exact-sized non-pooled allocation.
	t.Run("tight_budget_returns_borrowed_and_falls_back", func(t *testing.T) {
		tx, err := mgr.nativeJSON.beginPooled("c2443_wal_a", "c2443_wal_b")
		if err != nil {
			t.Fatalf("beginPooled: %v", err)
		}
		tx.compositeWALPayloadBuf = nil
		stagePair(tx, "tight")
		planned := computePlannedCap("tight")

		drained := nativeByteChunkStrongPool.drain()
		defer func() {
			for _, b := range drained {
				_ = nativeByteChunkStrongPool.put(b[:0])
			}
		}()
		seeded := make([]byte, 0, 4800)
		borrowedCap := cap(seeded)
		seededPtr := &seeded[:1][0]
		if !nativeByteChunkStrongPool.put(seeded) {
			_ = tx.releasePooled()
			t.Fatalf("failed to seed %d-byte buffer in nativeByteChunkStrongPool", borrowedCap)
		}

		// Reserve budget via AcquireExternal(0) + Resize so the lease header is
		// already accounted for. Leave strictly less than COWAllocationCharge(borrowedCap)
		// (and < COWAllocationCharge(4096)) while leaving enough for exact planned payload
		// plus commit metadata.
		allowHeadroom := memtable.COWAllocationCharge(uint64(borrowedCap)) - 2048
		if allowHeadroom <= memtable.COWAllocationCharge(uint64(planned))+2560 {
			_ = tx.releasePooled()
			t.Fatalf("test setup invalid: allowHeadroom=%d too small for planned=%d", allowHeadroom, planned)
		}
		budget := tx.core.NativeAllocator().(*memtable.COWBudget)
		filler, err := budget.AcquireExternal(0)
		if err != nil {
			_ = tx.releasePooled()
			t.Fatalf("AcquireExternal(0): %v", err)
		}
		avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
		if avail <= allowHeadroom {
			filler.Close()
			_ = tx.releasePooled()
			t.Fatalf("unexpectedly small budget headroom: avail=%d allowHeadroom=%d", avail, allowHeadroom)
		}
		if err := filler.Resize(avail - allowHeadroom); err != nil {
			filler.Close()
			_ = tx.releasePooled()
			t.Fatalf("filler.Resize(%d): %v", avail-allowHeadroom, err)
		}

		fillerReleased := false
		defer func() {
			if !fillerReleased {
				filler.Close()
			}
		}()

		chargeBefore := tx.charge
		var chargeDuring uint64
		tx.core = &captureIntentCore2443{
			NativeConditionalTxn: tx.core,
			onCommit: func(*backenddb.CommandWALIntent) {
				chargeDuring = tx.charge
				// Release the synthetic budget pressure once WAL buffer admission
				// has completed so CommitNative can install into the COW B-tree.
				fillerReleased = true
				filler.Close()
			},
		}
		if err := tx.Commit(); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("expected fallback commit to succeed under tight budget (avail=%d allowHeadroom=%d planned=%d): %v", avail, allowHeadroom, planned, err)
		}
		if got, max := chargeDuring-chargeBefore, memtable.COWAllocationCharge(uint64(borrowedCap)); got >= max {
			_ = tx.releasePooled()
			t.Fatalf("fallback charge delta=%d, want < %d", got, max)
		}
		if tx.compositeWALPayloadBuf != nil {
			_ = tx.releasePooled()
			t.Fatalf("expected non-pooled fallback to leave compositeWALPayloadBuf==nil, got cap=%d", cap(tx.compositeWALPayloadBuf))
		}
		// Verify the borrowed buffer was returned cleanly to the strong pool.
		gotBack := nativeByteChunkStrongPool.get(borrowedCap, borrowedCap)
		if gotBack == nil || &gotBack[:1][0] != seededPtr {
			_ = tx.releasePooled()
			t.Fatalf("borrowed buffer was not returned to nativeByteChunkStrongPool (gotBack=%v)", gotBack != nil)
		}
		_ = nativeByteChunkStrongPool.put(gotBack[:0])
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("releasePooled: %v", err)
		}
	})

	// 5. When even exact planned capacity exceeds COW budget, Commit returns
	//    ErrCOWCapacity and still returns the borrowed buffer to the strong pool.
	t.Run("exhausted_budget_returns_borrowed_without_leak", func(t *testing.T) {
		tx, err := mgr.nativeJSON.beginPooled("c2443_wal_a", "c2443_wal_b")
		if err != nil {
			t.Fatalf("beginPooled: %v", err)
		}
		tx.compositeWALPayloadBuf = nil
		stagePair(tx, "full")

		drained := nativeByteChunkStrongPool.drain()
		defer func() {
			for _, b := range drained {
				_ = nativeByteChunkStrongPool.put(b[:0])
			}
		}()
		seeded := make([]byte, 0, 4800)
		borrowedCap := cap(seeded)
		seededPtr := &seeded[:1][0]
		if !nativeByteChunkStrongPool.put(seeded) {
			_ = tx.releasePooled()
			t.Fatalf("failed to seed %d-byte buffer in nativeByteChunkStrongPool", borrowedCap)
		}

		budget := tx.core.NativeAllocator().(*memtable.COWBudget)
		filler, err := budget.AcquireExternal(0)
		if err != nil {
			_ = tx.releasePooled()
			t.Fatalf("AcquireExternal(0): %v", err)
		}
		defer filler.Close()
		avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
		if err := filler.Resize(avail); err != nil {
			_ = tx.releasePooled()
			t.Fatalf("filler.Resize(%d): %v", avail, err)
		}

		if err := tx.Commit(); !errors.Is(err, memtable.ErrCOWCapacity) {
			_ = tx.releasePooled()
			t.Fatalf("expected ErrCOWCapacity, got: %v", err)
		}
		gotBack := nativeByteChunkStrongPool.get(borrowedCap, borrowedCap)
		if gotBack == nil || &gotBack[:1][0] != seededPtr {
			_ = tx.releasePooled()
			t.Fatalf("borrowed buffer was leaked on ErrCOWCapacity (gotBack=%v)", gotBack != nil)
		}
		_ = nativeByteChunkStrongPool.put(gotBack[:0])
		if err := tx.releasePooled(); err != nil {
			t.Fatalf("releasePooled: %v", err)
		}
	})
}
