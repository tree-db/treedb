package kv

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/txnhistory"
)

type w10_5_PublicSemanticState struct {
	refs   atomic.Int64
	lease  backenddb.NativeAllocationReceipt
	record rootpublication.SemanticCleanup
	keys   map[string]struct{}
}

func (s *w10_5_PublicSemanticState) Retain() { s.refs.Add(1) }
func (s *w10_5_PublicSemanticState) Release() *rootpublication.SemanticCleanup {
	if s.refs.Add(-1) != 0 {
		return nil
	}
	s.record.Work = s
	return &s.record
}
func (s *w10_5_PublicSemanticState) FinishSemanticCleanup() (rootpublication.SemanticCleanupCompletion, error) {
	lease := s.lease
	s.lease = nil
	s.record.Work = nil
	return rootpublication.SemanticCleanupCompletion{Refund: lease}, nil
}
func (s *w10_5_PublicSemanticState) SparseProjections() []rootpublication.ParticipantProjection {
	return nil
}
func (s *w10_5_PublicSemanticState) PrepareRollover() (backenddb.NativeSemanticState, error) {
	s.Retain()
	return s, nil
}
func (s *w10_5_PublicSemanticState) PrepareBuild(*backenddb.RootPublicationBuildGroup, *backenddb.Snapshot, *backenddb.StableResourceCaptureLease) error {
	return nil
}
func (s *w10_5_PublicSemanticState) PrepareHandoff(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot) (backenddb.NativeSemanticState, error) {
	s.Retain()
	return s, nil
}

type w10_5_PublicCombinablePlan struct {
	alloc       backenddb.NativeSemanticAllocator
	incarnation uint64
	key         []byte
}

var _ backenddb.NativePrimaryBatchCombinable = (*w10_5_PublicCombinablePlan)(nil)

func (p *w10_5_PublicCombinablePlan) CanCombineNativePrimaryBatch() bool { return true }
func (p *w10_5_PublicCombinablePlan) InspectNativePrimaryBatch(latest backenddb.NativeSemanticState, visit func(incarnation uint64, key []byte) bool) bool {
	if latest == nil {
		return false
	}
	return visit(p.incarnation, p.key)
}
func (p *w10_5_PublicCombinablePlan) newState(latest backenddb.NativeSemanticState, added [][]byte) (*w10_5_PublicSemanticState, error) {
	lease, err := p.alloc.AdmitNativeBytes(uint64(unsafe.Sizeof(w10_5_PublicSemanticState{})))
	if err != nil {
		return nil, err
	}
	var keys map[string]struct{}
	if prev, ok := latest.(*w10_5_PublicSemanticState); ok && prev != nil && len(prev.keys) > 0 {
		keys = make(map[string]struct{}, len(prev.keys)+len(added))
		for k := range prev.keys {
			keys[k] = struct{}{}
		}
	} else {
		keys = make(map[string]struct{}, len(added))
	}
	for _, k := range added {
		keys[string(k)] = struct{}{}
	}
	st := &w10_5_PublicSemanticState{lease: lease, keys: keys}
	st.refs.Store(1)
	return st, nil
}
func (p *w10_5_PublicCombinablePlan) PrepareNativePublication(latest backenddb.NativeSemanticState, _ *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	st, err := p.newState(latest, [][]byte{p.key})
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	return backenddb.NativeFinalizedPublication{State: st}, nil
}
func (p *w10_5_PublicCombinablePlan) PrepareCombinedNativePrimaryBatch(latest backenddb.NativeSemanticState, _ *backenddb.Snapshot, plans []backenddb.NativePrimaryBatchCombinable) (backenddb.NativeFinalizedPublication, error) {
	added := make([][]byte, 0, len(plans))
	for _, pl := range plans {
		added = append(added, pl.(*w10_5_PublicCombinablePlan).key)
	}
	st, err := p.newState(latest, added)
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	return backenddb.NativeFinalizedPublication{State: st}, nil
}

var w10_5_RegisterNoopOnce sync.Once

func w10_5_RegisterNoopNativeCommand() {
	w10_5_RegisterNoopOnce.Do(func() {
		defer func() { _ = recover() }()
		backenddb.RegisterCommandWALReplayHandlerWithOptions(
			commitlog.CommandKindCollectionInsertBatchByID,
			func(*backenddb.DB, commitlog.CommandEnvelope) error { return nil },
			backenddb.CommandWALReplayHandlerOptions{
				NativePrepare: func(*backenddb.DB, commitlog.CommandEnvelope, backenddb.NativeSemanticState, *backenddb.Snapshot, *backenddb.StableResourceCaptureLease) (*backenddb.NativePreparedPublication, error) {
					return nil, backenddb.ErrNativeSemanticUnsupported
				},
			},
		)
	})
}

func w10_5_PublicNativeIntent(t *testing.T, backend *backenddb.DB, id string) *backenddb.CommandWALIntent {
	t.Helper()
	payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload("w10_5_pub", []commitlog.CollectionDocument{{
		ID:       []byte(id),
		Document: []byte(fmt.Sprintf(`{"id":%q}`, id)),
	}})
	if err != nil {
		t.Fatal(err)
	}
	intent, err := backend.NewCommandWALIntent(
		commitlog.CommandKindCollectionInsertBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionInsertBatchByIDV1,
		payload,
	)
	if err != nil {
		t.Fatal(err)
	}
	return intent
}

func TestW10_5_PublicNativeCommandWALWaveBarrierSpareDedupAndMixedRawKV(t *testing.T) {
	w10_5_RegisterNoopNativeCommand()
	opts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 64 << 20
	opts.ValueLog.PointerThreshold = 1 << 30
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}()

	backend, err := database.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	// Seed initial semantic root so subsequent waves have latest != nil.
	{
		tx, err := backend.BeginNativeConditionalTxn()
		if err != nil {
			t.Fatal(err)
		}
		plan := &w10_5_PublicCombinablePlan{alloc: tx.NativeAllocator(), incarnation: 1, key: []byte("seed")}
		pub := &backenddb.NativePreparedPublication{
			Basis:         tx.State(),
			StartSequence: tx.LogicalSequence(),
			Reprepare:     plan,
			Effects: []txnhistory.Effect{{
				Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
				Kind:      txnhistory.PointEffect,
				Key:       []byte("seed"),
			}},
		}
		res, err := tx.CommitNative(pub, w10_5_PublicNativeIntent(t, backend, "seed"), true)
		_ = tx.Close()
		if err != nil || !res.LogicalInstalled || !res.WALStable {
			t.Fatalf("seed commit failed: res=%+v err=%v", res, err)
		}
	}

	const (
		nativeWorkers = 24
		nativeIters   = 20
		rawWorkers    = 4
	)
	type rawKVRecord struct {
		k []byte
		v []byte
	}
	var (
		wg           sync.WaitGroup
		auxWG        sync.WaitGroup
		stopAux      atomic.Bool
		rawMu        sync.Mutex
		rawCommitted []rawKVRecord
		errCh        = make(chan error, nativeWorkers+rawWorkers+4)
		doneChan     = make(chan struct{})
	)

	// Concurrent raw-KV Batch.WriteSync sharing the SAME db.cowCombiner queue.
	for r := 0; r < rawWorkers; r++ {
		auxWG.Add(1)
		go func(id int) {
			defer auxWG.Done()
			for i := 0; !stopAux.Load(); i++ {
				bt := database.NewBatch()
				if bt == nil {
					errCh <- ErrClosed
					return
				}
				k := []byte(fmt.Sprintf("raw:%d:%05d", id, i))
				v := []byte(fmt.Sprintf("rv:%d:%05d", id, i))
				if err := bt.Set(k, v); err != nil {
					_ = bt.Close()
					errCh <- err
					return
				}
				err := bt.WriteSync()
				_ = bt.Close()
				if err != nil {
					errCh <- err
					return
				}
				rawMu.Lock()
				rawCommitted = append(rawCommitted, rawKVRecord{k: k, v: v})
				rawMu.Unlock()
			}
		}(r)
	}

	// Concurrent Checkpoint racing opGate.Lock() against native wave opGate.RLock().
	auxWG.Add(1)
	go func() {
		defer auxWG.Done()
		for !stopAux.Load() {
			if err := database.Checkpoint(); err != nil {
				errCh <- err
				return
			}
			time.Sleep(3 * time.Millisecond)
		}
	}()

	for w := 0; w < nativeWorkers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < nativeIters; iter++ {
				key := fmt.Sprintf("nat:%02d:%04d", id, iter)
				var fenceMu sync.Mutex
				var seqBumps atomic.Int64
				tx, err := backend.BeginNativeConditionalTxn()
				if err != nil {
					errCh <- err
					return
				}
				plan := &w10_5_PublicCombinablePlan{
					alloc:       tx.NativeAllocator(),
					incarnation: 1,
					key:         []byte(key),
				}
				pub := &backenddb.NativePreparedPublication{
					Basis:                tx.State(),
					StartSequence:        tx.LogicalSequence(),
					Reprepare:            plan,
					BeforeLogicalInstall: fenceMu.Lock,
					AfterLogicalInstall: func(installed bool) {
						if installed {
							seqBumps.Add(1)
						}
						fenceMu.Unlock()
					},
					LogicalInstallFenceKey:     uintptr(unsafe.Pointer(&fenceMu)),
					AcquireLogicalInstallFence: fenceMu.Lock,
					BumpLogicalInstallSeq: func(installed bool) {
						if installed {
							seqBumps.Add(1)
						}
					},
					ReleaseLogicalInstallFence: fenceMu.Unlock,
					Effects: []txnhistory.Effect{{
						Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
						Kind:      txnhistory.PointEffect,
						Key:       []byte(key),
					}},
				}
				res, err := tx.CommitNative(pub, w10_5_PublicNativeIntent(t, backend, key), true)
				_ = tx.Close()
				if err != nil {
					if err == memtable.ErrCOWCapacity {
						continue
					}
					errCh <- fmt.Errorf("worker %d iter %d commit failed: %w", id, iter, err)
					return
				}
				if !res.LogicalInstalled || !res.Assigned || !res.WALCompleted || !res.WALStable {
					errCh <- fmt.Errorf("worker %d iter %d incomplete receipt: %+v", id, iter, res)
					return
				}
				if gotBumps := seqBumps.Load(); gotBumps != 1 {
					errCh <- fmt.Errorf("worker %d iter %d seqBumps=%d, want 1", id, iter, gotBumps)
					return
				}
			}
		}(w)
	}

	go func() {
		wg.Wait()
		stopAux.Store(true)
		auxWG.Wait()
		close(doneChan)
	}()

	select {
	case <-doneChan:
	case <-time.After(30 * time.Second):
		t.Fatal("deadlock detected in public native wave + raw-KV WriteSync + Checkpoint")
	}
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	stats := database.Stats()
	groups := kvStatU64(stats, "treedb.cache.cow.native_combiner_groups")
	coalesced := kvStatU64(stats, "treedb.cache.cow.native_combiner_coalesced_commits")
	t.Logf("public durable native wave stats: groups=%d coalesced=%d fallbacks=%s rawCommitted=%d",
		groups, coalesced, stats["treedb.cache.cow.native_combiner_fallbacks"], len(rawCommitted))
	if groups == 0 || coalesced < 2 {
		t.Fatalf("expected native flat combiner activation: groups=%d coalesced=%d", groups, coalesced)
	}

	// Verify EVERY succeeded raw write survived alongside native waves.
	if len(rawCommitted) == 0 {
		t.Fatal("expected at least 1 concurrent raw-KV WriteSync commit")
	}
	for _, rec := range rawCommitted {
		got, err := database.Get(rec.k)
		if err != nil || !bytes.Equal(got, rec.v) {
			t.Fatalf("%s got=%q err=%v want=%q", rec.k, got, err, rec.v)
		}
	}
}

func TestW10_5_RegisterNativeCommandWALWaveDuplicateAndTerminalErr(t *testing.T) {
	opts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close() }()

	// 1) Duplicate *nativePublicCommandWALCompletion pointer must be rejected.
	c1, err := database.PrepareNativeCommandWAL(64, false)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.ReleaseNativeCommandWAL()
	waveComp := c1.(backenddb.NativeCommandWALWaveCompletion)
	appendCalled := false
	members := []backenddb.NativeCommandWALWaveMember{
		{Completion: c1, AppendFrame: func(bool) (uint64, error) { appendCalled = true; return 1, nil }},
		{Completion: c1, AppendFrame: func(bool) (uint64, error) { appendCalled = true; return 2, nil }},
	}
	if assigned, unlock, err := waveComp.RegisterNativeCommandWALWave(members); err == nil || assigned != 0 || unlock != nil || appendCalled {
		t.Fatalf("duplicate completion expected error without append: assigned=%d unlock=%v err=%v appendCalled=%v", assigned, unlock != nil, err, appendCalled)
	}

	// 2) All-relaxed wave must fail closed BEFORE AppendFrame when group.terminalErr != nil.
	c2, err := database.PrepareNativeCommandWAL(64, false)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.ReleaseNativeCommandWAL()
	wantTerm := ErrRecoveryRequired
	database.commandWALGroupCommit.mu.Lock()
	database.commandWALGroupCommit.setTerminalErrLocked(wantTerm)
	database.commandWALGroupCommit.mu.Unlock()
	members2 := []backenddb.NativeCommandWALWaveMember{
		{Completion: c1, AppendFrame: func(bool) (uint64, error) { appendCalled = true; return 1, nil }},
		{Completion: c2, AppendFrame: func(bool) (uint64, error) { appendCalled = true; return 2, nil }},
	}
	assigned, unlock, err := waveComp.RegisterNativeCommandWALWave(members2)
	if unlock != nil {
		unlock()
	}
	if err != wantTerm || assigned != 0 || appendCalled {
		t.Fatalf("all-relaxed wave with terminalErr: assigned=%d err=%v appendCalled=%v want=%v", assigned, err, appendCalled, wantTerm)
	}
}

func TestW10_5_PublicRelaxedSharedCombinerRawAndNativeHandoff(t *testing.T) {
	w10_5_RegisterNoopNativeCommand()
	opts := OptionsFor(ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 64 << 20
	opts.ValueLog.PointerThreshold = 1 << 30
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}()

	backend, err := database.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	// Seed initial semantic root so subsequent waves have latest != nil.
	{
		tx, err := backend.BeginNativeConditionalTxn()
		if err != nil {
			t.Fatal(err)
		}
		plan := &w10_5_PublicCombinablePlan{alloc: tx.NativeAllocator(), incarnation: 1, key: []byte("seed")}
		pub := &backenddb.NativePreparedPublication{
			Basis:         tx.State(),
			StartSequence: tx.LogicalSequence(),
			Reprepare:     plan,
			Effects: []txnhistory.Effect{{
				Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
				Kind:      txnhistory.PointEffect,
				Key:       []byte("seed"),
			}},
		}
		res, err := tx.CommitNative(pub, w10_5_PublicNativeIntent(t, backend, "seed"), false)
		_ = tx.Close()
		if err != nil || !res.LogicalInstalled || !res.Assigned {
			t.Fatalf("seed commit failed: res=%+v err=%v", res, err)
		}
	}

	const (
		nativeWorkers = 16
		nativeIters   = 25
		rawWorkers    = 16
		rawIters      = 25
		maxAttempts   = 8
	)
	type rawKVRecord struct {
		k []byte
		v []byte
	}
	var (
		rawCommitted    []rawKVRecord
		nativeCommitted []string
		rawGroups       uint64
		nativeGroups    uint64
		attempts        int
	)

	// Concurrent raw-KV Batch.Write (eligible for raw COW flat combiner) sharing
	// the SAME db.cowCombiner queue with relaxed native waves. Use a ready/start
	// barrier (and bounded retries under GOMAXPROCS=2 scheduling jitter) so raw
	// and native workers actually contend on the shared combiner queue.
	for attempt := 0; attempt < maxAttempts; attempt++ {
		attempts = attempt + 1
		var (
			ready    sync.WaitGroup
			wg       sync.WaitGroup
			rawMu    sync.Mutex
			natMu    sync.Mutex
			start    = make(chan struct{})
			errCh    = make(chan error, nativeWorkers+rawWorkers+4)
			doneChan = make(chan struct{})
		)
		ready.Add(rawWorkers + nativeWorkers)

		for r := 0; r < rawWorkers; r++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				ready.Done()
				<-start
				for i := 0; i < rawIters; i++ {
					bt := database.NewBatch()
					if bt == nil {
						errCh <- ErrClosed
						return
					}
					k := []byte(fmt.Sprintf("relaxed-raw:%02d:%02d:%04d", attempt, id, i))
					v := []byte(fmt.Sprintf("rv:%02d:%02d:%04d", attempt, id, i))
					if err := bt.Set(k, v); err != nil {
						_ = bt.Close()
						errCh <- err
						return
					}
					err := bt.Write()
					_ = bt.Close()
					if err != nil {
						errCh <- err
						return
					}
					rawMu.Lock()
					rawCommitted = append(rawCommitted, rawKVRecord{k: k, v: v})
					rawMu.Unlock()
				}
			}(r)
		}

		for w := 0; w < nativeWorkers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				ready.Done()
				<-start
				for iter := 0; iter < nativeIters; iter++ {
					key := fmt.Sprintf("relaxed-nat:%02d:%02d:%04d", attempt, id, iter)
					var fenceMu sync.Mutex
					var seqBumps atomic.Int64
					tx, err := backend.BeginNativeConditionalTxn()
					if err != nil {
						errCh <- err
						return
					}
					plan := &w10_5_PublicCombinablePlan{
						alloc:       tx.NativeAllocator(),
						incarnation: 1,
						key:         []byte(key),
					}
					pub := &backenddb.NativePreparedPublication{
						Basis:                tx.State(),
						StartSequence:        tx.LogicalSequence(),
						Reprepare:            plan,
						BeforeLogicalInstall: fenceMu.Lock,
						AfterLogicalInstall: func(installed bool) {
							if installed {
								seqBumps.Add(1)
							}
							fenceMu.Unlock()
						},
						LogicalInstallFenceKey:     uintptr(unsafe.Pointer(&fenceMu)),
						AcquireLogicalInstallFence: fenceMu.Lock,
						BumpLogicalInstallSeq: func(installed bool) {
							if installed {
								seqBumps.Add(1)
							}
						},
						ReleaseLogicalInstallFence: fenceMu.Unlock,
						Effects: []txnhistory.Effect{{
							Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
							Kind:      txnhistory.PointEffect,
							Key:       []byte(key),
						}},
					}
					res, err := tx.CommitNative(pub, w10_5_PublicNativeIntent(t, backend, key), false)
					_ = tx.Close()
					if err != nil {
						if err == memtable.ErrCOWCapacity {
							continue
						}
						errCh <- fmt.Errorf("attempt %d native worker %d iter %d failed: %w", attempt, id, iter, err)
						return
					}
					if !res.LogicalInstalled || !res.Assigned || !res.WALCompleted {
						errCh <- fmt.Errorf("attempt %d native worker %d iter %d incomplete receipt: %+v", attempt, id, iter, res)
						return
					}
					if got := seqBumps.Load(); got != 1 {
						errCh <- fmt.Errorf("attempt %d native worker %d iter %d seqBumps=%d, want 1", attempt, id, iter, got)
						return
					}
					natMu.Lock()
					nativeCommitted = append(nativeCommitted, key)
					natMu.Unlock()
				}
			}(w)
		}

		ready.Wait()
		close(start)
		go func() {
			wg.Wait()
			close(doneChan)
		}()

		select {
		case <-doneChan:
		case <-time.After(30 * time.Second):
			t.Fatal("deadlock detected in relaxed shared combiner raw-KV Write + native handoff")
		}
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		stats := database.Stats()
		rawGroups = kvStatU64(stats, "treedb.cache.cow.combiner_groups")
		nativeGroups = kvStatU64(stats, "treedb.cache.cow.native_combiner_groups")
		if rawGroups > 0 && nativeGroups > 0 {
			break
		}
	}

	t.Logf("relaxed shared combiner handoff stats: attempts=%d rawGroups=%d nativeGroups=%d rawCommitted=%d nativeCommitted=%d",
		attempts, rawGroups, nativeGroups, len(rawCommitted), len(nativeCommitted))
	if rawGroups == 0 {
		t.Fatalf("expected raw COW flat combiner activation (combiner_groups > 0), got %d", rawGroups)
	}
	if nativeGroups == 0 {
		t.Fatalf("expected native COW flat combiner activation (native_combiner_groups > 0), got %d", nativeGroups)
	}

	// Verify 100% of raw-KV keys survived.
	wantRaw := attempts * rawWorkers * rawIters
	if len(rawCommitted) != wantRaw {
		t.Fatalf("rawCommitted=%d, want %d", len(rawCommitted), wantRaw)
	}
	for _, rec := range rawCommitted {
		got, err := database.Get(rec.k)
		if err != nil || !bytes.Equal(got, rec.v) {
			t.Fatalf("raw %s got=%q err=%v want=%q", rec.k, got, err, rec.v)
		}
	}

	// Verify 100% of native keys accumulated into the live installed semantic state.
	if len(nativeCommitted) == 0 {
		t.Fatal("expected committed native keys > 0")
	}
	vtx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer vtx.Close()
	liveState, ok := vtx.State().(*w10_5_PublicSemanticState)
	if !ok || liveState == nil {
		t.Fatalf("expected *w10_5_PublicSemanticState, got %T", vtx.State())
	}
	for _, k := range nativeCommitted {
		if _, present := liveState.keys[k]; !present {
			t.Fatalf("missing committed native key %q in live semantic root state", k)
		}
	}
}
