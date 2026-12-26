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
func (p *w10_5_PublicCombinablePlan) newState() (*w10_5_PublicSemanticState, error) {
	lease, err := p.alloc.AdmitNativeBytes(uint64(unsafe.Sizeof(w10_5_PublicSemanticState{})))
	if err != nil {
		return nil, err
	}
	st := &w10_5_PublicSemanticState{lease: lease}
	st.refs.Store(1)
	return st, nil
}
func (p *w10_5_PublicCombinablePlan) PrepareNativePublication(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	st, err := p.newState()
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	return backenddb.NativeFinalizedPublication{State: st}, nil
}
func (p *w10_5_PublicCombinablePlan) PrepareCombinedNativePrimaryBatch(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot, _ []backenddb.NativePrimaryBatchCombinable) (backenddb.NativeFinalizedPublication, error) {
	st, err := p.newState()
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	return backenddb.NativeFinalizedPublication{State: st}, nil
}
func (p *w10_5_PublicCombinablePlan) AdoptCombinedNativePrimaryBatch(_ backenddb.NativeSemanticState, _ []backenddb.NativePrimaryBatchCombinable) {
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
	var (
		wg       sync.WaitGroup
		auxWG    sync.WaitGroup
		stopAux  atomic.Bool
		errCh    = make(chan error, nativeWorkers+rawWorkers+4)
		doneChan = make(chan struct{})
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
					Basis:                      tx.State(),
					StartSequence:              tx.LogicalSequence(),
					Reprepare:                  plan,
					BeforeLogicalInstall:       fenceMu.Lock,
					AfterLogicalInstall:        func(bool) { fenceMu.Unlock() },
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
	t.Logf("public durable native wave stats: groups=%d coalesced=%d fallbacks=%s",
		groups, coalesced, stats["treedb.cache.cow.native_combiner_fallbacks"])
	if groups == 0 || coalesced < 2 {
		t.Fatalf("expected native flat combiner activation: groups=%d coalesced=%d", groups, coalesced)
	}

	// Verify raw writes survived alongside native waves.
	got, err := database.Get([]byte("raw:0:00000"))
	if err != nil || !bytes.Equal(got, []byte("rv:0:00000")) {
		t.Fatalf("raw:0:00000 got=%q err=%v", got, err)
	}
}
