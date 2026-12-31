package caching

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/txnhistory"
)

type w31KeySpec struct {
	inc       uint64
	key       []byte
	stagedDoc []byte
	liveDoc   []byte
	delta     int64
	minBal    int64
	hasMinBal bool
	rebasable bool
	// aliasDstInPlace instructs LookupPrimaryDoc to copy liveDoc into dst and
	// RebaseWavePoint to overwrite and return workingDoc in place, exercising
	// the pre-pass defensive bytes.Clone check.
	aliasDstInPlace bool
}

type w31PrePassPlan struct {
	keys         []w31KeySpec
	hasRebase    bool
	rebasableEff map[int]bool
	rebasableDep map[int]bool

	inspectCalls atomic.Int64
	lookupCalls  atomic.Int64
	rebaseCalls  atomic.Int64
	prepareCalls atomic.Int64

	onInspect func()
	onCombine func(plans []backenddb.NativePrimaryBatchCombinable, finalDoc func(uint64, []byte) ([]byte, bool))
}

func w31EncodeBal(v int64) []byte {
	return []byte(strconv.FormatInt(v, 10))
}

func w31DecodeBal(b []byte) (int64, error) {
	return strconv.ParseInt(string(b), 10, 64)
}

func (p *w31PrePassPlan) PrepareNativePublication(backenddb.NativeSemanticState, *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	return backenddb.NativeFinalizedPublication{}, errors.New("w31 stub standalone")
}

func (p *w31PrePassPlan) CanCombineNativePrimaryBatch() bool { return true }

func (p *w31PrePassPlan) InspectNativePrimaryBatch(_ backenddb.NativeSemanticState, visit func(uint64, []byte) bool) bool {
	p.inspectCalls.Add(1)
	if p.onInspect != nil {
		p.onInspect()
	}
	for i := range p.keys {
		if !visit(p.keys[i].inc, p.keys[i].key) {
			return false
		}
	}
	return true
}

func (p *w31PrePassPlan) PrepareCombinedNativePrimaryBatch(
	_ backenddb.NativeSemanticState,
	_ *backenddb.Snapshot,
	plans []backenddb.NativePrimaryBatchCombinable,
) (backenddb.NativeFinalizedPublication, error) {
	p.prepareCalls.Add(1)
	if p.onCombine != nil {
		p.onCombine(plans, nil)
	}
	return backenddb.NativeFinalizedPublication{}, errors.New("w31 stub stop after step A")
}

func (p *w31PrePassPlan) HasRebasablePoints() bool { return p.hasRebase }

func (p *w31PrePassPlan) IsRebasableEffect(i int) bool {
	return p.rebasableEff != nil && p.rebasableEff[i]
}

func (p *w31PrePassPlan) IsRebasableDependency(i int) bool {
	return p.rebasableDep != nil && p.rebasableDep[i]
}

func (p *w31PrePassPlan) InspectNativePointRebase(_ backenddb.NativeSemanticState, visit func(uint64, []byte, []byte, bool) bool) bool {
	p.inspectCalls.Add(1)
	if p.onInspect != nil {
		p.onInspect()
	}
	for i := range p.keys {
		k := &p.keys[i]
		if !visit(k.inc, k.key, k.stagedDoc, k.rebasable) {
			return false
		}
	}
	return true
}

func (p *w31PrePassPlan) LookupPrimaryDoc(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot, _ uint64, key, dst []byte) ([]byte, bool, error) {
	p.lookupCalls.Add(1)
	for i := range p.keys {
		k := &p.keys[i]
		if bytes.Equal(k.key, key) {
			return append(dst[:0], k.liveDoc...), true, nil
		}
	}
	return nil, false, nil
}

func (p *w31PrePassPlan) RebaseWavePoint(_ uint64, key, workingDoc []byte) ([]byte, bool, error) {
	p.rebaseCalls.Add(1)
	for i := range p.keys {
		k := &p.keys[i]
		if !bytes.Equal(k.key, key) {
			continue
		}
		bal, err := w31DecodeBal(workingDoc)
		if err != nil {
			return nil, false, err
		}
		next := bal + k.delta
		if k.hasMinBal && bal < k.minBal {
			return nil, false, fmt.Errorf("guard failed: balance=%d < min=%d", bal, k.minBal)
		}
		enc := w31EncodeBal(next)
		if k.aliasDstInPlace {
			// Overwrite caller's workingDoc backing array directly to catch
			// missing defensive clones when pm.lookupBuf is reused across keys.
			out := append(workingDoc[:0], enc...)
			return out, true, nil
		}
		return enc, true, nil
	}
	return nil, false, errors.New("w31 key not found")
}

func (p *w31PrePassPlan) StageWaveRebasedIntent(*backenddb.CommandWALIntent, []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
	return backenddb.CommandWALPayloadBackup{}, false, nil
}

func (p *w31PrePassPlan) PrepareCombinedNativePrimaryRebaseBatch(
	_ backenddb.NativeSemanticState,
	_ *backenddb.Snapshot,
	plans []backenddb.NativePrimaryBatchCombinable,
	finalDoc func(uint64, []byte) ([]byte, bool),
	_ func(int, int, func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	p.prepareCalls.Add(1)
	if p.onCombine != nil {
		p.onCombine(plans, finalDoc)
	}
	return backenddb.NativeFinalizedPublication{}, errors.New("w31 stub stop after step A")
}

func w31MakeReq(
	tb testing.TB,
	db *DB,
	owner *transactionowner.Owner,
	startSeq uint64,
	deps []txnhistory.Dependency,
	effs []txnhistory.Effect,
	plan *w31PrePassPlan,
	intent *backenddb.CommandWALIntent,
) *cowCombinerReq {
	tb.Helper()
	b := db.NewBatch()
	tb.Cleanup(func() { _ = b.Close() })
	if err := b.AuthorizeCOWAppend(owner); err != nil {
		tb.Fatal(err)
	}
	b.cowState.native = &cowNativeOwner{
		plan: &backenddb.NativePreparedPublication{
			StartSequence: startSeq,
			Dependencies:  deps,
			Effects:       effs,
			Reprepare:     plan,
		},
	}
	return &cowCombinerReq{
		isNative:  true,
		b:         b,
		nativeReq: &cowNativeCommandWALRequest{intent: intent},
		done:      make(chan struct{}, 1),
	}
}

func w31RunGroup(t *testing.T, db *DB, curVisibleSeq uint64, group []*cowCombinerReq) {
	t.Helper()
	c := db.cow
	c.writerMu.Lock()
	c.cut.logicalSeq = curVisibleSeq
	oldSem := c.cut.semanticRootSet
	c.cut.semanticRootSet = newTestSemanticState(nil)
	defer func() {
		c.writerMu.Lock()
		c.cut.semanticRootSet = oldSem
		c.writerMu.Unlock()
	}()
	db.executeNativeCOWFlatCombinerGroup(group)
}

func TestNativeWavePrePass_DisjointAndSameKeyCollision(t *testing.T) {
	const (
		inc        = uint64(7)
		numMembers = 4
		disjointN  = 12 // 4 * (13 deps + 13 effs) = 104 >= 64 pre-pass threshold
		hotInit    = int64(10)
	)
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	hotKey := []byte("k1")

	db, backend, owner, cleanup := w30OpenWaveFixture(t)
	defer cleanup()
	c := db.cow

	// Seq 2 modifies hotKey and every even-indexed disjoint key of every member
	// so the pre-pass exercises both keyUnchanged=false (LookupPrimaryDoc +
	// RebaseWavePoint with in-place buffer aliasing) and keyUnchanged=true
	// (stagedDoc fast path).
	var seq2Effects []txnhistory.Effect
	seq2Effects = append(seq2Effects, txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey})
	for m := 0; m < numMembers; m++ {
		for d := 0; d < disjointN; d += 2 {
			dk := []byte(fmt.Sprintf("m%d-d%02d", m, d))
			seq2Effects = append(seq2Effects, txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: dk})
		}
	}
	testAppendJournalEffects(t, c.journal, 2, seq2Effects)

	var (
		entered     atomic.Int64
		inFlight    atomic.Int64
		maxInFlight atomic.Int64
		allArrived  = make(chan struct{})
		arrivedOnce sync.Once
	)
	onInspect := func() {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if runtime.GOMAXPROCS(0) >= 2 {
			if entered.Add(1) == 2 {
				arrivedOnce.Do(func() { close(allArrived) })
			}
			select {
			case <-allArrived:
			case <-time.After(2 * time.Second):
			}
		}
	}

	var (
		gotPlans int
		gotDocs  = make(map[string]string)
	)
	wantDocs := make(map[string]string)
	wantHot := hotInit

	reqs := make([]*cowCombinerReq, numMembers)
	plans := make([]*w31PrePassPlan, numMembers)
	for m := 0; m < numMembers; m++ {
		delta := int64((m + 1) * 100)
		wantHot += delta
		keys := make([]w31KeySpec, 0, 1+disjointN)
		deps := make([]txnhistory.Dependency, 0, 1+disjointN)
		effs := make([]txnhistory.Effect, 0, 1+disjointN)
		rebEff := make(map[int]bool, 1+disjointN)
		rebDep := make(map[int]bool, 1+disjointN)

		// Hot shared key k1.
		keys = append(keys, w31KeySpec{
			inc:             inc,
			key:             hotKey,
			stagedDoc:       w31EncodeBal(delta),
			liveDoc:         w31EncodeBal(hotInit),
			delta:           delta,
			rebasable:       true,
			aliasDstInPlace: true,
		})
		hotEff := txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey}
		deps = append(deps, hotEff)
		effs = append(effs, hotEff)
		rebEff[0] = true
		rebDep[0] = true

		// Disjoint keys (even changed in seq 2, odd unchanged).
		for d := 0; d < disjointN; d++ {
			dk := []byte(fmt.Sprintf("m%d-d%02d", m, d))
			dDelta := int64(m*1000 + d + 1)
			liveBase := int64(50000 + m*100 + d)
			staged := w31EncodeBal(dDelta)
			keys = append(keys, w31KeySpec{
				inc:             inc,
				key:             dk,
				stagedDoc:       staged,
				liveDoc:         w31EncodeBal(liveBase),
				delta:           dDelta,
				rebasable:       true,
				aliasDstInPlace: true,
			})
			eff := txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: dk}
			idx := len(effs)
			deps = append(deps, eff)
			effs = append(effs, eff)
			rebEff[idx] = true
			rebDep[idx] = true
			if d%2 == 0 {
				wantDocs[string(dk)] = string(w31EncodeBal(liveBase + dDelta))
			} else {
				wantDocs[string(dk)] = string(staged)
			}
		}

		p := &w31PrePassPlan{
			keys:         keys,
			hasRebase:    true,
			rebasableEff: rebEff,
			rebasableDep: rebDep,
			onInspect:    onInspect,
		}
		if m == 0 {
			p.onCombine = func(accepted []backenddb.NativePrimaryBatchCombinable, finalDoc func(uint64, []byte) ([]byte, bool)) {
				gotPlans = len(accepted)
				if finalDoc == nil {
					return
				}
				if doc, ok := finalDoc(inc, hotKey); ok {
					gotDocs[string(hotKey)] = string(doc)
				}
				for k := range wantDocs {
					if doc, ok := finalDoc(inc, []byte(k)); ok {
						gotDocs[k] = string(doc)
					}
				}
			}
		}
		plans[m] = p
		reqs[m] = w31MakeReq(t, db, owner, 1, deps, effs, p, w30NewTrustedIntent(t, backend, 64))
	}
	wantDocs[string(hotKey)] = string(w31EncodeBal(wantHot))

	w31RunGroup(t, db, 2, reqs)

	if gotPlans != numMembers {
		t.Fatalf("expected all %d members accepted into Step B, got %d", numMembers, gotPlans)
	}
	if runtime.GOMAXPROCS(0) >= 2 && maxInFlight.Load() < 2 {
		t.Fatalf("expected Step A pre-pass to run concurrently (maxInFlight>=2), got %d", maxInFlight.Load())
	}
	for k, want := range wantDocs {
		got, ok := gotDocs[k]
		if !ok || got != want {
			t.Fatalf("key %q final doc mismatch: got (%q, ok=%v), want %q", k, got, ok, want)
		}
	}
	// Verify every member's changed keys were looked up and member 1..3 also
	// executed sequential inWorking rebase for hotKey.
	for m, p := range plans {
		if p.inspectCalls.Load() != 1 {
			t.Fatalf("member %d expected 1 inspect call, got %d", m, p.inspectCalls.Load())
		}
		// 1 hotKey + 6 even disjoint keys = 7 lookups.
		if got := p.lookupCalls.Load(); got != 7 {
			t.Fatalf("member %d expected 7 LookupPrimaryDoc calls, got %d", m, got)
		}
		wantRebase := int64(7)
		if m > 0 {
			wantRebase = 8 // 7 pre-pass + 1 leader inWorking hotKey rebase
		}
		if got := p.rebaseCalls.Load(); got != wantRebase {
			t.Fatalf("member %d expected %d RebaseWavePoint calls, got %d", m, wantRebase, got)
		}
	}
}

func TestNativeWavePrePass_StaleLiveFailSucceedsAfterEarlierWaveMember(t *testing.T) {
	const (
		inc       = uint64(7)
		disjointN = 18 // 2 * (19 deps + 19 effs) = 76 >= 64
	)
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	hotKey := []byte("acct-1")

	makeMember := func(t *testing.T, db *DB, backend *backenddb.DB, owner *transactionowner.Owner, tag string, delta int64, minBal int64, hasMin bool) (*cowCombinerReq, *w31PrePassPlan) {
		keys := make([]w31KeySpec, 0, 1+disjointN)
		deps := make([]txnhistory.Dependency, 0, 1+disjointN)
		effs := make([]txnhistory.Effect, 0, 1+disjointN)
		rebEff := make(map[int]bool, 1+disjointN)
		rebDep := make(map[int]bool, 1+disjointN)

		keys = append(keys, w31KeySpec{
			inc:       inc,
			key:       hotKey,
			stagedDoc: w31EncodeBal(delta),
			liveDoc:   w31EncodeBal(0),
			delta:     delta,
			minBal:    minBal,
			hasMinBal: hasMin,
			rebasable: true,
		})
		hotEff := txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey}
		deps = append(deps, hotEff)
		effs = append(effs, hotEff)
		rebEff[0] = true
		rebDep[0] = true

		for d := 0; d < disjointN; d++ {
			dk := []byte(fmt.Sprintf("%s-d%02d", tag, d))
			keys = append(keys, w31KeySpec{
				inc:       inc,
				key:       dk,
				stagedDoc: w31EncodeBal(1),
				liveDoc:   w31EncodeBal(1),
				delta:     1,
				rebasable: true,
			})
			eff := txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: dk}
			idx := len(effs)
			deps = append(deps, eff)
			effs = append(effs, eff)
			rebEff[idx] = true
			rebDep[idx] = true
		}
		p := &w31PrePassPlan{
			keys:         keys,
			hasRebase:    true,
			rebasableEff: rebEff,
			rebasableDep: rebDep,
		}
		req := w31MakeReq(t, db, owner, 1, deps, effs, p, w30NewTrustedIntent(t, backend, 64))
		return req, p
	}

	t.Run("succeeds_after_earlier_member_raises_balance", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		testAppendJournalEffects(t, db.cow.journal, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey},
		})

		r0, p0 := makeMember(t, db, backend, owner, "m0", +100, 0, false)
		r1, p1 := makeMember(t, db, backend, owner, "m1", -50, 50, true)

		var (
			gotPlans int
			gotHot   string
		)
		p0.onCombine = func(accepted []backenddb.NativePrimaryBatchCombinable, finalDoc func(uint64, []byte) ([]byte, bool)) {
			gotPlans = len(accepted)
			if finalDoc != nil {
				if doc, ok := finalDoc(inc, hotKey); ok {
					gotHot = string(doc)
				}
			}
		}

		w31RunGroup(t, db, 2, []*cowCombinerReq{r0, r1})

		if gotPlans != 2 {
			t.Fatalf("expected both members accepted despite stale worker failure on m1, got %d", gotPlans)
		}
		if gotHot != "50" {
			t.Fatalf("expected final hot balance 50 (0+100-50), got %q", gotHot)
		}
		if p0.rebaseCalls.Load() != 1 || p1.rebaseCalls.Load() != 2 {
			t.Fatalf("expected rebaseCalls [1,2] (m1 stale worker + leader inWorking), got [%d,%d]",
				p0.rebaseCalls.Load(), p1.rebaseCalls.Load())
		}
	})

	t.Run("rejects_when_no_earlier_member_updates_key", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		testAppendJournalEffects(t, db.cow.journal, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey},
		})

		r0, _ := makeMember(t, db, backend, owner, "ok", +10, 0, false)
		// Touch a different key so r0 doesn't update hotKey; swap r1 first so
		// r1 runs with !inWorking and must reject on precomputedOK == false.
		r1, p1 := makeMember(t, db, backend, owner, "fail", -50, 50, true)
		var gotPlans int
		p1.onCombine = func(accepted []backenddb.NativePrimaryBatchCombinable, _ func(uint64, []byte) ([]byte, bool)) {
			gotPlans = len(accepted)
		}
		w31RunGroup(t, db, 2, []*cowCombinerReq{r1, r0})
		if gotPlans != 0 {
			t.Fatalf("expected wave rejected (only 1 valid member), got %d", gotPlans)
		}
		if !r1.fallbackStandalone || !r0.fallbackStandalone {
			t.Fatalf("expected both members marked fallbackStandalone")
		}
		if p1.rebaseCalls.Load() != 1 {
			t.Fatalf("expected m1 to fail precomputedOK without leader retry, got rebaseCalls=%d", p1.rebaseCalls.Load())
		}
	})
}

func TestNativeWavePrePass_NonRebaseLargeDepCountNoDeadlock(t *testing.T) {
	const (
		inc  = uint64(9)
		deps = cowNativeWaveDepParallelMinCount // 512 >= threshold
	)
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	db, _, owner, cleanup := w30OpenWaveFixture(t)
	defer cleanup()

	// Advance journal to seq 2 on an unrelated key so both non-rebase members
	// take the serial DependenciesChanged path inside the worker closure (and
	// would self-deadlock on cowWaveWorkerPool.runMu if they nested runWave).
	testAppendJournalEffects(t, db.cow.journal, 2, []txnhistory.Effect{
		{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: []byte("unrelated")},
	})

	makeNonRebase := func(tag string) (*cowCombinerReq, *w31PrePassPlan) {
		depList := make([]txnhistory.Dependency, deps)
		for i := 0; i < deps; i++ {
			depList[i] = txnhistory.Dependency{
				Namespace: primaryNS,
				Kind:      txnhistory.PointEffect,
				Key:       []byte(fmt.Sprintf("%s-dep-%04d", tag, i)),
			}
		}
		ek := []byte(tag + "-eff")
		effList := []txnhistory.Effect{{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: ek}}
		p := &w31PrePassPlan{
			keys: []w31KeySpec{{inc: inc, key: ek, stagedDoc: []byte("1")}},
		}
		return w31MakeReq(t, db, owner, 1, depList, effList, p, nil), p
	}

	r0, p0 := makeNonRebase("nr0")
	r1, p1 := makeNonRebase("nr1")
	var gotPlans int
	p0.onCombine = func(accepted []backenddb.NativePrimaryBatchCombinable, _ func(uint64, []byte) ([]byte, bool)) {
		gotPlans = len(accepted)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		w31RunGroup(t, db, 2, []*cowCombinerReq{r0, r1})
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock detected in Step A pre-pass for non-rebase members with large dependency count")
	}

	if gotPlans != 2 {
		t.Fatalf("expected both non-rebase members accepted into Step B, got %d (p0=%d p1=%d)",
			gotPlans, p0.prepareCalls.Load(), p1.prepareCalls.Load())
	}
}

func TestNativeWavePrePass_JournalConflictFallsBackCleanly(t *testing.T) {
	const (
		inc        = uint64(7)
		numMembers = 4
		effPerMem  = 16 // 4 * (16+16) = 128 >= 64
	)
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	conflictKey := []byte("non-rebasable-conflict")

	db, backend, owner, cleanup := w30OpenWaveFixture(t)
	defer cleanup()
	testAppendJournalEffects(t, db.cow.journal, 2, []txnhistory.Effect{
		{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: conflictKey},
	})

	reqs := make([]*cowCombinerReq, numMembers)
	plans := make([]*w31PrePassPlan, numMembers)
	for m := 0; m < numMembers; m++ {
		keys := make([]w31KeySpec, 0, effPerMem)
		deps := make([]txnhistory.Dependency, 0, effPerMem+1)
		effs := make([]txnhistory.Effect, 0, effPerMem)
		rebEff := make(map[int]bool, effPerMem)
		rebDep := make(map[int]bool, effPerMem+1)

		for d := 0; d < effPerMem; d++ {
			dk := []byte(fmt.Sprintf("jc-m%d-d%02d", m, d))
			keys = append(keys, w31KeySpec{
				inc:       inc,
				key:       dk,
				stagedDoc: w31EncodeBal(int64(d + 1)),
				liveDoc:   w31EncodeBal(int64(d + 1)),
				delta:     1,
				rebasable: true,
			})
			eff := txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: dk}
			deps = append(deps, eff)
			effs = append(effs, eff)
			rebEff[d] = true
			rebDep[d] = true
		}
		if m == 1 {
			// Append a non-rebasable dependency modified in seq 2.
			deps = append(deps, txnhistory.Dependency{
				Namespace: primaryNS,
				Kind:      txnhistory.PointEffect,
				Key:       conflictKey,
			})
		}
		p := &w31PrePassPlan{
			keys:         keys,
			hasRebase:    true,
			rebasableEff: rebEff,
			rebasableDep: rebDep,
		}
		plans[m] = p
		reqs[m] = w31MakeReq(t, db, owner, 1, deps, effs, p, w30NewTrustedIntent(t, backend, 64))
	}

	var gotPlans int
	plans[0].onCombine = func(accepted []backenddb.NativePrimaryBatchCombinable, _ func(uint64, []byte) ([]byte, bool)) {
		gotPlans = len(accepted)
	}
	w31RunGroup(t, db, 2, reqs)

	if gotPlans != numMembers-1 {
		t.Fatalf("expected %d clean siblings combined, got %d", numMembers-1, gotPlans)
	}
	if !reqs[1].fallbackStandalone {
		t.Fatalf("expected conflicting member 1 marked fallbackStandalone")
	}
	if plans[1].inspectCalls.Load() != 0 {
		t.Fatalf("expected conflicting member 1 to abort before InspectNativePointRebase, got %d calls", plans[1].inspectCalls.Load())
	}
	if got := db.cowCombiner.nativeFallbacks.Load(); got != uint64(numMembers) {
		// 1 skipped in Step A + 3 falling back after stub Step B error = 4.
		t.Fatalf("expected nativeFallbacks=%d, got %d", numMembers, got)
	}
}

func TestNativeWavePrePass_ScratchResetNoRetention(t *testing.T) {
	newTestScratch := func() *nativeWaveScratch {
		s := &nativeWaveScratch{
			pointFlags:   make(map[nativeWavePointKey]uint8, 16),
			primaryState: make(map[nativeWavePrimaryKey]nativeWavePrimaryState, 16),
		}
		s.inspectFn = s.inspectPrimaryKey
		s.finalDocFn = s.lookupFinalDoc
		s.depRunFn = s.runDepsParallel
		s.stepBRunFn = s.runStepBParallel
		return s
	}

	t.Run("normal_reset_clears_preMembers_scalars_and_slices", func(t *testing.T) {
		s := newTestScratch()
		stub := &w31PrePassPlan{}
		keyBuf := make([]byte, 8)
		binary.LittleEndian.PutUint64(keyBuf, 42)
		docBuf := []byte("doc-bytes")

		pm := &s.preMembers[3]
		pm.precomputed = true
		pm.journalFailed = true
		pm.inspectOK = true
		pm.allRebasePrimaryNS = true
		pm.memberHasRebase = true
		pm.combinable = stub
		pm.rebasePlan = stub
		pm.memberEffectBytes = 1234
		pm.keys = append(pm.keys, nativeWavePreRebaseKey{
			incarnation:    7,
			key:            keyBuf,
			stagedDoc:      docBuf,
			precomputedDoc: docBuf,
			rebasable:      true,
			keyUnchanged:   true,
			precomputedOK:  true,
		})
		pm.lookupBuf = make([]byte, 64)

		releaseNativeWaveScratch(s)

		pm = &s.preMembers[3]
		if pm.precomputed || pm.journalFailed || pm.inspectOK || pm.allRebasePrimaryNS ||
			pm.memberHasRebase || pm.combinable != nil || pm.rebasePlan != nil || pm.memberEffectBytes != 0 {
			t.Fatalf("expected all preMembers scalars cleared on normal release, got %+v", *pm)
		}
		if len(pm.keys) != 0 || len(pm.lookupBuf) != 0 {
			t.Fatalf("expected keys and lookupBuf lengths reset to 0, got keys=%d lookupBuf=%d", len(pm.keys), len(pm.lookupBuf))
		}
		if cap(pm.keys) == 0 {
			t.Fatal("expected normal-sized keys backing array retained")
		}
		elem := pm.keys[:1][0]
		if elem.key != nil || elem.stagedDoc != nil || elem.precomputedDoc != nil || elem.incarnation != 0 {
			t.Fatalf("expected cleared keys backing element, got %+v", elem)
		}
	})

	t.Run("oversized_keys_discards_and_clears_preMembers", func(t *testing.T) {
		s := newTestScratch()
		stub := &w31PrePassPlan{}
		s.preMembers[0].precomputed = true
		s.preMembers[0].combinable = stub
		s.preMembers[0].rebasePlan = stub
		s.preMembers[0].keys = make([]nativeWavePreRebaseKey, 0, cowNativeFlatCombinerMaxRetainCap+1)

		releaseNativeWaveScratch(s)

		if s.inspectFn != nil {
			t.Fatal("expected oversized keys scratch to be discarded (inspectFn == nil)")
		}
		if s.preMembers[0].precomputed || s.preMembers[0].combinable != nil || s.preMembers[0].rebasePlan != nil || s.preMembers[0].keys != nil {
			t.Fatalf("expected preMembers cleared on oversized keys discard, got %+v", s.preMembers[0])
		}
	})

	t.Run("oversized_lookupBuf_discards_and_clears_preMembers", func(t *testing.T) {
		s := newTestScratch()
		stub := &w31PrePassPlan{}
		s.preMembers[2].precomputed = true
		s.preMembers[2].combinable = stub
		s.preMembers[2].rebasePlan = stub
		s.preMembers[2].lookupBuf = make([]byte, 0, 16384+1)

		releaseNativeWaveScratch(s)

		if s.inspectFn != nil {
			t.Fatal("expected oversized lookupBuf scratch to be discarded (inspectFn == nil)")
		}
		if s.preMembers[2].precomputed || s.preMembers[2].combinable != nil || s.preMembers[2].rebasePlan != nil || s.preMembers[2].lookupBuf != nil {
			t.Fatalf("expected preMembers cleared on oversized lookupBuf discard, got %+v", s.preMembers[2])
		}
	})
}
