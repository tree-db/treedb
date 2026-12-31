package caching

import (
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/txnhistory"
)

type stubShardedKeySpec struct {
	inc       uint64
	key       []byte
	stagedDoc []byte
	rebasable bool
	depOnly   bool
	nonRebDep bool
	nonRebEff bool
	delta     int64
	liveDoc   []byte
	lookupErr error
	concErr   error
	concNoChg bool
}

type stubConcurrentWaveRebasePlan struct {
	mu                sync.Mutex
	keys              []stubShardedKeySpec
	keyIdx            map[string]int
	deps              []txnhistory.Dependency
	effs              []txnhistory.Effect
	rebDep            []bool
	rebEff            []bool
	canConcurrent     bool
	hasRebase         bool
	inspectCalls      atomic.Int64
	lookupCalls       atomic.Int64
	serialRebaseCalls atomic.Int64
	concRebaseCalls   atomic.Int64
	stageCalls        atomic.Int64
	observedSeq       []string
	stagedDocs        []backenddb.NativeWaveRebasedDoc
	onCombine         func(finalDoc func(uint64, []byte) ([]byte, bool))
}

func newStubConcurrentWaveRebasePlan(canConcurrent bool, keys []stubShardedKeySpec, extraDeps []txnhistory.Dependency) *stubConcurrentWaveRebasePlan {
	p := &stubConcurrentWaveRebasePlan{
		keys:          keys,
		keyIdx:        make(map[string]int, len(keys)),
		canConcurrent: canConcurrent,
	}
	p.deps = append(p.deps, extraDeps...)
	for range extraDeps {
		p.rebDep = append(p.rebDep, false)
	}
	for i := range keys {
		ks := &keys[i]
		ns := txnhistory.Namespace{
			Kind:           txnhistory.CollectionNamespace,
			Collection:     ks.inc,
			Domain:         1,
			Interpretation: 1,
		}
		if ks.rebasable {
			p.hasRebase = true
		}
		p.keyIdx[string(ks.key)] = i
		eff := txnhistory.Effect{Namespace: ns, Kind: txnhistory.PointEffect, Key: ks.key}
		p.deps = append(p.deps, eff)
		p.rebDep = append(p.rebDep, ks.rebasable && !ks.nonRebDep)
		if !ks.depOnly {
			p.effs = append(p.effs, eff)
			p.rebEff = append(p.rebEff, ks.rebasable && !ks.nonRebEff)
		}
	}
	return p
}

func (p *stubConcurrentWaveRebasePlan) PrepareNativePublication(backenddb.NativeSemanticState, *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	return backenddb.NativeFinalizedPublication{}, errors.New("stub")
}

func (p *stubConcurrentWaveRebasePlan) CanCombineNativePrimaryBatch() bool { return true }

func (p *stubConcurrentWaveRebasePlan) InspectNativePrimaryBatch(_ backenddb.NativeSemanticState, visit func(uint64, []byte) bool) bool {
	p.inspectCalls.Add(1)
	for i := range p.keys {
		if p.keys[i].depOnly {
			continue
		}
		if !visit(p.keys[i].inc, p.keys[i].key) {
			return false
		}
	}
	return true
}

func (p *stubConcurrentWaveRebasePlan) PrepareCombinedNativePrimaryBatch(backenddb.NativeSemanticState, *backenddb.Snapshot, []backenddb.NativePrimaryBatchCombinable) (backenddb.NativeFinalizedPublication, error) {
	return backenddb.NativeFinalizedPublication{}, errors.New("stub stop serial batch")
}

func (p *stubConcurrentWaveRebasePlan) HasRebasablePoints() bool { return p.hasRebase }

func (p *stubConcurrentWaveRebasePlan) IsRebasableEffect(i int) bool {
	return i >= 0 && i < len(p.rebEff) && p.rebEff[i]
}

func (p *stubConcurrentWaveRebasePlan) IsRebasableDependency(i int) bool {
	return i >= 0 && i < len(p.rebDep) && p.rebDep[i]
}

func (p *stubConcurrentWaveRebasePlan) InspectNativePointRebase(_ backenddb.NativeSemanticState, visit func(uint64, []byte, []byte, bool) bool) bool {
	p.inspectCalls.Add(1)
	for i := range p.keys {
		if p.keys[i].depOnly {
			continue
		}
		if !visit(p.keys[i].inc, p.keys[i].key, p.keys[i].stagedDoc, p.keys[i].rebasable) {
			return false
		}
	}
	return true
}

func (p *stubConcurrentWaveRebasePlan) LookupPrimaryDoc(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot, _ uint64, key, dst []byte) ([]byte, bool, error) {
	p.lookupCalls.Add(1)
	idx, ok := p.keyIdx[string(key)]
	if !ok {
		return nil, false, nil
	}
	if p.keys[idx].lookupErr != nil {
		return nil, false, p.keys[idx].lookupErr
	}
	if p.keys[idx].liveDoc == nil {
		return nil, false, nil
	}
	return append(dst[:0], p.keys[idx].liveDoc...), true, nil
}

func applyStubCounterDoc(workingDoc []byte, delta int64) ([]byte, error) {
	v, err := strconv.ParseInt(string(workingDoc), 10, 64)
	if err != nil {
		return nil, err
	}
	return []byte(strconv.FormatInt(v+delta, 10)), nil
}

func (p *stubConcurrentWaveRebasePlan) RebaseWavePoint(_ uint64, key, workingDoc []byte) ([]byte, bool, error) {
	p.serialRebaseCalls.Add(1)
	idx, ok := p.keyIdx[string(key)]
	if !ok {
		return nil, false, errors.New("unknown key")
	}
	next, err := applyStubCounterDoc(workingDoc, p.keys[idx].delta)
	if err != nil {
		return nil, false, err
	}
	p.mu.Lock()
	p.observedSeq = append(p.observedSeq, fmt.Sprintf("%s:%s->%s", key, workingDoc, next))
	p.mu.Unlock()
	return next, true, nil
}

func (p *stubConcurrentWaveRebasePlan) CanConcurrentRebaseWavePoint() bool { return p.canConcurrent }

func (p *stubConcurrentWaveRebasePlan) RebaseWavePointConcurrent(_ uint64, key, workingDoc []byte) ([]byte, bool, error) {
	p.concRebaseCalls.Add(1)
	idx, ok := p.keyIdx[string(key)]
	if !ok {
		return nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	ks := &p.keys[idx]
	if ks.concErr != nil {
		return nil, false, ks.concErr
	}
	if ks.concNoChg {
		return nil, false, nil
	}
	next, err := applyStubCounterDoc(workingDoc, ks.delta)
	if err != nil {
		return nil, false, err
	}
	p.mu.Lock()
	p.observedSeq = append(p.observedSeq, fmt.Sprintf("%s:%s->%s", key, workingDoc, next))
	p.mu.Unlock()
	return next, true, nil
}

func (p *stubConcurrentWaveRebasePlan) StageWaveRebasedIntent(_ *backenddb.CommandWALIntent, docs []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
	p.stageCalls.Add(1)
	p.mu.Lock()
	p.stagedDocs = append(p.stagedDocs[:0], docs...)
	p.mu.Unlock()
	return backenddb.CommandWALPayloadBackup{}, len(docs) > 0, nil
}

func (p *stubConcurrentWaveRebasePlan) PrepareCombinedNativePrimaryRebaseBatch(
	_ backenddb.NativeSemanticState,
	_ *backenddb.Snapshot,
	_ []backenddb.NativePrimaryBatchCombinable,
	finalDoc func(uint64, []byte) ([]byte, bool),
	_ func(int, int, func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	if p.onCombine != nil {
		p.onCombine(finalDoc)
	}
	return backenddb.NativeFinalizedPublication{}, errors.New("stub stop after step A")
}

func runShardedStepATestWave(
	t *testing.T,
	plans []*stubConcurrentWaveRebasePlan,
	changedEffects []txnhistory.Effect,
) (combined bool, fallbacks []bool, combinedDocs map[string][]byte) {
	t.Helper()
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("requires GOMAXPROCS >= 2 for cowWaveWorkerPool")
	}
	db, backend, owner := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 0)
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()
	c := db.cow
	if err := c.ensureTxnJournal(); err != nil {
		t.Fatal(err)
	}
	if len(changedEffects) > 0 {
		testAppendJournalEffects(t, c.journal, 2, changedEffects)
	}
	c.writerMu.Lock()
	if len(changedEffects) > 0 {
		c.cut.logicalSeq = 2
	} else {
		c.cut.logicalSeq = 1
	}
	oldSem := c.cut.semanticRootSet
	c.cut.semanticRootSet = newTestSemanticState(nil)
	defer func() {
		c.writerMu.Lock()
		c.cut.semanticRootSet = oldSem
		c.writerMu.Unlock()
	}()

	combinedDocs = make(map[string][]byte)
	var mu sync.Mutex
	var combinedCountAtomic atomic.Int64
	for _, p := range plans {
		planCopy := p
		planCopy.onCombine = func(finalDoc func(uint64, []byte) ([]byte, bool)) {
			combinedCountAtomic.Add(1)
			mu.Lock()
			defer mu.Unlock()
			for _, pp := range plans {
				for _, ks := range pp.keys {
					if ks.depOnly {
						continue
					}
					if doc, ok := finalDoc(ks.inc, ks.key); ok {
						combinedDocs[string(ks.key)] = append([]byte(nil), doc...)
					}
				}
			}
		}
	}

	group := make([]*cowCombinerReq, len(plans))
	for i, p := range plans {
		b := db.NewBatch()
		defer b.Close()
		if err := b.AuthorizeCOWAppend(owner); err != nil {
			c.writerMu.Unlock()
			t.Fatal(err)
		}
		b.cowState.native = &cowNativeOwner{
			plan: &backenddb.NativePreparedPublication{
				StartSequence: 1,
				Dependencies:  p.deps,
				Effects:       p.effs,
				Reprepare:     p,
			},
		}
		group[i] = &cowCombinerReq{
			isNative:  true,
			b:         b,
			nativeReq: &cowNativeCommandWALRequest{intent: &backenddb.CommandWALIntent{}},
			done:      make(chan struct{}, 1),
		}
	}
	db.executeNativeCOWFlatCombinerGroup(group)
	fallbacks = make([]bool, len(group))
	for i, r := range group {
		fallbacks[i] = r.fallbackStandalone
	}
	return combinedCountAtomic.Load() > 0, fallbacks, combinedDocs
}

func makeShardedKey8(n uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, n)
	return b
}

func TestW34_4_ShardedStepA_HashConsistencyAndCatalogNS(t *testing.T) {
	for _, inc := range []uint64{1, 7, 42} {
		ns := txnhistory.Namespace{
			Kind:           txnhistory.CollectionNamespace,
			Collection:     inc,
			Domain:         1,
			Interpretation: 1,
		}
		for _, key := range [][]byte{makeShardedKey8(0), makeShardedKey8(123456), []byte("short"), []byte("longer-variable-key-12345")} {
			got := nativeWaveNSKeyShard(ns, key)
			want := nativeWaveKeyShard(inc, key)
			if got != want {
				t.Fatalf("inc=%d key=%q: nativeWaveNSKeyShard=%d want %d", inc, key, got, want)
			}
			if got < 0 || got >= cowNativeStepAShards {
				t.Fatalf("shard out of range: %d", got)
			}
		}
	}
	var seen [cowNativeStepAShards]int
	catNS := txnhistory.Namespace{Kind: txnhistory.CatalogNamespace}
	for i := 0; i < 128; i++ {
		k := []byte(fmt.Sprintf("catalog_table_%03d", i))
		sh := nativeWaveNSKeyShard(catNS, k)
		if sh < 0 || sh >= cowNativeStepAShards {
			t.Fatalf("catalog shard out of range: %d", sh)
		}
		if again := nativeWaveNSKeyShard(catNS, k); again != sh {
			t.Fatalf("non-deterministic catalog shard: %d vs %d", sh, again)
		}
		seen[sh]++
	}
	for sh, cnt := range seen {
		if cnt == 0 {
			t.Fatalf("expected catalog keys to spread across all 8 shards, shard %d got 0", sh)
		}
	}
}

func TestW34_4_ShardedStepA_ActivationAndSequentialHotKeyRebase(t *testing.T) {
	const inc = uint64(7)
	const numMembers = 4
	const hotKeys = 4
	const coldKeysPerMember = 32 // ensures shardedWork >> 256
	catDep := txnhistory.Dependency{
		Namespace: txnhistory.Namespace{Kind: txnhistory.CatalogNamespace},
		Kind:      txnhistory.PointEffect,
		Key:       []byte("accounts"),
	}
	plans := make([]*stubConcurrentWaveRebasePlan, numMembers)
	for mi := 0; mi < numMembers; mi++ {
		keys := make([]stubShardedKeySpec, 0, hotKeys+coldKeysPerMember)
		for hk := 0; hk < hotKeys; hk++ {
			delta := int64(mi + 1)
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       makeShardedKey8(uint64(hk)),
				stagedDoc: []byte(strconv.FormatInt(100+delta, 10)),
				rebasable: true,
				delta:     delta,
			})
		}
		for ck := 0; ck < coldKeysPerMember; ck++ {
			id := uint64(1000 + mi*100 + ck)
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       makeShardedKey8(id),
				stagedDoc: []byte("10"),
				rebasable: true,
				delta:     1,
			})
		}
		plans[mi] = newStubConcurrentWaveRebasePlan(true, keys, []txnhistory.Dependency{catDep})
	}

	combined, _, finalDocs := runShardedStepATestWave(t, plans, nil)
	if !combined {
		t.Fatal("expected sharded Step A wave to combine with CatalogNamespace read deps")
	}
	var totalConc, totalSerial int64
	for mi, p := range plans {
		totalConc += p.concRebaseCalls.Load()
		totalSerial += p.serialRebaseCalls.Load()
		if mi > 0 && p.stageCalls.Load() == 0 {
			t.Fatalf("member %d expected StageWaveRebasedIntent for hot keys", mi)
		}
	}
	if totalConc == 0 || totalSerial != 0 {
		t.Fatalf("expected sharded Step A concurrent rebases only, got conc=%d serial=%d", totalConc, totalSerial)
	}
	// Member 0 staged 100+1=101, member 1 +2=103, member 2 +3=106, member 3 +4=110.
	for hk := 0; hk < hotKeys; hk++ {
		got := string(finalDocs[string(makeShardedKey8(uint64(hk)))])
		if got != "110" {
			t.Fatalf("hot key %d final doc=%q want 110", hk, got)
		}
	}
	// Verify member 1 saw 101->103, member 2 saw 103->106, member 3 saw 106->110 (strict order).
	for hk := 0; hk < hotKeys; hk++ {
		keyStr := string(makeShardedKey8(uint64(hk)))
		wantTransitions := map[int]string{
			1: fmt.Sprintf("%s:101->103", keyStr),
			2: fmt.Sprintf("%s:103->106", keyStr),
			3: fmt.Sprintf("%s:106->110", keyStr),
		}
		for mi, want := range wantTransitions {
			found := false
			for _, tr := range plans[mi].observedSeq {
				if tr == want {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("member %d hot key %d missing sequential transition %q in %v", mi, hk, want, plans[mi].observedSeq)
			}
		}
	}
}

func TestW34_4_ShardedStepA_SameTxDepAndEffectAccepted(t *testing.T) {
	const inc = uint64(7)
	plans := make([]*stubConcurrentWaveRebasePlan, 2)
	for mi := 0; mi < 2; mi++ {
		keys := make([]stubShardedKeySpec, 0, 48)
		for ck := 0; ck < 48; ck++ {
			id := uint64(2000 + mi*100 + ck)
			// Both a non-rebasable dep AND a rebasable effect on the same key (InsertBatch/RMW pattern).
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       makeShardedKey8(id),
				stagedDoc: []byte("5"),
				rebasable: true,
				nonRebDep: true,
				delta:     1,
			})
		}
		plans[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
	}
	combined, _, _ := runShardedStepATestWave(t, plans, nil)
	if !combined {
		t.Fatal("expected check-before-mark sharded Step A to accept same-tx dep+effect without self-conflict")
	}
	// Verify serial fallback was NOT needed (0 serial rebase calls).
	for i, p := range plans {
		if p.serialRebaseCalls.Load() != 0 {
			t.Fatalf("member %d unexpectedly ran serial rebase %d times", i, p.serialRebaseCalls.Load())
		}
	}
}

func TestW34_4_ShardedStepA_NotInWorkingFallbackTriState(t *testing.T) {
	const inc = uint64(7)
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	badKey := makeShardedKey8(999)

	plans := make([]*stubConcurrentWaveRebasePlan, 3)
	for mi := 0; mi < 3; mi++ {
		keys := make([]stubShardedKeySpec, 0, 40)
		if mi == 0 {
			// Changed in journal since startSeq=1, and LookupPrimaryDoc fails ->
			// !keyUnchanged && !precomputedOK -> MUST abort shard and fall back to serial Step A!
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       badKey,
				stagedDoc: []byte("999"),
				rebasable: true,
				delta:     1,
				lookupErr: errors.New("simulated lookup failure"),
			})
		}
		for ck := 0; ck < 39; ck++ {
			id := uint64(3000 + mi*100 + ck)
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       makeShardedKey8(id),
				stagedDoc: []byte("10"),
				rebasable: true,
				delta:     1,
			})
		}
		plans[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
	}

	changed := []txnhistory.Effect{{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: badKey}}
	combined, _, finalDocs := runShardedStepATestWave(t, plans, changed)
	if !combined {
		t.Fatal("expected remaining 2 healthy members to combine via serial Step A fallback")
	}
	if _, leaked := finalDocs[string(badKey)]; leaked {
		t.Fatalf("badKey MUST NOT be accepted with stagedDoc when !keyUnchanged && !precomputedOK, got %q", finalDocs[string(badKey)])
	}
	if plans[0].stageCalls.Load() != 0 {
		t.Fatalf("expected member 0 to be rejected, got stageCalls=%d", plans[0].stageCalls.Load())
	}
}

func TestW34_4_ShardedStepA_ConflictAndUnsupportedFallbacks(t *testing.T) {
	const inc = uint64(7)

	t.Run("non-rebasable write-write conflict falls back cleanly", func(t *testing.T) {
		hotKey := makeShardedKey8(1)
		plans := make([]*stubConcurrentWaveRebasePlan, 3)
		for mi := 0; mi < 3; mi++ {
			keys := make([]stubShardedKeySpec, 0, 40)
			if mi == 0 || mi == 1 {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       hotKey,
					stagedDoc: []byte("10"),
					rebasable: mi == 1, // member 0 non-rebasable write, member 1 rebasable write
					nonRebEff: mi == 0,
					delta:     1,
				})
			}
			for ck := 0; ck < 39; ck++ {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       makeShardedKey8(uint64(4000 + mi*100 + ck)),
					stagedDoc: []byte("10"),
					rebasable: true,
					delta:     1,
				})
			}
			plans[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
		}
		combined, _, finalDocs := runShardedStepATestWave(t, plans, nil)
		if !combined {
			t.Fatal("expected serial Step A fallback to combine non-conflicting members")
		}
		if _, ok := finalDocs[string(hotKey)]; ok {
			t.Fatalf("expected conflicting member 1 on hotKey to be rejected in serial Step A")
		}
	})

	t.Run("read-write conflict falls back cleanly", func(t *testing.T) {
		hotKey := makeShardedKey8(2)
		plans := make([]*stubConcurrentWaveRebasePlan, 3)
		for mi := 0; mi < 3; mi++ {
			keys := make([]stubShardedKeySpec, 0, 40)
			if mi == 0 {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       hotKey,
					stagedDoc: []byte("10"),
					rebasable: true,
					nonRebDep: true,
					depOnly:   true,
				})
			} else if mi == 1 {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       hotKey,
					stagedDoc: []byte("11"),
					rebasable: true,
					delta:     1,
				})
			}
			for ck := 0; ck < 39; ck++ {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       makeShardedKey8(uint64(5000 + mi*100 + ck)),
					stagedDoc: []byte("10"),
					rebasable: true,
					delta:     1,
				})
			}
			plans[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
		}
		combined, _, finalDocs := runShardedStepATestWave(t, plans, nil)
		if !combined {
			t.Fatal("expected serial Step A fallback to combine non-conflicting members")
		}
		if _, ok := finalDocs[string(hotKey)]; ok {
			t.Fatalf("expected conflicting writer on hotKey to be rejected in serial Step A")
		}
	})

	t.Run("ErrNativeSemanticUnsupported falls back to serial Step A rebase", func(t *testing.T) {
		hotKey := makeShardedKey8(3)
		plans := make([]*stubConcurrentWaveRebasePlan, 2)
		for mi := 0; mi < 2; mi++ {
			keys := make([]stubShardedKeySpec, 0, 48)
			ks := stubShardedKeySpec{
				inc:       inc,
				key:       hotKey,
				stagedDoc: []byte("101"),
				rebasable: true,
				delta:     1,
			}
			if mi == 1 {
				ks.concErr = backenddb.ErrNativeSemanticUnsupported
			}
			keys = append(keys, ks)
			for ck := 0; ck < 47; ck++ {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       makeShardedKey8(uint64(6000 + mi*100 + ck)),
					stagedDoc: []byte("10"),
					rebasable: true,
					delta:     1,
				})
			}
			plans[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
		}
		combined, _, finalDocs := runShardedStepATestWave(t, plans, nil)
		if !combined {
			t.Fatal("expected serial Step A fallback to combine wave after ErrNativeSemanticUnsupported")
		}
		if plans[1].concRebaseCalls.Load() == 0 {
			t.Fatal("expected sharded Step A to invoke RebaseWavePointConcurrent before falling back")
		}
		if plans[1].serialRebaseCalls.Load() == 0 {
			t.Fatal("expected serial RebaseWavePoint to run after concurrent ErrNativeSemanticUnsupported")
		}
		if got := string(finalDocs[string(hotKey)]); got != "102" {
			t.Fatalf("hotKey final doc=%q want 102", got)
		}
	})
}

func TestW34_4_ShardedStepA_MixedWavePreservesSerialCombining(t *testing.T) {
	const inc = uint64(7)
	hotKey := makeShardedKey8(10)
	plans := make([]*stubConcurrentWaveRebasePlan, 2)
	for mi := 0; mi < 2; mi++ {
		keys := make([]stubShardedKeySpec, 0, 48)
		keys = append(keys, stubShardedKeySpec{
			inc:       inc,
			key:       hotKey,
			stagedDoc: []byte("51"),
			rebasable: true,
			delta:     1,
		})
		for ck := 0; ck < 47; ck++ {
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       makeShardedKey8(uint64(7000 + mi*100 + ck)),
				stagedDoc: []byte("10"),
				rebasable: true,
				delta:     1,
			})
		}
		// Member 0 supports concurrent rebase; Member 1 does NOT.
		plans[mi] = newStubConcurrentWaveRebasePlan(mi == 0, keys, nil)
	}
	combined, _, finalDocs := runShardedStepATestWave(t, plans, nil)
	if !combined {
		t.Fatal("expected mixed wave to still combine via serial Step A")
	}
	if plans[1].concRebaseCalls.Load() != 0 {
		t.Fatalf("non-concurrent member must never call RebaseWavePointConcurrent, got %d", plans[1].concRebaseCalls.Load())
	}
	if plans[1].serialRebaseCalls.Load() != 1 {
		t.Fatalf("expected serial RebaseWavePoint on member 1, got %d", plans[1].serialRebaseCalls.Load())
	}
	if got := string(finalDocs[string(hotKey)]); got != "52" {
		t.Fatalf("hotKey final doc=%q want 52", got)
	}
}

func TestW34_4_ShardedStepA_ScratchRetentionExactCombinedEffectsAnd24Members(t *testing.T) {
	// 1. Direct releaseNativeWaveScratch contract: shardedActive reset, concRebase zeroed,
	//    dep/eff/key buckets preserved with len 0, shardRetainCap & bucketRetainCap enforced.
	s := acquireNativeWaveScratch()
	stub := newStubConcurrentWaveRebasePlan(true, nil, nil)
	s.shardedActive = true
	s.preMembers[0].concRebase = stub
	s.preMembers[0].depBuckets[2] = append(make([]nativeWaveBucketItem, 0, 16), nativeWaveBucketItem{idx: 1, hash: 1}, nativeWaveBucketItem{idx: 2, hash: 2}, nativeWaveBucketItem{idx: 3, hash: 3})
	s.preMembers[0].effBuckets[3] = append(make([]nativeWaveBucketItem, 0, 16), nativeWaveBucketItem{idx: 4, hash: 4}, nativeWaveBucketItem{idx: 5, hash: 5})
	s.preMembers[0].keyBuckets[4] = append(make([]nativeWaveBucketItem, 0, 16), nativeWaveBucketItem{idx: 6, hash: 6})
	depPtr := &s.preMembers[0].depBuckets[2][:1][0]
	effPtr := &s.preMembers[0].effBuckets[3][:1][0]
	keyPtr := &s.preMembers[0].keyBuckets[4][:1][0]
	s.shardedTables[1].initForWave()
	sl1 := s.shardedTables[1].upsert(txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}, "a", nativeWaveKeyHash(1, []byte("a")))
	sl1.flags = nativeWavePointWrite
	sl1.doc = []byte("x")
	sl1.hasDoc = true
	s.shardedUniqueEffects[1] = append(s.shardedUniqueEffects[1], txnhistory.Effect{Key: []byte("k")})
	s.shardedRebasedDocs[1] = append(s.shardedRebasedDocs[1], nativeWaveShardRebasedDoc{memberIdx: 0})
	// Check pre-allocated pendingReencodes cap.
	if cap(s.pendingReencodes) < cowFlatCombinerMaxGroup || cap(s.pendingReencodes) > cowFlatCombinerMaxGroup*2 {
		t.Fatalf("pendingReencodes initial cap=%d want [%d,%d]", cap(s.pendingReencodes), cowFlatCombinerMaxGroup, cowFlatCombinerMaxGroup*2)
	}
	releaseNativeWaveScratch(s)
	if s.shardedActive || s.preMembers[0].concRebase != nil ||
		s.shardedTables[1].count != 0 || len(s.shardedTables[1].usedIdxs) != 0 ||
		len(s.shardedUniqueEffects[1]) != 0 || len(s.shardedRebasedDocs[1]) != 0 {
		t.Fatal("releaseNativeWaveScratch failed to reset sharded state or zero concRebase")
	}
	if len(s.preMembers[0].depBuckets[2]) != 0 || cap(s.preMembers[0].depBuckets[2]) < 16 || &s.preMembers[0].depBuckets[2][:1][0] != depPtr ||
		len(s.preMembers[0].effBuckets[3]) != 0 || cap(s.preMembers[0].effBuckets[3]) < 16 || &s.preMembers[0].effBuckets[3][:1][0] != effPtr ||
		len(s.preMembers[0].keyBuckets[4]) != 0 || cap(s.preMembers[0].keyBuckets[4]) < 16 || &s.preMembers[0].keyBuckets[4][:1][0] != keyPtr {
		t.Fatal("releaseNativeWaveScratch failed to preserve pre-bucket slice backing arrays")
	}

	// Oversized bucket must discard scratch.
	overBucket := &nativeWaveScratch{
		pointFlags:   make(map[nativeWavePointKey]uint8, 1),
		primaryState: make(map[nativeWavePrimaryKey]nativeWavePrimaryState, 1),
	}
	overBucket.preMembers[0].depBuckets[0] = make([]nativeWaveBucketItem, 0, cowNativeFlatCombinerMaxRetainCap/2+1)
	overBucket.inspectFn = overBucket.inspectPrimaryKey
	releaseNativeWaveScratch(overBucket)
	if overBucket.inspectFn != nil || overBucket.preMembers[0].depBuckets[0] != nil {
		t.Fatal("oversized depBuckets did not discard scratch")
	}

	// Oversized shard slice must discard scratch.
	overShard := &nativeWaveScratch{
		pointFlags:   make(map[nativeWavePointKey]uint8, 1),
		primaryState: make(map[nativeWavePrimaryKey]nativeWavePrimaryState, 1),
	}
	overShard.shardedUniqueEffects[0] = make([]txnhistory.Effect, 0, cowNativeFlatCombinerMaxRetainCap/2+1)
	overShard.inspectFn = overShard.inspectPrimaryKey
	releaseNativeWaveScratch(overShard)
	if overShard.inspectFn != nil || overShard.shardedUniqueEffects[0] != nil {
		t.Fatal("oversized shardedUniqueEffects did not discard scratch")
	}

	// 2. Real 24-member wave: all 24 require StageWaveRebasedIntent -> pendingReencodes cap stays
	//    <= cowFlatCombinerMaxGroup and pooled nativeWaveScratch is retained.
	const inc = uint64(7)
	const numMembers = 24
	hotKey := makeShardedKey8(77)
	plans := make([]*stubConcurrentWaveRebasePlan, numMembers)
	for mi := 0; mi < numMembers; mi++ {
		keys := make([]stubShardedKeySpec, 0, 8)
		keys = append(keys, stubShardedKeySpec{
			inc:       inc,
			key:       hotKey,
			stagedDoc: []byte("101"),
			rebasable: true,
			delta:     1,
		})
		for ck := 0; ck < 4; ck++ {
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       makeShardedKey8(uint64(8000 + mi*100 + ck)),
				stagedDoc: []byte("10"),
				rebasable: true,
				delta:     1,
			})
		}
		plans[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
	}
	combined, _, finalDocs := runShardedStepATestWave(t, plans, nil)
	if !combined {
		t.Fatal("expected 24-member wave to combine")
	}
	if got := string(finalDocs[string(hotKey)]); got != "124" {
		t.Fatalf("24-member hotKey final doc=%q want 124", got)
	}
	reused := acquireNativeWaveScratch()
	defer releaseNativeWaveScratch(reused)
	if cap(reused.pendingReencodes) < numMembers || cap(reused.pendingReencodes) > cowFlatCombinerMaxGroup*2 {
		t.Fatalf("24-member wave pendingReencodes cap=%d out of expected bounds", cap(reused.pendingReencodes))
	}

	// 3. Exact combinedEffects pre-sizing near cowNativeFlatCombinerMaxRetainCap (16500 unique effects):
	//    naive append doubling from 16384 would exceed 20480 and discard nativeWaveScratch.
	const totalEffTarget = 16500
	var uniqueSum int
	effScratch := acquireNativeWaveScratch()
	for sh := 0; sh < cowNativeStepAShards; sh++ {
		cnt := totalEffTarget / cowNativeStepAShards
		if sh < totalEffTarget%cowNativeStepAShards {
			cnt++
		}
		effScratch.shardedUniqueEffects[sh] = make([]txnhistory.Effect, cnt)
		uniqueSum += cnt
	}
	effScratch.shardedActive = true
	effScratch.combinedEffects = effScratch.combinedEffects[:0]
	totalEff := 0
	for sh := 0; sh < cowNativeStepAShards; sh++ {
		totalEff += len(effScratch.shardedUniqueEffects[sh])
	}
	if cap(effScratch.combinedEffects) < totalEff {
		effScratch.combinedEffects = make([]txnhistory.Effect, 0, totalEff)
	}
	for sh := 0; sh < cowNativeStepAShards; sh++ {
		effScratch.combinedEffects = append(effScratch.combinedEffects, effScratch.shardedUniqueEffects[sh]...)
	}
	if len(effScratch.combinedEffects) != uniqueSum || cap(effScratch.combinedEffects) != uniqueSum || cap(effScratch.combinedEffects) > cowNativeFlatCombinerMaxRetainCap {
		t.Fatalf("combinedEffects len=%d cap=%d want exact %d (<= %d)", len(effScratch.combinedEffects), cap(effScratch.combinedEffects), uniqueSum, cowNativeFlatCombinerMaxRetainCap)
	}
	effScratch.inspectFn = effScratch.inspectPrimaryKey
	releaseNativeWaveScratch(effScratch)
	if effScratch.inspectFn == nil {
		t.Fatal("exact-sized 16500 combinedEffects scratch should NOT have been discarded")
	}
}
