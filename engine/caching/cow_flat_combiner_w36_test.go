package caching

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/txnhistory"
)

func TestW36_NativeWaveShardTable_UnifiedSlotsIsolationGrowthResetAndWrap(t *testing.T) {
	if cowNativeStepAShards != 16 {
		t.Fatalf("cowNativeStepAShards=%d want 16", cowNativeStepAShards)
	}

	var tbl nativeWaveShardTable
	// Direct upsert on zero-value table must initialize gen=1 safely.
	primaryNS := txnhistory.Namespace{
		Kind:           txnhistory.CollectionNamespace,
		Collection:     7,
		Domain:         1,
		Interpretation: 1,
	}
	nonPrimaryDom := txnhistory.Namespace{
		Kind:           txnhistory.CollectionNamespace,
		Collection:     7,
		Domain:         2,
		Interpretation: 1,
	}
	nonPrimaryInterp := txnhistory.Namespace{
		Kind:           txnhistory.CollectionNamespace,
		Collection:     7,
		Domain:         1,
		Interpretation: 2,
	}
	catNS := txnhistory.Namespace{Kind: txnhistory.CatalogNamespace}
	rawNS := txnhistory.Namespace{Kind: txnhistory.RawNamespace}

	keyBytes := []byte("doc-0001")
	keyStr := string(keyBytes)
	pHash := nativeWaveKeyHash(7, keyBytes)
	if pHash == 0 {
		t.Fatal("nativeWaveKeyHash returned 0")
	}
	if got := nativeWaveNSKeyHash(primaryNS, keyBytes); got != pHash {
		t.Fatalf("primary NS hash=%d want %d", got, pHash)
	}
	if got := nativeWaveKeyShard(7, keyBytes); got != int(pHash&(cowNativeStepAShards-1)) {
		t.Fatalf("nativeWaveKeyShard=%d want %d", got, int(pHash&(cowNativeStepAShards-1)))
	}

	// Unified slot: point flags and primary state coexist in ONE slot with disjoint fields.
	slDoc := tbl.upsert(primaryNS, keyStr, pHash)
	slDoc.hasDoc = true
	slDoc.doc = []byte("v1")
	slFlag := tbl.upsert(primaryNS, keyStr, pHash)
	if slFlag != slDoc {
		t.Fatal("expected primary state and point flags to share one unified slot")
	}
	slFlag.flags |= nativeWavePointWrite | nativeWavePointDedupEmitted
	if tbl.count != 1 || len(tbl.usedIdxs) != 1 {
		t.Fatalf("count=%d usedIdxs=%d want 1/1", tbl.count, len(tbl.usedIdxs))
	}

	// Non-primary namespaces with identical key bytes must occupy distinct slots.
	for i, ns := range []txnhistory.Namespace{nonPrimaryDom, nonPrimaryInterp, catNS, rawNS} {
		h := nativeWaveNSKeyHash(ns, keyBytes)
		if h == 0 {
			t.Fatalf("ns %d returned zero hash", i)
		}
		nsSl := tbl.upsert(ns, keyStr, h)
		if nsSl == slDoc {
			t.Fatalf("non-primary ns %+v collided with canonical primary slot", ns)
		}
		nsSl.flags |= nativeWavePointRead
		if nsSl.hasDoc || nsSl.doc != nil || nsSl.nonRebase {
			t.Fatalf("non-primary ns %+v inherited primary state: %+v", ns, *nsSl)
		}
	}
	if tbl.count != 5 || len(tbl.usedIdxs) != 5 {
		t.Fatalf("count=%d usedIdxs=%d want 5/5", tbl.count, len(tbl.usedIdxs))
	}

	// Verify primary slot still has both disjoint fields intact.
	foundPrimary := tbl.find(primaryNS, keyStr, pHash)
	if foundPrimary == nil || !foundPrimary.hasDoc || string(foundPrimary.doc) != "v1" ||
		foundPrimary.flags != (nativeWavePointWrite|nativeWavePointDedupEmitted) {
		t.Fatalf("primary slot corrupted: %+v", foundPrimary)
	}

	// Grow beyond initial 512 capacity (load factor 0.6 triggers grow around 307).
	const totalEntries = 1200
	var tblGrow nativeWaveShardTable
	tblGrow.initForWave()
	keys := make([]string, totalEntries)
	hashes := make([]uint64, totalEntries)
	docs := make([][]byte, totalEntries)
	for i := 0; i < totalEntries; i++ {
		kb := []byte(fmt.Sprintf("k%07d", i))
		keys[i] = string(kb)
		hashes[i] = nativeWaveKeyHash(7, kb)
		docs[i] = []byte(fmt.Sprintf("val-%d", i))
		sl := tblGrow.upsert(primaryNS, keys[i], hashes[i])
		sl.hasDoc = true
		sl.doc = docs[i]
		sl.flags = nativeWavePointRead
	}
	if len(tblGrow.slots) <= 512 {
		t.Fatalf("expected table growth beyond 512, got len(slots)=%d", len(tblGrow.slots))
	}
	if tblGrow.count != totalEntries || len(tblGrow.usedIdxs) != totalEntries {
		t.Fatalf("grow count=%d usedIdxs=%d want %d", tblGrow.count, len(tblGrow.usedIdxs), totalEntries)
	}
	for i := 0; i < totalEntries; i++ {
		sl := tblGrow.find(primaryNS, keys[i], hashes[i])
		if sl == nil || !sl.hasDoc || !bytes.Equal(sl.doc, docs[i]) || sl.flags != nativeWavePointRead {
			t.Fatalf("lookup mismatch at %d: %+v", i, sl)
		}
	}

	// resetAfterWave must zero every used slot's key and doc headers (no memory pinning).
	usedCopy := append([]uint32(nil), tblGrow.usedIdxs...)
	prevGen := tblGrow.gen
	tblGrow.resetAfterWave()
	if tblGrow.count != 0 || len(tblGrow.usedIdxs) != 0 || tblGrow.gen != prevGen+1 {
		t.Fatalf("resetAfterWave left count=%d usedIdxs=%d gen=%d (prev=%d)", tblGrow.count, len(tblGrow.usedIdxs), tblGrow.gen, prevGen)
	}
	for _, si := range usedCopy {
		if tblGrow.slots[si].key != "" || tblGrow.slots[si].doc != nil {
			t.Fatalf("slot %d retained key/doc pointer after resetAfterWave", si)
		}
	}
	if got := tblGrow.find(primaryNS, keys[0], hashes[0]); got != nil {
		t.Fatalf("expected nil after resetAfterWave, got %+v", got)
	}

	// Generation wrap-around: gen=MaxUint32 -> resetAfterWave() clears all slots and sets gen=1.
	tblGrow.gen = math.MaxUint32
	slWrap := tblGrow.upsert(primaryNS, keys[0], hashes[0])
	slWrap.hasDoc = true
	slWrap.doc = []byte("wrap")
	slWrap.flags = nativeWavePointWrite
	tblGrow.resetAfterWave()
	if tblGrow.gen != 1 {
		t.Fatalf("expected gen wrap to 1, got %d", tblGrow.gen)
	}
	for i := range tblGrow.slots {
		if tblGrow.slots[i].gen != 0 || tblGrow.slots[i].key != "" || tblGrow.slots[i].doc != nil {
			t.Fatalf("slot %d not cleared on gen wrap-around: %+v", i, tblGrow.slots[i])
		}
	}
	if got := tblGrow.find(primaryNS, keys[0], hashes[0]); got != nil {
		t.Fatalf("stale hit after gen wrap-around: %+v", got)
	}

	// Oversized shard table (len(slots) > shardRetainCap*2 == cowNativeFlatCombinerMaxRetainCap) must be discarded.
	cache, _ := nativeBridgeFixture(t, false)
	c := cache.cow
	over := &nativeWaveScratch{
		pointFlags:   make(map[nativeWavePointKey]uint8, 1),
		primaryState: make(map[nativeWavePrimaryKey]nativeWavePrimaryState, 1),
	}
	over.shardedTables[0].slots = make([]nativeWaveShardSlot, 32768)
	over.reencodePayloadBufs[0] = make([]byte, 0, 1024)
	over.inspectFn = over.inspectPrimaryKey
	releaseNativeWaveScratchForCache(c, over)
	if over.inspectFn != nil || over.shardedTables[0].slots != nil || over.reencodePayloadBufs[0] != nil {
		t.Fatal("oversized shardedTables scratch was not discarded cleanly")
	}
	for i := range c.nativeWaveScratches {
		if got := c.nativeWaveScratches[i].Load(); got != nil {
			t.Fatalf("oversized scratch retained in cache slot %d: %p", i, got)
		}
	}
}

func TestW36_NativeWaveScratches_FourSlotPipelineAndCloseDrain(t *testing.T) {
	cache, _ := nativeBridgeFixture(t, false)
	c := cache.cow

	// Acquire 4 distinct scratches concurrently and release all 4 -> all 4 slots populated.
	held := make([]*nativeWaveScratch, len(c.nativeWaveScratches))
	for i := range held {
		held[i] = acquireNativeWaveScratchForCache(c)
		if held[i] == nil {
			t.Fatalf("acquire slot %d returned nil", i)
		}
	}
	seen := make(map[*nativeWaveScratch]bool, len(held))
	for _, s := range held {
		if seen[s] {
			t.Fatalf("expected 4 distinct scratch instances, saw duplicate %p", s)
		}
		seen[s] = true
		releaseNativeWaveScratchForCache(c, s)
	}
	for i := range c.nativeWaveScratches {
		if got := c.nativeWaveScratches[i].Load(); !seen[got] {
			t.Fatalf("slot %d=%p not one of the 4 released scratches", i, got)
		}
	}

	// Deterministic 4-slot pipelined check: 4 simultaneous acquires must all hit
	// the cached slots with 0 sync.Pool misses across GC cycles.
	runtime.GC()
	runtime.GC()
	reacquired := make([]*nativeWaveScratch, len(c.nativeWaveScratches))
	for i := range reacquired {
		reacquired[i] = acquireNativeWaveScratchForCache(c)
		if !seen[reacquired[i]] {
			t.Fatalf("deterministic pipelined acquire %d missed 4-slot cache: got %p", i, reacquired[i])
		}
	}
	for _, s := range reacquired {
		releaseNativeWaveScratchForCache(c, s)
	}

	// Concurrent -race stress loop (without strict zero-miss assertion since a
	// single linear scan under goroutine preemption can transiently miss).
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for iter := 0; iter < 128; iter++ {
				s := acquireNativeWaveScratchForCache(c)
				runtime.Gosched()
				releaseNativeWaveScratchForCache(c, s)
			}
		}()
	}
	close(start)
	wg.Wait()

	// closeWithBudget must drain all 4 slots.
	if err := c.closeWithBudget(true); err != nil {
		t.Fatalf("closeWithBudget: %v", err)
	}
	for i := range c.nativeWaveScratches {
		if got := c.nativeWaveScratches[i].Load(); got != nil {
			t.Fatalf("slot %d retained scratch %p after closeWithBudget", i, got)
		}
	}
	// Release against a closed cache must never repopulate any slot.
	for _, s := range held {
		releaseNativeWaveScratchForCache(c, s)
	}
	for i := range c.nativeWaveScratches {
		if got := c.nativeWaveScratches[i].Load(); got != nil {
			t.Fatalf("closed cache accepted scratch %p into slot %d", got, i)
		}
	}
}

type w36RebaseIntoStub struct {
	*stubConcurrentWaveRebasePlan
	intoCalls     atomic.Int64
	seenDstCaps   []int
	lastUsedCap   int
	reencodedSize int
	stageErr      error
	combineCache  *cowCache
	mu            sync.Mutex
}

func (p *w36RebaseIntoStub) PrepareCombinedNativePrimaryRebaseBatch(
	_ backenddb.NativeSemanticState,
	_ *backenddb.Snapshot,
	_ []backenddb.NativePrimaryBatchCombinable,
	finalDoc func(uint64, []byte) ([]byte, bool),
	_ func(int, int, func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	if p.onCombine != nil {
		p.onCombine(finalDoc)
	}
	if p.combineCache != nil {
		lease, err := p.combineCache.budget.AdmitNativeBytes(uint64(unsafe.Sizeof(testSemanticState{})))
		if err != nil {
			return backenddb.NativeFinalizedPublication{}, err
		}
		st := newTestSemanticState(nil)
		st.refund = lease
		return backenddb.NativeFinalizedPublication{State: st}, nil
	}
	return backenddb.NativeFinalizedPublication{}, errors.New("stub stop after step A")
}

func (p *w36RebaseIntoStub) StageWaveRebasedIntentInto(
	intent *backenddb.CommandWALIntent,
	docs []backenddb.NativeWaveRebasedDoc,
	dst []byte,
) (backenddb.CommandWALPayloadBackup, bool, []byte, error) {
	p.intoCalls.Add(1)
	p.mu.Lock()
	p.seenDstCaps = append(p.seenDstCaps, cap(dst))
	p.mu.Unlock()
	if p.stageErr != nil {
		return backenddb.CommandWALPayloadBackup{}, false, dst, p.stageErr
	}
	if len(docs) == 0 || intent == nil {
		return backenddb.CommandWALPayloadBackup{}, false, dst, nil
	}
	want := p.reencodedSize
	if want <= 0 {
		want = 64
	}
	if cap(dst) < want {
		dst = make([]byte, want)
	} else {
		dst = dst[:want]
	}
	for i := range dst {
		dst[i] = byte(0x5a)
	}
	p.mu.Lock()
	p.lastUsedCap = cap(dst)
	p.mu.Unlock()
	backup, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(dst)
	if err != nil {
		return backenddb.CommandWALPayloadBackup{}, false, dst, err
	}
	return backup, true, dst, nil
}

func TestW36_ReencodePayloadBufs_ReuseCapGuardAndFallback(t *testing.T) {
	t.Run("cap_guard_drops_oversized_and_reslices_normal", func(t *testing.T) {
		cache, _ := nativeBridgeFixture(t, false)
		c := cache.cow
		s := acquireNativeWaveScratchForCache(c)
		normalBuf := make([]byte, 128, 4096)
		hugeBuf := make([]byte, 1024, (512<<10)+1)
		s.reencodePayloadBufs[0] = normalBuf
		s.reencodePayloadBufs[1] = hugeBuf
		normalPtr := &s.reencodePayloadBufs[0][:1][0]

		releaseNativeWaveScratchForCache(c, s)

		if len(s.reencodePayloadBufs[0]) != 0 || cap(s.reencodePayloadBufs[0]) != 4096 || &s.reencodePayloadBufs[0][:1][0] != normalPtr {
			t.Fatalf("normal reencodePayloadBufs[0] not resliced with backing preserved: len=%d cap=%d", len(s.reencodePayloadBufs[0]), cap(s.reencodePayloadBufs[0]))
		}
		if s.reencodePayloadBufs[1] != nil {
			t.Fatalf("oversized reencodePayloadBufs[1] cap=%d should be dropped to nil", cap(s.reencodePayloadBufs[1]))
		}
	})

	t.Run("reuse_across_consecutive_waves_and_preLSN_restore", func(t *testing.T) {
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
		c.writerMu.Lock()
		c.cut.logicalSeq = 1
		oldSem := c.cut.semanticRootSet
		c.cut.semanticRootSet = newTestSemanticState(nil)
		c.writerMu.Unlock()
		defer func() {
			c.writerMu.Lock()
			c.cut.semanticRootSet = oldSem
			c.writerMu.Unlock()
		}()

		const inc = uint64(7)
		hotKey := makeShardedKey8(4242)

		runWave := func(members int, reencSize int, failMember int, preLSNErr error) ([]*w36RebaseIntoStub, []*backenddb.CommandWALIntent, []int) {
			stubs := make([]*w36RebaseIntoStub, members)
			intents := make([]*backenddb.CommandWALIntent, members)
			origLens := make([]int, members)
			group := make([]*cowCombinerReq, members)
			for mi := 0; mi < members; mi++ {
				keys := make([]stubShardedKeySpec, 0, 128)
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       hotKey,
					stagedDoc: []byte("10"),
					rebasable: true,
					delta:     1,
				})
				for ck := 0; ck < 127; ck++ {
					keys = append(keys, stubShardedKeySpec{
						inc:       inc,
						key:       makeShardedKey8(uint64(10000 + mi*1000 + ck)),
						stagedDoc: []byte("1"),
						rebasable: true,
						delta:     1,
					})
				}
				base := newStubConcurrentWaveRebasePlan(true, keys, nil)
				stub := &w36RebaseIntoStub{
					stubConcurrentWaveRebasePlan: base,
					reencodedSize:                reencSize,
				}
				if preLSNErr != nil && mi == failMember {
					stub.stageErr = preLSNErr
				}
				stubs[mi] = stub

				intent := w30NewTrustedIntent(t, backend, 32+mi*10)
				intents[mi] = intent
				origLens[mi] = intent.PayloadBytes()

				b := db.NewBatch()
				defer b.Close()
				if err := b.AuthorizeCOWAppend(owner); err != nil {
					t.Fatal(err)
				}
				b.cowState.native = &cowNativeOwner{
					plan: &backenddb.NativePreparedPublication{
						StartSequence: 1,
						Dependencies:  base.deps,
						Effects:       base.effs,
						Reprepare:     stub,
					},
				}
				group[mi] = &cowCombinerReq{
					isNative:  true,
					b:         b,
					nativeReq: &cowNativeCommandWALRequest{intent: intent},
					done:      make(chan struct{}, 1),
				}
			}
			c.writerMu.Lock()
			db.executeNativeCOWFlatCombinerGroup(group)
			for _, r := range group[1:] {
				<-r.done
			}
			return stubs, intents, origLens
		}

		// Wave 1: populates scratch.reencodePayloadBufs[0] and then fails after Step A
		// (stub PrepareCombinedNativePrimaryRebaseBatch returns error), restoring intent payload.
		stubs1, intents1, origLens1 := runWave(2, 4096, -1, nil)
		if stubs1[1].intoCalls.Load() != 1 {
			t.Fatalf("wave 1 expected StageWaveRebasedIntentInto call on member 1, got %d", stubs1[1].intoCalls.Load())
		}
		if stubs1[1].stageCalls.Load() != 0 {
			t.Fatalf("wave 1 must not fall back to StageWaveRebasedIntent, got %d calls", stubs1[1].stageCalls.Load())
		}
		if got := intents1[1].PayloadBytes(); got != origLens1[1] {
			t.Fatalf("wave 1 pre-LSN fallback did not restore intent[1]: got len=%d want %d", got, origLens1[1])
		}

		// Wave 2: must reuse the cached scratch.reencodePayloadBufs[0] buffer (cap >= 4096).
		stubs2, intents2, origLens2 := runWave(2, 2048, -1, nil)
		if stubs2[1].intoCalls.Load() != 1 {
			t.Fatalf("wave 2 expected StageWaveRebasedIntentInto call on member 1, got %d", stubs2[1].intoCalls.Load())
		}
		if len(stubs2[1].seenDstCaps) != 1 || stubs2[1].seenDstCaps[0] < 4096 {
			t.Fatalf("wave 2 did not reuse reencodePayloadBufs[0]: seenDstCaps=%v want >=4096", stubs2[1].seenDstCaps)
		}
		if got := intents2[1].PayloadBytes(); got != origLens2[1] {
			t.Fatalf("wave 2 pre-LSN fallback did not restore intent[1]: got len=%d want %d", got, origLens2[1])
		}

		// Wave 3: 3-member wave where sibling member 1 succeeds (reEncoded=true) and
		// member 2 errors in StageWaveRebasedIntentInto; rollback must restore member 1.
		stubs3, intents3, origLens3 := runWave(3, 2048, 2, errors.New("boom"))
		if stubs3[1].intoCalls.Load() != 1 || stubs3[2].intoCalls.Load() != 1 {
			t.Fatalf("wave 3 expected StageWaveRebasedIntentInto calls on members 1 and 2, got %d and %d", stubs3[1].intoCalls.Load(), stubs3[2].intoCalls.Load())
		}
		if got := intents3[1].PayloadBytes(); got != origLens3[1] {
			t.Fatalf("wave 3 error fallback did not restore succeeded sibling intent[1]: got len=%d want %d", got, origLens3[1])
		}
		if got := intents3[2].PayloadBytes(); got != origLens3[2] {
			t.Fatalf("wave 3 error fallback corrupted failed intent[2]: got len=%d want %d", got, origLens3[2])
		}
	})
}

func TestW36_RestoreRebasedBackups_PartialAppendSkipsAssigned(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("requires GOMAXPROCS >= 2 for cowWaveWorkerPool")
	}
	cache, backend := nativeBridgeFixture(t, true)
	w10_5_SeedSemanticRoot(t, cache, backend)
	c := cache.cow
	owner := c.txnOwner
	if err := c.ensureTxnJournal(); err != nil {
		t.Fatal(err)
	}
	c.writerMu.Lock()
	c.cut.logicalSeq = 1
	c.writerMu.Unlock()

	const inc = uint64(7)
	hotKey := makeShardedKey8(5555)
	group := make([]*cowCombinerReq, 2)
	intents := make([]*backenddb.CommandWALIntent, 2)
	origLens := make([]int, 2)
	reencSize := 4096
	for mi := 0; mi < 2; mi++ {
		keys := make([]stubShardedKeySpec, 0, 128)
		keys = append(keys, stubShardedKeySpec{
			inc:       inc,
			key:       hotKey,
			stagedDoc: []byte("10"),
			rebasable: true,
			delta:     1,
		})
		for ck := 0; ck < 127; ck++ {
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       makeShardedKey8(uint64(20000 + mi*1000 + ck)),
				stagedDoc: []byte("1"),
				rebasable: true,
				delta:     1,
			})
		}
		base := newStubConcurrentWaveRebasePlan(true, keys, nil)
		stub := &w36RebaseIntoStub{
			stubConcurrentWaveRebasePlan: base,
			reencodedSize:                reencSize,
			combineCache:                 c,
		}
		intent := w30NewTrustedIntent(t, backend, 32+mi*16)
		intents[mi] = intent
		origLens[mi] = intent.PayloadBytes()

		b := cache.NewBatch()
		defer b.Close()
		if err := b.AuthorizeCOWAppend(owner); err != nil {
			t.Fatal(err)
		}
		b.cowState.native = &cowNativeOwner{
			plan: &backenddb.NativePreparedPublication{
				StartSequence: 1,
				Dependencies:  base.deps,
				Effects:       base.effs,
				Reprepare:     stub,
			},
		}
		group[mi] = &cowCombinerReq{
			isNative:  true,
			b:         b,
			nativeReq: &cowNativeCommandWALRequest{batch: b, intent: intent, owner: owner},
			done:      make(chan struct{}, 1),
		}
	}

	injectedErr := errors.New("w36 partial mid-append failure")
	cache.cowCombiner.onNativeWaveMidAppendForTest = func(memberIdx int) error {
		if memberIdx == 1 {
			return injectedErr
		}
		return nil
	}
	defer func() { cache.cowCombiner.onNativeWaveMidAppendForTest = nil }()

	c.writerMu.Lock()
	cache.executeNativeCOWFlatCombinerGroup(group)
	for _, r := range group[1:] {
		<-r.done
	}

	// Member 0 was assigned an LSN before member 1 failed; its payload must NOT be reverted.
	if intents[0].AssignedLSN() == 0 {
		t.Fatal("expected member 0 to have an assigned LSN")
	}
	if !errors.Is(group[0].err, injectedErr) {
		t.Fatalf("expected member 0 error %v, got %v", injectedErr, group[0].err)
	}
	// Member 1 was NOT assigned; poisonWave MUST have restored its original payload
	// before waking followers / releasing scratch (so it does not point at reencodePayloadBufs).
	if intents[1].AssignedLSN() != 0 {
		t.Fatalf("expected member 1 unassigned, got LSN=%d", intents[1].AssignedLSN())
	}
	if !group[1].fallbackStandalone {
		t.Fatal("expected member 1 marked fallbackStandalone on partial-append poison")
	}
	if got := intents[1].PayloadBytes(); got != origLens[1] {
		t.Fatalf("partial-append poisonWave did not restore unassigned intent[1]: got len=%d want %d (reencoded=%d)", got, origLens[1], reencSize)
	}
}
