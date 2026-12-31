package caching

import (
	"bytes"
	"errors"
	"math/rand"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/txnhistory"
)

func TestW37_3_SortNativeWaveEffectsParity(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	makeEffects := func(n int, pattern string) []txnhistory.Effect {
		out := make([]txnhistory.Effect, n)
		for i := 0; i < n; i++ {
			var (
				kind       = txnhistory.NamespaceKind(rng.Intn(2))
				collection = uint64(rng.Intn(3))
				domain     = uint64(rng.Intn(3))
				interp     = uint64(rng.Intn(2))
				keyNum     = uint64(rng.Intn(max(1, n/2+1)))
			)
			switch pattern {
			case "all_equal":
				kind, collection, domain, interp, keyNum = txnhistory.CollectionNamespace, 7, 1, 1, 42
			case "sorted":
				kind, collection, domain, interp, keyNum = txnhistory.CollectionNamespace, 7, 1, 1, uint64(i)
			case "reversed":
				kind, collection, domain, interp, keyNum = txnhistory.CollectionNamespace, 7, 1, 1, uint64(n-i)
			case "same_ns_dups":
				kind, collection, domain, interp = txnhistory.CollectionNamespace, 7, 1, 1
				keyNum = uint64(rng.Intn(8))
			}
			out[i] = txnhistory.Effect{
				Namespace: txnhistory.Namespace{
					Kind:           kind,
					Collection:     collection,
					Domain:         domain,
					Interpretation: interp,
				},
				Kind: txnhistory.PointEffect,
				Key:  makeShardedKey8(keyNum),
			}
		}
		return out
	}

	sizes := []int{0, 1, 2, 20, 24, 25, 100, 1000}
	patterns := []string{"random", "all_equal", "sorted", "reversed", "same_ns_dups"}
	for _, n := range sizes {
		for _, pat := range patterns {
			got := makeEffects(n, pat)
			want := slices.Clone(got)
			sortNativeWaveEffects(got)
			slices.SortFunc(want, compareNativeWaveEffect)
			for i := range want {
				if compareNativeWaveEffect(got[i], want[i]) != 0 {
					t.Fatalf("size=%d pat=%s idx=%d: got=(%+v,%x) want=(%+v,%x)",
						n, pat, i, got[i].Namespace, got[i].Key, want[i].Namespace, want[i].Key)
				}
			}
		}
	}
}

type stubConcurrentIntoWavePlan struct {
	*stubConcurrentWaveRebasePlan
	intoCalls      atomic.Int64
	sawNonNilDst   atomic.Int64
	sawNilDst      atomic.Int64
	forceHeapSlice bool
	nonZeroOffset  bool
	intoErr        error
}

func (p *stubConcurrentIntoWavePlan) RebaseWavePointConcurrentInto(dst []byte, inc uint64, key, workingDoc []byte) ([]byte, bool, error) {
	p.intoCalls.Add(1)
	if dst != nil {
		p.sawNonNilDst.Add(1)
	} else {
		p.sawNilDst.Add(1)
	}
	if p.intoErr != nil {
		return nil, false, p.intoErr
	}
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
	var next []byte
	if len(workingDoc) > 4096 {
		// Oversized doc path: preserve length while bumping first byte.
		next = append([]byte(nil), workingDoc...)
		next[0]++
	} else {
		v, err := strconv.ParseInt(string(workingDoc), 10, 64)
		if err != nil {
			return nil, false, err
		}
		formatted := strconv.FormatInt(v+ks.delta, 10)
		if p.forceHeapSlice || dst == nil || cap(dst) < len(formatted)+2 {
			next = []byte(formatted)
		} else if p.nonZeroOffset {
			buf := dst[:len(formatted)+2]
			buf[0], buf[1] = 'X', 'Y'
			copy(buf[2:], formatted)
			next = buf[2 : len(formatted)+2]
		} else {
			next = append(dst[:0], formatted...)
		}
	}
	return next, true, nil
}

func TestW37_3_PartialWaveSkipsJournalFailedMember(t *testing.T) {
	const inc = uint64(7)
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	hotKey := makeShardedKey8(10)
	conflictKey := makeShardedKey8(20)
	member0ColdKey := makeShardedKey8(4000)

	plans := make([]*stubConcurrentWaveRebasePlan, 4)
	for mi := 0; mi < 4; mi++ {
		keys := make([]stubShardedKeySpec, 0, 50)
		var extraDeps []txnhistory.Dependency
		if mi == 0 {
			// Non-rebasable dependency changed in journal -> journalFailed=true.
			// Must be skipped via shardedSkipped without aborting sharded Step A
			// for healthy members 1..3.
			extraDeps = append(extraDeps, txnhistory.Dependency{
				Namespace: primaryNS,
				Kind:      txnhistory.PointEffect,
				Key:       conflictKey,
			})
		} else {
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       hotKey,
				stagedDoc: []byte("10"),
				liveDoc:   []byte("10"),
				rebasable: true,
				delta:     int64(mi),
			})
		}
		for ck := 0; ck < 49; ck++ {
			id := uint64(4000 + mi*100 + ck)
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       makeShardedKey8(id),
				stagedDoc: []byte("1"),
				rebasable: true,
				delta:     1,
			})
		}
		plans[mi] = newStubConcurrentWaveRebasePlan(true, keys, extraDeps)
	}

	changed := []txnhistory.Effect{
		{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: conflictKey},
		{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey},
	}
	combined, fallbacks, finalDocs := runShardedStepATestWave(t, plans, changed)
	if !combined {
		t.Fatal("expected healthy members 1..3 to combine via partial sharded Step A")
	}
	// Note: PrepareCombinedNativePrimaryRebaseBatch returns "stub stop after step A",
	// so accepted members also receive fallbackStandalone=true *after* onCombine runs.
	// Verify exact Step A admission via stageCalls/concRebaseCalls/finalDocs.
	if !fallbacks[0] {
		t.Fatal("expected journalFailed member 0 to be marked fallbackStandalone")
	}
	if plans[0].concRebaseCalls.Load() != 0 || plans[0].serialRebaseCalls.Load() != 0 || plans[0].stageCalls.Load() != 0 {
		t.Fatalf("expected skipped member 0 to skip Step A completely, got conc=%d serial=%d stage=%d",
			plans[0].concRebaseCalls.Load(), plans[0].serialRebaseCalls.Load(), plans[0].stageCalls.Load())
	}
	if _, leaked := finalDocs[string(member0ColdKey)]; leaked {
		t.Fatalf("skipped member 0 key leaked into combined finalDocs: %q", finalDocs[string(member0ColdKey)])
	}
	for mi := 1; mi < 4; mi++ {
		if plans[mi].concRebaseCalls.Load() == 0 {
			t.Fatalf("expected healthy member %d to run concurrent rebase in sharded Step A", mi)
		}
		if plans[mi].serialRebaseCalls.Load() != 0 {
			t.Fatalf("expected healthy member %d to avoid serial rebase, got %d", mi, plans[mi].serialRebaseCalls.Load())
		}
		if plans[mi].stageCalls.Load() == 0 {
			t.Fatalf("expected healthy member %d to stage rebased doc from partial sharded wave", mi)
		}
	}
	if got := string(finalDocs[string(hotKey)]); got != "16" {
		t.Fatalf("hotKey final doc=%q want %q", got, "16")
	}
	var totalHotLookups int64
	for mi := 1; mi < 4; mi++ {
		totalHotLookups += plans[mi].lookupCalls.Load()
	}
	if totalHotLookups != 1 {
		t.Fatalf("expected deferred lookup to run ONCE for shared hot key across 3 members, got %d", totalHotLookups)
	}
}

func TestW37_3_DeferredLookupSerialStepAFallback(t *testing.T) {
	const inc = uint64(7)
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	hotKey := makeShardedKey8(77)
	deferredOnlyKey := makeShardedKey8(78)

	t.Run("mixed_wave_rebases_via_serial_deferred_branch", func(t *testing.T) {
		plans := make([]*stubConcurrentWaveRebasePlan, 3)
		for mi := 0; mi < 3; mi++ {
			keys := []stubShardedKeySpec{{
				inc:       inc,
				key:       hotKey,
				stagedDoc: []byte("10"),
				liveDoc:   []byte("100"),
				rebasable: true,
				delta:     int64(mi + 1),
			}}
			if mi == 1 {
				// Key touched ONLY by concurrent member 1 so serial Step A
				// directly exercises the !inWorking && pm.deferredRebaseLookup branch.
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       deferredOnlyKey,
					stagedDoc: []byte("20"),
					liveDoc:   []byte("200"),
					rebasable: true,
					delta:     2,
				})
			}
			// Member 0 is non-concurrent -> forces serial Step A fallback while
			// members 1..2 have pm.deferredRebaseLookup == true.
			plans[mi] = newStubConcurrentWaveRebasePlan(mi != 0, keys, nil)
		}
		changed := []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey},
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: deferredOnlyKey},
		}
		combined, _, finalDocs := runShardedStepATestWave(t, plans, changed)
		if !combined {
			t.Fatal("expected mixed wave to combine via serial Step A fallback")
		}
		for mi := 0; mi < 3; mi++ {
			if plans[mi].concRebaseCalls.Load() != 0 {
				t.Fatalf("expected member %d to avoid concurrent rebase in serial fallback", mi)
			}
			if plans[mi].serialRebaseCalls.Load() == 0 {
				t.Fatalf("expected member %d to execute serial rebase", mi)
			}
		}
		if plans[1].lookupCalls.Load() != 1 {
			t.Fatalf("expected deferred member 1 to look up deferredOnlyKey once in serial Step A, got %d", plans[1].lookupCalls.Load())
		}
		// 100 + 1 + 2 + 3 = 106; 200 + 2 = 202.
		if got := string(finalDocs[string(hotKey)]); got != "106" {
			t.Fatalf("hotKey final doc=%q want %q", got, "106")
		}
		if got := string(finalDocs[string(deferredOnlyKey)]); got != "202" {
			t.Fatalf("deferredOnlyKey final doc=%q want %q", got, "202")
		}
	})

	t.Run("deferred_lookup_error_falls_back_member", func(t *testing.T) {
		badKey := makeShardedKey8(79)
		plans := make([]*stubConcurrentWaveRebasePlan, 3)
		for mi := 0; mi < 3; mi++ {
			keys := []stubShardedKeySpec{{
				inc:       inc,
				key:       hotKey,
				stagedDoc: []byte("10"),
				liveDoc:   []byte("50"),
				rebasable: true,
				delta:     int64(mi + 1),
			}}
			if mi == 1 {
				// Distinct changed key so member 1 actually enters the
				// !inWorking && pm.deferredRebaseLookup LookupPrimaryDoc path.
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       badKey,
					stagedDoc: []byte("99"),
					rebasable: true,
					delta:     1,
					lookupErr: errors.New("boom"),
				})
			}
			plans[mi] = newStubConcurrentWaveRebasePlan(mi != 0, keys, nil)
		}
		changed := []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey},
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: badKey},
		}
		combined, fallbacks, finalDocs := runShardedStepATestWave(t, plans, changed)
		if !combined {
			t.Fatal("expected healthy members to combine")
		}
		if !fallbacks[1] || plans[1].stageCalls.Load() != 0 {
			t.Fatalf("expected member 1 with deferred LookupPrimaryDoc error to fall back, got fallback=%v stageCalls=%d",
				fallbacks[1], plans[1].stageCalls.Load())
		}
		if _, leaked := finalDocs[string(badKey)]; leaked {
			t.Fatalf("badKey leaked into combined finalDocs: %q", finalDocs[string(badKey)])
		}
		if got := string(finalDocs[string(hotKey)]); got != "54" {
			t.Fatalf("hotKey final doc=%q want %q (50+1+3)", got, "54")
		}
	})
}

func runShardedStepATestWaveWithPlans(
	t *testing.T,
	rawPlans []backenddb.NativeLogicalPlan,
	stubs []*stubConcurrentWaveRebasePlan,
	changedEffects []txnhistory.Effect,
) (combined bool, fallbacks []bool, combinedDocs map[string][]byte) {
	t.Helper()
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
	var combinedCount atomic.Int64
	for _, s := range stubs {
		s.onCombine = func(finalDoc func(uint64, []byte) ([]byte, bool)) {
			combinedCount.Add(1)
			mu.Lock()
			defer mu.Unlock()
			for _, pp := range stubs {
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

	group := make([]*cowCombinerReq, len(rawPlans))
	for i, rp := range rawPlans {
		b := db.NewBatch()
		defer b.Close()
		if err := b.AuthorizeCOWAppend(owner); err != nil {
			c.writerMu.Unlock()
			t.Fatal(err)
		}
		b.cowState.native = &cowNativeOwner{
			plan: &backenddb.NativePreparedPublication{
				StartSequence: 1,
				Dependencies:  stubs[i].deps,
				Effects:       stubs[i].effs,
				Reprepare:     rp,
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
	return combinedCount.Load() > 0, fallbacks, combinedDocs
}

func TestW37_3_RebaseIntoSlab_PackNoAliasAndFallbacks(t *testing.T) {
	const inc = uint64(7)
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	hotKey := makeShardedKey8(88)
	bigKey := makeShardedKey8(99)

	t.Run("packs_into_slab_without_aliasing", func(t *testing.T) {
		rawPlans := make([]backenddb.NativeLogicalPlan, 3)
		stubs := make([]*stubConcurrentWaveRebasePlan, 3)
		intos := make([]*stubConcurrentIntoWavePlan, 3)
		for mi := 0; mi < 3; mi++ {
			keys := make([]stubShardedKeySpec, 0, 50)
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       hotKey,
				stagedDoc: []byte("10"),
				liveDoc:   []byte("10"),
				rebasable: true,
				delta:     int64(mi + 1),
			})
			for ck := 0; ck < 49; ck++ {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       makeShardedKey8(uint64(5000 + mi*100 + ck)),
					stagedDoc: []byte("1"),
					rebasable: true,
					delta:     1,
				})
			}
			stubs[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
			intos[mi] = &stubConcurrentIntoWavePlan{stubConcurrentWaveRebasePlan: stubs[mi]}
			rawPlans[mi] = intos[mi]
		}
		changed := []txnhistory.Effect{{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey}}
		combined, _, finalDocs := runShardedStepATestWaveWithPlans(t, rawPlans, stubs, changed)
		if !combined {
			t.Fatal("expected sharded wave with Into plans to combine")
		}
		for mi := 0; mi < 3; mi++ {
			if intos[mi].intoCalls.Load() == 0 || intos[mi].sawNonNilDst.Load() == 0 {
				t.Fatalf("expected member %d to use RebaseWavePointConcurrentInto with non-nil slab dst", mi)
			}
			if stubs[mi].concRebaseCalls.Load() != 0 || stubs[mi].serialRebaseCalls.Load() != 0 {
				t.Fatalf("expected Into path to skip non-Into rebase methods on member %d", mi)
			}
			if stubs[mi].stageCalls.Load() == 0 {
				t.Fatalf("expected member %d to stage rebased doc", mi)
			}
		}
		if got := string(finalDocs[string(hotKey)]); got != "16" {
			t.Fatalf("hotKey final doc=%q want %q", got, "16")
		}
		if gotLookups := stubs[0].lookupCalls.Load() + stubs[1].lookupCalls.Load() + stubs[2].lookupCalls.Load(); gotLookups != 1 {
			t.Fatalf("expected single deferred lookup on shared hotKey, got %d", gotLookups)
		}
		// Staged docs returned by rebaseIntoSlab must be 3-index capped (cap == len),
		// preserve sequential values ("11", "13", "16"), and never overlap.
		var hotDocs [][]byte
		for mi := 0; mi < 3; mi++ {
			for _, sd := range stubs[mi].stagedDocs {
				if bytes.Equal(sd.Key, hotKey) {
					if cap(sd.Doc) != len(sd.Doc) {
						t.Fatalf("member %d staged doc not 3-index capped: len=%d cap=%d", mi, len(sd.Doc), cap(sd.Doc))
					}
					hotDocs = append(hotDocs, sd.Doc)
				}
			}
		}
		if len(hotDocs) != 3 {
			t.Fatalf("expected 3 staged hotKey docs, got %d", len(hotDocs))
		}
		wantSeq := []string{"11", "13", "16"}
		for i, want := range wantSeq {
			if string(hotDocs[i]) != want {
				t.Fatalf("staged hotDocs[%d]=%q want %q", i, hotDocs[i], want)
			}
			for j := i + 1; j < len(hotDocs); j++ {
				if byteSlicesOverlap(hotDocs[i], hotDocs[j]) {
					t.Fatalf("slab slices %d and %d overlapped (%q vs %q)", i, j, hotDocs[i], hotDocs[j])
				}
			}
		}
	})

	t.Run("non_dst_and_oversized_doc_paths", func(t *testing.T) {
		bigDoc := bytes.Repeat([]byte{'A'}, 4200)
		rawPlans := make([]backenddb.NativeLogicalPlan, 2)
		stubs := make([]*stubConcurrentWaveRebasePlan, 2)
		intos := make([]*stubConcurrentIntoWavePlan, 2)
		for mi := 0; mi < 2; mi++ {
			keys := make([]stubShardedKeySpec, 0, 50)
			keys = append(keys,
				stubShardedKeySpec{
					inc:       inc,
					key:       hotKey,
					stagedDoc: []byte("10"),
					liveDoc:   []byte("10"),
					rebasable: true,
					delta:     1,
				},
				stubShardedKeySpec{
					inc:       inc,
					key:       bigKey,
					stagedDoc: bigDoc,
					liveDoc:   bigDoc,
					rebasable: true,
					delta:     1,
				},
			)
			for ck := 0; ck < 48; ck++ {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       makeShardedKey8(uint64(6000 + mi*100 + ck)),
					stagedDoc: []byte("1"),
					rebasable: true,
					delta:     1,
				})
			}
			stubs[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
			intos[mi] = &stubConcurrentIntoWavePlan{
				stubConcurrentWaveRebasePlan: stubs[mi],
				forceHeapSlice:               mi == 0,
			}
			rawPlans[mi] = intos[mi]
		}
		changed := []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey},
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: bigKey},
		}
		combined, _, finalDocs := runShardedStepATestWaveWithPlans(t, rawPlans, stubs, changed)
		if !combined {
			t.Fatal("expected clean combine")
		}
		if got := string(finalDocs[string(hotKey)]); got != "12" {
			t.Fatalf("hotKey=%q want %q", got, "12")
		}
		if got := finalDocs[string(bigKey)]; len(got) != len(bigDoc) || got[0] != 'C' {
			t.Fatalf("bigKey len=%d first=%q want len=%d first='C'", len(got), got[:1], len(bigDoc))
		}
		if intos[0].sawNilDst.Load()+intos[1].sawNilDst.Load() == 0 {
			t.Fatal("expected oversized doc (>4096B) to pass nil dst to RebaseWavePointConcurrentInto")
		}
	})

	t.Run("non_zero_offset_dst_cloned_no_overwrite", func(t *testing.T) {
		rawPlans := make([]backenddb.NativeLogicalPlan, 3)
		stubs := make([]*stubConcurrentWaveRebasePlan, 3)
		intos := make([]*stubConcurrentIntoWavePlan, 3)
		for mi := 0; mi < 3; mi++ {
			keys := make([]stubShardedKeySpec, 0, 50)
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       hotKey,
				stagedDoc: []byte("10"),
				liveDoc:   []byte("10"),
				rebasable: true,
				delta:     int64(mi + 1),
			})
			for ck := 0; ck < 49; ck++ {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       makeShardedKey8(uint64(8000 + mi*100 + ck)),
					stagedDoc: []byte("1"),
					rebasable: true,
					delta:     1,
				})
			}
			stubs[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
			intos[mi] = &stubConcurrentIntoWavePlan{
				stubConcurrentWaveRebasePlan: stubs[mi],
				nonZeroOffset:                true,
			}
			rawPlans[mi] = intos[mi]
		}
		changed := []txnhistory.Effect{{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey}}
		combined, _, finalDocs := runShardedStepATestWaveWithPlans(t, rawPlans, stubs, changed)
		if !combined {
			t.Fatal("expected sharded wave with non-zero-offset Into plans to combine")
		}
		if got := string(finalDocs[string(hotKey)]); got != "16" {
			t.Fatalf("hotKey final doc=%q want %q", got, "16")
		}
		var hotDocs [][]byte
		for mi := 0; mi < 3; mi++ {
			for _, sd := range stubs[mi].stagedDocs {
				if bytes.Equal(sd.Key, hotKey) {
					hotDocs = append(hotDocs, sd.Doc)
				}
			}
		}
		if len(hotDocs) != 3 {
			t.Fatalf("expected 3 staged hotKey docs, got %d", len(hotDocs))
		}
		wantSeq := []string{"11", "13", "16"}
		for i, want := range wantSeq {
			if string(hotDocs[i]) != want {
				t.Fatalf("staged hotDocs[%d]=%q want %q (slab overwritten!)", i, hotDocs[i], want)
			}
			for j := i + 1; j < len(hotDocs); j++ {
				if byteSlicesOverlap(hotDocs[i], hotDocs[j]) {
					t.Fatalf("cloned non-zero-offset slices %d and %d overlapped (%q vs %q)", i, j, hotDocs[i], hotDocs[j])
				}
			}
		}
	})

	t.Run("into_error_falls_back_to_serial_step_a", func(t *testing.T) {
		rawPlans := make([]backenddb.NativeLogicalPlan, 2)
		stubs := make([]*stubConcurrentWaveRebasePlan, 2)
		intos := make([]*stubConcurrentIntoWavePlan, 2)
		for mi := 0; mi < 2; mi++ {
			keys := make([]stubShardedKeySpec, 0, 50)
			keys = append(keys, stubShardedKeySpec{
				inc:       inc,
				key:       hotKey,
				stagedDoc: []byte("10"),
				liveDoc:   []byte("10"),
				rebasable: true,
				delta:     int64(mi + 1),
			})
			for ck := 0; ck < 49; ck++ {
				keys = append(keys, stubShardedKeySpec{
					inc:       inc,
					key:       makeShardedKey8(uint64(7000 + mi*100 + ck)),
					stagedDoc: []byte("1"),
					rebasable: true,
					delta:     1,
				})
			}
			stubs[mi] = newStubConcurrentWaveRebasePlan(true, keys, nil)
			var err error
			if mi == 0 {
				err = errors.New("simulated concurrent into failure")
			}
			intos[mi] = &stubConcurrentIntoWavePlan{
				stubConcurrentWaveRebasePlan: stubs[mi],
				intoErr:                      err,
			}
			rawPlans[mi] = intos[mi]
		}
		changed := []txnhistory.Effect{{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey}}
		combined, _, finalDocs := runShardedStepATestWaveWithPlans(t, rawPlans, stubs, changed)
		if !combined {
			t.Fatal("expected serial Step A fallback to combine after Into error")
		}
		if got := string(finalDocs[string(hotKey)]); got != "13" {
			t.Fatalf("hotKey=%q want %q", got, "13")
		}
		if stubs[0].serialRebaseCalls.Load() == 0 {
			t.Fatal("expected serial Step A fallback to invoke RebaseWavePoint after Into error")
		}
	})
}
