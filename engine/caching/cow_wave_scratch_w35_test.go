package caching

import (
	"bytes"
	"fmt"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/txnhistory"
)

func TestNativeWaveScratchForCache_GCSurvivalCloseAndPointerClear(t *testing.T) {
	t.Run("survives_GC_and_clears_on_closeWithBudget", func(t *testing.T) {
		cache, _ := nativeBridgeFixture(t, false)
		c := cache.cow

		s := acquireNativeWaveScratchForCache(c)
		if s == nil {
			t.Fatal("acquireNativeWaveScratchForCache returned nil")
		}
		releaseNativeWaveScratchForCache(c, s)

		// Force multiple GC cycles; cache-pinned scratch must survive intact
		// unlike sync.Pool which GC clears.
		runtime.GC()
		runtime.GC()
		reused := acquireNativeWaveScratchForCache(c)
		if reused != s {
			t.Fatalf("expected cache-pinned scratch %p to survive GC, got %p", s, reused)
		}
		releaseNativeWaveScratchForCache(c, reused)

		if got := c.nativeWaveScratches[0].Load(); got != s {
			t.Fatalf("expected c.nativeWaveScratches[0]=%p before close, got %p", s, got)
		}

		// closeWithBudget must drop all pinned scratch references.
		if err := c.closeWithBudget(true); err != nil {
			t.Fatalf("closeWithBudget: %v", err)
		}
		for i := range c.nativeWaveScratches {
			if got := c.nativeWaveScratches[i].Load(); got != nil {
				t.Fatalf("expected c.nativeWaveScratches[%d]=nil after closeWithBudget, got %p", i, got)
			}
		}

		// Releasing against a closed cache must never repopulate nativeWaveScratches.
		releaseNativeWaveScratchForCache(c, s)
		for i := range c.nativeWaveScratches {
			if got := c.nativeWaveScratches[i].Load(); got != nil {
				t.Fatalf("expected closed cache to reject scratch retention in slot %d, got %p", i, got)
			}
		}
	})

	t.Run("oversized_pendingReencodes_discarded", func(t *testing.T) {
		cache, _ := nativeBridgeFixture(t, false)
		c := cache.cow

		s := &nativeWaveScratch{
			pointFlags:       make(map[nativeWavePointKey]uint8, 1),
			primaryState:     make(map[nativeWavePrimaryKey]nativeWavePrimaryState, 1),
			pendingReencodes: make([]nativeWavePendingReencode, 0, cowFlatCombinerMaxGroup+1),
		}
		s.inspectFn = s.inspectPrimaryKey

		releaseNativeWaveScratchForCache(c, s)
		if s.inspectFn != nil || s.pendingReencodes != nil {
			t.Fatalf("oversized pendingReencodes cap=%d did not discard scratch", cowFlatCombinerMaxGroup+1)
		}
		for i := range c.nativeWaveScratches {
			if got := c.nativeWaveScratches[i].Load(); got != nil {
				t.Fatalf("oversized scratch must not be stored on cache slot %d, got %p", i, got)
			}
		}
	})

	t.Run("clears_active_shard_slices_and_full_cap_trial_slices_and_keeps_buckets", func(t *testing.T) {
		cache, _ := nativeBridgeFixture(t, false)
		c := cache.cow

		s := acquireNativeWaveScratchForCache(c)
		// Populate shard slices with pointer-bearing values.
		s.shardedUniqueEffects[0] = append(s.shardedUniqueEffects[0][:0],
			txnhistory.Effect{Kind: txnhistory.PointEffect, Key: []byte("eff0")},
			txnhistory.Effect{Kind: txnhistory.PointEffect, Key: []byte("eff1")},
		)
		s.shardedRebasedDocs[0] = append(s.shardedRebasedDocs[0][:0],
			nativeWaveShardRebasedDoc{
				memberIdx: 1,
				doc:       backenddb.NativeWaveRebasedDoc{Incarnation: 7, Key: []byte("k0"), Doc: []byte("d0")},
			},
		)

		// Populate the 3 mid-wave resliced serial trial slices, then reslice them
		// to [:0] just like the per-member serial Step A loop does.
		s.trialPrimary = append(make([]nativeWavePrimaryKey, 0, 4),
			nativeWavePrimaryKey{incarnation: 1, key: "tp0"},
			nativeWavePrimaryKey{incarnation: 1, key: "tp1"},
		)
		s.trialPrimary = s.trialPrimary[:0]

		s.trialWorkingDocs = append(make([]nativeWaveWorkingDocEntry, 0, 4),
			nativeWaveWorkingDocEntry{key: nativeWavePrimaryKey{incarnation: 1, key: "tw0"}, doc: []byte("wd0")},
			nativeWaveWorkingDocEntry{key: nativeWavePrimaryKey{incarnation: 1, key: "tw1"}, doc: []byte("wd1")},
		)
		s.trialWorkingDocs = s.trialWorkingDocs[:0]

		s.memberRebasedDocs = append(make([]backenddb.NativeWaveRebasedDoc, 0, 4),
			backenddb.NativeWaveRebasedDoc{Incarnation: 1, Key: []byte("mk0"), Doc: []byte("md0")},
			backenddb.NativeWaveRebasedDoc{Incarnation: 1, Key: []byte("mk1"), Doc: []byte("md1")},
		)
		s.memberRebasedDocs = s.memberRebasedDocs[:0]

		s.trialPrimaryRebasable = append(make([]bool, 0, 4), true, false)

		// Retain preMembers bucket backing arrays.
		s.preMembers[0].depBuckets[1] = append(make([]nativeWaveBucketItem, 0, 16), nativeWaveBucketItem{idx: 1, hash: 1}, nativeWaveBucketItem{idx: 2, hash: 2}, nativeWaveBucketItem{idx: 3, hash: 3})
		s.preMembers[0].effBuckets[2] = append(make([]nativeWaveBucketItem, 0, 16), nativeWaveBucketItem{idx: 4, hash: 4}, nativeWaveBucketItem{idx: 5, hash: 5})
		s.preMembers[0].keyBuckets[3] = append(make([]nativeWaveBucketItem, 0, 16), nativeWaveBucketItem{idx: 6, hash: 6})
		depPtr := &s.preMembers[0].depBuckets[1][:1][0]
		effPtr := &s.preMembers[0].effBuckets[2][:1][0]
		keyPtr := &s.preMembers[0].keyBuckets[3][:1][0]

		releaseNativeWaveScratchForCache(c, s)

		// Verify active shard elements were zeroed.
		if len(s.shardedUniqueEffects[0]) != 0 {
			t.Fatalf("shardedUniqueEffects[0] len=%d want 0", len(s.shardedUniqueEffects[0]))
		}
		for i, e := range s.shardedUniqueEffects[0][:cap(s.shardedUniqueEffects[0])] {
			if e.Key != nil || e.End != nil {
				t.Fatalf("shardedUniqueEffects[0][%d] retained pointer: %+v", i, e)
			}
		}
		if len(s.shardedRebasedDocs[0]) != 0 {
			t.Fatalf("shardedRebasedDocs[0] len=%d want 0", len(s.shardedRebasedDocs[0]))
		}
		for i, rd := range s.shardedRebasedDocs[0][:cap(s.shardedRebasedDocs[0])] {
			if rd.doc.Key != nil || rd.doc.Doc != nil {
				t.Fatalf("shardedRebasedDocs[0][%d] retained pointer: %+v", i, rd)
			}
		}

		// Verify mid-wave resliced serial trial slices were cleared across full cap.
		if len(s.trialPrimary) != 0 {
			t.Fatalf("trialPrimary len=%d want 0", len(s.trialPrimary))
		}
		for i, tp := range s.trialPrimary[:cap(s.trialPrimary)] {
			if tp.key != "" || tp.incarnation != 0 {
				t.Fatalf("trialPrimary[%d] retained value beyond len: %+v", i, tp)
			}
		}
		if len(s.trialWorkingDocs) != 0 {
			t.Fatalf("trialWorkingDocs len=%d want 0", len(s.trialWorkingDocs))
		}
		for i, tw := range s.trialWorkingDocs[:cap(s.trialWorkingDocs)] {
			if tw.key.key != "" || tw.doc != nil {
				t.Fatalf("trialWorkingDocs[%d] retained pointer beyond len: %+v", i, tw)
			}
		}
		if len(s.memberRebasedDocs) != 0 {
			t.Fatalf("memberRebasedDocs len=%d want 0", len(s.memberRebasedDocs))
		}
		for i, mr := range s.memberRebasedDocs[:cap(s.memberRebasedDocs)] {
			if mr.Key != nil || mr.Doc != nil {
				t.Fatalf("memberRebasedDocs[%d] retained pointer beyond len: %+v", i, mr)
			}
		}
		if len(s.trialPrimaryRebasable) != 0 || cap(s.trialPrimaryRebasable) < 4 {
			t.Fatalf("trialPrimaryRebasable len=%d cap=%d want len=0 cap>=4", len(s.trialPrimaryRebasable), cap(s.trialPrimaryRebasable))
		}

		// Verify preMembers bucket capacities and backing arrays are retained.
		if len(s.preMembers[0].depBuckets[1]) != 0 || cap(s.preMembers[0].depBuckets[1]) < 16 || &s.preMembers[0].depBuckets[1][:1][0] != depPtr ||
			len(s.preMembers[0].effBuckets[2]) != 0 || cap(s.preMembers[0].effBuckets[2]) < 16 || &s.preMembers[0].effBuckets[2][:1][0] != effPtr ||
			len(s.preMembers[0].keyBuckets[3]) != 0 || cap(s.preMembers[0].keyBuckets[3]) < 16 || &s.preMembers[0].keyBuckets[3][:1][0] != keyPtr {
			t.Fatal("preMembers bucket backing arrays were not preserved")
		}
	})
}

func TestNativeWaveEffectCompare_MatchesTxnHistoryOrder(t *testing.T) {
	effects := []txnhistory.Effect{
		{Kind: txnhistory.PointEffect, Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 2, Domain: 1, Interpretation: 1}, Key: []byte("b")},
		{Kind: txnhistory.PointEffect, Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 2, Interpretation: 1}, Key: []byte("a")},
		{Kind: txnhistory.PointEffect, Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 2}, Key: []byte("a")},
		{Kind: txnhistory.PointEffect, Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}, Key: []byte("z")},
		{Kind: txnhistory.PointEffect, Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}, Key: []byte("a")},
		{Kind: txnhistory.PointEffect, Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}, Key: []byte{}},
		{Kind: txnhistory.PointEffect, Namespace: txnhistory.Namespace{Kind: txnhistory.CatalogNamespace}, Key: []byte("cat")},
		{Kind: txnhistory.PointEffect, Namespace: txnhistory.Namespace{Kind: txnhistory.RawNamespace}, Key: []byte("raw")},
	}
	wantOrder := []txnhistory.Effect{
		effects[7], // Raw
		effects[6], // Catalog
		effects[5], // Col 1, Dom 1, Interp 1, ""
		effects[4], // Col 1, Dom 1, Interp 1, "a"
		effects[3], // Col 1, Dom 1, Interp 1, "z"
		effects[2], // Col 1, Dom 1, Interp 2, "a"
		effects[1], // Col 1, Dom 2, Interp 1, "a"
		effects[0], // Col 2, Dom 1, Interp 1, "b"
	}

	got := slices.Clone(effects)
	slices.SortFunc(got, compareNativeWaveEffect)
	for i := range wantOrder {
		if got[i].Namespace != wantOrder[i].Namespace || !bytes.Equal(got[i].Key, wantOrder[i].Key) {
			t.Fatalf("idx %d: got=(%+v,%q) want=(%+v,%q)", i, got[i].Namespace, got[i].Key, wantOrder[i].Namespace, wantOrder[i].Key)
		}
	}

	// Verify antisymmetry / zero equality for nil vs empty keys.
	a := txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: wantOrder[2].Namespace, Key: nil}
	b := txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: wantOrder[2].Namespace, Key: []byte{}}
	if c := compareNativeWaveEffect(a, b); c != 0 {
		t.Fatalf("compareNativeWaveEffect(nil, empty)=%d want 0", c)
	}

	// Verify 16 sorted disjoint shards feed cleanly into txnhistory.PrepareEffects.
	var shards [cowNativeStepAShards][]txnhistory.Effect
	ns1 := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	ns2 := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 2, Domain: 1, Interpretation: 1}
	for i := 0; i < 256; i++ {
		ns := ns1
		if i%3 == 0 {
			ns = ns2
		}
		k := []byte(fmt.Sprintf("k%04d", 255-i))
		sh := nativeWaveKeyShard(ns.Collection, k)
		shards[sh] = append(shards[sh], txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: ns, Key: k})
	}
	var combined []txnhistory.Effect
	for sh := 0; sh < cowNativeStepAShards; sh++ {
		slices.SortFunc(shards[sh], compareNativeWaveEffect)
		combined = append(combined, shards[sh]...)
	}
	j, err := txnhistory.New(1024, 16<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	p, err := j.PrepareEffects(nil, nil, false, combined)
	if err != nil {
		t.Fatalf("PrepareEffects failed on 16 sorted runs: %v", err)
	}
	p.Cancel()
}

func TestCOWNativePressureGenRolloverInFlight_NonConvoying(t *testing.T) {
	t.Run("fast_returns_only_when_genRolloverInFlight_true_and_no_other_pressure", func(t *testing.T) {
		limits := cowNativePressureTestLimits()
		cache, _ := nativeDurableBridgeFixtureWithLimits(t, limits)
		cowNativePressureEnableAsyncDrainWithoutWorker(t, cache)
		c := cache.cow

		var pressure atomic.Pointer[backenddb.NativeSemanticProducerPressure]
		p := backenddb.NativeSemanticProducerPressure{
			GenerationUnderPressure: true,
			ConstructionBytes:       0,
			MaxInFlightBytes:        limits.MaxInFlightBytes,
			MaxTotalBytes:           limits.MaxTotalBytes,
			MaxSources:              limits.MaxSources,
		}
		pressure.Store(&p)

		enteredObserve := make(chan struct{}, 4)
		cowNativePressureInstallObserver(cache, func(*backenddb.Snapshot) (backenddb.NativeSemanticProducerPressure, error) {
			select {
			case enteredObserve <- struct{}{}:
			default:
			}
			return *pressure.Load(), nil
		})

		// Hold nativePressureMu externally to simulate another goroutine running
		// rolloverCOWForFlushProjected.
		c.nativePressureMu.Lock()
		muHeld := true
		defer func() {
			if muHeld {
				c.nativePressureMu.Unlock()
			}
		}()

		// 1. genRolloverInFlight=false MUST block on nativePressureMu.
		c.genRolloverInFlight.Store(false)
		blockedDone := make(chan error, 1)
		go func() {
			_, err := cache.PrepareNativeProducerObservation()
			blockedDone <- err
		}()
		select {
		case <-enteredObserve:
		case <-time.After(withRaceTimeout(2 * time.Second)):
			t.Fatal("blocked caller did not reach observer")
		}
		select {
		case err := <-blockedDone:
			t.Fatalf("expected caller to block when genRolloverInFlight=false, returned early err=%v", err)
		case <-time.After(withRaceTimeout(80 * time.Millisecond)):
		}

		// 2. genRolloverInFlight=true with ConstructionBytes==0 and no hard/non-reservation
		//    pressure MUST fast-return immediately without waiting for nativePressureMu.
		c.genRolloverInFlight.Store(true)
		fastDone := make(chan backenddb.NativeProducerObservation, 1)
		fastErr := make(chan error, 1)
		go func() {
			obs, err := cache.PrepareNativeProducerObservation()
			if err != nil {
				fastErr <- err
				return
			}
			fastDone <- obs
		}()
		select {
		case err := <-fastErr:
			t.Fatalf("fast-return caller errored: %v", err)
		case obs := <-fastDone:
			if !obs.UnderPressure {
				t.Fatalf("expected UnderPressure=true on observed generation pressure, got %+v", obs)
			}
		case <-time.After(withRaceTimeout(2 * time.Second)):
			t.Fatal("expected fast return when genRolloverInFlight=true and no other pressure")
		}

		// 3. genRolloverInFlight=true with ConstructionBytes!=0 MUST still block.
		p2 := p
		p2.ConstructionBytes = limits.MaxInFlightBytes // hard construction pressure
		pressure.Store(&p2)
		constBlockedDone := make(chan error, 1)
		go func() {
			_, err := cache.PrepareNativeProducerObservation()
			constBlockedDone <- err
		}()
		select {
		case err := <-constBlockedDone:
			t.Fatalf("expected caller to block when ConstructionBytes!=0, returned early err=%v", err)
		case <-time.After(withRaceTimeout(80 * time.Millisecond)):
		}

		// 4. genRolloverInFlight=true with hard byte pressure MUST still block.
		pressure.Store(&p)
		hard := limits.MaxInFlightBytes - limits.MaxInFlightBytes/8
		hardLease := acquireReservedToTarget(t, c.budget, hard+64<<10)
		defer hardLease.Close()
		hardBlockedDone := make(chan error, 1)
		go func() {
			_, err := cache.PrepareNativeProducerObservation()
			hardBlockedDone <- err
		}()
		select {
		case err := <-hardBlockedDone:
			t.Fatalf("expected caller to block under hard byte pressure, returned early err=%v", err)
		case <-time.After(withRaceTimeout(80 * time.Millisecond)):
		}

		// Release pressure and mutex so all blocked callers drain cleanly.
		hardLease.Close()
		zeroP := backenddb.NativeSemanticProducerPressure{}
		pressure.Store(&zeroP)
		c.genRolloverInFlight.Store(false)
		c.nativePressureMu.Unlock()
		muHeld = false

		for name, ch := range map[string]chan error{
			"blocked_false_flag":    blockedDone,
			"blocked_construction":  constBlockedDone,
			"blocked_hard_pressure": hardBlockedDone,
		} {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
			case <-time.After(withRaceTimeout(2 * time.Second)):
				t.Fatalf("%s did not unblock after releasing nativePressureMu", name)
			}
		}
	})
}
