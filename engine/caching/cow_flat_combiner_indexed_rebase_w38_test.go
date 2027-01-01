package caching

import (
	"bytes"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/txnhistory"
)

func TestW38_SortNativeWaveEffectsParity(t *testing.T) {
	nsBase := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	makeSameNS := func(n int) []txnhistory.Effect {
		out := make([]txnhistory.Effect, n)
		for i := 0; i < n; i++ {
			// Deterministic pseudo-shuffled keys including duplicates.
			v := (i*73 + 19) % max(n-1, 1)
			out[i] = txnhistory.Effect{
				Kind:      txnhistory.PointEffect,
				Namespace: nsBase,
				Key:       []byte(fmt.Sprintf("k-%06d", v)),
			}
		}
		return out
	}
	makeMultiNS := func(n int) []txnhistory.Effect {
		out := make([]txnhistory.Effect, n)
		for i := 0; i < n; i++ {
			v := (i*97 + 13) % n
			out[i] = txnhistory.Effect{
				Kind: txnhistory.PointEffect,
				Namespace: txnhistory.Namespace{
					Kind:           txnhistory.NamespaceKind(v % 3),
					Collection:     uint64((v / 3) % 4),
					Domain:         uint64((v / 12) % 3),
					Interpretation: uint64((v / 36) % 2),
				},
				Key: []byte(fmt.Sprintf("k-%04d", (n-i)%17)),
			}
		}
		return out
	}
	makeReverseSameNS := func(n int) []txnhistory.Effect {
		out := make([]txnhistory.Effect, n)
		for i := 0; i < n; i++ {
			out[i] = txnhistory.Effect{
				Kind:      txnhistory.PointEffect,
				Namespace: nsBase,
				Key:       []byte(fmt.Sprintf("k-%06d", n-1-i)),
			}
		}
		return out
	}

	cases := []struct {
		name string
		in   []txnhistory.Effect
	}{
		{"empty", nil},
		{"single", makeSameNS(1)},
		{"same_ns_small_16", makeSameNS(16)},
		{"same_ns_small_24", makeSameNS(24)},
		{"same_ns_large_250", makeSameNS(250)},
		{"same_ns_reverse_200", makeReverseSameNS(200)},
		{"multi_ns_small_16", makeMultiNS(16)},
		{"multi_ns_large_250", makeMultiNS(250)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := append([]txnhistory.Effect(nil), tc.in...)
			want := append([]txnhistory.Effect(nil), tc.in...)
			sortNativeWaveEffects(got)
			slices.SortFunc(want, compareNativeWaveEffect)
			if len(got) != len(want) {
				t.Fatalf("len=%d want=%d", len(got), len(want))
			}
			for i := range got {
				if got[i].Namespace != want[i].Namespace || !bytes.Equal(got[i].Key, want[i].Key) {
					t.Fatalf("idx=%d got=(%+v,%q) want=(%+v,%q)", i, got[i].Namespace, got[i].Key, want[i].Namespace, want[i].Key)
				}
			}
		})
	}
}

type stubIndexedIntoWavePlan struct {
	*stubConcurrentIntoWavePlan
	idxOffset       int32
	nonZeroOffset   bool
	clobberTail     bool
	clobberedTail   atomic.Bool
	inspectIdxCalls atomic.Int64
	byIndexCalls    atomic.Int64
	mu              sync.Mutex
	seenEntryIdxs   []int32
	emittedEntryIdx map[string]int32
}

func (p *stubIndexedIntoWavePlan) InspectNativePointRebaseIndexed(latest backenddb.NativeSemanticState, visit func(incarnation uint64, key, stagedDoc []byte, entryIdx int32) bool) bool {
	p.inspectIdxCalls.Add(1)
	p.mu.Lock()
	p.emittedEntryIdx = make(map[string]int32, len(p.keys))
	p.mu.Unlock()
	ok := true
	for i := range p.keys {
		ks := &p.keys[i]
		if ks.depOnly {
			continue
		}
		entryIdx := int32(-1)
		if ks.rebasable {
			entryIdx = p.idxOffset + int32(i)
		}
		p.mu.Lock()
		p.emittedEntryIdx[string(ks.key)] = entryIdx
		p.mu.Unlock()
		if !visit(ks.inc, ks.key, ks.stagedDoc, entryIdx) {
			ok = false
			break
		}
	}
	return ok
}

func (p *stubIndexedIntoWavePlan) RebaseWavePointByIndexInto(dst []byte, entryIdx int32, workingDoc []byte) ([]byte, bool, error) {
	p.byIndexCalls.Add(1)
	p.mu.Lock()
	p.seenEntryIdxs = append(p.seenEntryIdxs, entryIdx)
	p.mu.Unlock()

	rawIdx := int(entryIdx - p.idxOffset)
	if rawIdx < 0 || rawIdx >= len(p.keys) {
		return nil, false, fmt.Errorf("unexpected entryIdx=%d (idxOffset=%d, len=%d)", entryIdx, p.idxOffset, len(p.keys))
	}
	ks := &p.keys[rawIdx]
	if ks.concErr != nil {
		return nil, false, ks.concErr
	}
	if ks.concNoChg {
		return nil, false, nil
	}
	v, err := strconv.ParseInt(string(workingDoc), 10, 64)
	if err != nil {
		return nil, false, err
	}
	formatted := strconv.FormatInt(v+ks.delta, 10)
	if p.clobberTail && len(dst) == 0 && cap(dst) > len(formatted)+4 {
		// Overwrite the entire remaining slab tail before returning to prove
		// any earlier non-zero-offset return in the same shard was cloned.
		full := dst[:cap(dst)]
		for i := range full {
			full[i] = 'Z'
		}
		p.clobberedTail.Store(true)
		out := append(dst[:0], formatted...)
		return out, true, nil
	}
	if p.nonZeroOffset && cap(dst) >= len(formatted)+2 {
		buf := dst[:len(formatted)+2]
		buf[0], buf[1] = 'X', 'Y'
		copy(buf[2:], formatted)
		return buf[2 : len(formatted)+2], true, nil
	}
	if dst == nil || cap(dst) < len(formatted) {
		return []byte(formatted), true, nil
	}
	out := append(dst[:0], formatted...)
	return out, true, nil
}

func TestW38_NativeIndexedPointRebaseInterfaceAndOverlapGuard(t *testing.T) {
	var _ backenddb.NativeIndexedPointRebaseCombinable = (*stubIndexedIntoWavePlan)(nil)

	// Sharded Step A requires waveWorkersAvailable() (GOMAXPROCS >= 2).
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(2)
		t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	}

	const inc = uint64(7)
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	hotKey := makeShardedKey8(88)

	// Build a 3-member sharded wave driven through executeNativeCOWFlatCombinerGroup:
	//   member 0: indexed + non-zero-offset dst return (must be cloned by overlap guard)
	//   member 1: non-indexed rebasable plan (must fall back to RebaseWavePointConcurrentInto)
	//   member 2: indexed + clobbers remaining slab tail (proves member 0 result was cloned)
	rawPlans := make([]backenddb.NativeLogicalPlan, 3)
	stubs := make([]*stubConcurrentWaveRebasePlan, 3)
	intos := make([]*stubConcurrentIntoWavePlan, 3)
	indexed := make([]*stubIndexedIntoWavePlan, 3)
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
		intos[mi] = &stubConcurrentIntoWavePlan{stubConcurrentWaveRebasePlan: stubs[mi]}
		if mi == 1 {
			rawPlans[mi] = intos[mi]
			continue
		}
		idxPlan := &stubIndexedIntoWavePlan{
			stubConcurrentIntoWavePlan: intos[mi],
			idxOffset:                  int32((mi + 1) * 100),
			nonZeroOffset:              mi == 0,
			clobberTail:                mi == 2,
		}
		indexed[mi] = idxPlan
		rawPlans[mi] = idxPlan
	}

	changed := []txnhistory.Effect{{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: hotKey}}
	// Note: stubConcurrentWaveRebasePlan.PrepareCombinedNativePrimaryRebaseBatch
	// intentionally returns "stub stop after step A" after onCombine fires, so
	// combined==true is the Step A completion signal (not fallbacks).
	combined, _, finalDocs := runShardedStepATestWaveWithPlans(t, rawPlans, stubs, changed)
	if !combined {
		t.Fatal("expected sharded wave to combine via executeNativeCOWFlatCombinerGroup")
	}

	// Verify members 0 and 2 used InspectNativePointRebaseIndexed and
	// RebaseWavePointByIndexInto with the exact emitted entryIdx.
	for _, mi := range []int{0, 2} {
		idxPlan := indexed[mi]
		if idxPlan.inspectIdxCalls.Load() != 1 {
			t.Fatalf("member %d inspectIdxCalls=%d want 1", mi, idxPlan.inspectIdxCalls.Load())
		}
		if idxPlan.byIndexCalls.Load() == 0 {
			t.Fatalf("member %d expected RebaseWavePointByIndexInto calls > 0", mi)
		}
		if intos[mi].intoCalls.Load() != 0 {
			t.Fatalf("member %d expected 0 fallback RebaseWavePointConcurrentInto calls, got %d", mi, intos[mi].intoCalls.Load())
		}
		idxPlan.mu.Lock()
		wantHotIdx := idxPlan.emittedEntryIdx[string(hotKey)]
		seen := append([]int32(nil), idxPlan.seenEntryIdxs...)
		idxPlan.mu.Unlock()
		foundHot := false
		for _, s := range seen {
			if s == wantHotIdx {
				foundHot = true
				break
			}
		}
		if !foundHot {
			t.Fatalf("member %d RebaseWavePointByIndexInto did not receive exact hotKey entryIdx=%d (seen=%v)", mi, wantHotIdx, seen)
		}
	}
	if !indexed[2].clobberedTail.Load() {
		t.Fatal("expected member 2 to overwrite slab tail to exercise member 0 clone guard")
	}

	// Verify member 1 (lacking NativeIndexedPointRebaseCombinable) fell back to RebaseWavePointConcurrentInto.
	if intos[1].intoCalls.Load() == 0 || intos[1].sawNonNilDst.Load() == 0 {
		t.Fatalf("member 1 expected fallback RebaseWavePointConcurrentInto with non-nil slab dst, got into=%d nonNil=%d",
			intos[1].intoCalls.Load(), intos[1].sawNonNilDst.Load())
	}

	// Verify final combined doc (10 + 1 + 2 + 3 = 16) and that member 0's
	// non-zero-offset staged doc ("11") survived member 2's slab-tail overwrite.
	if got := string(finalDocs[string(hotKey)]); got != "16" {
		t.Fatalf("hotKey final doc=%q want %q", got, "16")
	}
	wantHot := []string{"11", "13", "16"}
	for mi := 0; mi < 3; mi++ {
		found := false
		for _, sd := range stubs[mi].stagedDocs {
			if bytes.Equal(sd.Key, hotKey) {
				found = true
				if string(sd.Doc) != wantHot[mi] {
					t.Fatalf("member %d staged hotKey doc=%q want %q (non-zero-offset result corrupted by slab tail overwrite?)", mi, sd.Doc, wantHot[mi])
				}
			}
		}
		if !found {
			t.Fatalf("member %d missing staged hotKey doc", mi)
		}
	}
}
