package caching

import (
	"bytes"
	"fmt"
	"slices"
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

type mockW38IndexedRebase struct {
	inspectIdxCalls atomic.Int64
	inspectStdCalls atomic.Int64
	byIndexCalls    atomic.Int64
	intoCalls       atomic.Int64
	lastIdx         atomic.Int32
	badOffset       bool
}

func (m *mockW38IndexedRebase) CanConcurrentRebaseWavePoint() bool { return true }
func (m *mockW38IndexedRebase) RebaseWavePointConcurrent(incarnation uint64, key, workingDoc []byte) ([]byte, bool, error) {
	return append([]byte(nil), workingDoc...), true, nil
}
func (m *mockW38IndexedRebase) RebaseWavePointConcurrentInto(dst []byte, incarnation uint64, key, workingDoc []byte) ([]byte, bool, error) {
	m.intoCalls.Add(1)
	out := append(dst[:0], workingDoc...)
	out = append(out, '!')
	return out, true, nil
}
func (m *mockW38IndexedRebase) InspectNativePointRebaseIndexed(latest backenddb.NativeSemanticState, visit func(incarnation uint64, key, stagedDoc []byte, entryIdx int32) bool) bool {
	m.inspectIdxCalls.Add(1)
	return visit(1, []byte("k1"), []byte("v1"), 7) && visit(1, []byte("k2"), []byte("v2"), -1)
}
func (m *mockW38IndexedRebase) RebaseWavePointByIndexInto(dst []byte, entryIdx int32, workingDoc []byte) ([]byte, bool, error) {
	m.byIndexCalls.Add(1)
	m.lastIdx.Store(entryIdx)
	if m.badOffset && cap(dst) > len(workingDoc)+2 {
		// Deliberately return a non-zero-offset subslice inside dst's backing array
		// to verify the PR #2400 overlap guard clones instead of corrupting docSlab.
		full := dst[:cap(dst)]
		off := 1
		copy(full[off:], workingDoc)
		full[off+len(workingDoc)] = '#'
		return full[off : off+len(workingDoc)+1], true, nil
	}
	out := append(dst[:0], workingDoc...)
	out = append(out, '#')
	return out, true, nil
}

func TestW38_NativeIndexedPointRebaseInterfaceAndOverlapGuard(t *testing.T) {
	var _ backenddb.NativeIndexedPointRebaseCombinable = (*mockW38IndexedRebase)(nil)

	m := &mockW38IndexedRebase{}
	var seenIdx []int32
	if !m.InspectNativePointRebaseIndexed(nil, func(inc uint64, key, stagedDoc []byte, entryIdx int32) bool {
		seenIdx = append(seenIdx, entryIdx)
		return true
	}) {
		t.Fatal("InspectNativePointRebaseIndexed returned false")
	}
	if len(seenIdx) != 2 || seenIdx[0] != 7 || seenIdx[1] != -1 {
		t.Fatalf("seenIdx=%v, want [7 -1]", seenIdx)
	}

	// Mirror the Step A dispatch + PR #2400 non-zero-offset overlap guard directly.
	runDispatch := func(idxReb backenddb.NativeIndexedPointRebaseCombinable, concRebInto *mockW38IndexedRebase, entryIdx int32, working []byte, docSlab []byte) ([]byte, []byte) {
		useIdx := idxReb != nil && entryIdx >= 0
		off := len(docSlab)
		tail := docSlab[off:cap(docSlab)]
		dst := docSlab[off:off:cap(docSlab)]
		var (
			newDoc  []byte
			changed bool
			rErr    error
		)
		if useIdx {
			newDoc, changed, rErr = idxReb.RebaseWavePointByIndexInto(dst, entryIdx, working)
		} else {
			newDoc, changed, rErr = concRebInto.RebaseWavePointConcurrentInto(dst, 1, []byte("k"), working)
		}
		if rErr != nil || !changed || len(newDoc) == 0 {
			t.Fatalf("dispatch failed: changed=%v err=%v", changed, rErr)
		}
		if byteSlicesOverlap(newDoc, tail) {
			if len(newDoc) <= len(tail) && &newDoc[0] == &tail[0] {
				docSlab = docSlab[:off+len(newDoc)]
				newDoc = docSlab[off : off+len(newDoc) : off+len(newDoc)]
			} else {
				newDoc = bytes.Clone(newDoc)
			}
		}
		return newDoc, docSlab
	}

	slab := make([]byte, 0, 128)
	// 1. entryIdx >= 0 dispatches to RebaseWavePointByIndexInto and advances docSlab.
	got1, slab := runDispatch(m, m, 7, []byte("abc"), slab)
	if !bytes.Equal(got1, []byte("abc#")) || len(slab) != 4 || m.byIndexCalls.Load() != 1 || m.lastIdx.Load() != 7 {
		t.Fatalf("idx path: got=%q slabLen=%d calls=%d lastIdx=%d", got1, len(slab), m.byIndexCalls.Load(), m.lastIdx.Load())
	}

	// 2. entryIdx < 0 falls back cleanly to RebaseWavePointConcurrentInto.
	got2, slab := runDispatch(m, m, -1, []byte("xyz"), slab)
	if !bytes.Equal(got2, []byte("xyz!")) || len(slab) != 8 || m.intoCalls.Load() != 1 {
		t.Fatalf("fallback path: got=%q slabLen=%d intoCalls=%d", got2, len(slab), m.intoCalls.Load())
	}

	// 3. Non-zero-offset dst return clones instead of advancing docSlab and preserves got1/got2.
	m.badOffset = true
	got3, slabAfter := runDispatch(m, m, 3, []byte("qq"), slab)
	if !bytes.Equal(got3, []byte("qq#")) || len(slabAfter) != len(slab) {
		t.Fatalf("non-zero-offset guard: got3=%q slabLen=%d (want %d)", got3, len(slabAfter), len(slab))
	}
	if !bytes.Equal(got1, []byte("abc#")) || !bytes.Equal(got2, []byte("xyz!")) {
		t.Fatalf("previous slab slices corrupted: got1=%q got2=%q", got1, got2)
	}
}
