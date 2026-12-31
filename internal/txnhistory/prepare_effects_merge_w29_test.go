package txnhistory

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

func refSortDedupPoints(effs []Effect) []effect {
	out := make([]effect, len(effs))
	for i, e := range effs {
		out[i] = effect{namespace: e.Namespace, key: string(e.Key)}
	}
	slices.SortFunc(out, func(a, b effect) int {
		if a.namespace != b.namespace {
			if c := compareNamespace(a.namespace, b.namespace); c != 0 {
				return c
			}
		}
		return strings.Compare(a.key, b.key)
	})
	dedup := out[:0]
	for _, e := range out {
		if len(dedup) == 0 || dedup[len(dedup)-1].namespace != e.namespace || dedup[len(dedup)-1].key != e.key {
			dedup = append(dedup, e)
		}
	}
	return dedup
}

func makePointNS(col uint64) Namespace {
	return Namespace{
		Kind:           CollectionNamespace,
		Collection:     col,
		Domain:         1,
		Interpretation: 1,
	}
}

func makeMultiRunEffects(runs, perRun, cols int, overlap bool) []Effect {
	effs := make([]Effect, 0, runs*perRun)
	for r := 0; r < runs; r++ {
		for c := 0; c < cols; c++ {
			ns := makePointNS(uint64(c + 1))
			for i := 0; i < perRun/cols; i++ {
				var id int
				if overlap {
					id = i*2 + (r % 3)
				} else {
					id = i*runs + r
				}
				effs = append(effs, Effect{
					Kind:      PointEffect,
					Namespace: ns,
					Key:       []byte(fmt.Sprintf("k%06d", id)),
				})
			}
		}
	}
	return effs
}

func assertPrepareEffectsMatchesRef(t *testing.T, j *History, effs []Effect, expectSingleNS bool) {
	t.Helper()
	p, err := j.PrepareEffects(nil, nil, false, effs)
	if err != nil {
		t.Fatalf("PrepareEffects failed: %v", err)
	}
	defer p.Cancel()
	want := refSortDedupPoints(effs)
	got := j.pending.effects
	if len(got) != len(want) {
		t.Fatalf("len(got)=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if got[i].namespace != want[i].namespace || got[i].key != want[i].key {
			t.Fatalf("idx %d: got=(%+v,%q) want=(%+v,%q)", i, got[i].namespace, got[i].key, want[i].namespace, want[i].key)
		}
	}
	if len(got) > 0 && j.pending.pointFirstNS != got[0].namespace {
		t.Fatalf("pointFirstNS=%+v want=%+v", j.pending.pointFirstNS, got[0].namespace)
	}
	if j.pending.pointSingleNS != expectSingleNS {
		t.Fatalf("pointSingleNS=%v want=%v", j.pending.pointSingleNS, expectSingleNS)
	}
	for i := len(got); i < len(effs) && i < len(j.staging); i++ {
		if j.staging[i].key != "" {
			t.Fatalf("trailing staging[%d].key not cleared: %q", i, j.staging[i].key)
		}
	}
	for i, e := range j.mergeBuf {
		if e.key != "" {
			t.Fatalf("mergeBuf[%d].key leaked arena string: %q", i, e.key)
		}
	}
	if cap(j.mergeBuf) > maxEffectMergeBufRetainCap {
		t.Fatalf("mergeBuf cap=%d exceeded retain cap=%d", cap(j.mergeBuf), maxEffectMergeBufRetainCap)
	}
}

func TestHistoryPrepareEffects_NaturalRunMergeEquivalence(t *testing.T) {
	j, err := New(8192, 64<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	ns1 := makePointNS(1)
	ns2 := makePointNS(2)

	t.Run("empty", func(t *testing.T) {
		p, err := j.PrepareEffects(nil, nil, false, nil)
		if err != nil {
			t.Fatalf("PrepareEffects(nil): %v", err)
		}
		p.Cancel()
	})

	t.Run("single_strict_sorted_zero_extra_allocs", func(t *testing.T) {
		effs := make([]Effect, 512)
		for i := range effs {
			effs[i] = Effect{Kind: PointEffect, Namespace: ns1, Key: []byte(fmt.Sprintf("k%06d", i))}
		}
		assertPrepareEffectsMatchesRef(t, j, effs, true)
		if j.mergeBuf != nil {
			t.Fatalf("expected mergeBuf to stay nil on strict sorted run")
		}
	})

	t.Run("single_non_decreasing_with_dups_and_empty_key", func(t *testing.T) {
		effs := []Effect{
			{Kind: PointEffect, Namespace: ns1, Key: nil},
			{Kind: PointEffect, Namespace: ns1, Key: []byte{}},
			{Kind: PointEffect, Namespace: ns1, Key: []byte("a")},
			{Kind: PointEffect, Namespace: ns1, Key: []byte("a")},
			{Kind: PointEffect, Namespace: ns1, Key: []byte("b")},
			{Kind: PointEffect, Namespace: ns1, Key: []byte("c")},
			{Kind: PointEffect, Namespace: ns1, Key: []byte("c")},
		}
		assertPrepareEffectsMatchesRef(t, j, effs, true)
		if j.mergeBuf != nil {
			t.Fatalf("expected mergeBuf to stay nil on single non-decreasing run")
		}
	})

	t.Run("two_runs_single_ns", func(t *testing.T) {
		effs := makeMultiRunEffects(2, 200, 1, true)
		assertPrepareEffectsMatchesRef(t, j, effs, true)
	})

	t.Run("eight_runs_multi_ns_overlap", func(t *testing.T) {
		effs := makeMultiRunEffects(8, 400, 2, true)
		assertPrepareEffectsMatchesRef(t, j, effs, false)
	})

	t.Run("thirty_two_runs_multi_ns", func(t *testing.T) {
		effs := makeMultiRunEffects(32, 64, 2, true)
		assertPrepareEffectsMatchesRef(t, j, effs, false)
	})

	t.Run("over_thirty_two_runs_fallback", func(t *testing.T) {
		rng := rand.New(rand.NewSource(42))
		effs := make([]Effect, 256)
		for i := range effs {
			ns := ns1
			if rng.Intn(2) == 1 {
				ns = ns2
			}
			effs[i] = Effect{Kind: PointEffect, Namespace: ns, Key: []byte(fmt.Sprintf("k%04d", rng.Intn(120)))}
		}
		assertPrepareEffectsMatchesRef(t, j, effs, false)
	})

	t.Run("reversed", func(t *testing.T) {
		effs := make([]Effect, 40)
		for i := range effs {
			effs[i] = Effect{Kind: PointEffect, Namespace: ns1, Key: []byte(fmt.Sprintf("k%04d", len(effs)-i))}
		}
		assertPrepareEffectsMatchesRef(t, j, effs, true)
	})

	t.Run("mixed_point_range_barrier", func(t *testing.T) {
		effs := []Effect{
			{Kind: PointEffect, Namespace: ns2, Key: []byte("z")},
			{Kind: RangeEffect, Namespace: ns1, Key: []byte("a"), End: []byte("m")},
			{Kind: PointEffect, Namespace: ns1, Key: []byte("b")},
			{Kind: PointEffect, Namespace: ns1, Key: []byte("b")},
			{Kind: BarrierEffect, Namespace: ns1},
		}
		p, err := j.PrepareEffects(nil, nil, false, effs)
		if err != nil {
			t.Fatalf("PrepareEffects mixed failed: %v", err)
		}
		p.Cancel()
	})
}

func TestHistoryPrepareEffects_MergeBufZeroArenaPinAndCap(t *testing.T) {
	j, err := New(32768, 128<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// Oversized input (> maxEffectMergeBufRetainCap) must not be retained.
	large := makeMultiRunEffects(4, maxEffectMergeBufRetainCap/4+500, 2, false)
	assertPrepareEffectsMatchesRef(t, j, large, false)
	if j.mergeBuf != nil {
		t.Fatalf("oversized mergeBuf retained: cap=%d", cap(j.mergeBuf))
	}

	// Normal multi-run input retains cleared mergeBuf and Close() releases it.
	normal := makeMultiRunEffects(8, 200, 2, true)
	assertPrepareEffectsMatchesRef(t, j, normal, false)
	if j.mergeBuf == nil {
		t.Fatalf("expected mergeBuf to be retained for n=%d", len(normal))
	}
	for i, e := range j.mergeBuf {
		if e.key != "" {
			t.Fatalf("mergeBuf[%d].key not cleared: %q", i, e.key)
		}
	}
}

func BenchmarkHistoryPrepareEffects_MultiRunWave(b *testing.B) {
	j, err := New(8192, 64<<20, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer j.Close()
	effs := makeMultiRunEffects(8, 400, 2, true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p, err := j.PrepareEffects(nil, nil, false, effs)
		if err != nil {
			b.Fatal(err)
		}
		p.Cancel()
	}
}

func BenchmarkHistoryPrepareEffects_SingleSorted4096(b *testing.B) {
	j, err := New(8192, 64<<20, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer j.Close()
	ns := makePointNS(1)
	effs := make([]Effect, 4096)
	for i := range effs {
		effs[i] = Effect{Kind: PointEffect, Namespace: ns, Key: []byte(fmt.Sprintf("k%06d", i))}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p, err := j.PrepareEffects(nil, nil, false, effs)
		if err != nil {
			b.Fatal(err)
		}
		p.Cancel()
	}
}
