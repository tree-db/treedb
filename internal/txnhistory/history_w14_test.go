package txnhistory

import (
	"fmt"
	"testing"
)

func TestW14_PointChangedInZeroAlloc(t *testing.T) {
	h, err := New(2048, 4<<20, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer h.Close()

	ns := Namespace{Kind: CollectionNamespace, Collection: 7, Domain: 1, Interpretation: 1}
	nsBulk := Namespace{Kind: CollectionNamespace, Collection: 8, Domain: 1, Interpretation: 1}

	// Regular point + range effects.
	installEffects(t, h, 1,
		Effect{Namespace: ns, Kind: PointEffect, Key: []byte("point-key-0001-long-enough-to-heap")},
		Effect{Namespace: ns, Kind: PointEffect, Key: []byte("")},
		Effect{Namespace: ns, Kind: RangeEffect, Key: []byte("range-a-0000"), End: []byte("range-z-9999")},
	)

	// Bulk prebuilt compact-points chunk (>= bulkPointChunkThreshold).
	bulkEffects := make([]Effect, bulkPointChunkThreshold+16)
	for i := range bulkEffects {
		bulkEffects[i] = Effect{
			Namespace: nsBulk,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("bulk-key-%06d-payload", i)),
		}
	}
	pb, err := BuildPrebuiltEffects(bulkEffects)
	if err != nil {
		t.Fatalf("BuildPrebuiltEffects: %v", err)
	}
	defer pb.Release()
	prepBulk, err := h.PreparePrebuiltEffects(pb)
	if err != nil || !h.Install(prepBulk, 2) {
		t.Fatalf("PreparePrebuiltEffects/Install: err=%v", err)
	}

	hitKey := []byte("point-key-0001-long-enough-to-heap")
	missKey := []byte("point-key-9999-missing-long-key")
	rangeHitKey := []byte("range-m-5555-covered")
	bulkHitKey := []byte(fmt.Sprintf("bulk-key-%06d-payload", bulkPointChunkThreshold/2))
	bulkMissKey := []byte("bulk-key-999999-missing")
	emptyKey := []byte{}
	var nilKey []byte

	// Sanity assertions before measuring allocs.
	if !h.PointChangedIn(0, ns, hitKey) {
		t.Fatalf("expected hitKey changed")
	}
	if h.PointChangedIn(0, ns, missKey) {
		t.Fatalf("expected missKey unchanged")
	}
	if !h.PointChangedIn(0, ns, rangeHitKey) {
		t.Fatalf("expected rangeHitKey covered")
	}
	if !h.PointChangedIn(0, ns, emptyKey) || !h.PointChangedIn(0, ns, nilKey) {
		t.Fatalf("expected empty/nil key changed")
	}
	if h.PointChangedIn(1, ns, emptyKey) || h.PointChangedIn(1, ns, nilKey) {
		t.Fatalf("expected empty/nil key unchanged after seq 1")
	}
	if !h.PointChangedIn(1, nsBulk, bulkHitKey) {
		t.Fatalf("expected bulkHitKey changed")
	}
	if h.PointChangedIn(1, nsBulk, bulkMissKey) {
		t.Fatalf("expected bulkMissKey unchanged")
	}

	cases := []struct {
		name string
		fn   func()
	}{
		{"point_hit", func() {
			if !h.PointChangedIn(0, ns, hitKey) {
				panic("miss")
			}
		}},
		{"point_miss", func() {
			if h.PointChangedIn(0, ns, missKey) {
				panic("hit")
			}
		}},
		{"range_covered", func() {
			if !h.PointChangedIn(0, ns, rangeHitKey) {
				panic("miss")
			}
		}},
		{"empty_key", func() {
			if !h.PointChangedIn(0, ns, emptyKey) {
				panic("miss")
			}
		}},
		{"nil_key", func() {
			if !h.PointChangedIn(0, ns, nilKey) {
				panic("miss")
			}
		}},
		{"bulk_hit", func() {
			if !h.PointChangedIn(1, nsBulk, bulkHitKey) {
				panic("miss")
			}
		}},
		{"bulk_miss", func() {
			if h.PointChangedIn(1, nsBulk, bulkMissKey) {
				panic("hit")
			}
		}},
		{"range_changed_hit", func() {
			if !h.RangeChangedIn(0, ns, []byte("range-c"), []byte("range-d")) {
				panic("miss")
			}
		}},
		{"range_changed_miss", func() {
			if h.RangeChangedIn(0, ns, []byte("zzz-0"), []byte("zzz-9")) {
				panic("hit")
			}
		}},
		{"range_changed_bulk_unbounded", func() {
			if !h.RangeChangedIn(1, nsBulk, bulkHitKey, nil) {
				panic("miss")
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(200, tc.fn)
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/op, want 0", tc.name, allocs)
			}
		})
	}
}

func TestW14_PointChangedInKeyMutationSafety(t *testing.T) {
	h, err := New(256, 1<<20, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer h.Close()

	ns := Namespace{Kind: CollectionNamespace, Collection: 3, Domain: 1}
	installEffects(t, h, 1,
		Effect{Namespace: ns, Kind: PointEffect, Key: []byte("alpha-key-12345")},
		Effect{Namespace: ns, Kind: RangeEffect, Key: []byte("mid-000"), End: []byte("mid-999")},
	)

	buf := make([]byte, 32)
	for i := 0; i < 64; i++ {
		k := copy(buf, "alpha-key-12345")
		if !h.PointChangedIn(0, ns, buf[:k]) {
			t.Fatalf("iter %d: expected alpha hit", i)
		}
		// Immediately clobber caller buffer after PointChangedIn returns.
		for j := range buf {
			buf[j] = byte('X')
		}

		k = copy(buf, "mid-500")
		if !h.PointChangedIn(0, ns, buf[:k]) {
			t.Fatalf("iter %d: expected range hit", i)
		}
		for j := range buf {
			buf[j] = byte('Y')
		}

		k = copy(buf, "omega-miss")
		if h.PointChangedIn(0, ns, buf[:k]) {
			t.Fatalf("iter %d: expected miss", i)
		}
		for j := range buf {
			buf[j] = byte('Z')
		}

		loLen := copy(buf[:16], "mid-100")
		hiLen := copy(buf[16:], "mid-200")
		if !h.RangeChangedIn(0, ns, buf[:loLen], buf[16:16+hiLen]) {
			t.Fatalf("iter %d: expected RangeChangedIn hit", i)
		}
		clear(buf)
	}

	// Verify stored History state was never aliased or mutated.
	if !h.PointChangedIn(0, ns, []byte("alpha-key-12345")) {
		t.Fatalf("stored alpha key corrupted")
	}
	if h.PointChangedIn(0, ns, []byte("XXXXXXXXXXXXXXX")) {
		t.Fatalf("clobbered bytes leaked into History")
	}
}

func BenchmarkPointChangedIn_Miss(b *testing.B) {
	h, err := New(2048, 4<<20, nil)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer h.Close()
	ns := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1}
	for seq := uint64(1); seq <= 128; seq++ {
		p, err := h.PrepareEffects(nil, nil, false, []Effect{{
			Namespace: ns,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("key-%08d-payload", seq)),
		}})
		if err != nil || !h.Install(p, seq) {
			b.Fatalf("install seq %d: %v", seq, err)
		}
	}
	key := []byte("key-99999999-missing-probe")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if h.PointChangedIn(10, ns, key) {
			b.Fatal("unexpected hit")
		}
	}
}

func BenchmarkPointChangedIn_Hit(b *testing.B) {
	h, err := New(2048, 4<<20, nil)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer h.Close()
	ns := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1}
	for seq := uint64(1); seq <= 128; seq++ {
		p, err := h.PrepareEffects(nil, nil, false, []Effect{{
			Namespace: ns,
			Kind:      PointEffect,
			Key:       []byte(fmt.Sprintf("key-%08d-payload", seq)),
		}})
		if err != nil || !h.Install(p, seq) {
			b.Fatalf("install seq %d: %v", seq, err)
		}
	}
	key := []byte("key-00000100-payload")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !h.PointChangedIn(10, ns, key) {
			b.Fatal("unexpected miss")
		}
	}
}

func BenchmarkPointChangedIn_RangeCovered(b *testing.B) {
	h, err := New(2048, 4<<20, nil)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	defer h.Close()
	ns := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1}
	p, err := h.PrepareEffects(nil, nil, false, []Effect{
		{Namespace: ns, Kind: RangeEffect, Key: []byte("range-a-0000"), End: []byte("range-z-9999")},
	})
	if err != nil || !h.Install(p, 1) {
		b.Fatalf("install: %v", err)
	}
	key := []byte("range-m-1234-covered")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !h.PointChangedIn(0, ns, key) {
			b.Fatal("unexpected miss")
		}
	}
}
