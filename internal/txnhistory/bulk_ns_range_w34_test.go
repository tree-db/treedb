package txnhistory

import (
	"fmt"
	"testing"
)

func testCollectionNS(col uint64) Namespace {
	return Namespace{
		Kind:           CollectionNamespace,
		Collection:     col,
		Domain:         1,
		Interpretation: 1,
	}
}

func testMakeCompactNSPoints(ns Namespace, keys []string) []Effect {
	effs := make([]Effect, len(keys))
	for i, k := range keys {
		effs[i] = Effect{Namespace: ns, Kind: PointEffect, Key: []byte(k)}
	}
	return effs
}

func testLastBulkChunk(t *testing.T, j *History) *bulkPointChunk {
	t.Helper()
	if j.bulkCount == 0 {
		t.Fatal("expected at least one bulk chunk")
	}
	mask := len(j.bulkChunks) - 1
	return &j.bulkChunks[(j.bulkHead+j.bulkCount-1)&mask]
}

func TestBulkPointChunkArenaKeyEmptySafe(t *testing.T) {
	ch := &bulkPointChunk{}
	if got := ch.arenaKey(0, 0); got != "" {
		t.Fatalf("nil arena off=0 kl=0: got %q, want empty", got)
	}
	if got := ch.arenaKey(42, 0); got != "" {
		t.Fatalf("nil arena off=42 kl=0: got %q, want empty", got)
	}
	ch.arena = []byte("abc")
	if got := ch.arenaKey(uint32(len(ch.arena)), 0); got != "" {
		t.Fatalf("off==len(arena) kl=0: got %q, want empty", got)
	}
	if got := ch.arenaKey(1, 2); got != "bc" {
		t.Fatalf("arenaKey(1, 2): got %q, want %q", got, "bc")
	}
}

func TestBulkPointChunkNSRangesCountsAndBoundaries(t *testing.T) {
	cases := []struct {
		name         string
		numNS        int
		wantRanges   uint8
		includeEmpty bool
	}{
		{name: "single_ns", numNS: 1, wantRanges: 1, includeEmpty: true},
		{name: "two_ns", numNS: 2, wantRanges: 2, includeEmpty: true},
		{name: "four_ns_max_inline", numNS: 4, wantRanges: 4, includeEmpty: true},
		{name: "five_ns_overflow_fallback", numNS: 5, wantRanges: 0, includeEmpty: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j, err := New(512, 4<<20, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()

			perNS := 70 / tc.numNS
			if perNS < 2 {
				perNS = 2
			}
			if tc.numNS*perNS < bulkPointChunkThreshold {
				perNS = (bulkPointChunkThreshold + tc.numNS - 1) / tc.numNS
			}

			var effects []Effect
			nsKeys := make(map[Namespace]map[string]bool)
			nsList := make([]Namespace, tc.numNS)
			nsMin := make(map[Namespace]string)
			nsMax := make(map[Namespace]string)

			for n := 0; n < tc.numNS; n++ {
				ns := testCollectionNS(uint64(n + 1))
				nsList[n] = ns
				nsKeys[ns] = make(map[string]bool)
				for i := 0; i < perNS; i++ {
					var k string
					if tc.includeEmpty && i == 0 && n%2 == 0 {
						k = ""
					} else {
						// Use even indices so interior misses exist between adjacent keys.
						k = fmt.Sprintf("m-%04d", (i+1)*2)
					}
					effects = append(effects, Effect{Namespace: ns, Kind: PointEffect, Key: []byte(k)})
					nsKeys[ns][k] = true
					if i == 0 {
						nsMin[ns] = k
					}
					nsMax[ns] = k
				}
			}

			// Deliberately shuffle namespace order slightly by reversing input to verify
			// PrepareEffects sorts before Install builds nsRanges.
			for l, r := 0, len(effects)-1; l < r; l, r = l+1, r-1 {
				effects[l], effects[r] = effects[r], effects[l]
			}

			p, err := j.PrepareEffects(nil, nil, false, effects)
			if err != nil {
				t.Fatalf("PrepareEffects: %v", err)
			}
			if !j.Install(p, 1) {
				t.Fatal("Install failed")
			}

			ch := testLastBulkChunk(t, j)
			if !ch.compactArena {
				t.Fatal("expected compactArena bulk chunk")
			}
			if ch.singleNS != (tc.numNS == 1) {
				t.Fatalf("singleNS=%v, want %v", ch.singleNS, tc.numNS == 1)
			}
			if ch.numNSRanges != tc.wantRanges {
				t.Fatalf("numNSRanges=%d, want %d", ch.numNSRanges, tc.wantRanges)
			}
			if ch.numNSRanges > 0 {
				var prevEnd int32
				for i := uint8(0); i < ch.numNSRanges; i++ {
					nr := ch.nsRanges[i]
					if nr.ns != nsList[i] {
						t.Fatalf("range[%d].ns=%+v, want %+v", i, nr.ns, nsList[i])
					}
					if nr.start != prevEnd || nr.end <= nr.start {
						t.Fatalf("range[%d] bad span [%d,%d), prevEnd=%d", i, nr.start, nr.end, prevEnd)
					}
					prevEnd = nr.end
					if gotMin := ch.arenaKey(nr.minOff, nr.minLen); gotMin != nsMin[nr.ns] {
						t.Fatalf("range[%d] minKey=%q, want %q", i, gotMin, nsMin[nr.ns])
					}
					if gotMax := ch.arenaKey(nr.maxOff, nr.maxLen); gotMax != nsMax[nr.ns] {
						t.Fatalf("range[%d] maxKey=%q, want %q", i, gotMax, nsMax[nr.ns])
					}
				}
				if prevEnd != ch.pointsCount {
					t.Fatalf("final end=%d, want pointsCount=%d", prevEnd, ch.pointsCount)
				}
			}

			// Probe boundary, interior hit/miss, and empty keys on every present namespace.
			for _, ns := range nsList {
				probes := []string{
					"",
					"0",
					"m-0001", // below smallest non-empty key
					nsMin[ns],
					"m-0002",
					"m-0003", // interior miss
					"m-0004",
					nsMax[ns],
					nsMax[ns] + "z",
					"z-after-max",
				}
				for _, k := range probes {
					got := j.pointWrittenAfter(0, ns, k)
					want := nsKeys[ns][k]
					if got != want {
						t.Fatalf("ns=%d key=%q: got %v, want %v", ns.Collection, k, got, want)
					}
					// Start >= chunk seq must return false.
					if j.pointWrittenAfter(1, ns, k) {
						t.Fatalf("ns=%d key=%q with start=1: got true, want false", ns.Collection, k)
					}
				}
			}

			// Probe non-matching namespace of the same Kind (passes nsKindMask filter).
			absentNS := testCollectionNS(999)
			for _, k := range []string{"", "m-0002", "m-0004"} {
				if j.pointWrittenAfter(0, absentNS, k) {
					t.Fatalf("absent ns key=%q: got true, want false", k)
				}
			}
			// Probe namespace between two existing collections (tests lo < nr.end boundary).
			gapNS := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 2, Interpretation: 1}
			if j.pointWrittenAfter(0, gapNS, "m-0002") {
				t.Fatal("gap ns key=m-0002: got true, want false")
			}
		})
	}
}

func TestBulkPointChunkNSRangesWrapAround(t *testing.T) {
	t.Run("single_ns_wrap", func(t *testing.T) {
		const ringSize = 256
		j, err := New(ringSize, 4<<20, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()

		ns := testCollectionNS(1)
		// Fill 220 slots so the next 80-point chunk wraps past index 256 (firstPart=36 < 80).
		var seq uint64
		for i := 0; i < 220; i++ {
			seq++
			p, err := j.PrepareEffects(nil, nil, false, []Effect{{
				Namespace: ns, Kind: PointEffect, Key: []byte(fmt.Sprintf("pre-%04d", i)),
			}})
			if err != nil {
				t.Fatal(err)
			}
			if !j.Install(p, seq) {
				t.Fatal("pre install failed")
			}
		}

		keys := make([]string, 80)
		present := make(map[string]bool, 80)
		for i := range keys {
			keys[i] = fmt.Sprintf("w-%04d", i*2)
			present[keys[i]] = true
		}
		p, err := j.PrepareEffects(nil, nil, false, testMakeCompactNSPoints(ns, keys))
		if err != nil {
			t.Fatal(err)
		}
		seq++
		bulkSeq := seq
		if !j.Install(p, bulkSeq) {
			t.Fatal("wrap bulk install failed")
		}

		ch := testLastBulkChunk(t, j)
		if !ch.compactArena || !ch.singleNS {
			t.Fatalf("expected singleNS compactArena, got compactArena=%v singleNS=%v", ch.compactArena, ch.singleNS)
		}
		if int(ch.startSlot)+int(ch.pointsCount) <= len(j.records) {
			t.Fatalf("expected wraparound: startSlot=%d pointsCount=%d ringLen=%d", ch.startSlot, ch.pointsCount, len(j.records))
		}
		if ch.numNSRanges != 1 {
			t.Fatalf("numNSRanges=%d, want 1", ch.numNSRanges)
		}
		nr := ch.nsRanges[0]
		if got := ch.arenaKey(nr.minOff, nr.minLen); got != keys[0] {
			t.Fatalf("minKey=%q, want %q", got, keys[0])
		}
		if got := ch.arenaKey(nr.maxOff, nr.maxLen); got != keys[len(keys)-1] {
			t.Fatalf("maxKey=%q, want %q", got, keys[len(keys)-1])
		}

		for _, k := range []string{"", "w-", keys[0], "w-0001", keys[35], keys[36], "w-0071", keys[79], "w-9999"} {
			got := j.pointWrittenAfter(bulkSeq-1, ns, k)
			want := present[k]
			if got != want {
				t.Fatalf("wrap key=%q: got %v, want %v", k, got, want)
			}
		}
	})

	t.Run("multi_ns_wrap_across_and_within_ns", func(t *testing.T) {
		const ringSize = 256
		j, err := New(ringSize, 4<<20, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()

		// Advance ring head so firstPart = 256 - 216 = 40.
		// With 4 namespaces of 20 keys each (80 total), wrap occurs right at the
		// boundary between ns2 (indices 20..39) and ns3 (indices 40..59).
		preNS := testCollectionNS(99)
		var seq uint64
		for i := 0; i < 216; i++ {
			seq++
			p, err := j.PrepareEffects(nil, nil, false, []Effect{{
				Namespace: preNS, Kind: PointEffect, Key: []byte(fmt.Sprintf("p-%04d", i)),
			}})
			if err != nil {
				t.Fatal(err)
			}
			if !j.Install(p, seq) {
				t.Fatal("pre install failed")
			}
		}

		nsList := []Namespace{testCollectionNS(1), testCollectionNS(2), testCollectionNS(3), testCollectionNS(4)}
		var effects []Effect
		present := make(map[Namespace]map[string]bool)
		mins := make(map[Namespace]string)
		maxs := make(map[Namespace]string)
		for _, ns := range nsList {
			present[ns] = make(map[string]bool)
			for i := 0; i < 20; i++ {
				k := fmt.Sprintf("ns%d-%04d", ns.Collection, i*2)
				effects = append(effects, Effect{Namespace: ns, Kind: PointEffect, Key: []byte(k)})
				present[ns][k] = true
				if i == 0 {
					mins[ns] = k
				}
				maxs[ns] = k
			}
		}

		p, err := j.PrepareEffects(nil, nil, false, effects)
		if err != nil {
			t.Fatal(err)
		}
		seq++
		bulkSeq := seq
		if !j.Install(p, bulkSeq) {
			t.Fatal("wrap multi-ns install failed")
		}

		ch := testLastBulkChunk(t, j)
		if !ch.compactArena || ch.singleNS {
			t.Fatalf("expected multi-ns compactArena, got compactArena=%v singleNS=%v", ch.compactArena, ch.singleNS)
		}
		if int(ch.startSlot)+int(ch.pointsCount) <= len(j.records) {
			t.Fatalf("expected wraparound: startSlot=%d pointsCount=%d ringLen=%d", ch.startSlot, ch.pointsCount, len(j.records))
		}
		if ch.numNSRanges != 4 {
			t.Fatalf("numNSRanges=%d, want 4", ch.numNSRanges)
		}

		for i, ns := range nsList {
			nr := ch.nsRanges[i]
			wantStart := int32(i * 20)
			wantEnd := int32((i + 1) * 20)
			if nr.ns != ns || nr.start != wantStart || nr.end != wantEnd {
				t.Fatalf("range[%d]=%+v, want ns=%+v [%d,%d)", i, nr, ns, wantStart, wantEnd)
			}
			if got := ch.arenaKey(nr.minOff, nr.minLen); got != mins[ns] {
				t.Fatalf("range[%d] min=%q, want %q", i, got, mins[ns])
			}
			if got := ch.arenaKey(nr.maxOff, nr.maxLen); got != maxs[ns] {
				t.Fatalf("range[%d] max=%q, want %q", i, got, maxs[ns])
			}

			missBefore := fmt.Sprintf("ns%d-0000!", 0)
			missMid := fmt.Sprintf("ns%d-0001", ns.Collection)
			missAfter := fmt.Sprintf("ns%d-9999", ns.Collection)
			for _, k := range []string{"", missBefore, mins[ns], missMid, maxs[ns], missAfter} {
				got := j.pointWrittenAfter(bulkSeq-1, ns, k)
				want := present[ns][k]
				if got != want {
					t.Fatalf("ns=%d key=%q: got %v, want %v", ns.Collection, k, got, want)
				}
			}
		}

		// Also probe cross-namespace keys to confirm nr.end prevents bleed into the next NS.
		if j.pointWrittenAfter(bulkSeq-1, nsList[0], mins[nsList[1]]) {
			t.Fatal("ns1 matched ns2 min key")
		}
		if j.pointWrittenAfter(bulkSeq-1, nsList[1], mins[nsList[2]]) {
			t.Fatal("ns2 matched ns3 min key across wraparound boundary")
		}
	})
}

func TestBulkPointChunkPrebuiltBoundsGuard(t *testing.T) {
	j, err := New(512, 4<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	ns1 := testCollectionNS(10)
	ns2 := testCollectionNS(20)
	nsAbsent := testCollectionNS(30)
	var native []Effect
	present := map[Namespace]map[string]bool{
		ns1: {},
		ns2: {},
	}
	// Include empty key in ns1 and non-empty keys in both namespaces.
	native = append(native, Effect{Namespace: ns1, Kind: PointEffect, Key: nil})
	present[ns1][""] = true
	for i := 0; i < 40; i++ {
		k1 := fmt.Sprintf("a-%04d", (i+1)*2)
		native = append(native, Effect{Namespace: ns1, Kind: PointEffect, Key: []byte(k1)})
		present[ns1][k1] = true
		k2 := fmt.Sprintf("b-%04d", (i+1)*2)
		native = append(native, Effect{Namespace: ns2, Kind: PointEffect, Key: []byte(k2)})
		present[ns2][k2] = true
	}

	pb, err := BuildPrebuiltEffects(native)
	if err != nil {
		t.Fatal(err)
	}
	defer pb.Release()
	if pb.compactPoints == nil {
		t.Fatal("expected compact prebuilt effects")
	}

	p, err := j.PreparePrebuiltEffects(pb)
	if err != nil {
		t.Fatal(err)
	}
	if !j.Install(p, 1) {
		t.Fatal("Install prebuilt failed")
	}

	ch := testLastBulkChunk(t, j)
	if ch.prebuilt == nil || ch.prebuilt.compactPoints == nil {
		t.Fatal("expected compact prebuilt bulk chunk")
	}

	probes := map[Namespace][]string{
		ns1:      {"", "a-0001", "a-0002", "a-0003", "a-0080", "a-9999"},
		ns2:      {"", "b-0000", "b-0002", "b-0003", "b-0080", "b-9999"},
		nsAbsent: {"", "a-0002", "b-0002"},
	}
	for ns, keys := range probes {
		for _, k := range keys {
			got := j.pointWrittenAfter(0, ns, k)
			want := present[ns][k]
			if got != want {
				t.Fatalf("prebuilt ns=%d key=%q: got %v, want %v", ns.Collection, k, got, want)
			}
		}
	}
}

func TestPointWrittenAfterBulkZeroAllocs(t *testing.T) {
	installBulk := func(t *testing.T, j *History, seq uint64, numNS int, prebuilt bool) (presentNS, absentNS Namespace, hitKey, belowKey, midMissKey, aboveKey string) {
		t.Helper()
		perNS := (bulkPointChunkThreshold + numNS - 1) / numNS
		if perNS < 4 {
			perNS = 4
		}
		var effects []Effect
		for n := 0; n < numNS; n++ {
			ns := testCollectionNS(uint64(100 + n))
			if n == 0 {
				presentNS = ns
			}
			for i := 0; i < perNS; i++ {
				k := fmt.Sprintf("k-%04d", (i+1)*2)
				effects = append(effects, Effect{Namespace: ns, Kind: PointEffect, Key: []byte(k)})
				if n == 0 && i == perNS/2 {
					hitKey = k
				}
			}
		}
		absentNS = testCollectionNS(9999)
		belowKey = "a-0000"
		midMissKey = "k-0005"
		aboveKey = "z-9999"

		if prebuilt {
			pb, err := BuildPrebuiltEffects(effects)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pb.Release)
			p, err := j.PreparePrebuiltEffects(pb)
			if err != nil {
				t.Fatal(err)
			}
			if !j.Install(p, seq) {
				t.Fatal("prebuilt install failed")
			}
			return
		}
		p, err := j.PrepareEffects(nil, nil, false, effects)
		if err != nil {
			t.Fatal(err)
		}
		if !j.Install(p, seq) {
			t.Fatal("compactArena install failed")
		}
		return
	}

	cases := []struct {
		name     string
		numNS    int
		prebuilt bool
	}{
		{name: "compact_1ns", numNS: 1},
		{name: "compact_4ns", numNS: 4},
		{name: "compact_5ns_fallback", numNS: 5},
		{name: "prebuilt_2ns", numNS: 2, prebuilt: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j, err := New(512, 4<<20, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()

			ns, absentNS, hit, below, midMiss, above := installBulk(t, j, 1, tc.numNS, tc.prebuilt)

			checks := []struct {
				label string
				ns    Namespace
				key   string
				want  bool
			}{
				{label: "hit", ns: ns, key: hit, want: true},
				{label: "below_min", ns: ns, key: below, want: false},
				{label: "mid_miss", ns: ns, key: midMiss, want: false},
				{label: "above_max", ns: ns, key: above, want: false},
				{label: "absent_ns", ns: absentNS, key: hit, want: false},
			}

			for _, ck := range checks {
				allocs := testing.AllocsPerRun(100, func() {
					if got := j.pointWrittenAfter(0, ck.ns, ck.key); got != ck.want {
						t.Fatalf("%s: got %v, want %v", ck.label, got, ck.want)
					}
				})
				if allocs != 0 {
					t.Fatalf("%s allocs=%v, want 0", ck.label, allocs)
				}
			}
		})
	}
}
