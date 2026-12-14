package txnhistory

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"treedb.dev/engine/batch"
)

func TestHistoryBulkPointChunkWrapAroundAndOracle(t *testing.T) {
	const ringSize = 256
	j, err := New(ringSize, 4<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	type refEntry struct {
		ns          Namespace
		key, end    string
		rangeEffect bool
		barrier     bool
		endBounded  bool
		seq         uint64
	}
	var ref []refEntry
	var refFloor, refBarrierSeq uint64

	syncFloor := func() {
		_, _, floor := j.State()
		refFloor = floor
		kept := ref[:0]
		for _, e := range ref {
			if e.seq > refFloor {
				kept = append(kept, e)
			}
		}
		ref = kept
	}
	refPointChanged := func(start uint64, ns Namespace, key string) bool {
		if start < refFloor || (ns == (Namespace{}) && refBarrierSeq > start) {
			return true
		}
		for _, e := range ref {
			if e.seq <= start || e.ns != ns {
				continue
			}
			if e.barrier {
				return true
			}
			if e.rangeEffect {
				if key >= e.key && (!e.endBounded || key < e.end) {
					return true
				}
			} else if e.key == key {
				return true
			}
		}
		return false
	}

	namespaces := []Namespace{
		{},
		{Kind: CatalogNamespace},
		{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1},
		{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
		{Kind: CollectionNamespace, Collection: 2, Domain: 0, Interpretation: 1},
	}

	rng := rand.New(rand.NewSource(16301))
	seq := uint64(0)

	// Run mixed bulk chunks (>= 64 points), small point commits, mixed bulk+range
	// commits, and manual single-slot Evict calls across many ring wrap-arounds.
	for step := 0; step < 60; step++ {
		switch step % 5 {
		case 0, 1:
			// Multi-namespace bulk point chunk (72..96 points).
			count := 72 + rng.Intn(25)
			effects := make([]Effect, 0, count)
			for i := 0; i < count; i++ {
				ns := namespaces[2+(i%3)]
				k := fmt.Sprintf("k-%04d", (step*37+i*7)%300)
				effects = append(effects, Effect{Namespace: ns, Kind: PointEffect, Key: []byte(k)})
			}
			p, err := j.PrepareEffects(nil, nil, false, effects)
			if err != nil {
				t.Fatalf("step %d bulk prepare: %v", step, err)
			}
			seq++
			if !j.Install(p, seq) {
				t.Fatalf("step %d bulk install failed", step)
			}
			for _, e := range effects {
				ref = append(ref, refEntry{ns: e.Namespace, key: string(e.Key), seq: seq})
			}
			syncFloor()
			if j.bulkCount == 0 || j.bulkPoints == 0 {
				t.Fatalf("step %d expected active bulk chunk, got count=%d points=%d", step, j.bulkCount, j.bulkPoints)
			}
		case 2:
			// Single-namespace bulk chunk + trailing range effect.
			ns := namespaces[2]
			effects := make([]Effect, 0, 70)
			for i := 0; i < 68; i++ {
				k := fmt.Sprintf("k-%04d", (step*13+i)%200)
				effects = append(effects, Effect{Namespace: ns, Kind: PointEffect, Key: []byte(k)})
			}
			effects = append(effects, Effect{Namespace: ns, Kind: RangeEffect, Key: []byte("k-0050"), End: []byte("k-0060")})
			p, err := j.PrepareEffects(nil, nil, false, effects)
			if err != nil {
				t.Fatalf("step %d bulk+range prepare: %v", step, err)
			}
			seq++
			if !j.Install(p, seq) {
				t.Fatalf("step %d bulk+range install failed", step)
			}
			for _, e := range effects {
				if e.Kind == RangeEffect {
					ref = append(ref, refEntry{ns: e.Namespace, key: string(e.Key), end: string(e.End), rangeEffect: true, endBounded: true, seq: seq})
				} else {
					ref = append(ref, refEntry{ns: e.Namespace, key: string(e.Key), seq: seq})
				}
			}
			syncFloor()
		case 3:
			// Small catalog / raw / collection singleton updates mixed with bulk chunks.
			for _, ns := range []Namespace{namespaces[0], namespaces[1], namespaces[2]} {
				k := fmt.Sprintf("k-%04d", rng.Intn(300))
				var p Prepared
				if ns == (Namespace{}) {
					p, err = j.Prepare([]batch.Entry{{Type: batch.OpPut, Key: []byte(k)}}, nil, false)
				} else {
					p, err = j.PrepareEffects(nil, nil, false, []Effect{{Namespace: ns, Kind: PointEffect, Key: []byte(k)}})
				}
				if err != nil {
					t.Fatalf("step %d small prepare: %v", step, err)
				}
				seq++
				if !j.Install(p, seq) {
					t.Fatalf("step %d small install failed", step)
				}
				ref = append(ref, refEntry{ns: ns, key: k, seq: seq})
				syncFloor()
			}
		case 4:
			// Partial manual Evict() into the head chunk (tests mixed manual + bulk eviction).
			for i := 0; i < 15 && j.count > 0; i++ {
				j.Evict()
			}
			syncFloor()
		}

		// Verify point conflict oracle across all namespaces and starts.
		starts := []uint64{refFloor, seq}
		if refFloor > 0 {
			starts = append(starts, refFloor-1)
		}
		if seq > refFloor {
			starts = append(starts, seq-1)
		}
		if seq > refFloor+2 {
			starts = append(starts, seq-2)
		}
		for _, st := range starts {
			for _, ns := range namespaces {
				for _, k := range []string{"k-0000", "k-0055", "k-0100", "k-0199", "k-0299", "missing"} {
					got := j.PointChangedIn(st, ns, []byte(k))
					want := refPointChanged(st, ns, k)
					if got != want {
						t.Fatalf("step %d PointChangedIn(start=%d, ns=%+v, key=%q)=%v want %v (floor=%d)",
							step, st, ns, k, got, want, refFloor)
					}
				}
			}
		}
	}

	// Verify OnlyPointChanged detects a bulk-chunk point write accurately.
	ns := namespaces[2]
	bulk := make([]Effect, 72)
	for i := range bulk {
		bulk[i] = Effect{Namespace: ns, Kind: PointEffect, Key: []byte(fmt.Sprintf("only-%04d", i))}
	}
	startSeq := seq
	p, err := j.PrepareEffects(nil, nil, false, bulk)
	if err != nil {
		t.Fatal(err)
	}
	seq++
	if !j.Install(p, seq) {
		t.Fatal("install failed")
	}
	target := Dependency{Namespace: ns, Kind: PointEffect, Key: []byte("only-0042")}
	other := Dependency{Namespace: ns, Kind: PointEffect, Key: []byte("untouched")}
	if !j.OnlyPointChanged(startSeq, target, []Dependency{target, other}, nil) {
		t.Fatal("OnlyPointChanged missed point installed in bulk chunk")
	}
	if j.OnlyPointChanged(startSeq, other, []Dependency{target, other}, nil) {
		t.Fatal("OnlyPointChanged unexpectedly matched untouched key")
	}

	// Drain via Close and confirm zero retained points/ranges/chunks.
	j.Close()
	if count, used, _ := j.State(); count != 0 || used != 0 {
		t.Fatalf("post-close state=%d/%d want 0/0", count, used)
	}
	if pts, rngs, bar := j.Counts(); pts != 0 || rngs != 0 || bar {
		t.Fatalf("post-close counts=%d/%d/%v want 0/0/false", pts, rngs, bar)
	}
}

func BenchmarkHistoryBulkChunk3000Steady(b *testing.B) {
	const ringSize = 65536
	j, err := New(ringSize, 64<<20, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer j.Close()

	ns0 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1}
	ns1 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	ns2 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 2, Interpretation: 1}

	const batches = 32
	preparedEffects := make([][]Effect, batches)
	for batchIdx := 0; batchIdx < batches; batchIdx++ {
		effects := make([]Effect, 0, 3000)
		for _, ns := range []Namespace{ns0, ns1, ns2} {
			for i := 0; i < 1000; i++ {
				effects = append(effects, Effect{
					Namespace: ns,
					Kind:      PointEffect,
					Key:       []byte(fmt.Sprintf("b%02d-k%06d", batchIdx, i)),
				})
			}
		}
		preparedEffects[batchIdx] = effects
	}

	// Pre-fill ring so every iteration exercises steady-state wrap-around eviction.
	seq := uint64(0)
	for i := 0; i < batches; i++ {
		p, err := j.PrepareEffects(nil, nil, false, preparedEffects[i])
		if err != nil {
			b.Fatal(err)
		}
		seq++
		j.Install(p, seq)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p, err := j.PrepareEffects(nil, nil, false, preparedEffects[i%batches])
		if err != nil {
			b.Fatal(err)
		}
		seq++
		if !j.Install(p, seq) {
			b.Fatal("Install failed")
		}
	}
}

func w7HistMakeSortedBatch(batchIdx, perNS int, namespaces []Namespace) []Effect {
	effects := make([]Effect, 0, len(namespaces)*perNS)
	for nsIdx, ns := range namespaces {
		arena := make([]byte, perNS*24)
		for i := 0; i < perNS; i++ {
			k := arena[i*24 : (i+1)*24 : (i+1)*24]
			binary.BigEndian.PutUint32(k[0:4], uint32(nsIdx+1))
			binary.BigEndian.PutUint32(k[4:8], uint32(batchIdx))
			binary.BigEndian.PutUint64(k[8:16], uint64(i))
			binary.BigEndian.PutUint64(k[16:24], uint64(batchIdx*perNS+i))
			effects = append(effects, Effect{
				Namespace: ns,
				Kind:      PointEffect,
				Key:       k,
			})
		}
	}
	return effects
}

func TestW7HistBulk5000NoPrebuiltNeverDegradesToIndex(t *testing.T) {
	t.Run("Steady5000WrapAround", func(t *testing.T) {
		const (
			ringSize   = MaxJournalCapacity // 65536
			perNS      = 2500
			numBatches = 30 // 150,000 effects > 2x ring capacity
		)
		ns0 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1}
		ns1 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
		namespaces := []Namespace{ns0, ns1}

		j, err := New(ringSize, 128<<20, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()

		batches := make([][]Effect, numBatches)
		for b := 0; b < numBatches; b++ {
			batches[b] = w7HistMakeSortedBatch(b, perNS, namespaces)
		}

		for b := 0; b < numBatches; b++ {
			seq := uint64(b + 1)
			p, err := j.PrepareEffects(nil, nil, false, batches[b])
			if err != nil {
				t.Fatalf("batch %d PrepareEffects: %v", b, err)
			}
			if !j.Install(p, seq) {
				t.Fatalf("batch %d Install failed", b)
			}
			if j.points != 0 {
				t.Fatalf("batch %d degraded to j.index: points=%d bulkCount=%d bulkPoints=%d", b, j.points, j.bulkCount, j.bulkPoints)
			}
			if j.bulkCount == 0 || j.bulkPoints != j.logicalCount {
				t.Fatalf("batch %d unexpected bulk counts: bulkCount=%d bulkPoints=%d logicalCount=%d", b, j.bulkCount, j.bulkPoints, j.logicalCount)
			}
		}

		_, _, floor := j.State()
		if floor == 0 {
			t.Fatalf("expected wrap-around floor > 0, got 0")
		}
		if err := j.Check(floor - 1); !errors.Is(err, ErrTooOld) {
			t.Fatalf("Check(floor-1=%d)=%v want ErrTooOld", floor-1, err)
		}
		if err := j.Check(floor); err != nil {
			t.Fatalf("Check(floor=%d)=%v want nil", floor, err)
		}

		// Evicted batches (seq <= floor) must not report changed at start=floor;
		// surviving batches (seq > floor) must report changed for both PointChangedIn
		// and RangeChangedIn at start=floor and unchanged at start=seq.
		for b := 0; b < numBatches; b++ {
			seq := uint64(b + 1)
			sampleFirst := batches[b][0]
			sampleMid := batches[b][perNS/2]
			sampleLast := batches[b][len(batches[b])-1]
			wantAtFloor := seq > floor
			for _, eff := range []Effect{sampleFirst, sampleMid, sampleLast} {
				if got := j.PointChangedIn(floor, eff.Namespace, eff.Key); got != wantAtFloor {
					t.Fatalf("batch %d seq=%d floor=%d PointChangedIn=%v want %v", b, seq, floor, got, wantAtFloor)
				}
				lo := eff.Key
				hi := append(append([]byte(nil), eff.Key...), 0x01)
				if got := j.RangeChangedIn(floor, eff.Namespace, lo, hi); got != wantAtFloor {
					t.Fatalf("batch %d seq=%d floor=%d RangeChangedIn=%v want %v", b, seq, floor, got, wantAtFloor)
				}
				if seq > floor {
					if j.PointChangedIn(seq, eff.Namespace, eff.Key) {
						t.Fatalf("batch %d seq=%d falsely changed at start=seq", b, seq)
					}
					if j.RangeChangedIn(seq, eff.Namespace, lo, hi) {
						t.Fatalf("batch %d seq=%d range falsely changed at start=seq", b, seq)
					}
				}
			}
		}

		j.Close()
		if cnt, used, _ := j.State(); cnt != 0 || used != 0 {
			t.Fatalf("post-close state=%d/%d want 0/0", cnt, used)
		}
	})

	t.Run("SaturatedBulkChunksEvictsOldestChunk", func(t *testing.T) {
		// Directly exercise the needBulkSlot eviction path when j.bulkCount reaches
		// len(j.bulkChunks) while j.logicalCount + pointCount <= len(j.records).
		const ringSize = 1024
		var leases []*countedHistoryLease
		j, err := New(ringSize, 32<<20, func(a, b, c, d, e uint64) (Lease, error) {
			l := new(countedHistoryLease)
			leases = append(leases, l)
			return l, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		defer j.Close()

		// Cap bulkChunks to 2 slots so bulkCount saturates before j.records fills.
		j.bulkChunks = j.bulkChunks[:2]

		ns0 := Namespace{Kind: CollectionNamespace, Collection: 3, Domain: 0, Interpretation: 1}
		ns1 := Namespace{Kind: CollectionNamespace, Collection: 3, Domain: 1, Interpretation: 1}
		namespaces := []Namespace{ns0, ns1}

		const numBatches = 12
		batches := make([][]Effect, numBatches)
		for b := 0; b < numBatches; b++ {
			batches[b] = w7HistMakeSortedBatch(b, 40, namespaces) // 80 effects >= 64
		}

		for b := 0; b < numBatches; b++ {
			seq := uint64(b + 1)
			p, err := j.PrepareEffects(nil, nil, false, batches[b])
			if err != nil {
				t.Fatalf("batch %d PrepareEffects: %v", b, err)
			}
			if !j.Install(p, seq) {
				t.Fatalf("batch %d Install failed", b)
			}
			if j.points != 0 {
				t.Fatalf("batch %d degraded into j.index (points=%d) instead of evicting bulk slot (bulkCount=%d/%d)",
					b, j.points, j.bulkCount, len(j.bulkChunks))
			}
			if j.bulkCount > len(j.bulkChunks) {
				t.Fatalf("batch %d bulkCount=%d exceeds cap=%d", b, j.bulkCount, len(j.bulkChunks))
			}
		}

		_, _, floor := j.State()
		if floor != uint64(numBatches-len(j.bulkChunks)) {
			t.Fatalf("floor=%d want %d", floor, numBatches-len(j.bulkChunks))
		}
		if err := j.Check(floor - 1); !errors.Is(err, ErrTooOld) {
			t.Fatalf("Check(floor-1)=%v want ErrTooOld", err)
		}
		if err := j.Check(floor); err != nil {
			t.Fatalf("Check(floor)=%v want nil", err)
		}
		for b := 0; b < numBatches; b++ {
			seq := uint64(b + 1)
			want := seq > floor
			eff := batches[b][len(batches[b])/2]
			if got := j.PointChangedIn(floor, eff.Namespace, eff.Key); got != want {
				t.Fatalf("batch %d PointChangedIn=%v want %v", b, got, want)
			}
			lo := eff.Key
			hi := append(append([]byte(nil), eff.Key...), 0x01)
			if got := j.RangeChangedIn(floor, eff.Namespace, lo, hi); got != want {
				t.Fatalf("batch %d RangeChangedIn=%v want %v", b, got, want)
			}
		}

		// Evicted leases (1..floor) must be closed once; live leases still open.
		for s := uint64(1); s <= floor; s++ {
			if leases[s].closes != 1 {
				t.Fatalf("evicted lease[%d] closes=%d want 1", s, leases[s].closes)
			}
		}
		for s := floor + 1; s <= numBatches; s++ {
			if leases[s].closes != 0 {
				t.Fatalf("live lease[%d] closes=%d want 0", s, leases[s].closes)
			}
		}
	})
}

func TestW7HistBulk5000NoPrebuiltRace(t *testing.T) {
	ns0 := Namespace{Kind: CollectionNamespace, Collection: 11, Domain: 0, Interpretation: 1}
	ns1 := Namespace{Kind: CollectionNamespace, Collection: 11, Domain: 1, Interpretation: 1}
	namespaces := []Namespace{ns0, ns1}

	const workers = 4
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			j, err := New(16384, 64<<20, nil)
			if err != nil {
				t.Errorf("worker %d New: %v", workerID, err)
				return
			}
			defer j.Close()
			if workerID%2 == 1 {
				j.bulkChunks = j.bulkChunks[:2]
			}
			for b := 0; b < 10; b++ {
				effs := w7HistMakeSortedBatch(workerID*100+b, 1250, namespaces) // 2500 points
				p, err := j.PrepareEffects(nil, nil, false, effs)
				if err != nil {
					t.Errorf("worker %d batch %d prepare: %v", workerID, b, err)
					return
				}
				seq := uint64(b + 1)
				if !j.Install(p, seq) {
					t.Errorf("worker %d batch %d install failed", workerID, b)
					return
				}
				if j.points != 0 {
					t.Errorf("worker %d batch %d degraded to j.index: points=%d", workerID, b, j.points)
					return
				}
				_, _, floor := j.State()
				if err := j.Check(floor); err != nil {
					t.Errorf("worker %d Check(floor): %v", workerID, err)
					return
				}
				if !j.PointChangedIn(floor, effs[0].Namespace, effs[0].Key) {
					t.Errorf("worker %d batch %d lost installed key", workerID, b)
					return
				}
				if b%3 == 2 {
					j.Evict()
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestW7HistBulkChunkHighNamespaceKindConflict(t *testing.T) {
	// Namespace.Kind is an exported uint8; Kind >= 8 shifts uint8(1)<<Kind to 0.
	// Verify both PointChangedIn and RangeChangedIn detect conflicts in
	// non-prebuilt compact-arena and prebuilt external bulk chunks for Kind >= 8.
	highNS := Namespace{Kind: NamespaceKind(8), Collection: 42, Domain: 1, Interpretation: 1}
	otherHighNS := Namespace{Kind: NamespaceKind(9), Collection: 42, Domain: 2, Interpretation: 1}

	j, err := New(1024, 32<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()

	// 1. Non-prebuilt multi-namespace bulk chunk with Kind=8 and Kind=9.
	effs := w7HistMakeSortedBatch(1, 64, []Namespace{highNS, otherHighNS})
	p, err := j.PrepareEffects(nil, nil, false, effs)
	if err != nil {
		t.Fatalf("PrepareEffects: %v", err)
	}
	if !j.Install(p, 1) {
		t.Fatal("Install failed")
	}
	target := effs[32]
	lo := target.Key
	hi := append(append([]byte(nil), target.Key...), 0x01)
	if !j.PointChangedIn(0, target.Namespace, target.Key) {
		t.Fatalf("PointChangedIn missed Kind=8 key in non-prebuilt bulk chunk")
	}
	if !j.RangeChangedIn(0, target.Namespace, lo, hi) {
		t.Fatalf("RangeChangedIn missed Kind=8 range in non-prebuilt bulk chunk")
	}
	if j.PointChangedIn(1, target.Namespace, target.Key) {
		t.Fatalf("PointChangedIn falsely matched Kind=8 key at start=1")
	}
	if j.RangeChangedIn(1, target.Namespace, lo, hi) {
		t.Fatalf("RangeChangedIn falsely matched Kind=8 range at start=1")
	}

	// 2. Prebuilt external bulk chunk with Kind=8.
	effs2 := w7HistMakeSortedBatch(2, 64, []Namespace{highNS})
	pb, err := BuildPrebuiltEffects(effs2)
	if err != nil || pb == nil {
		t.Fatalf("BuildPrebuiltEffects: %v", err)
	}
	defer pb.Release()
	p2, err := j.PreparePrebuiltEffects(pb)
	if err != nil {
		t.Fatalf("PreparePrebuiltEffects: %v", err)
	}
	if !j.Install(p2, 2) {
		t.Fatal("prebuilt Install failed")
	}
	target2 := effs2[40]
	lo2 := target2.Key
	hi2 := append(append([]byte(nil), target2.Key...), 0x01)
	if !j.PointChangedIn(1, target2.Namespace, target2.Key) {
		t.Fatalf("PointChangedIn missed Kind=8 key in prebuilt bulk chunk")
	}
	if !j.RangeChangedIn(1, target2.Namespace, lo2, hi2) {
		t.Fatalf("RangeChangedIn missed Kind=8 range in prebuilt bulk chunk")
	}
}

func BenchmarkHistoryInstallBulk5000_NoPrebuilt(b *testing.B) {
	const (
		ringSize = MaxJournalCapacity // 65536
		perNS    = 2500               // 5,000 effects total (matching idx=0 batch=2500)
		batches  = 32
	)
	ns0 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 0, Interpretation: 1}
	ns1 := Namespace{Kind: CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	namespaces := []Namespace{ns0, ns1}

	preparedBatches := make([][]Effect, batches)
	for i := 0; i < batches; i++ {
		preparedBatches[i] = w7HistMakeSortedBatch(i, perNS, namespaces)
	}

	b.Run("SteadyWrapAround", func(b *testing.B) {
		j, err := New(ringSize, 128<<20, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer j.Close()

		seq := uint64(0)
		for i := 0; i < batches; i++ {
			p, err := j.PrepareEffects(nil, nil, false, preparedBatches[i])
			if err != nil {
				b.Fatal(err)
			}
			seq++
			if !j.Install(p, seq) {
				b.Fatal("prefill Install failed")
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			p, err := j.PrepareEffects(nil, nil, false, preparedBatches[i%batches])
			if err != nil {
				b.Fatal(err)
			}
			seq++
			if !j.Install(p, seq) {
				b.Fatal("Install failed")
			}
		}
	})

	b.Run("SaturatedBulkChunks", func(b *testing.B) {
		j, err := New(ringSize, 128<<20, nil)
		if err != nil {
			b.Fatal(err)
		}
		defer j.Close()
		// Cap bulkChunks so every steady-state install hits bulkCount == len(bulkChunks)
		// while logicalCount + 5000 <= len(j.records), directly testing needBulkSlot.
		j.bulkChunks = j.bulkChunks[:4]

		seq := uint64(0)
		for i := 0; i < 8; i++ {
			p, err := j.PrepareEffects(nil, nil, false, preparedBatches[i])
			if err != nil {
				b.Fatal(err)
			}
			seq++
			if !j.Install(p, seq) {
				b.Fatal("prefill Install failed")
			}
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			p, err := j.PrepareEffects(nil, nil, false, preparedBatches[i%batches])
			if err != nil {
				b.Fatal(err)
			}
			seq++
			if !j.Install(p, seq) {
				b.Fatal("Install failed")
			}
		}
	})
}
