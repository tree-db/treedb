package memtable

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"treedb.dev/internal/node"
)

func TestCOWRootPrepareIntoPublishAndCancel(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		stats := b.Stats()
		if stats.TotalBytes != 0 || stats.HistoryBytes != 0 || stats.ReservedBytes != 0 || stats.Generations != 0 {
			t.Errorf("COW budget leaked after Close: %+v", stats)
		}
	}()

	w, err := NewCOWWriter(b)
	if err != nil {
		t.Fatal(err)
	}
	p0, err := w.Prepare([]COWMutation{
		{Key: []byte("k0"), Value: []byte("v0"), Flags: node.FlagInline},
	}, COWPrepareOptions{})
	if err != nil {
		ret := w.Close()
		ret.Drain()
		t.Fatal(err)
	}
	baseRoot := p0.Publish()
	wret := w.Close()
	wret.Drain()
	defer func() {
		rret := baseRoot.Release()
		rret.Drain()
	}()

	// 1. Stage via PrepareInto and Cancel repeatedly: HistoryBytes, ReservedBytes,
	//    and TotalBytes must return byte-for-byte to baseline while baseRoot stays live.
	before := b.Stats()
	for i := 0; i < 10; i++ {
		var staged COWRootPrepared
		if err := baseRoot.PrepareInto(&staged, []COWMutation{
			{Key: []byte("k0"), Value: []byte(fmt.Sprintf("cancel-%04d", i)), Flags: node.FlagInline},
			{Key: []byte(fmt.Sprintf("extra-%d", i)), Value: make([]byte, 512), Flags: node.FlagInline},
		}, COWPrepareOptions{}, false); err != nil {
			t.Fatalf("iter=%d PrepareInto failed: %v", i, err)
		}
		mid := b.Stats()
		if mid.HistoryBytes != before.HistoryBytes {
			staged.Cancel()
			t.Fatalf("iter=%d PrepareInto modified HistoryBytes before Publish: before=%d mid=%d", i, before.HistoryBytes, mid.HistoryBytes)
		}
		if mid.ReservedBytes != before.ReservedBytes {
			staged.Cancel()
			t.Fatalf("iter=%d PrepareInto left bytes in ReservedBytes (MaxInFlightBytes): before=%d mid=%d", i, before.ReservedBytes, mid.ReservedBytes)
		}
		if mid.TotalBytes <= before.TotalBytes || mid.DeferredBytes <= before.DeferredBytes {
			staged.Cancel()
			t.Fatalf("iter=%d expected TotalBytes and DeferredBytes to include staged bytes before Cancel: before=%+v mid=%+v", i, before, mid)
		}
		staged.Cancel()
		// Second Cancel must be a safe no-op.
		staged.Cancel()

		after := b.Stats()
		if after.HistoryBytes != before.HistoryBytes ||
			after.ReservedBytes != before.ReservedBytes ||
			after.DeferredBytes != before.DeferredBytes ||
			after.TotalBytes != before.TotalBytes {
			t.Fatalf("iter=%d Cancel leaked budget: before=%+v after=%+v", i, before, after)
		}
	}

	// 2. Stage via PrepareInto and Publish: verify updated values and unchanged baseRoot.
	var staged COWRootPrepared
	if err := baseRoot.PrepareInto(&staged, []COWMutation{
		{Key: []byte("k0"), Value: []byte("v1"), Flags: node.FlagInline},
		{Key: []byte("k1"), Value: []byte("v2"), Flags: node.FlagInline},
	}, COWPrepareOptions{}, false); err != nil {
		t.Fatalf("PrepareInto for publish failed: %v", err)
	}
	nextRoot := staged.Publish()
	defer func() {
		rret := nextRoot.Release()
		rret.Drain()
	}()

	if rec, ok := baseRoot.Get([]byte("k0")); !ok || string(rec.Value) != "v0" {
		t.Fatalf("baseRoot mutated: ok=%t val=%q", ok, string(rec.Value))
	}
	if _, ok := baseRoot.Get([]byte("k1")); ok {
		t.Fatal("baseRoot unexpectedly contains k1")
	}
	if rec, ok := nextRoot.Get([]byte("k0")); !ok || string(rec.Value) != "v1" {
		t.Fatalf("nextRoot k0 mismatch: ok=%t val=%q", ok, string(rec.Value))
	}
	if rec, ok := nextRoot.Get([]byte("k1")); !ok || string(rec.Value) != "v2" {
		t.Fatalf("nextRoot k1 mismatch: ok=%t val=%q", ok, string(rec.Value))
	}
}

func TestCOWRootPrepareIntoConcurrentCancelAndPublishRace(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	w, err := NewCOWWriter(b)
	if err != nil {
		t.Fatal(err)
	}
	p0, err := w.Prepare([]COWMutation{
		{Key: []byte("k0"), Value: []byte("seed"), Flags: node.FlagInline},
	}, COWPrepareOptions{})
	if err != nil {
		ret := w.Close()
		ret.Drain()
		t.Fatal(err)
	}
	baseRoot := p0.Publish()
	wret := w.Close()
	wret.Drain()
	defer func() {
		rret := baseRoot.Release()
		rret.Drain()
	}()

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				var staged COWRootPrepared
				err := baseRoot.PrepareInto(&staged, []COWMutation{
					{Key: []byte("k0"), Value: []byte(fmt.Sprintf("w%d-%d", id, i)), Flags: node.FlagInline},
				}, COWPrepareOptions{}, false)
				if err != nil {
					errs <- err
					return
				}
				if i%2 == 0 {
					staged.Cancel()
				} else {
					root := staged.Publish()
					rret := root.Release()
					rret.Drain()
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestCOWRootPrepareIntoOrderedCancelAndFailureNoHistoryLeak(t *testing.T) {
	limits := DefaultCOWLimits()
	limits.MaxGenerationBytes = 64 << 10
	limits.MaxInFlightBytes = 128 << 10
	limits.MaxTotalBytes = 512 << 10
	limits.MaxRetiredBytes = 512 << 10
	b, err := NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		stats := b.Stats()
		if stats.TotalBytes != 0 || stats.HistoryBytes != 0 || stats.ReservedBytes != 0 || stats.DeferredBytes != 0 || stats.Generations != 0 {
			t.Errorf("ordered COW budget leaked after Close: stats=%+v", stats)
		}
	}()

	w, err := NewCOWOrderedWriter(b)
	if err != nil {
		t.Fatal(err)
	}
	p0, err := w.Prepare([]COWMutation{
		{Key: []byte("k0"), Value: []byte("v0"), Flags: node.FlagInline},
	}, COWPrepareOptions{})
	if err != nil {
		ret := w.Close()
		ret.Drain()
		t.Fatal(err)
	}
	baseRoot := p0.Publish()
	wret := w.Close()
	wret.Drain()
	defer func() {
		rret := baseRoot.Release()
		rret.Drain()
	}()

	// 1. Repeatedly stage and Cancel an ordered root while baseRoot stays live:
	//    fork header charge and preparation bytes must all refund byte-for-byte.
	before := b.Stats()
	for i := 0; i < 5; i++ {
		var staged COWRootPrepared
		if err := baseRoot.PrepareInto(&staged, []COWMutation{
			{Key: []byte(fmt.Sprintf("ok-%d", i)), Value: []byte("ordered-val"), Flags: node.FlagInline},
		}, COWPrepareOptions{}, false); err != nil {
			t.Fatalf("ordered Cancel iter=%d PrepareInto failed: %v", i, err)
		}
		mid := b.Stats()
		if mid.HistoryBytes != before.HistoryBytes {
			staged.Cancel()
			t.Fatalf("ordered iter=%d PrepareInto charged HistoryBytes before Publish: before=%d mid=%d", i, before.HistoryBytes, mid.HistoryBytes)
		}
		if mid.ReservedBytes != before.ReservedBytes {
			staged.Cancel()
			t.Fatalf("ordered iter=%d PrepareInto left ReservedBytes: before=%d mid=%d", i, before.ReservedBytes, mid.ReservedBytes)
		}
		if mid.DeferredBytes <= before.DeferredBytes {
			staged.Cancel()
			t.Fatalf("ordered iter=%d PrepareInto did not record staged bytes in DeferredBytes: before=%+v mid=%+v", i, before, mid)
		}
		staged.Cancel()
		after := b.Stats()
		if after.HistoryBytes != before.HistoryBytes ||
			after.ReservedBytes != before.ReservedBytes ||
			after.DeferredBytes != before.DeferredBytes ||
			after.RetiredBytes != before.RetiredBytes ||
			after.TotalBytes != before.TotalBytes {
			t.Fatalf("ordered iter=%d Cancel leaked budget: before=%+v after=%+v", i, before, after)
		}
	}

	// 2. Repeatedly fail ordered PrepareInto with ErrCOWCapacity (oversized payload
	//    exceeding MaxGenerationBytes after forkCOWWriter succeeded): fork header
	//    charge must refund byte-for-byte while baseRoot stays live.
	oversized := make([]byte, 80<<10)
	before = b.Stats()
	for i := 0; i < 5; i++ {
		var staged COWRootPrepared
		err := baseRoot.PrepareInto(&staged, []COWMutation{
			{Key: []byte("big"), Value: oversized, Flags: node.FlagInline},
		}, COWPrepareOptions{}, false)
		if !errors.Is(err, ErrCOWCapacity) {
			staged.Cancel()
			t.Fatalf("ordered fail iter=%d got err=%v want ErrCOWCapacity", i, err)
		}
		after := b.Stats()
		if after.HistoryBytes != before.HistoryBytes ||
			after.ReservedBytes != before.ReservedBytes ||
			after.DeferredBytes != before.DeferredBytes ||
			after.RetiredBytes != before.RetiredBytes ||
			after.TotalBytes != before.TotalBytes {
			t.Fatalf("ordered fail iter=%d leaked fork header charge: before=%+v after=%+v", i, before, after)
		}
	}

	// 3. Stage and Publish an ordered successor cleanly.
	var staged COWRootPrepared
	if err := baseRoot.PrepareInto(&staged, []COWMutation{
		{Key: []byte("k1"), Value: []byte("v1"), Flags: node.FlagInline},
	}, COWPrepareOptions{}, false); err != nil {
		t.Fatalf("ordered publish PrepareInto failed: %v", err)
	}
	nextRoot := staged.Publish()
	defer func() {
		rret := nextRoot.Release()
		rret.Drain()
	}()
	if rec, ok := nextRoot.Get([]byte("k1")); !ok || string(rec.Value) != "v1" {
		t.Fatalf("ordered nextRoot k1 mismatch: ok=%t val=%q", ok, string(rec.Value))
	}
}

func makeW6C5BulkBatch(prefix string, start, count int, valSize int) []COWMutation {
	out := make([]COWMutation, count)
	val := make([]byte, valSize)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}
	for i := 0; i < count; i++ {
		out[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("%s-%06d", prefix, start+i)),
			Value: val,
			Flags: node.FlagInline,
		}
	}
	return out
}

func buildW6C5MixedBulkWarmBase(t *testing.T, b *COWBudget) *COWRoot {
	t.Helper()
	w, err := NewCOWWriter(b)
	if err != nil {
		t.Fatal(err)
	}
	// Seed cowBulkMinTreeEntries into w.private so subsequent sorted batches use bulk runs.
	seed := makeW6C5BulkBatch("a", 0, cowBulkMinTreeEntries, 16)
	p0, err := w.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		ret := w.Close()
		ret.Drain()
		t.Fatal(err)
	}
	root := p0.Publish()
	// Append (cowBulkTierFanout - 1) disjoint rawInline bulk runs so the next
	// disjoint non-rawInline PrebuiltBulk triggers mixed-run compaction with
	// substantial build-only normalization scratch (mixedNormTemp).
	const runEntries = 256
	for r := 0; r < cowBulkTierFanout-1; r++ {
		muts := makeW6C5BulkBatch(fmt.Sprintf("b%02d", r), 0, runEntries, 16)
		pCharge, _, ok := MeasureCOWPrebuiltBulk(muts)
		if !ok {
			t.Fatalf("MeasureCOWPrebuiltBulk(run %d) failed", r)
		}
		pb := BuildCOWPrebuiltBulkOwnedValues(muts, pCharge, 0)
		if pb == nil || !pb.rawInline {
			t.Fatalf("expected rawInline=true prebuilt bulk for run %d", r)
		}
		prep, err := w.Prepare(muts, COWPrepareOptions{
			KnownBrandNewKeys: true,
			PrebuiltBulk:      pb,
		})
		if err != nil {
			rret := root.Release()
			rret.Drain()
			wret := w.Close()
			wret.Drain()
			t.Fatalf("seed rawInline run %d failed: %v", r, err)
		}
		next := prep.Publish()
		rret := root.Release()
		rret.Drain()
		root = next
	}
	wret := w.Close()
	wret.Drain()
	return root
}

func TestCOWRootPrepareIntoMixedBulkCompactionRefundsBuildScratchBeforeNextRoot(t *testing.T) {
	// 1. Measure mixed-run bulk compaction retained charge vs build-only scratch
	//    on a generous probe budget.
	probeBudget, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	probeRoot1 := buildW6C5MixedBulkWarmBase(t, probeBudget)
	mixedBatch := makeW6C5BulkBatch("c99", 0, cowBulkMinBatchEntries, 16)
	mixedCharge, _, ok := MeasureCOWPrebuiltBulk(mixedBatch)
	if !ok {
		t.Fatal("MeasureCOWPrebuiltBulk(mixedBatch) failed")
	}
	makeMixedOpts := func() COWPrepareOptions {
		pb := BuildCOWPrebuiltBulk(mixedBatch, mixedCharge)
		if pb == nil || pb.rawInline {
			t.Fatal("expected non-rawInline prebuilt bulk for mixed compaction")
		}
		return COWPrepareOptions{
			KnownBrandNewKeys: true,
			PrebuiltBulk:      pb,
		}
	}

	probeBefore := probeBudget.Stats()
	var probeStaged1 COWRootPrepared
	if err := probeRoot1.PrepareInto(&probeStaged1, mixedBatch, makeMixedOpts(), false); err != nil {
		t.Fatalf("probe PrepareInto(root1) failed: %v", err)
	}
	probeMid := probeBudget.Stats()
	retained1 := probeMid.TotalBytes - probeBefore.TotalBytes
	if probeMid.PeakBytes <= probeMid.TotalBytes {
		probeStaged1.Cancel()
		t.Fatalf("expected build-only scratch to raise PeakBytes above staged TotalBytes: before=%+v mid=%+v", probeBefore, probeMid)
	}
	buildScratch := probeMid.PeakBytes - probeMid.TotalBytes
	if buildScratch < 16<<10 {
		probeStaged1.Cancel()
		t.Fatalf("expected substantial mixedNormTemp build scratch (>=16KiB), got %dB", buildScratch)
	}
	if probeMid.ReservedBytes != probeBefore.ReservedBytes {
		probeStaged1.Cancel()
		t.Fatalf("PrepareInto left bytes in ReservedBytes: before=%d mid=%d", probeBefore.ReservedBytes, probeMid.ReservedBytes)
	}
	if probeMid.DeferredBytes != probeBefore.DeferredBytes+retained1 {
		probeStaged1.Cancel()
		t.Fatalf("expected DeferredBytes delta == retained1 (%d), got %d", retained1, probeMid.DeferredBytes-probeBefore.DeferredBytes)
	}
	probeStaged1.Cancel()
	rret := probeRoot1.Release()
	rret.Drain()
	probeBudget.Close()

	// Build a second warm-root payload sized strictly smaller than buildScratch
	// so root1's retained + root2 fits under MaxTotalBytes ONLY when root1's
	// completed build-only scratch was refunded during moveReservedToStaged().
	val2Size := int(buildScratch / 2)
	if val2Size < 8<<10 {
		val2Size = 8 << 10
	}
	val2 := make([]byte, val2Size)
	for i := range val2 {
		val2[i] = byte('z' - (i % 26))
	}
	muts2 := []COWMutation{{Key: []byte("r2-k1"), Value: val2, Flags: node.FlagInline}}

	// Measure base footprint of both warm roots plus root2's exact total charge.
	measureBudget, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	mRoot1 := buildW6C5MixedBulkWarmBase(t, measureBudget)
	mW2, err := NewCOWWriter(measureBudget)
	if err != nil {
		t.Fatal(err)
	}
	mP2, err := mW2.Prepare([]COWMutation{{Key: []byte("r2-k0"), Value: []byte("seed"), Flags: node.FlagInline}}, COWPrepareOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mRoot2 := mP2.Publish()
	mW2Ret := mW2.Close()
	mW2Ret.Drain()
	baseTotal := measureBudget.Stats().TotalBytes
	var mS2 COWRootPrepared
	if err := mRoot2.PrepareInto(&mS2, muts2, COWPrepareOptions{}, false); err != nil {
		t.Fatal(err)
	}
	need2 := measureBudget.Stats().TotalBytes - baseTotal
	mS2.Cancel()
	if need2 >= buildScratch {
		t.Fatalf("test setup invariant violated: need2=%d must be < buildScratch=%d", need2, buildScratch)
	}
	mR1Ret := mRoot1.Release()
	mR1Ret.Drain()
	mR2Ret := mRoot2.Release()
	mR2Ret.Drain()
	measureBudget.Close()

	// 2. Construct a budget whose remaining headroom after seeding both warm
	//    roots is pinned (via a held external lease) so that:
	//    - root1's peak (retained1 + buildScratch) fits,
	//    - root1 retained + root2 (retained1 + need2) fits,
	//    - root1 retained + buildScratch + root2 EXCEEDS MaxTotalBytes.
	headroom := retained1 + buildScratch + 4096
	if headroom >= retained1+buildScratch+need2 {
		t.Fatalf("headroom=%d must be < retained1+buildScratch+need2=%d", headroom, retained1+buildScratch+need2)
	}
	limits := DefaultCOWLimits()
	limits.MaxTotalBytes = 8 << 20
	limits.MaxRetiredBytes = 8 << 20
	limits.MaxInFlightBytes = 8 << 20
	limits.MaxGenerationBytes = 8 << 20

	b, err := NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		stats := b.Stats()
		if stats.TotalBytes != 0 || stats.HistoryBytes != 0 || stats.ReservedBytes != 0 || stats.DeferredBytes != 0 || stats.Generations != 0 {
			t.Errorf("tight mixed-bulk COW budget leaked after Close: %+v", stats)
		}
	}()

	root1 := buildW6C5MixedBulkWarmBase(t, b)
	defer func() {
		ret := root1.Release()
		ret.Drain()
	}()
	w2, err := NewCOWWriter(b)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := w2.Prepare([]COWMutation{{Key: []byte("r2-k0"), Value: []byte("seed"), Flags: node.FlagInline}}, COWPrepareOptions{})
	if err != nil {
		ret := w2.Close()
		ret.Drain()
		t.Fatal(err)
	}
	root2 := p2.Publish()
	w2Ret := w2.Close()
	w2Ret.Drain()
	defer func() {
		ret := root2.Release()
		ret.Drain()
	}()

	seeded := b.Stats()
	if limits.MaxTotalBytes <= seeded.TotalBytes+headroom {
		t.Fatalf("budget too small for filler: max=%d seeded=%d headroom=%d", limits.MaxTotalBytes, seeded.TotalBytes, headroom)
	}
	fillerBytes := limits.MaxTotalBytes - seeded.TotalBytes - headroom
	filler, err := b.AcquireExternal(fillerBytes)
	if err != nil {
		t.Fatalf("AcquireExternal(filler=%d) failed: %v", fillerBytes, err)
	}
	defer filler.Close()

	before := b.Stats()
	tightMaxTotal := limits.MaxTotalBytes

	// 3. Stage root1 (mixed bulk compaction) then stage root2 on the tight budget,
	//    then Cancel both and verify byte-for-byte restoration.
	var staged1, staged2 COWRootPrepared
	if err := root1.PrepareInto(&staged1, mixedBatch, makeMixedOpts(), false); err != nil {
		t.Fatalf("tight PrepareInto(root1) failed: %v", err)
	}
	after1 := b.Stats()
	if after1.TotalBytes >= before.TotalBytes+retained1+buildScratch {
		staged1.Cancel()
		t.Fatalf("root1 build scratch not refunded at staging transition: before=%+v after1=%+v retained1=%d scratch=%d", before, after1, retained1, buildScratch)
	}
	if err := root2.PrepareInto(&staged2, muts2, COWPrepareOptions{}, false); err != nil {
		staged1.Cancel()
		t.Fatalf("tight PrepareInto(root2) after root1 build scratch refund failed: %v (after1=%+v tightMax=%d)", err, after1, tightMaxTotal)
	}
	staged2.Cancel()
	staged1.Cancel()
	afterCancel := b.Stats()
	if afterCancel.HistoryBytes != before.HistoryBytes ||
		afterCancel.ReservedBytes != before.ReservedBytes ||
		afterCancel.DeferredBytes != before.DeferredBytes ||
		afterCancel.RetiredBytes != before.RetiredBytes ||
		afterCancel.TotalBytes != before.TotalBytes {
		t.Fatalf("Cancel after tight mixed-bulk staging leaked bytes: before=%+v after=%+v", before, afterCancel)
	}

	// 4. Re-stage both roots under the same tight budget and Publish both cleanly.
	if err := root1.PrepareInto(&staged1, mixedBatch, makeMixedOpts(), false); err != nil {
		t.Fatalf("publish-phase PrepareInto(root1) failed: %v", err)
	}
	if err := root2.PrepareInto(&staged2, muts2, COWPrepareOptions{}, false); err != nil {
		staged1.Cancel()
		t.Fatalf("publish-phase PrepareInto(root2) failed: %v", err)
	}
	pub1 := staged1.Publish()
	defer func() {
		ret := pub1.Release()
		ret.Drain()
	}()
	pub2 := staged2.Publish()
	defer func() {
		ret := pub2.Release()
		ret.Drain()
	}()
	if _, ok := pub1.Get(mixedBatch[0].Key); !ok {
		t.Fatal("published mixed-bulk root1 missing first new key")
	}
	if rec, ok := pub2.Get([]byte("r2-k1")); !ok || len(rec.Value) != len(val2) {
		t.Fatalf("published root2 value mismatch: ok=%t len=%d want=%d", ok, len(rec.Value), len(val2))
	}
	afterPub := b.Stats()
	if afterPub.ReservedBytes != before.ReservedBytes || afterPub.DeferredBytes != before.DeferredBytes {
		t.Fatalf("expected zero residual Reserved/Deferred after Publish: before=%+v afterPub=%+v", before, afterPub)
	}
}
