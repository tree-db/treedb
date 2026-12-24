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
