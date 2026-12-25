package memtable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/internal/node"
)

func TestW9_2_AcquireExternalResizableValueGuardsZeroAllocAndAccounting(t *testing.T) {
	if got := unsafe.Sizeof(COWExternalLease{}); got != 24 {
		t.Fatalf("unsafe.Sizeof(COWExternalLease{})=%d, want 24 (must fit in existing struct padding)", got)
	}
	if got := unsafe.Sizeof(COWRoot{}); got != 88 {
		t.Fatalf("unsafe.Sizeof(COWRoot{})=%d, want 88 (must not grow COWRoot)", got)
	}

	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}

	before := b.Stats()
	lease, err := b.AcquireExternalResizableValue(256)
	if err != nil {
		t.Fatalf("AcquireExternalResizableValue: %v", err)
	}
	after := b.Stats()
	if after.ExternalBytes-before.ExternalBytes != 256 ||
		after.ReservedBytes-before.ReservedBytes != 256 ||
		after.ExternalLeases-before.ExternalLeases != 1 {
		t.Fatalf("unexpected resizable value lease accounting: before=%+v after=%+v", before, after)
	}

	// Grow within fast-shard threshold.
	if err := lease.Resize(1024); err != nil {
		t.Fatalf("fast Resize grow: %v", err)
	}
	if got := b.Stats(); got.ExternalBytes-before.ExternalBytes != 1024 || got.ExternalLeases-before.ExternalLeases != 1 {
		t.Fatalf("after fast grow: got=%+v before=%+v", got, before)
	}

	// Shrink within fast-shard threshold (including down to 0 and back up).
	if err := lease.Resize(0); err != nil {
		t.Fatalf("fast Resize shrink to 0: %v", err)
	}
	if got := b.Stats(); got.ExternalBytes != before.ExternalBytes || got.ExternalLeases != before.ExternalLeases+1 {
		t.Fatalf("after fast shrink to 0: got=%+v before=%+v", got, before)
	}
	if err := lease.Resize(512); err != nil {
		t.Fatalf("fast Resize grow from 0: %v", err)
	}

	// Split/ShrinkNative/IdleScratch transfers remain strictly forbidden for embedded leases.
	if err := lease.ShrinkNativeBytes(64, 64); !errors.Is(err, ErrCOWCapacity) {
		t.Fatalf("embedded resizable ShrinkNativeBytes err=%v, want ErrCOWCapacity", err)
	}
	if err := lease.ShrinkToNativeFloor(64); !errors.Is(err, ErrCOWCapacity) {
		t.Fatalf("embedded resizable ShrinkToNativeFloor err=%v, want ErrCOWCapacity", err)
	}
	if _, err := lease.SplitNativeBytes(64, 64); !errors.Is(err, ErrCOWCapacity) {
		t.Fatalf("embedded resizable SplitNativeBytes err=%v, want ErrCOWCapacity", err)
	}
	if b.PutIdleReadScratch(struct{}{}, [2]*COWExternalLease{&lease, nil}) {
		t.Fatal("PutIdleReadScratch accepted embedded resizable lease")
	}
	if b.PutIdleBatchScratch(struct{}{}, &lease, 64) {
		t.Fatal("PutIdleBatchScratch accepted embedded resizable lease")
	}
	if b.ParkIdleBatchScratchFromLease(struct{}{}, &lease, 64, 64) {
		t.Fatal("ParkIdleBatchScratchFromLease accepted embedded resizable lease")
	}
	if val, _ := b.TakeIdleBatchScratchIntoLease(&lease); val != nil {
		t.Fatal("TakeIdleBatchScratchIntoLease accepted embedded resizable lease")
	}

	// Grow past cowFastExtMaxLease (promotes to b.mu slow path) and shrink back.
	const largeBytes = cowFastExtMaxLease + 8192
	if err := lease.Resize(largeBytes); err != nil {
		t.Fatalf("promoted Resize grow: %v", err)
	}
	if got := b.Stats(); got.ExternalBytes-before.ExternalBytes != largeBytes || got.ExternalLeases-before.ExternalLeases != 1 {
		t.Fatalf("after promoted grow: got=%+v before=%+v", got, before)
	}
	if err := lease.Resize(256); err != nil {
		t.Fatalf("promoted Resize shrink: %v", err)
	}
	if got := b.Stats(); got.ExternalBytes-before.ExternalBytes != 256 {
		t.Fatalf("after promoted shrink: got=%+v before=%+v", got, before)
	}

	// Capacity enforcement: refuse grow past MaxInFlightBytes without losing existing charge.
	if err := lease.Resize(b.Limits().MaxInFlightBytes + 1); !errors.Is(err, ErrCOWCapacity) {
		t.Fatalf("over-limit Resize err=%v, want ErrCOWCapacity", err)
	}
	if got := b.Stats(); got.ExternalBytes-before.ExternalBytes != 256 {
		t.Fatalf("over-limit Resize corrupted charge: got=%+v before=%+v", got, before)
	}
	if _, err := b.AcquireExternalResizableValue(b.Limits().MaxInFlightBytes + 1); !errors.Is(err, ErrCOWCapacity) {
		t.Fatalf("over-limit AcquireExternalResizableValue err=%v, want ErrCOWCapacity", err)
	}

	lease.Close()
	lease.Close() // idempotent
	if err := lease.Resize(64); !errors.Is(err, ErrCOWClosed) {
		t.Fatalf("Resize after Close err=%v, want ErrCOWClosed", err)
	}
	if got := b.Stats(); got.ExternalBytes != before.ExternalBytes || got.ExternalLeases != before.ExternalLeases {
		t.Fatalf("Close did not refund resizable lease: got=%+v before=%+v", got, before)
	}

	// Verify 0 heap allocs for AcquireExternalResizableValue + grow + shrink + Close.
	allocs := testing.AllocsPerRun(200, func() {
		l, err := b.AcquireExternalResizableValue(128)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Resize(1024); err != nil {
			t.Fatal(err)
		}
		if err := l.Resize(256); err != nil {
			t.Fatal(err)
		}
		l.Close()
	})
	if allocs != 0 {
		t.Fatalf("AcquireExternalResizableValue+Resize(grow+shrink)+Close allocated %.0f objects, want 0", allocs)
	}

	// Concurrent stress under -race across fast and promoted sizes.
	const workers = 16
	const iters = 300
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				l, err := b.AcquireExternalResizableValue(128)
				if err != nil {
					errCh <- err
					return
				}
				if err := l.Resize(uint64(256 + (i%8)*256)); err != nil {
					l.Close()
					errCh <- err
					return
				}
				if (id+i)%19 == 0 {
					if err := l.Resize(cowFastExtMaxLease + 4096); err != nil {
						l.Close()
						errCh <- err
						return
					}
				}
				if err := l.Resize(128); err != nil {
					l.Close()
					errCh <- err
					return
				}
				l.Close()
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Post-budget-Close behavior: shrink permitted, grow refused, full zero-leak after Close.
	held, err := b.AcquireExternalResizableValue(512)
	if err != nil {
		t.Fatalf("AcquireExternalResizableValue before budget Close: %v", err)
	}
	b.Close()
	if _, err := b.AcquireExternalResizableValue(64); !errors.Is(err, ErrCOWClosed) {
		t.Fatalf("AcquireExternalResizableValue after Close err=%v, want ErrCOWClosed", err)
	}
	if err := held.Resize(1024); !errors.Is(err, ErrCOWClosed) {
		t.Fatalf("grow Resize after budget Close err=%v, want ErrCOWClosed", err)
	}
	if err := held.Resize(128); err != nil {
		t.Fatalf("shrink Resize after budget Close: %v", err)
	}
	held.Close()
	if got := b.Stats(); got.TotalBytes != 0 || got.ReservedBytes != 0 || got.ExternalBytes != 0 || got.ExternalLeases != 0 || got.ControlBytes != 0 {
		t.Fatalf("leaked budget stats: %+v", got)
	}
}

func TestW9_2_COWDeltaBatchAppendTailAndConcurrentSnapshotIsolation(t *testing.T) {
	limits := DefaultCOWLimits()
	limits.MaxInFlightBytes = 64 << 20
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxRetiredBytes = 64 << 20
	limits.MaxTotalBytes = 128 << 20
	b, err := NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 || got.Views != 0 || got.Generations != 0 || got.ExternalLeases != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	writer, err := NewCOWWriter(b)
	if err != nil {
		t.Fatal(err)
	}
	defer cowTestClose(writer)

	// Seed >= cowDeltaBatchMinTreeEntries keys into base B-tree.
	expected := make(map[string]string, 512)
	seed := make([]COWMutation, 300)
	for i := range seed {
		k := fmt.Sprintf("a-%06d", i)
		v := fmt.Sprintf("seed-%06d", i)
		seed[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		expected[k] = v
	}
	root := cowTestPublish(t, writer, seed)

	cloneMap := func(src map[string]string) map[string]string {
		dst := make(map[string]string, len(src))
		for k, v := range src {
			dst[k] = v
		}
		return dst
	}

	pinned := []*COWRoot{root}
	pinnedMaps := []map[string]string{cloneMap(expected)}
	defer func() {
		for _, r := range pinned {
			cowTestRelease(r)
		}
	}()

	// 1. Monotonic 2-key batches via COWWriter: verify append-tail sharing,
	// exact Estimate == Prepare, RawBatchPredictionUpperBound >= Estimate, and
	// snapshot immutability.
	var sharedTailPtr *cowDeltaEntry
	for step := 0; step < 20; step++ {
		batch := []COWMutation{
			{Key: []byte(fmt.Sprintf("m-%06d", step*2)), Value: []byte(fmt.Sprintf("v-%06d", step*2)), Flags: node.FlagInline},
			{Key: []byte(fmt.Sprintf("m-%06d", step*2+1)), Value: []byte(fmt.Sprintf("v-%06d", step*2+1)), Flags: node.FlagInline},
		}
		est, err := writer.Estimate(batch, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("step %d Estimate: %v", step, err)
		}
		if bound, ok := writer.RawBatchPredictionUpperBound(batch); ok && est.Total() > bound.Total() {
			t.Fatalf("step %d Estimate total %d > RawBatchPredictionUpperBound %d", step, est.Total(), bound.Total())
		}
		if step >= 2 && step < 8 && est.Nodes != 0 {
			t.Fatalf("step %d expected append-tail Estimate.Nodes=0, got %d", step, est.Nodes)
		}
		prep, err := writer.Prepare(batch, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("step %d Prepare: %v", step, err)
		}
		if prep.Charge() != est {
			t.Fatalf("step %d Prepare charge %+v != Estimate %+v", step, prep.Charge(), est)
		}
		next := prep.Publish()
		if step == 1 {
			sharedTailPtr = unsafe.SliceData(next.delta)
		} else if step >= 2 && step < 8 && unsafe.SliceData(next.delta) != sharedTailPtr {
			t.Fatalf("step %d did not reuse batch append-tail backing", step)
		}
		for _, m := range batch {
			expected[string(m.Key)] = string(m.Value)
		}
		pinned = append(pinned, next)
		pinnedMaps = append(pinnedMaps, cloneMap(expected))
	}

	// Cancel a batch append-tail preparation and confirm prior snapshot + next publish are clean.
	cancelBatch := []COWMutation{
		{Key: []byte("m-900001"), Value: []byte("cancelled-1"), Flags: node.FlagInline},
		{Key: []byte("m-900002"), Value: []byte("cancelled-2"), Flags: node.FlagInline},
	}
	cancelPrep, err := writer.Prepare(cancelBatch, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("cancel Prepare: %v", err)
	}
	ret := cancelPrep.Cancel()
	ret.Drain()
	latest := pinned[len(pinned)-1]
	if _, ok := latest.Get([]byte("m-900001")); ok {
		t.Fatal("cancelled batch key visible in prior root")
	}

	// 2. Concurrent -race test on COWRoot.PrepareInto (both racing writers on
	// the SAME root claiming deltaTail AND concurrent readers across all pinned
	// snapshots).
	baseRoot := pinned[0]
	var curRoot *COWRoot
	curRoot = baseRoot
	if !curRoot.RetainOwned() {
		t.Fatal("RetainOwned baseRoot failed")
	}
	curExpected := cloneMap(pinnedMaps[0])

	// Build a chain of monotonic 2-key updates through COWRoot.PrepareInto.
	chain := []*COWRoot{curRoot}
	chainMaps := []map[string]string{cloneMap(curExpected)}
	defer func() {
		for _, r := range chain {
			cowTestRelease(r)
		}
	}()

	for step := 0; step < 12; step++ {
		batch := []COWMutation{
			{Key: []byte(fmt.Sprintf("r-%06d", step*2)), Value: []byte(fmt.Sprintf("rv-%06d", step*2)), Flags: node.FlagInline},
			{Key: []byte(fmt.Sprintf("r-%06d", step*2+1)), Value: []byte(fmt.Sprintf("rv-%06d", step*2+1)), Flags: node.FlagInline},
		}
		var staged COWRootPrepared
		if err := curRoot.PrepareInto(&staged, batch, COWPrepareOptions{}, false); err != nil {
			t.Fatalf("PrepareInto step %d: %v", step, err)
		}
		curRoot = staged.Publish()
		for _, m := range batch {
			curExpected[string(m.Key)] = string(m.Value)
		}
		chain = append(chain, curRoot)
		chainMaps = append(chainMaps, cloneMap(curExpected))
	}

	// Now race 4 concurrent readers over EVERY historical snapshot in chain AND
	// 4 concurrent PrepareInto writers branching off the SAME tail-bearing root!
	branchParent := chain[4]
	branchParentMap := chainMaps[4]
	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	for rIdx := 0; rIdx < 4; rIdx++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				snapIdx := (id + iter) % len(chain)
				snap := chain[snapIdx]
				want := chainMaps[snapIdx]
				if snap.Len() != len(want) {
					errCh <- fmt.Errorf("snap %d Len=%d want %d", snapIdx, snap.Len(), len(want))
					return
				}
				for k, v := range want {
					got, ok := snap.Get([]byte(k))
					if !ok || got.Value != v {
						errCh <- fmt.Errorf("snap %d key %q got=(%q,%v) want=%q", snapIdx, k, got.Value, ok, v)
						return
					}
				}
			}
		}(rIdx)
	}

	for wIdx := 0; wIdx < 4; wIdx++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			batch := []COWMutation{
				{Key: []byte(fmt.Sprintf("z-branch-%d-0", id)), Value: []byte(fmt.Sprintf("bv-%d-0", id)), Flags: node.FlagInline},
				{Key: []byte(fmt.Sprintf("z-branch-%d-1", id)), Value: []byte(fmt.Sprintf("bv-%d-1", id)), Flags: node.FlagInline},
			}
			var staged COWRootPrepared
			if err := branchParent.PrepareInto(&staged, batch, COWPrepareOptions{}, false); err != nil {
				errCh <- fmt.Errorf("branch %d PrepareInto: %w", id, err)
				return
			}
			child := staged.Publish()
			defer cowTestRelease(child)
			// Child must contain parent + its own 2 keys and NEVER another branch's keys.
			if child.Len() != len(branchParentMap)+2 {
				errCh <- fmt.Errorf("branch %d Len=%d want %d", id, child.Len(), len(branchParentMap)+2)
				return
			}
			for _, m := range batch {
				got, ok := child.Get(m.Key)
				if !ok || got.Value != string(m.Value) {
					errCh <- fmt.Errorf("branch %d missing own key %q", id, m.Key)
					return
				}
			}
			for other := 0; other < 4; other++ {
				if other == id {
					continue
				}
				if _, ok := child.Get([]byte(fmt.Sprintf("z-branch-%d-0", other))); ok {
					errCh <- fmt.Errorf("branch %d observed sibling branch %d key", id, other)
					return
				}
			}
		}(wIdx)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify all pinned snapshots from writer remain untouched.
	for i, snap := range pinned {
		verifyRootMatchesMap(t, snap, pinnedMaps[i])
	}
	for i, snap := range chain {
		verifyRootMatchesMap(t, snap, chainMaps[i])
	}
}

func BenchmarkW9_2_AcquireExternalResizableValue(b *testing.B) {
	budget, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()

	b.Run("PointerLease_GrowShrinkClose", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			l, err := budget.AcquireExternal(256)
			if err != nil {
				b.Fatal(err)
			}
			if err := l.Resize(1024); err != nil {
				b.Fatal(err)
			}
			if err := l.Resize(256); err != nil {
				b.Fatal(err)
			}
			l.Close()
		}
	})

	b.Run("ResizableValue_GrowShrinkClose", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			l, err := budget.AcquireExternalResizableValue(256)
			if err != nil {
				b.Fatal(err)
			}
			if err := l.Resize(1024); err != nil {
				b.Fatal(err)
			}
			if err := l.Resize(256); err != nil {
				b.Fatal(err)
			}
			l.Close()
		}
	})

	b.Run("ResizableValue_Parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				l, err := budget.AcquireExternalResizableValue(256)
				if err != nil {
					b.Fatal(err)
				}
				if err := l.Resize(1024); err != nil {
					b.Fatal(err)
				}
				if err := l.Resize(256); err != nil {
					b.Fatal(err)
				}
				l.Close()
			}
		})
	})
}

func BenchmarkW9_2_COWDeltaSmallCommits(b *testing.B) {
	makeSeededRoot := func(b *testing.B, n int) (*COWBudget, *COWWriter, *COWRoot, [][]byte) {
		b.Helper()
		limits := DefaultCOWLimits()
		limits.MaxInFlightBytes = 256 << 20
		limits.MaxGenerationBytes = 256 << 20
		limits.MaxRetiredBytes = 256 << 20
		limits.MaxTotalBytes = 512 << 20
		budget, err := NewCOWBudget(limits)
		if err != nil {
			b.Fatal(err)
		}
		writer, err := NewCOWWriter(budget)
		if err != nil {
			budget.Close()
			b.Fatal(err)
		}
		keys := make([][]byte, n)
		seed := make([]COWMutation, n)
		val := bytes.Repeat([]byte("a"), 80)
		for i := 0; i < n; i++ {
			k := []byte(fmt.Sprintf("acct-%08d", i))
			keys[i] = k
			seed[i] = COWMutation{Key: k, Value: val, Flags: node.FlagInline}
		}
		prep, err := writer.Prepare(seed, COWPrepareOptions{})
		if err != nil {
			b.Fatal(err)
		}
		root := prep.Publish()
		return budget, writer, root, keys
	}

	b.Run("Batch2_RandomUpdates_RootPrepareInto", func(b *testing.B) {
		budget, writer, root, keys := makeSeededRoot(b, 4096)
		cleanup := func() {
			if root != nil {
				ret := root.Release()
				ret.Drain()
			}
			if writer != nil {
				wret := writer.Close()
				wret.Drain()
			}
			if budget != nil {
				budget.Close()
			}
		}
		defer func() { cleanup() }()
		rng := rand.New(rand.NewSource(42))
		const poolSize = 2048
		batches := make([][2]COWMutation, poolSize)
		val := bytes.Repeat([]byte("u"), 80)
		for i := range batches {
			a := rng.Intn(len(keys))
			c := rng.Intn(len(keys) - 1)
			if c >= a {
				c++
			}
			if a > c {
				a, c = c, a
			}
			batches[i][0] = COWMutation{Key: keys[a], Value: val, Flags: node.FlagInline}
			batches[i][1] = COWMutation{Key: keys[c], Value: val, Flags: node.FlagInline}
		}
		var staged COWRootPrepared
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i > 0 && i%1024 == 0 {
				b.StopTimer()
				cleanup()
				budget, writer, root, _ = makeSeededRoot(b, 4096)
				b.StartTimer()
			}
			batch := batches[i%poolSize][:]
			if err := root.PrepareInto(&staged, batch, COWPrepareOptions{}, false); err != nil {
				b.Fatal(err)
			}
			next := staged.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
	})

	b.Run("Batch2_MonotonicAppends_RootPrepareInto", func(b *testing.B) {
		budget, writer, baseRoot, _ := makeSeededRoot(b, 512)
		root := baseRoot
		if !root.RetainOwned() {
			b.Fatal("RetainOwned failed")
		}
		cleanup := func() {
			if root != nil {
				ret := root.Release()
				ret.Drain()
			}
			if baseRoot != nil {
				ret := baseRoot.Release()
				ret.Drain()
			}
			if writer != nil {
				wret := writer.Close()
				wret.Drain()
			}
			if budget != nil {
				budget.Close()
			}
		}
		defer func() { cleanup() }()
		const runLen = 32
		batches := make([][2]COWMutation, runLen)
		val := bytes.Repeat([]byte("m"), 80)
		for i := 0; i < runLen; i++ {
			batches[i][0] = COWMutation{Key: []byte(fmt.Sprintf("xfer-%08d", i*2)), Value: val, Flags: node.FlagInline}
			batches[i][1] = COWMutation{Key: []byte(fmt.Sprintf("xfer-%08d", i*2+1)), Value: val, Flags: node.FlagInline}
		}
		var staged COWRootPrepared
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			step := i % runLen
			if step == 0 && i > 0 {
				b.StopTimer()
				if i%4096 == 0 {
					cleanup()
					budget, writer, baseRoot, _ = makeSeededRoot(b, 512)
					root = baseRoot
					if !root.RetainOwned() {
						b.Fatal("RetainOwned failed")
					}
				} else {
					ret := root.Release()
					ret.Drain()
					root = baseRoot
					if !root.RetainOwned() {
						b.Fatal("RetainOwned failed")
					}
				}
				b.StartTimer()
			}
			if err := root.PrepareInto(&staged, batches[step][:], COWPrepareOptions{KnownBrandNewKeys: true}, false); err != nil {
				b.Fatal(err)
			}
			next := staged.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
	})

	b.Run("Single1_MonotonicAppends_RootPrepareInto", func(b *testing.B) {
		budget, writer, baseRoot, _ := makeSeededRoot(b, 512)
		root := baseRoot
		if !root.RetainOwned() {
			b.Fatal("RetainOwned failed")
		}
		cleanup := func() {
			if root != nil {
				ret := root.Release()
				ret.Drain()
			}
			if baseRoot != nil {
				ret := baseRoot.Release()
				ret.Drain()
			}
			if writer != nil {
				wret := writer.Close()
				wret.Drain()
			}
			if budget != nil {
				budget.Close()
			}
		}
		defer func() { cleanup() }()
		const runLen = 16
		batches := make([][1]COWMutation, runLen)
		val := bytes.Repeat([]byte("t"), 80)
		for i := 0; i < runLen; i++ {
			batches[i][0] = COWMutation{Key: []byte(fmt.Sprintf("xfer-%08d", i)), Value: val, Flags: node.FlagInline}
		}
		var staged COWRootPrepared
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			step := i % runLen
			if step == 0 && i > 0 {
				b.StopTimer()
				if i%4096 == 0 {
					cleanup()
					budget, writer, baseRoot, _ = makeSeededRoot(b, 512)
					root = baseRoot
					if !root.RetainOwned() {
						b.Fatal("RetainOwned failed")
					}
				} else {
					ret := root.Release()
					ret.Drain()
					root = baseRoot
					if !root.RetainOwned() {
						b.Fatal("RetainOwned failed")
					}
				}
				b.StartTimer()
			}
			if err := root.PrepareInto(&staged, batches[step][:], COWPrepareOptions{KnownBrandNewKeys: true}, false); err != nil {
				b.Fatal(err)
			}
			next := staged.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
	})

	b.Run("PointReads_AfterSmallCommits", func(b *testing.B) {
		budget, writer, root, keys := makeSeededRoot(b, 4096)
		defer func() {
			ret := root.Release()
			ret.Drain()
			wret := writer.Close()
			wret.Drain()
			budget.Close()
		}()
		rng := rand.New(rand.NewSource(99))
		val := bytes.Repeat([]byte("r"), 80)
		var staged COWRootPrepared
		for step := 0; step < 200; step++ {
			a := rng.Intn(len(keys))
			c := rng.Intn(len(keys) - 1)
			if c >= a {
				c++
			}
			if a > c {
				a, c = c, a
			}
			batch := []COWMutation{
				{Key: keys[a], Value: val, Flags: node.FlagInline},
				{Key: keys[c], Value: val, Flags: node.FlagInline},
			}
			if err := root.PrepareInto(&staged, batch, COWPrepareOptions{}, false); err != nil {
				b.Fatal(err)
			}
			next := staged.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
		// Keep benchmark order deterministic.
		probeKeys := make([][]byte, 256)
		for i := range probeKeys {
			probeKeys[i] = keys[rng.Intn(len(keys))]
		}
		sort.Slice(probeKeys, func(i, j int) bool { return bytes.Compare(probeKeys[i], probeKeys[j]) < 0 })
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, ok := root.Get(probeKeys[i&255]); !ok {
				b.Fatal("missing key")
			}
		}
	})

	b.Run("RangeScan_AfterSmallCommits", func(b *testing.B) {
		budget, writer, root, keys := makeSeededRoot(b, 1024)
		defer func() {
			ret := root.Release()
			ret.Drain()
			wret := writer.Close()
			wret.Drain()
			budget.Close()
		}()
		rng := rand.New(rand.NewSource(101))
		val := bytes.Repeat([]byte("s"), 80)
		var staged COWRootPrepared
		for step := 0; step < 100; step++ {
			a := rng.Intn(len(keys))
			c := rng.Intn(len(keys) - 1)
			if c >= a {
				c++
			}
			if a > c {
				a, c = c, a
			}
			batch := []COWMutation{
				{Key: keys[a], Value: val, Flags: node.FlagInline},
				{Key: keys[c], Value: val, Flags: node.FlagInline},
			}
			if err := root.PrepareInto(&staged, batch, COWPrepareOptions{}, false); err != nil {
				b.Fatal(err)
			}
			next := staged.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cur, err := root.CursorWithExtraBytes(nil, nil, 0)
			if err != nil {
				b.Fatal(err)
			}
			count := 0
			for {
				_, ok, err := cur.Record()
				if err != nil {
					b.Fatal(err)
				}
				if !ok {
					break
				}
				count++
				cur.Next()
			}
			cur.Close()
			if count != 1024 {
				b.Fatalf("scan count=%d want 1024", count)
			}
		}
	})
}
