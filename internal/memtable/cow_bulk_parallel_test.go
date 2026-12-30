package memtable

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/node"
)

func testParallelRunner(tasks, _ int, fn func(int)) {
	var wg sync.WaitGroup
	for i := 0; i < tasks; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			fn(idx)
		}(i)
	}
	wg.Wait()
}

func TestBuildCOWPrebuiltBulkParallelParity(t *testing.T) {
	for _, n := range []int{256, 512, 1024} {
		for _, emptyVal := range []bool{false, true} {
			name := fmt.Sprintf("n=%d/empty=%v", n, emptyVal)
			t.Run(name, func(t *testing.T) {
				entries := make([]COWMutation, n)
				for i := 0; i < n; i++ {
					k := []byte(fmt.Sprintf("k-%06d", i))
					var v []byte
					if !emptyVal {
						v = []byte(fmt.Sprintf("val-%06d-payload-0123456789abcdef", i))
					}
					entries[i] = COWMutation{
						Key:   k,
						Value: v,
						Flags: node.FlagInline,
					}
				}
				payloadCharge, sliceCharge, ok := MeasureCOWPrebuiltBulk(entries)
				if !ok {
					t.Fatalf("MeasureCOWPrebuiltBulk failed for %s", name)
				}
				seq := BuildCOWPrebuiltBulk(entries, payloadCharge)
				var calls atomic.Int64
				par := BuildCOWPrebuiltBulkParallel(entries, payloadCharge, func(tasks, work int, fn func(int)) {
					calls.Add(1)
					testParallelRunner(tasks, work, fn)
				})
				if par == nil {
					t.Fatal("BuildCOWPrebuiltBulkParallel returned nil")
				}
				if calls.Load() == 0 {
					t.Fatal("expected runParallel to be invoked")
				}
				if par.minKey != seq.minKey || par.maxKey != seq.maxKey || par.sharedPrefix != seq.sharedPrefix {
					t.Fatalf("bounds mismatch: par=(%q,%q,%d) seq=(%q,%q,%d)",
						par.minKey, par.maxKey, par.sharedPrefix, seq.minKey, seq.maxKey, seq.sharedPrefix)
				}
				if par.logicalDelta != seq.logicalDelta {
					t.Fatalf("logicalDelta mismatch: par=%+v seq=%+v", par.logicalDelta, seq.logicalDelta)
				}
				if par.sliceCharge > sliceCharge {
					t.Fatalf("sliceCharge exceeded measured bound: got=%d max=%d", par.sliceCharge, sliceCharge)
				}
				if len(par.entries) != len(seq.entries) {
					t.Fatalf("entries len mismatch: par=%d seq=%d", len(par.entries), len(seq.entries))
				}
				for i := range seq.entries {
					if par.entries[i] != seq.entries[i] {
						t.Fatalf("entry[%d] mismatch: par=%+v seq=%+v", i, par.entries[i], seq.entries[i])
					}
				}
				if len(par.bloom.words) != len(seq.bloom.words) {
					t.Fatalf("bloom len mismatch: par=%d seq=%d", len(par.bloom.words), len(seq.bloom.words))
				}
				for i := range seq.bloom.words {
					if par.bloom.words[i] != seq.bloom.words[i] {
						t.Fatalf("bloom word[%d] mismatch: par=%#x seq=%#x", i, par.bloom.words[i], seq.bloom.words[i])
					}
				}
			})
		}
	}
}
