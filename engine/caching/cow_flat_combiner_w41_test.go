package caching

import (
	"fmt"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func TestW41_2_ConcurrentFlatCombinerWakeBeforeDrainRace(t *testing.T) {
	db, backend, _ := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 0)
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()

	const workers = 8
	const iters = 25
	var wg sync.WaitGroup
	wg.Add(workers)
	for g := 0; g < workers; g++ {
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				b := db.NewBatch()
				key := []byte(fmt.Sprintf("w41-%02d-%04d", gid, i))
				val := []byte(fmt.Sprintf("val-%02d-%04d", gid, i))
				if err := b.Set(key, val); err != nil {
					_ = b.Close()
					t.Errorf("Set(%q): %v", key, err)
					return
				}
				if err := b.WriteSync(); err != nil {
					_ = b.Close()
					t.Errorf("WriteSync(%q): %v", key, err)
					return
				}
				_ = b.Close()
			}
		}(g)
	}
	wg.Wait()

	// Verify all written keys are readable before Close.
	for g := 0; g < workers; g++ {
		for i := 0; i < iters; i++ {
			key := []byte(fmt.Sprintf("w41-%02d-%04d", g, i))
			want := fmt.Sprintf("val-%02d-%04d", g, i)
			got, err := db.Get(key)
			if err != nil {
				t.Fatalf("Get(%q): %v", key, err)
			}
			if string(got) != want {
				t.Fatalf("Get(%q)=%q want %q", key, got, want)
			}
		}
	}
}
