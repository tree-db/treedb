package typedcolumn

import (
	"sync"
	"testing"
)

func resetIndexedDictColScratchPoolForTest() {
	indexedDictColScratchPool.mu.Lock()
	clear(indexedDictColScratchPool.free)
	indexedDictColScratchPool.free = indexedDictColScratchPool.free[:0]
	indexedDictColScratchPool.mu.Unlock()
}

func TestIndexedDictColScratchPoolReuseTrimAndCap(t *testing.T) {
	resetIndexedDictColScratchPoolForTest()
	defer resetIndexedDictColScratchPoolForTest()

	// Verify LIFO reuse and slice reset/preservation within cap.
	s1 := acquireIndexedDictColScratch()
	s1.rawScratch = make([]byte, 32, 128)
	s1.frontScratch = make([]byte, 16, 256)
	s1.fsstScratch = make([]byte, 8, 512)
	s1.encScratch = make([]byte, 64, 1024)
	s1.frontEncScratch = make([]byte, 4, 64)
	s1.fsstEncScratch = make([]byte, 12, 192)
	releaseIndexedDictColScratch(s1)

	got := acquireIndexedDictColScratch()
	if got != s1 {
		t.Fatalf("expected LIFO reuse of scratch pointer %p, got %p", s1, got)
	}
	if len(got.rawScratch) != 0 || cap(got.rawScratch) != 128 {
		t.Fatalf("rawScratch len=%d cap=%d, want len=0 cap=128", len(got.rawScratch), cap(got.rawScratch))
	}
	if len(got.frontScratch) != 0 || cap(got.frontScratch) != 256 {
		t.Fatalf("frontScratch len=%d cap=%d, want len=0 cap=256", len(got.frontScratch), cap(got.frontScratch))
	}
	if len(got.fsstScratch) != 0 || cap(got.fsstScratch) != 512 {
		t.Fatalf("fsstScratch len=%d cap=%d, want len=0 cap=512", len(got.fsstScratch), cap(got.fsstScratch))
	}
	if len(got.encScratch) != 0 || cap(got.encScratch) != 1024 {
		t.Fatalf("encScratch len=%d cap=%d, want len=0 cap=1024", len(got.encScratch), cap(got.encScratch))
	}
	if len(got.frontEncScratch) != 0 || cap(got.frontEncScratch) != 64 {
		t.Fatalf("frontEncScratch len=%d cap=%d, want len=0 cap=64", len(got.frontEncScratch), cap(got.frontEncScratch))
	}
	if len(got.fsstEncScratch) != 0 || cap(got.fsstEncScratch) != 192 {
		t.Fatalf("fsstEncScratch len=%d cap=%d, want len=0 cap=192", len(got.fsstEncScratch), cap(got.fsstEncScratch))
	}

	// Verify oversized slices (> autoCodecMaxPooledScratchBytes) are evicted to nil
	// while slices at or below the cap are retained.
	oversized := autoCodecMaxPooledScratchBytes + 1
	got.rawScratch = make([]byte, 1, oversized)
	got.frontScratch = make([]byte, 1, oversized)
	got.fsstScratch = make([]byte, 1, oversized)
	got.encScratch = make([]byte, 1, oversized)
	got.frontEncScratch = make([]byte, 1, oversized)
	got.fsstEncScratch = make([]byte, 1, autoCodecMaxPooledScratchBytes)
	releaseIndexedDictColScratch(got)

	got2 := acquireIndexedDictColScratch()
	if got2 != got {
		t.Fatalf("expected reuse of %p, got %p", got, got2)
	}
	if got2.rawScratch != nil || got2.frontScratch != nil || got2.fsstScratch != nil ||
		got2.encScratch != nil || got2.frontEncScratch != nil {
		t.Fatalf("expected oversized slices to be trimmed to nil, got caps: raw=%d front=%d fsst=%d enc=%d frontEnc=%d",
			cap(got2.rawScratch), cap(got2.frontScratch), cap(got2.fsstScratch), cap(got2.encScratch), cap(got2.frontEncScratch))
	}
	if len(got2.fsstEncScratch) != 0 || cap(got2.fsstEncScratch) != autoCodecMaxPooledScratchBytes {
		t.Fatalf("exact-cap fsstEncScratch len=%d cap=%d, want len=0 cap=%d",
			len(got2.fsstEncScratch), cap(got2.fsstEncScratch), autoCodecMaxPooledScratchBytes)
	}

	// Verify pool cap enforcement (<= indexedDictColScratchPoolMax).
	items := make([]*indexedDictColScratch, indexedDictColScratchPoolMax+8)
	for i := range items {
		items[i] = acquireIndexedDictColScratch()
	}
	for _, item := range items {
		releaseIndexedDictColScratch(item)
	}
	indexedDictColScratchPool.mu.Lock()
	poolLen := len(indexedDictColScratchPool.free)
	indexedDictColScratchPool.mu.Unlock()
	if poolLen != indexedDictColScratchPoolMax {
		t.Fatalf("pool len=%d, want cap=%d", poolLen, indexedDictColScratchPoolMax)
	}

	// Release nil is a safe no-op.
	releaseIndexedDictColScratch(nil)
}

func TestIndexedDictColScratchPoolConcurrent(t *testing.T) {
	resetIndexedDictColScratchPoolForTest()
	defer resetIndexedDictColScratchPoolForTest()

	const workers = 12
	const iters = 64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				s := acquireIndexedDictColScratch()
				s.rawScratch = append(s.rawScratch, byte(id), byte(i))
				s.frontScratch = append(s.frontScratch, byte(id))
				s.fsstScratch = append(s.fsstScratch, byte(i))
				s.encScratch = append(s.encScratch, byte(id^i))
				s.frontEncScratch = append(s.frontEncScratch, 1)
				s.fsstEncScratch = append(s.fsstEncScratch, 2)
				if i%16 == 0 {
					s.rawScratch = make([]byte, 0, autoCodecMaxPooledScratchBytes+16)
				}
				releaseIndexedDictColScratch(s)
			}
		}(w)
	}
	wg.Wait()

	indexedDictColScratchPool.mu.Lock()
	poolLen := len(indexedDictColScratchPool.free)
	indexedDictColScratchPool.mu.Unlock()
	if poolLen > indexedDictColScratchPoolMax {
		t.Fatalf("pool len=%d exceeds max=%d", poolLen, indexedDictColScratchPoolMax)
	}
}
