package valuelog

import "testing"

func TestGroupedFrameCacheStoreEntry_TinyLFURejectWindowNoDoublePut(t *testing.T) {
	// Drain the target 64 KiB small decode-scratch pool class so we can count
	// exactly how many times the oversized pooled buffer is returned.
	const targetCap = (64 << 10) + zstdDecodeFastSlack
	cls, classCap := smallDecodeScratchClassForGet(targetCap)
	if classCap != targetCap {
		t.Fatalf("unexpected classCap=%d want=%d", classCap, targetCap)
	}
drain:
	for {
		select {
		case <-smallDecodeScratchPools[cls]:
			smallDecodeScratchEntries.Add(-1)
		default:
			break drain
		}
	}

	c := newGroupedFrameCache(nil, 4, 1<<20, 1<<20, nil)
	c.shards = c.shards[:1]
	c.shards[0].cap = 2
	c.windowCap = 2
	// Bypass scan-window ghost filter so the TinyLFU reject forwards straight
	// into storeScanWindowWithPin.
	c.scanModeBudget.Store(4)

	var offsets [MaxFrameK + 1]uint32
	offsets[1] = 1024
	offsets[2] = 2048

	// Fill shard 0 with 2 hot entries (freq >= 2) so a cold entry hits TinyLFU
	// rejection and forwards into storeScanWindowWithPin.
	for i, start := range []int64{100, 200} {
		raw := make([]byte, 2048)
		if !c.storeEntryWithPin(start, false, 2048, 2, offsets, raw, false, false, COWRecordShape{}, nil, nil) {
			t.Fatalf("seed slot %d failed", i)
		}
		h := groupedFrameCacheHash(start, false)
		c.shards[0].mu.Lock()
		sk := c.ensureTinyLFU()
		for range 4 {
			sk.increment(h)
		}
		c.shards[0].mu.Unlock()
	}

	oversized := make([]byte, 2048, targetCap)
	stored := c.storeEntryWithPin(300, false, 2048, 2, offsets, oversized, true, false, COWRecordShape{}, nil, nil)
	if !stored {
		t.Fatal("expected cold entry to be admitted into scan window")
	}

	returned := 0
collect:
	for {
		select {
		case <-smallDecodeScratchPools[cls]:
			smallDecodeScratchEntries.Add(-1)
			returned++
		default:
			break collect
		}
	}
	if returned != 1 {
		t.Fatalf("oversized pooled buffer returned %d times to decodeScratch pool, want exactly 1", returned)
	}
}
