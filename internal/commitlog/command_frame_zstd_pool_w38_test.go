package commitlog

import (
	"bytes"
	"runtime"
	"sync"
	"testing"

	"github.com/tree-db/compress/zstd"
)

func resetGlobalCollectionBatchZstdEncPoolForTest() []*zstd.Encoder {
	p := &globalCollectionBatchZstdEncPool
	p.mu.Lock()
	saved := p.free
	p.free = nil
	p.mu.Unlock()
	return saved
}

func restoreGlobalCollectionBatchZstdEncPoolForTest(saved []*zstd.Encoder) {
	p := &globalCollectionBatchZstdEncPool
	p.mu.Lock()
	p.free = saved
	p.mu.Unlock()
}

func TestCollectionBatchZstdStrongPoolW38_SurvivesGCAndLIFO(t *testing.T) {
	saved := resetGlobalCollectionBatchZstdEncPoolForTest()
	defer restoreGlobalCollectionBatchZstdEncPoolForTest(saved)

	releaseCollectionBatchZstdEnc(nil)
	globalCollectionBatchZstdEncPool.mu.Lock()
	if got := len(globalCollectionBatchZstdEncPool.free); got != 0 {
		globalCollectionBatchZstdEncPool.mu.Unlock()
		t.Fatalf("releasing nil added entry to strong pool: len=%d", got)
	}
	globalCollectionBatchZstdEncPool.mu.Unlock()

	e1 := acquireCollectionBatchZstdEnc()
	e2 := acquireCollectionBatchZstdEnc()
	if e1 == nil || e2 == nil || e1 == e2 {
		t.Fatalf("expected two distinct non-nil encoders, got e1=%p e2=%p", e1, e2)
	}
	releaseCollectionBatchZstdEnc(e1)
	releaseCollectionBatchZstdEnc(e2)

	runtime.GC()
	runtime.GC()

	got1 := acquireCollectionBatchZstdEnc()
	got2 := acquireCollectionBatchZstdEnc()
	if got1 != e2 || got2 != e1 {
		t.Fatalf("expected LIFO survival across GC: got (%p, %p), want (%p, %p)", got1, got2, e2, e1)
	}

	// Verify vacated slots are nilled out (no stale pointer retention).
	globalCollectionBatchZstdEncPool.mu.Lock()
	if n := len(globalCollectionBatchZstdEncPool.free); n != 0 {
		globalCollectionBatchZstdEncPool.mu.Unlock()
		t.Fatalf("expected empty free slice, got %d", n)
	}
	backing := globalCollectionBatchZstdEncPool.free[:cap(globalCollectionBatchZstdEncPool.free)]
	for i, ptr := range backing {
		if ptr != nil {
			globalCollectionBatchZstdEncPool.mu.Unlock()
			t.Fatalf("vacated slot %d retained non-nil pointer %p", i, ptr)
		}
	}
	globalCollectionBatchZstdEncPool.mu.Unlock()

	releaseCollectionBatchZstdEnc(got1)
	releaseCollectionBatchZstdEnc(got2)

	// Verify 0 heap allocs when acquiring/releasing a warm encoder.
	allocs := testing.AllocsPerRun(20, func() {
		enc := acquireCollectionBatchZstdEnc()
		releaseCollectionBatchZstdEnc(enc)
	})
	if allocs != 0 {
		t.Fatalf("warm acquire/release allocs/op = %v, want 0", allocs)
	}
}

func TestCollectionBatchZstdStrongPoolW38_CapEnforcementAndOverflow(t *testing.T) {
	saved := resetGlobalCollectionBatchZstdEncPoolForTest()
	defer restoreGlobalCollectionBatchZstdEncPoolForTest(saved)

	total := collectionBatchZstdStrongPoolMax + 8
	encs := make([]*zstd.Encoder, total)
	for i := range encs {
		encs[i] = acquireCollectionBatchZstdEnc()
		if encs[i] == nil {
			t.Fatalf("acquire %d returned nil", i)
		}
	}
	for _, enc := range encs {
		releaseCollectionBatchZstdEnc(enc)
	}

	globalCollectionBatchZstdEncPool.mu.Lock()
	gotLen := len(globalCollectionBatchZstdEncPool.free)
	globalCollectionBatchZstdEncPool.mu.Unlock()
	if gotLen != collectionBatchZstdStrongPoolMax {
		t.Fatalf("strong pool len = %d, want capped at %d", gotLen, collectionBatchZstdStrongPoolMax)
	}

	// Excess encoders overflow to sync.Pool and remain usable via acquire.
	popped := make([]*zstd.Encoder, total)
	for i := range popped {
		popped[i] = acquireCollectionBatchZstdEnc()
		if popped[i] == nil {
			t.Fatalf("re-acquire %d returned nil", i)
		}
	}
	for _, enc := range popped {
		releaseCollectionBatchZstdEnc(enc)
	}
	globalCollectionBatchZstdEncPool.mu.Lock()
	gotLenAfter := len(globalCollectionBatchZstdEncPool.free)
	globalCollectionBatchZstdEncPool.mu.Unlock()
	if gotLenAfter != collectionBatchZstdStrongPoolMax {
		t.Fatalf("strong pool len after re-release = %d, want %d", gotLenAfter, collectionBatchZstdStrongPoolMax)
	}
}

func TestCollectionBatchZstdStrongPoolW38_ConcurrentRoundTripRace(t *testing.T) {
	// Highly compressible payload so ZSTD encode path always fires.
	raw := bytes.Repeat([]byte(`{"id":1,"name":"treedb-w38-zstd-pool-roundtrip","val":42}`), 64)
	if n := collectionBatchZstdMaxEncodedLen(len(raw)); n <= 0 {
		t.Fatalf("collectionBatchZstdMaxEncodedLen = %d, want > 0", n)
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var dst []byte
			var decBuf []byte
			for iter := 0; iter < 16; iter++ {
				out, compLen, ok := tryEncodeCollectionInsertBatchZstdWithLimitTo(dst[:0], raw, len(raw), len(raw)-len(raw)/8)
				if !ok || compLen <= 0 || len(out) != collectionBatchS2HeaderSize+compLen {
					t.Errorf("tryEncodeCollectionInsertBatchZstdWithLimitTo failed: ok=%v compLen=%d len=%d", ok, compLen, len(out))
					return
				}
				dst = out
				dec, _ := collectionBatchZstdDecPool.Get().(*zstd.Decoder)
				if dec == nil {
					t.Error("nil zstd decoder")
					return
				}
				decoded, err := dec.DecodeAll(out[collectionBatchS2HeaderSize:], decBuf[:0])
				collectionBatchZstdDecPool.Put(dec)
				if err != nil {
					t.Errorf("DecodeAll: %v", err)
					return
				}
				decBuf = decoded
				if !bytes.Equal(decoded, raw) {
					t.Error("zstd round-trip mismatch")
					return
				}
				if rawComp := tryEncodeRawKVZstd(nil, raw); len(rawComp) == 0 {
					t.Error("tryEncodeRawKVZstd returned empty")
					return
				}
			}
		}()
	}
	wg.Wait()
}
