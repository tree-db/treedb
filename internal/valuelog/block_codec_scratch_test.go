package valuelog

import (
	"math/rand"
	"runtime"
	"testing"
)

func TestFramePreparer_IncompressibleBlockScratchRetained(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	incompressible := make([]byte, 16<<10)
	for i := range incompressible {
		incompressible[i] = byte(rng.Intn(256))
	}

	for _, tc := range []struct {
		name  string
		codec BlockCodec
	}{
		{name: "lz4", codec: BlockCodecLZ4},
		{name: "snappy", codec: BlockCodecSnappy},
		{name: "minlz", codec: BlockCodecMinLZ},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewFramePreparer()
			p.SetBlockCompression(tc.codec, true)
			p.SetKeepPolicy(0, 0, 1.0)
			records := []Record{{RID: 1, Value: incompressible}}
			dst := make([]byte, 0, 32<<10)

			// First frame populates p.blockScratch even if codec returns errEncodedTooLarge.
			out, _, err := p.PrepareFrameInto(dst[:0], 0, nil, records)
			if err != nil {
				t.Fatalf("PrepareFrameInto(0): %v", err)
			}
			dst = out[:0]
			warmCap := cap(p.blockScratch)
			if warmCap < len(incompressible) {
				t.Fatalf("expected blockScratch cap >= %d after first incompressible frame, got %d", len(incompressible), warmCap)
			}
			basePtr := &p.blockScratch[:1][0]

			// Reset skip state so every iteration actually invokes the codec.
			for i := 1; i <= 10; i++ {
				p.ResetCompressionHints()
				out, _, err = p.PrepareFrameInto(dst[:0], 0, nil, records)
				if err != nil {
					t.Fatalf("PrepareFrameInto(%d): %v", i, err)
				}
				dst = out[:0]
				if cap(p.blockScratch) != warmCap || &p.blockScratch[:1][0] != basePtr {
					t.Fatalf("iter %d reallocated blockScratch (cap %d -> %d)", i, warmCap, cap(p.blockScratch))
				}
			}
		})
	}
}

func TestByteSplit4DecodeScratch_ZeroAllocAcrossGCAndBoundedDrain(t *testing.T) {
	ReleaseQuiescentByteSplit4DecodeScratch()
	t.Cleanup(func() { ReleaseQuiescentByteSplit4DecodeScratch() })

	if got := byteSplit4DecodeScratchAllocCap(40 << 10); got != 64<<10 {
		t.Fatalf("byteSplit4DecodeScratchAllocCap(40KiB)=%d, want %d", got, 64<<10)
	}

	// Drain sync.Pool as well as the strong freelist so -count=N runs start isolated.
	runtime.GC()
	runtime.GC()

	bp, buf := getByteSplit4DecodeScratch(40 << 10)
	gotCap := cap(buf)
	if gotCap < 64<<10 {
		t.Fatalf("cap=%d, want >= %d", gotCap, 64<<10)
	}
	putByteSplit4DecodeScratchPtr(bp, &buf)
	if got := ByteSplit4DecodeScratchStrongRetainedBytes(); got != int64(gotCap) {
		t.Fatalf("retained=%d, want %d", got, gotCap)
	}

	runtime.GC()
	runtime.GC()

	// Very first post-GC acquire (and larger request in same pow2 class) must
	// reuse the strong-pooled backing with zero mallocs.
	for _, req := range []int{40 << 10, 60 << 10, 64 << 10} {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		bp2, buf2 := getByteSplit4DecodeScratch(req)
		runtime.ReadMemStats(&after)
		putByteSplit4DecodeScratchPtr(bp2, &buf2)
		if after.Mallocs-before.Mallocs != 0 {
			t.Fatalf("post-GC getByteSplit4DecodeScratch(%d) mallocs=%d, want 0", req, after.Mallocs-before.Mallocs)
		}
	}

	// Bounded cap check: returning >2 MiB must not exceed byteSplit4DecodeScratchStrongMaxBytes.
	const count = 20
	bps := make([]*[]byte, count)
	bufs := make([][]byte, count)
	for i := 0; i < count; i++ {
		bps[i], bufs[i] = getByteSplit4DecodeScratch(byteSplit4DecodeScratchMaxCap)
	}
	for i := 0; i < count; i++ {
		putByteSplit4DecodeScratchPtr(bps[i], &bufs[i])
	}
	if retained := ByteSplit4DecodeScratchStrongRetainedBytes(); retained > byteSplit4DecodeScratchStrongMaxBytes {
		t.Fatalf("retained=%d exceeds cap=%d", retained, byteSplit4DecodeScratchStrongMaxBytes)
	}

	ReleaseQuiescentByteSplit4DecodeScratch()
	if got := ByteSplit4DecodeScratchStrongRetainedBytes(); got != 0 {
		t.Fatalf("retained after drain=%d, want 0", got)
	}
}
