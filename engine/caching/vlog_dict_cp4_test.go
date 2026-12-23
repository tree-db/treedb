package caching

import (
	"encoding/binary"
	"math/rand"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

func TestVlogDict_Float32BinaryStreamNotMisclassifiedIncompressible(t *testing.T) {
	// Construct a 4 KiB IEEE-754 float32 embedding vector whose first 512 bytes
	// contain >200 distinct byte values (tripping the old alphabet heuristic)
	// yet compresses cleanly under ByteSplit4/rot1 + MinLZ.
	rng := rand.New(rand.NewSource(42))
	vec := make([]byte, 4096) // 1024 float32 elements
	for i := 0; i < 1024; i++ {
		// Varied IEEE-754 mantissa bytes (covering >200 unique byte values in
		// the first 512 B) with a tight shared exponent band (compresses cleanly
		// under ByteSplit4/rot1 + MinLZ).
		mant := uint32(rng.Uint32() & 0x007fffff)
		// Only a few distinct exponents (0x3e..0x41) across both signs.
		exp := uint32(0x3e+(i&3)) << 23
		sign := uint32(i&1) << 31
		binary.LittleEndian.PutUint32(vec[i*4:], sign|exp|mant)
	}
	if likelyCompressibleSample(vec) {
		t.Fatal("test fixture sanity: expected legacy likelyCompressibleSample (>200 unique bytes) to reject float32 vector")
	}
	if !empiricalCompressibleSample(vec) {
		t.Fatal("expected empiricalCompressibleSample to recognize compressible float32 vector")
	}

	db := &DB{
		valueLogDictIncompressibleHoldBytes:  64 << 20,
		valueLogDictIncompressibleProbeBytes: 64 << 10,
		valueLogDictMetricsPauseBytes:        1 << 20,
	}
	if db.valueLogDictClassifierBypass(vec, false) {
		t.Fatal("expected valueLogDictClassifierBypass NOT to bypass compressible float32 vector")
	}
	if hold := db.valueLogDictIncompressibleHoldRemaining.Load(); hold != 0 {
		t.Fatalf("expected no incompressible hold armed for float32 vector, got %d", hold)
	}
}

func TestVlogDict_IncompressibleHoldRequiresFullStreak(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	incomp := make([]byte, 4096)
	rng.Read(incomp)

	db := &DB{
		valueLogDictIncompressibleHoldBytes:  256 << 10,
		valueLogDictIncompressibleProbeBytes: 64 << 10,
		valueLogDictMetricsPauseBytes:        1 << 20,
	}
	for i := 1; i < compresspolicy.IncompressibleBypassStreak; i++ {
		if !db.valueLogDictClassifierBypass(incomp, false) {
			t.Fatalf("hit %d: expected bypass on incompressible sample", i)
		}
		if hold := db.valueLogDictIncompressibleHoldRemaining.Load(); hold != 0 {
			t.Fatalf("hit %d: hold armed prematurely before streak=%d (hold=%d)", i, compresspolicy.IncompressibleBypassStreak, hold)
		}
	}
	if !db.valueLogDictClassifierBypass(incomp, false) {
		t.Fatal("final streak hit: expected bypass on incompressible sample")
	}
	if hold := db.valueLogDictIncompressibleHoldRemaining.Load(); hold == 0 {
		t.Fatalf("expected incompressible hold to arm after streak=%d hits", compresspolicy.IncompressibleBypassStreak)
	}
}
