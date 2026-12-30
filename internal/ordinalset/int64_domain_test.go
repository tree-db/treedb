package ordinalset

import (
	"math"
	"testing"
)

func TestInt64DomainSetBoundaries(t *testing.T) {
	if ds, ok := NewInt64DomainSet(nil); ok || ds != nil {
		t.Fatalf("empty keys: got (%v,%v) want (nil,false)", ds, ok)
	}
	// Span > math.MaxUint32 must fail cleanly.
	if ds, ok := NewInt64DomainSet([]int64{math.MinInt64, math.MaxInt64}); ok || ds != nil {
		t.Fatalf("full int64 span: got (%v,%v) want (nil,false)", ds, ok)
	}
	if ds, ok := NewInt64DomainSet([]int64{0, math.MaxUint32 + 1}); ok || ds != nil {
		t.Fatalf("maxUint32+1 span: got (%v,%v) want (nil,false)", ds, ok)
	}

	// Negative-to-positive span with duplicates.
	dsNeg, ok := NewInt64DomainSetWithNull([]int64{-5000, 0, 5000, -5000, 42, 42}, true)
	if !ok || dsNeg == nil {
		t.Fatal("expected negative-to-positive Int64DomainSet to succeed")
	}
	defer dsNeg.Release()
	if dsNeg.MinKey() != -5000 || dsNeg.MaxKey() != 5000 || dsNeg.Len() != 4 || !dsNeg.HasNull() {
		t.Fatalf("unexpected metadata: min=%d max=%d len=%d hasNull=%v", dsNeg.MinKey(), dsNeg.MaxKey(), dsNeg.Len(), dsNeg.HasNull())
	}
	for _, want := range []int64{-5000, 0, 42, 5000} {
		if !dsNeg.ContainsInt64(want) {
			t.Fatalf("missing key %d", want)
		}
	}
	for _, absent := range []int64{math.MinInt64, -5001, -1, 1, 41, 43, 5001, math.MaxInt64} {
		if dsNeg.ContainsInt64(absent) {
			t.Fatalf("unexpected hit for absent key %d", absent)
		}
	}

	// Extreme negative window near math.MinInt64.
	dsMin, ok := NewInt64DomainSet([]int64{math.MinInt64, math.MinInt64 + 100, math.MinInt64 + math.MaxUint32})
	if !ok || dsMin == nil {
		t.Fatal("expected exact uint32-span MinInt64 Int64DomainSet to succeed")
	}
	defer dsMin.Release()
	if !dsMin.ContainsInt64(math.MinInt64) || !dsMin.ContainsInt64(math.MinInt64+100) || !dsMin.ContainsInt64(math.MinInt64+math.MaxUint32) {
		t.Fatal("missing expected extreme MinInt64 keys")
	}
	if dsMin.ContainsInt64(math.MinInt64+1) || dsMin.ContainsInt64(math.MaxInt64) {
		t.Fatal("unexpected hit in extreme MinInt64 domain")
	}

	// Extreme positive window near math.MaxInt64.
	dsMax, ok := NewInt64DomainSet([]int64{math.MaxInt64 - 100, math.MaxInt64})
	if !ok || dsMax == nil {
		t.Fatal("expected MaxInt64 Int64DomainSet to succeed")
	}
	defer dsMax.Release()
	if !dsMax.ContainsInt64(math.MaxInt64-100) || !dsMax.ContainsInt64(math.MaxInt64) {
		t.Fatal("missing expected MaxInt64 keys")
	}
	if dsMax.ContainsInt64(math.MaxInt64-101) || dsMax.ContainsInt64(math.MinInt64) {
		t.Fatal("unexpected hit in MaxInt64 domain")
	}
	if dsMax.MemBytes() == 0 {
		t.Fatal("expected non-zero MemBytes")
	}
}
