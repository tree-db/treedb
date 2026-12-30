package ordinalset

import (
	"encoding/binary"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jpg/goaring"
	"treedb.dev/internal/crc"
)

func refFromSet(s *Set) map[uint64]bool {
	m := make(map[uint64]bool)
	s.ForEach(func(v uint64) bool {
		m[v] = true
		return true
	})
	return m
}

func refSortedKeys(m map[uint64]bool) []uint64 {
	out := make([]uint64, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func assertSetEqualsRef(t *testing.T, label string, s *Set, ref map[uint64]bool) {
	t.Helper()
	wantCount := uint64(len(ref))
	if got := s.Count(); got != wantCount {
		t.Fatalf("%s: Count() = %d, want %d (kind=%s)", label, got, wantCount, s.Kind())
	}
	if got := s.IsEmpty(); got != (wantCount == 0) {
		t.Fatalf("%s: IsEmpty() = %v, want %v", label, got, wantCount == 0)
	}
	wantKeys := refSortedKeys(ref)
	if len(wantKeys) == 0 {
		if _, ok := s.Min(); ok {
			t.Fatalf("%s: empty Min() returned ok=true", label)
		}
		if _, ok := s.Max(); ok {
			t.Fatalf("%s: empty Max() returned ok=true", label)
		}
	} else {
		if v, ok := s.Min(); !ok || v != wantKeys[0] {
			t.Fatalf("%s: Min() = (%d,%v), want (%d,true)", label, v, ok, wantKeys[0])
		}
		if v, ok := s.Max(); !ok || v != wantKeys[len(wantKeys)-1] {
			t.Fatalf("%s: Max() = (%d,%v), want (%d,true)", label, v, ok, wantKeys[len(wantKeys)-1])
		}
	}
	var gotForEach []uint64
	s.ForEach(func(v uint64) bool {
		gotForEach = append(gotForEach, v)
		return true
	})
	if !slices.Equal(gotForEach, wantKeys) {
		t.Fatalf("%s: ForEach mismatch (len got=%d want=%d, kind=%s)", label, len(gotForEach), len(wantKeys), s.Kind())
	}
	it := s.Iterator()
	var gotIter []uint64
	for {
		v, ok := it.Next()
		if !ok {
			break
		}
		gotIter = append(gotIter, v)
	}
	if !slices.Equal(gotIter, wantKeys) {
		t.Fatalf("%s: Iterator.Next mismatch (len got=%d want=%d)", label, len(gotIter), len(wantKeys))
	}
}

func TestNilAndEmptyContracts(t *testing.T) {
	var n *Set
	if n.Kind() != KindEmpty || !n.IsEmpty() || n.IsAll() || n.Count() != 0 || n.MemBytes() != 0 {
		t.Fatalf("nil Set contract violated")
	}
	if n.Contains(0) || n.ContainsU32(0) || n.IntersectsRange(0, 100) || n.RangeCount(0, 100) != 0 {
		t.Fatalf("nil Set query contract violated")
	}
	if _, ok := n.Min(); ok {
		t.Fatalf("nil Min should be false")
	}
	if _, ok := n.Max(); ok {
		t.Fatalf("nil Max should be false")
	}
	it := n.Iterator()
	if _, ok := it.Next(); ok {
		t.Fatalf("nil Iterator.Next should be false")
	}
	if _, ok := it.Advance(0); ok {
		t.Fatalf("nil Iterator.Advance should be false")
	}
	if err := n.ChargeCOW(func(b uint64) error {
		if b != 0 {
			t.Fatalf("nil ChargeCOW bytes=%d, want 0", b)
		}
		return nil
	}); err != nil {
		t.Fatalf("nil ChargeCOW unexpected error: %v", err)
	}
	c := n.Clone()
	if !c.IsEmpty() {
		t.Fatalf("nil Clone should be empty")
	}
	ReleaseSet(nil)

	e := Empty()
	if e.Kind() != KindEmpty || !e.IsEmpty() || e.Count() != 0 {
		t.Fatalf("Empty() contract violated")
	}
	if !All(0).IsEmpty() {
		t.Fatalf("All(0) must be KindEmpty")
	}
	if s, err := FromRange(10, 10); err != nil || !s.IsEmpty() {
		t.Fatalf("FromRange(10,10) = (%v,%v), want empty", s, err)
	}
	if s, err := FromRange(20, 10); err != nil || !s.IsEmpty() {
		t.Fatalf("FromRange(20,10) = (%v,%v), want empty", s, err)
	}
}

func TestGuardrail2_NoForbiddenGoaringCallsInSource(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	forbiddenGoaringFuncs := map[string]bool{
		"FromSorted": true,
		"FromRange":  true,
		"AndAll":     true,
		"NewBuilder": true,
		"Of":         true,
		"Open":       true,
		"OpenPrefix": true,
	}
	fset := token.NewFileSet()
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		checked++
		file, err := parser.ParseFile(fset, filepath.Clean(name), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if id, ok := sel.X.(*ast.Ident); ok && id.Name == "goaring" && forbiddenGoaringFuncs[sel.Sel.Name] {
				t.Errorf("%s:%d: forbidden goaring.%s call violates Guardrail 2/4", name, fset.Position(sel.Pos()).Line, sel.Sel.Name)
			}
			if sel.Sel.Name == "Clone" {
				t.Errorf("%s:%d: forbidden .Clone( selector in non-test code; use direct goaring.Or with &emptyBitmap (Guardrail 2)", name, fset.Position(sel.Pos()).Line)
			}
			return true
		})
	}
	if checked == 0 {
		t.Fatal("expected to inspect at least one non-test Go file")
	}
}

func TestGuardrail2_PoolDropsOversizedBitmaps(t *testing.T) {
	if shouldDropBitmap(maxPooledBitmapBytes) {
		t.Fatalf("expected %d bytes to stay pool-eligible", maxPooledBitmapBytes)
	}
	if !shouldDropBitmap(maxPooledBitmapBytes + 1) {
		t.Fatalf("expected %d bytes to be dropped from pool", maxPooledBitmapBytes+1)
	}
	if !shouldDropBitmap(-1) {
		t.Fatalf("expected negative MemSize to be dropped from pool")
	}
	// Verify ReleaseSet handles small and large sets cleanly and resets fields.
	vals := make([]uint64, 5000)
	for i := range vals {
		vals[i] = uint64(i * 3)
	}
	s, err := FromSorted(vals)
	if err != nil {
		t.Fatalf("FromSorted: %v", err)
	}
	if s.MemBytes() == 0 {
		t.Fatalf("expected non-zero MemBytes for roaring32 set")
	}
	ReleaseSet(s)
	if s.Kind() != KindEmpty || s.epoch0 != nil || len(s.epochs) != 0 {
		t.Fatalf("ReleaseSet did not clear set state")
	}
}

func TestGuardrail3_SmallSortedNoBitmapAllocation(t *testing.T) {
	// 1..64 unique items stay in KindSmallSorted with nil epoch0 and no epochs.
	ords := make([]uint64, maxSmallSorted)
	for i := range ords {
		ords[i] = uint64(i*17 + 5)
	}
	s, err := FromSorted(ords)
	if err != nil {
		t.Fatalf("FromSorted(64): %v", err)
	}
	defer ReleaseSet(s)
	if s.Kind() != KindSmallSorted || s.epoch0 != nil || len(s.epochs) != 0 {
		t.Fatalf("64 items must be KindSmallSorted with zero bitmaps, got %s", s.Kind())
	}

	// Duplicates yielding <= 64 unique items also stay in KindSmallSorted.
	dups := make([]uint64, 0, 200)
	for _, v := range ords {
		dups = append(dups, v, v, v)
	}
	sd, err := FromSorted(dups)
	if err != nil {
		t.Fatalf("FromSorted(dups): %v", err)
	}
	defer ReleaseSet(sd)
	if sd.Kind() != KindSmallSorted || sd.epoch0 != nil {
		t.Fatalf("64 unique with duplicates must stay KindSmallSorted, got %s", sd.Kind())
	}

	// uint32 path <= 64.
	u32 := make([]uint32, maxSmallSorted)
	for i := range u32 {
		u32[i] = uint32(i * 11)
	}
	s32, err := FromSortedU32(u32)
	if err != nil {
		t.Fatalf("FromSortedU32(64): %v", err)
	}
	defer ReleaseSet(s32)
	if s32.Kind() != KindSmallSorted || s32.epoch0 != nil {
		t.Fatalf("FromSortedU32(64) must stay KindSmallSorted, got %s", s32.Kind())
	}

	// Range <= 64 (lo > 0).
	sr, err := FromRange(100, 100+maxSmallSorted)
	if err != nil {
		t.Fatalf("FromRange(64): %v", err)
	}
	defer ReleaseSet(sr)
	if sr.Kind() != KindSmallSorted || sr.epoch0 != nil {
		t.Fatalf("FromRange(64) must stay KindSmallSorted, got %s", sr.Kind())
	}

	// Builder <= 64 (with duplicates).
	var b Builder
	for _, v := range ords {
		b.Add(v)
		b.Add(v)
	}
	sb, err := b.Build()
	if err != nil {
		t.Fatalf("Builder.Build(64): %v", err)
	}
	defer ReleaseSet(sb)
	if sb.Kind() != KindSmallSorted || sb.epoch0 != nil {
		t.Fatalf("Builder(64) must stay KindSmallSorted, got %s", sb.Kind())
	}

	// 65th unique value promotes to KindRoaring32.
	b.Add(999999)
	sb65, err := b.Build()
	if err != nil {
		t.Fatalf("Builder.Build(65): %v", err)
	}
	defer ReleaseSet(sb65)
	if sb65.Kind() != KindRoaring32 || sb65.epoch0 == nil {
		t.Fatalf("Builder(65) must promote to KindRoaring32, got %s", sb65.Kind())
	}

	// And/AndNot shrinking >64 back down to <=64 demotes to KindSmallSorted.
	mask, err := FromSorted([]uint64{ords[0], ords[3], ords[63], 999999})
	if err != nil {
		t.Fatalf("FromSorted(mask): %v", err)
	}
	defer ReleaseSet(mask)
	inter := And(nil, sb65, mask)
	defer ReleaseSet(inter)
	if inter.Kind() != KindSmallSorted || inter.epoch0 != nil || inter.Count() != 4 {
		t.Fatalf("And shrinking to 4 items must demote to KindSmallSorted, got kind=%s count=%d", inter.Kind(), inter.Count())
	}
}

func TestGuardrail4_ZeroValueBuilderAnd32BitLimit(t *testing.T) {
	var b Builder
	s, err := b.Build()
	if err != nil || !s.IsEmpty() {
		t.Fatalf("empty zero-value Builder.Build() = (%v, %v), want empty", s, err)
	}
	b.Reset()
	s2, err := b.Build()
	if err != nil || !s2.IsEmpty() {
		t.Fatalf("reset zero-value Builder.Build() = (%v, %v), want empty", s2, err)
	}

	// Verify 32-bit guard triggers fail-closed at >512 MiB and negative overflow.
	if err := checkBitmapBytesLimit(true, maxSingleBitmapBytes); err != nil {
		t.Fatalf("exact 512 MiB should be allowed: %v", err)
	}
	if err := checkBitmapBytesLimit(true, maxSingleBitmapBytes+1); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("512 MiB + 1 on 32-bit = %v, want ErrOrdinalSetMemoryLimit", err)
	}
	if err := checkBitmapBytesLimit(true, -1); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("negative overflow on 32-bit = %v, want ErrOrdinalSetMemoryLimit", err)
	}
	if err := checkEstimated32BitBytes(true, maxSingleBitmapBytes+1); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("estimated 512 MiB + 1 on 32-bit = %v, want ErrOrdinalSetMemoryLimit", err)
	}
}

func TestGuardrail5_HighEntropyEpochsRejected(t *testing.T) {
	ords := make([]uint64, maxEpochsDefault+1)
	for i := range ords {
		ords[i] = uint64(i) << 32
	}
	if _, err := FromSorted(ords); !errors.Is(err, ErrNonMonotonicHighEntropyOrdinals) {
		t.Fatalf("FromSorted(>maxEpochs) = %v, want ErrNonMonotonicHighEntropyOrdinals", err)
	}

	if _, err := FromRange(1, (uint64(maxEpochsDefault)+2)<<32); !errors.Is(err, ErrNonMonotonicHighEntropyOrdinals) {
		t.Fatalf("FromRange(>maxEpochs) = %v, want ErrNonMonotonicHighEntropyOrdinals", err)
	}

	var b Builder
	for i := range ords {
		b.Add(ords[i])
	}
	if _, err := b.Build(); !errors.Is(err, ErrNonMonotonicHighEntropyOrdinals) {
		t.Fatalf("Builder(>maxEpochs) = %v, want ErrNonMonotonicHighEntropyOrdinals", err)
	}

	// 65th unique value in FromSorted / FromSortedU32 must never be dropped.
	ords65 := make([]uint64, maxSmallSorted+1)
	u3265 := make([]uint32, maxSmallSorted+1)
	ref65 := make(map[uint64]bool, maxSmallSorted+1)
	for i := range ords65 {
		v := uint64(i*13 + 7)
		ords65[i] = v
		u3265[i] = uint32(v)
		ref65[v] = true
	}
	s65, err := FromSorted(ords65)
	if err != nil {
		t.Fatalf("FromSorted(65): %v", err)
	}
	defer ReleaseSet(s65)
	assertSetEqualsRef(t, "FromSorted(65)", s65, ref65)
	if s65.Kind() != KindRoaring32 {
		t.Fatalf("FromSorted(65) kind = %s, want roaring32", s65.Kind())
	}
	s3265, err := FromSortedU32(u3265)
	if err != nil {
		t.Fatalf("FromSortedU32(65): %v", err)
	}
	defer ReleaseSet(s3265)
	assertSetEqualsRef(t, "FromSortedU32(65)", s3265, ref65)

	// Exactly maxEpochsDefault epochs succeeds; maxEpochsDefault+1 fails closed.
	exactEpochs := make([]uint64, maxEpochsDefault)
	for i := range exactEpochs {
		exactEpochs[i] = uint64(i) << 32
	}
	se, err := FromSorted(exactEpochs)
	if err != nil {
		t.Fatalf("FromSorted(exact maxEpochs=%d): %v", maxEpochsDefault, err)
	}
	if se.Count() != maxEpochsDefault {
		t.Fatalf("FromSorted(exact maxEpochs).Count() = %d, want %d", se.Count(), maxEpochsDefault)
	}
	ReleaseSet(se)

	// Random 64-bit hashes fail closed.
	rng := rand.New(rand.NewSource(42))
	hashes := make([]uint64, 10000)
	for i := range hashes {
		hashes[i] = rng.Uint64()
	}
	slices.Sort(hashes)
	if _, err := FromSorted(hashes); !errors.Is(err, ErrNonMonotonicHighEntropyOrdinals) {
		t.Fatalf("FromSorted(random uint64) = %v, want ErrNonMonotonicHighEntropyOrdinals", err)
	}

	// Unsorted input rejected.
	if _, err := FromSorted([]uint64{10, 5}); !errors.Is(err, ErrUnsortedOrdinals) {
		t.Fatalf("FromSorted(unsorted) = %v, want ErrUnsortedOrdinals", err)
	}
	if _, err := FromSortedU32([]uint32{10, 5}); !errors.Is(err, ErrUnsortedOrdinals) {
		t.Fatalf("FromSortedU32(unsorted) = %v, want ErrUnsortedOrdinals", err)
	}
}

func TestChargeCOW(t *testing.T) {
	vals := make([]uint64, 500)
	for i := range vals {
		vals[i] = uint64(i * 100)
	}
	s, err := FromSorted(vals)
	if err != nil {
		t.Fatalf("FromSorted: %v", err)
	}
	defer ReleaseSet(s)

	if err := s.ChargeCOW(nil); err != nil {
		t.Fatalf("ChargeCOW(nil): %v", err)
	}
	var got uint64
	if err := s.ChargeCOW(func(b uint64) error {
		got = b
		return nil
	}); err != nil {
		t.Fatalf("ChargeCOW: %v", err)
	}
	if got != s.MemBytes() || got == 0 {
		t.Fatalf("ChargeCOW passed %d, want MemBytes()=%d (>0)", got, s.MemBytes())
	}
	wantErr := errors.New("cow limit exceeded")
	if err := s.ChargeCOW(func(uint64) error { return wantErr }); !errors.Is(err, wantErr) {
		t.Fatalf("ChargeCOW err = %v, want %v", err, wantErr)
	}
}

func TestMultiEpochAndBoundaries(t *testing.T) {
	const base1 = uint64(1) << 32
	const base2 = uint64(5) << 32

	var b Builder
	// Epoch 0 crossing 65536 and hitting MaxUint32.
	for i := uint64(0); i < 100; i++ {
		b.Add(65500 + i)
	}
	b.Add(math.MaxUint32)
	// Epoch 1.
	b.Add(base1)
	b.Add(base1 + 70000)
	// Epoch 5 near MaxUint64.
	b.Add(base2 + 42)
	b.Add(math.MaxUint64 - 1)
	b.Add(math.MaxUint64)

	s, err := b.Build()
	if err != nil {
		t.Fatalf("Build multi-epoch: %v", err)
	}
	defer ReleaseSet(s)
	if s.Kind() != KindEpochRoaring {
		t.Fatalf("expected KindEpochRoaring, got %s", s.Kind())
	}
	ref := refFromSet(s)
	assertSetEqualsRef(t, "multi_epoch", s, ref)

	// Verify Advance across MaxUint32 -> epoch 1 -> epoch 5 -> MaxUint64.
	it := s.Iterator()
	if v, ok := it.Advance(math.MaxUint32); !ok || v != math.MaxUint32 {
		t.Fatalf("Advance(MaxUint32) = (%d,%v)", v, ok)
	}
	if v, ok := it.Advance(base1); !ok || v != base1 {
		t.Fatalf("Advance(base1) = (%d,%v)", v, ok)
	}
	if v, ok := it.Advance(base1 + 100); !ok || v != base1+70000 {
		t.Fatalf("Advance(base1+100) = (%d,%v)", v, ok)
	}
	if v, ok := it.Advance(math.MaxUint64); !ok || v != math.MaxUint64 {
		t.Fatalf("Advance(MaxUint64) = (%d,%v)", v, ok)
	}
	if _, ok := it.Next(); ok {
		t.Fatalf("expected exhausted after MaxUint64")
	}

	// Verify RangeCount & IntersectsRange across epoch boundaries.
	if !s.IntersectsRange(math.MaxUint32, base1) {
		t.Fatalf("expected IntersectsRange across MaxUint32..base1")
	}
	if got := s.RangeCount(math.MaxUint32, base1); got != 2 {
		t.Fatalf("RangeCount(MaxUint32, base1) = %d, want 2", got)
	}
	if got := s.RangeCount(math.MaxUint64, math.MaxUint64); got != 1 {
		t.Fatalf("RangeCount(MaxUint64, MaxUint64) = %d, want 1", got)
	}
	if got := s.RangeCount(base2+100, base2+200); got != 0 {
		t.Fatalf("RangeCount(gap) = %d, want 0", got)
	}
	if s.IntersectsRange(base2+100, base2+200) {
		t.Fatalf("IntersectsRange(gap) should be false")
	}
	// Verify Full uint32 range boundary [0, 1<<32).
	full32 := All(uint64(math.MaxUint32) + 1)
	if !full32.Contains(math.MaxUint32) || full32.Contains(base1) {
		t.Fatalf("All(1<<32) boundary check failed")
	}
	if got := AndCount(full32, s); got != 101 {
		t.Fatalf("AndCount(All(1<<32), s) = %d, want 101", got)
	}
	inter32 := And(nil, full32, s)
	defer ReleaseSet(inter32)
	if inter32.Kind() != KindRoaring32 || inter32.Count() != 101 {
		t.Fatalf("And(All(1<<32), s) = (kind=%s, count=%d), want (roaring32, 101)", inter32.Kind(), inter32.Count())
	}
	// Codec round-trip of multi-epoch.
	raw, err := s.MarshalBinaryAppend(nil)
	if err != nil {
		t.Fatalf("MarshalBinaryAppend: %v", err)
	}
	dec, err := UnmarshalBinary(raw)
	if err != nil {
		t.Fatalf("UnmarshalBinary: %v", err)
	}
	defer ReleaseSet(dec)
	assertSetEqualsRef(t, "multi_epoch_decoded", dec, ref)
}

func TestCodecFailClosed(t *testing.T) {
	cases := []struct {
		name string
		s    *Set
	}{
		{"empty", Empty()},
		{"all", All(123456)},
		{"small", mustFromSorted(t, []uint64{1, 5, 10, 1 << 40})},
		{"roaring32", mustFromRange(t, 1000, 10000)},
		{"epoch", mustFromSorted(t, buildEpochSample())},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := tc.s.MarshalBinaryAppend([]byte("prefix:"))
			if err != nil {
				t.Fatalf("MarshalBinaryAppend: %v", err)
			}
			frame := enc[len("prefix:"):]
			dec, err := UnmarshalBinary(frame)
			if err != nil {
				t.Fatalf("UnmarshalBinary: %v", err)
			}
			defer ReleaseSet(dec)
			assertSetEqualsRef(t, tc.name, dec, refFromSet(tc.s))
			if dec.Kind() != tc.s.Kind() {
				t.Fatalf("decoded kind = %s, want %s", dec.Kind(), tc.s.Kind())
			}

			// Corrupt every single byte position? Flip header, mid, crc, truncate, append.
			bad := slices.Clone(frame)
			bad[0] ^= 0xFF
			if _, err := UnmarshalBinary(bad); !errors.Is(err, ErrCorruptOrdinalSet) {
				t.Fatalf("bad magic = %v, want ErrCorruptOrdinalSet", err)
			}
			bad = slices.Clone(frame)
			bad[4] = 2
			resignCRC(bad)
			if _, err := UnmarshalBinary(bad); !errors.Is(err, ErrCorruptOrdinalSet) {
				t.Fatalf("bad version = %v, want ErrCorruptOrdinalSet", err)
			}
			bad = slices.Clone(frame)
			bad[6] = 1
			resignCRC(bad)
			if _, err := UnmarshalBinary(bad); !errors.Is(err, ErrCorruptOrdinalSet) {
				t.Fatalf("bad reserved = %v, want ErrCorruptOrdinalSet", err)
			}
			bad = slices.Clone(frame)
			bad[len(bad)-1] ^= 0x01
			if _, err := UnmarshalBinary(bad); !errors.Is(err, ErrCorruptOrdinalSet) {
				t.Fatalf("bad crc = %v, want ErrCorruptOrdinalSet", err)
			}
			if _, err := UnmarshalBinary(frame[:len(frame)-1]); !errors.Is(err, ErrCorruptOrdinalSet) {
				t.Fatalf("truncated = %v, want ErrCorruptOrdinalSet", err)
			}
			if _, err := UnmarshalBinary(append(slices.Clone(frame), 0)); !errors.Is(err, ErrCorruptOrdinalSet) {
				t.Fatalf("trailing byte = %v, want ErrCorruptOrdinalSet", err)
			}
		})
	}

	// Craft invalid All(0) with valid CRC.
	raw := make([]byte, codecHeaderSize+8+codecTrailerSize)
	copy(raw[0:4], codecMagic[:])
	raw[4] = codecVersion
	raw[5] = byte(KindAll)
	resignCRC(raw)
	if _, err := UnmarshalBinary(raw); !errors.Is(err, ErrCorruptOrdinalSet) {
		t.Fatalf("All(0) frame = %v, want ErrCorruptOrdinalSet", err)
	}

	// Craft unsorted SmallSorted with valid CRC.
	raw = make([]byte, codecHeaderSize+1+16+codecTrailerSize)
	copy(raw[0:4], codecMagic[:])
	raw[4] = codecVersion
	raw[5] = byte(KindSmallSorted)
	raw[8] = 2
	binary.LittleEndian.PutUint64(raw[9:], 50)
	binary.LittleEndian.PutUint64(raw[17:], 10)
	resignCRC(raw)
	if _, err := UnmarshalBinary(raw); !errors.Is(err, ErrCorruptOrdinalSet) {
		t.Fatalf("unsorted SmallSorted frame = %v, want ErrCorruptOrdinalSet", err)
	}

	// Craft invalid Kind with valid CRC.
	raw = make([]byte, codecHeaderSize+codecTrailerSize)
	copy(raw[0:4], codecMagic[:])
	raw[4] = codecVersion
	raw[5] = 99
	resignCRC(raw)
	if _, err := UnmarshalBinary(raw); !errors.Is(err, ErrCorruptOrdinalSet) {
		t.Fatalf("invalid Kind frame = %v, want ErrCorruptOrdinalSet", err)
	}

	// Craft too many epochs with valid CRC.
	raw = make([]byte, codecHeaderSize+4+codecTrailerSize)
	copy(raw[0:4], codecMagic[:])
	raw[4] = codecVersion
	raw[5] = byte(KindEpochRoaring)
	binary.LittleEndian.PutUint32(raw[8:], maxEpochsDefault+1)
	resignCRC(raw)
	if _, err := UnmarshalBinary(raw); !errors.Is(err, ErrCorruptOrdinalSet) {
		t.Fatalf("too many epochs frame = %v, want ErrCorruptOrdinalSet", err)
	}
}

func resignCRC(frame []byte) {
	bodyEnd := len(frame) - codecTrailerSize
	binary.LittleEndian.PutUint32(frame[bodyEnd:], crc.Checksum(frame[:bodyEnd]))
}

func buildEpochSample() []uint64 {
	out := make([]uint64, 0, 200)
	for i := uint64(0); i < 100; i++ {
		out = append(out, i*5)
	}
	for i := uint64(0); i < 100; i++ {
		out = append(out, (uint64(2)<<32)+i*7)
	}
	return out
}

func mustFromSorted(t *testing.T, vals []uint64) *Set {
	t.Helper()
	s, err := FromSorted(vals)
	if err != nil {
		t.Fatalf("FromSorted: %v", err)
	}
	return s
}

func mustFromRange(t *testing.T, lo, hi uint64) *Set {
	t.Helper()
	s, err := FromRange(lo, hi)
	if err != nil {
		t.Fatalf("FromRange(%d,%d): %v", lo, hi, err)
	}
	return s
}

func genRandomSetAndRef(rng *rand.Rand, variant int) (*Set, map[uint64]bool) {
	ref := make(map[uint64]bool)
	switch variant % 7 {
	case 0:
		return Empty(), ref
	case 1:
		u := uint64(rng.Intn(500) + 1)
		for i := uint64(0); i < u; i++ {
			ref[i] = true
		}
		return All(u), ref
	case 2: // SmallSorted (1..64)
		n := rng.Intn(maxSmallSorted) + 1
		var b Builder
		for i := 0; i < n; i++ {
			v := uint64(rng.Intn(1000))
			if rng.Intn(4) == 0 {
				v += uint64(rng.Intn(3)) << 32
			}
			b.Add(v)
			ref[v] = true
		}
		s, err := b.Build()
		if err != nil {
			panic(err)
		}
		return s, ref
	case 3: // Sparse Roaring32 crossing 65536 boundary
		var b Builder
		n := 80 + rng.Intn(200)
		for i := 0; i < n; i++ {
			v := uint64(rng.Intn(200000))
			b.Add(v)
			ref[v] = true
		}
		s, err := b.Build()
		if err != nil {
			panic(err)
		}
		return s, ref
	case 4: // Dense Roaring32
		lo := uint64(rng.Intn(2000))
		hi := lo + uint64(80+rng.Intn(5000))
		var b Builder
		for v := lo; v < hi; v++ {
			if rng.Intn(3) != 0 {
				b.Add(v)
				ref[v] = true
			}
		}
		s, err := b.Build()
		if err != nil {
			panic(err)
		}
		return s, ref
	case 5: // Run-compressed Roaring32
		var b Builder
		for r := 0; r < 3; r++ {
			lo := uint64(rng.Intn(100000))
			hi := lo + uint64(50+rng.Intn(300))
			b.AddRange(lo, hi)
			for v := lo; v < hi; v++ {
				ref[v] = true
			}
		}
		s, err := b.Build()
		if err != nil {
			panic(err)
		}
		return s, ref
	default: // Multi-epoch
		var b Builder
		for _, ep := range []uint64{0, 1, 3} {
			base := ep << 32
			n := 30 + rng.Intn(60)
			for i := 0; i < n; i++ {
				v := base + uint64(rng.Intn(70000))
				b.Add(v)
				ref[v] = true
			}
		}
		s, err := b.Build()
		if err != nil {
			panic(err)
		}
		return s, ref
	}
}

func TestDifferentialAlgebraAndQueries(t *testing.T) {
	rng := rand.New(rand.NewSource(20261229))
	sets := make([]*Set, 0, 28)
	refs := make([]map[uint64]bool, 0, 28)
	for i := 0; i < 28; i++ {
		s, r := genRandomSetAndRef(rng, i)
		sets = append(sets, s)
		refs = append(refs, r)
		defer ReleaseSet(s)
		assertSetEqualsRef(t, s.Kind().String(), s, r)
	}

	dst := AcquireSet()
	defer ReleaseSet(dst)

	for i := 0; i < 120; i++ {
		ai := rng.Intn(len(sets))
		bi := rng.Intn(len(sets))
		ci := rng.Intn(len(sets))
		a, ra := sets[ai], refs[ai]
		b, rb := sets[bi], refs[bi]
		c, rc := sets[ci], refs[ci]

		// And
		refAnd := make(map[uint64]bool)
		for k := range ra {
			if rb[k] {
				refAnd[k] = true
			}
		}
		And(dst, a, b)
		assertSetEqualsRef(t, "And", dst, refAnd)
		if got := AndCount(a, b); got != uint64(len(refAnd)) {
			t.Fatalf("AndCount = %d, want %d", got, len(refAnd))
		}

		// Or
		refOr := make(map[uint64]bool, len(ra)+len(rb))
		for k := range ra {
			refOr[k] = true
		}
		for k := range rb {
			refOr[k] = true
		}
		Or(dst, a, b)
		assertSetEqualsRef(t, "Or", dst, refOr)
		if got := OrCount(a, b); got != uint64(len(refOr)) {
			t.Fatalf("OrCount = %d, want %d", got, len(refOr))
		}

		// AndNot
		refDiff := make(map[uint64]bool)
		for k := range ra {
			if !rb[k] {
				refDiff[k] = true
			}
		}
		AndNot(dst, a, b)
		assertSetEqualsRef(t, "AndNot", dst, refDiff)

		// OrAll (3 sets)
		refOrAll := make(map[uint64]bool)
		for k := range ra {
			refOrAll[k] = true
		}
		for k := range rb {
			refOrAll[k] = true
		}
		for k := range rc {
			refOrAll[k] = true
		}
		OrAll(dst, a, b, c)
		assertSetEqualsRef(t, "OrAll", dst, refOrAll)

		// Aliasing: dst == a for And, Or, AndNot, OrAll.
		ca := a.Clone()
		And(ca, ca, b)
		assertSetEqualsRef(t, "And_alias_a", ca, refAnd)
		ReleaseSet(ca)

		cb := b.Clone()
		Or(cb, a, cb)
		assertSetEqualsRef(t, "Or_alias_b", cb, refOr)
		ReleaseSet(cb)

		ca2 := a.Clone()
		AndNot(ca2, ca2, b)
		assertSetEqualsRef(t, "AndNot_alias_a", ca2, refDiff)
		ReleaseSet(ca2)

		ca3 := a.Clone()
		OrAll(ca3, ca3, b, c)
		assertSetEqualsRef(t, "OrAll_alias_a", ca3, refOrAll)
		ReleaseSet(ca3)

		// Advance / IntersectsRange / RangeCount / ForEachInRange.
		lo := uint64(rng.Intn(100000))
		hi := lo + uint64(rng.Intn(50000))
		if rng.Intn(5) == 0 {
			lo += uint64(1) << 32
			hi += uint64(1) << 32
		}
		var refRange []uint64
		for _, k := range refSortedKeys(ra) {
			if k >= lo && k <= hi {
				refRange = append(refRange, k)
			}
		}
		if got := a.IntersectsRange(lo, hi); got != (len(refRange) > 0) {
			t.Fatalf("IntersectsRange(%d,%d) = %v, want %v", lo, hi, got, len(refRange) > 0)
		}
		if got := a.RangeCount(lo, hi); got != uint64(len(refRange)) {
			t.Fatalf("RangeCount(%d,%d) = %d, want %d", lo, hi, got, len(refRange))
		}
		var gotRange []uint64
		a.ForEachInRange(lo, hi, func(v uint64) bool {
			gotRange = append(gotRange, v)
			return true
		})
		if !slices.Equal(gotRange, refRange) {
			t.Fatalf("ForEachInRange(%d,%d) mismatch: got %d want %d", lo, hi, len(gotRange), len(refRange))
		}
		it := a.Iterator()
		if v, ok := it.Advance(lo); len(refRange) > 0 {
			if !ok || v != refRange[0] {
				t.Fatalf("Advance(%d) = (%d,%v), want (%d,true)", lo, v, ok, refRange[0])
			}
		} else if ok && v <= hi {
			t.Fatalf("Advance(%d) unexpectedly returned %d <= %d", lo, v, hi)
		}
	}
}

func TestConcurrentReadsRace(t *testing.T) {
	vals := make([]uint64, 5000)
	for i := range vals {
		vals[i] = uint64(i * 19)
	}
	a := mustFromSorted(t, vals)
	defer ReleaseSet(a)
	b := mustFromRange(t, 1000, 80000)
	defer ReleaseSet(b)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			dst := AcquireSet()
			defer ReleaseSet(dst)
			for i := 0; i < 50; i++ {
				_ = a.Contains(uint64(i * 19))
				_ = a.ContainsU32(uint32(i * 19))
				_ = AndCount(a, b)
				_ = OrCount(a, b)
				And(dst, a, b)
				Or(dst, a, b)
				AndNot(dst, a, b)
				cl := a.Clone()
				ReleaseSet(cl)
				enc, err := a.MarshalBinaryAppend(nil)
				if err != nil {
					t.Errorf("g=%d MarshalBinaryAppend: %v", id, err)
					return
				}
				dec, err := UnmarshalBinary(enc)
				if err != nil {
					t.Errorf("g=%d UnmarshalBinary: %v", id, err)
					return
				}
				ReleaseSet(dec)
				it := a.Iterator()
				_, _ = it.Advance(uint64(i * 500))
				_, _ = it.Next()
			}
		}(g)
	}
	wg.Wait()
}

func FuzzOrdinalSetOps(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6, 7, 8})
	f.Add([]byte{0, 255, 16, 32, 64, 128})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) < 2 {
			return
		}
		var bA, bB Builder
		refA := make(map[uint64]bool)
		refB := make(map[uint64]bool)
		half := len(data) / 2
		for i := 0; i < half; i++ {
			v := uint64(data[i]) * 257
			if data[i]&1 == 0 && i%3 == 0 {
				v += uint64(1) << 32
			}
			bA.Add(v)
			refA[v] = true
		}
		for i := half; i < len(data); i++ {
			v := uint64(data[i]) * 257
			if data[i]&1 == 0 && i%3 == 0 {
				v += uint64(1) << 32
			}
			bB.Add(v)
			refB[v] = true
		}
		a, err := bA.Build()
		if err != nil {
			t.Fatalf("bA.Build: %v", err)
		}
		defer ReleaseSet(a)
		b, err := bB.Build()
		if err != nil {
			t.Fatalf("bB.Build: %v", err)
		}
		defer ReleaseSet(b)

		// Round-trip codec.
		enc, err := a.MarshalBinaryAppend(nil)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		dec, err := UnmarshalBinary(enc)
		if err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		defer ReleaseSet(dec)
		assertSetEqualsRef(t, "fuzz_codec", dec, refA)

		// Differential And / Or / AndNot.
		refAnd := make(map[uint64]bool)
		for k := range refA {
			if refB[k] {
				refAnd[k] = true
			}
		}
		dst := And(nil, a, b)
		defer ReleaseSet(dst)
		assertSetEqualsRef(t, "fuzz_and", dst, refAnd)
		if AndCount(a, b) != uint64(len(refAnd)) {
			t.Fatalf("fuzz AndCount mismatch")
		}
		// Ensure arbitrary bytes never panic UnmarshalBinary.
		if corrupt, err := UnmarshalBinary(data); err == nil {
			ReleaseSet(corrupt)
		}
	})
}

// Benchmark helpers matching #1957: 500k domain @ 25% density and 1% narrow filter.
func makeBenchData() (ordsA, ordsB, ordsNarrow []uint64) {
	const domain = 500_000
	ordsA = make([]uint64, 0, domain/4)
	ordsB = make([]uint64, 0, domain/4)
	ordsNarrow = make([]uint64, 0, domain/100)
	for i := uint64(0); i < domain; i++ {
		if i%4 == 0 {
			ordsA = append(ordsA, i)
		}
		if (i+1)%4 == 0 || i%8 == 0 {
			ordsB = append(ordsB, i)
		}
		if i%100 == 0 {
			ordsNarrow = append(ordsNarrow, i)
		}
	}
	return ordsA, ordsB, ordsNarrow
}

func BenchmarkOrdinalSet_BuildSorted(b *testing.B) {
	ordsA, _, _ := makeBenchData()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s, err := FromSorted(ordsA)
		if err != nil {
			b.Fatal(err)
		}
		ReleaseSet(s)
	}
}

func BenchmarkOrdinalSet_And(b *testing.B) {
	ordsA, ordsB, ordsNarrow := makeBenchData()
	sa, err := FromSorted(ordsA)
	if err != nil {
		b.Fatal(err)
	}
	defer ReleaseSet(sa)
	sb, err := FromSorted(ordsB)
	if err != nil {
		b.Fatal(err)
	}
	defer ReleaseSet(sb)
	sn, err := FromSorted(ordsNarrow)
	if err != nil {
		b.Fatal(err)
	}
	defer ReleaseSet(sn)

	b.Run("dense25", func(b *testing.B) {
		dst := AcquireSet()
		defer ReleaseSet(dst)
		And(dst, sa, sb)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			And(dst, sa, sb)
		}
	})
	b.Run("narrow1", func(b *testing.B) {
		dst := AcquireSet()
		defer ReleaseSet(dst)
		And(dst, sa, sn)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			And(dst, sa, sn)
		}
	})
}

func BenchmarkOrdinalSet_AndCount(b *testing.B) {
	ordsA, ordsB, ordsNarrow := makeBenchData()
	sa, _ := FromSorted(ordsA)
	defer ReleaseSet(sa)
	sb, _ := FromSorted(ordsB)
	defer ReleaseSet(sb)
	sn, _ := FromSorted(ordsNarrow)
	defer ReleaseSet(sn)

	b.Run("dense25", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint64
		for i := 0; i < b.N; i++ {
			sink += AndCount(sa, sb)
		}
		_ = sink
	})
	b.Run("narrow1", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint64
		for i := 0; i < b.N; i++ {
			sink += AndCount(sa, sn)
		}
		_ = sink
	})
}

func BenchmarkOrdinalSet_Or(b *testing.B) {
	ordsA, ordsB, ordsNarrow := makeBenchData()
	sa, _ := FromSorted(ordsA)
	defer ReleaseSet(sa)
	sb, _ := FromSorted(ordsB)
	defer ReleaseSet(sb)
	sn, _ := FromSorted(ordsNarrow)
	defer ReleaseSet(sn)

	b.Run("dense25", func(b *testing.B) {
		dst := AcquireSet()
		defer ReleaseSet(dst)
		Or(dst, sa, sb)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			Or(dst, sa, sb)
		}
	})
	b.Run("narrow1", func(b *testing.B) {
		dst := AcquireSet()
		defer ReleaseSet(dst)
		Or(dst, sa, sn)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			Or(dst, sa, sn)
		}
	})
}

func BenchmarkOrdinalSet_AndNot(b *testing.B) {
	ordsA, ordsB, ordsNarrow := makeBenchData()
	sa, _ := FromSorted(ordsA)
	defer ReleaseSet(sa)
	sb, _ := FromSorted(ordsB)
	defer ReleaseSet(sb)
	sn, _ := FromSorted(ordsNarrow)
	defer ReleaseSet(sn)

	b.Run("dense25", func(b *testing.B) {
		dst := AcquireSet()
		defer ReleaseSet(dst)
		AndNot(dst, sa, sb)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			AndNot(dst, sa, sb)
		}
	})
	b.Run("narrow1", func(b *testing.B) {
		dst := AcquireSet()
		defer ReleaseSet(dst)
		AndNot(dst, sa, sn)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			AndNot(dst, sa, sn)
		}
	})
}

func BenchmarkOrdinalSet_Advance(b *testing.B) {
	ordsA, _, ordsNarrow := makeBenchData()
	sa, _ := FromSorted(ordsA)
	defer ReleaseSet(sa)
	sn, _ := FromSorted(ordsNarrow)
	defer ReleaseSet(sn)

	b.Run("dense25", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			it := sa.Iterator()
			for target := uint64(0); target < 500_000; target += 500 {
				if _, ok := it.Advance(target); !ok {
					break
				}
			}
		}
	})
	b.Run("narrow1", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			it := sn.Iterator()
			for target := uint64(0); target < 500_000; target += 500 {
				if _, ok := it.Advance(target); !ok {
					break
				}
			}
		}
	})
}

func TestReviewFix_DemoteReusedRoaring32DestReleasesOnce(t *testing.T) {
	aVals := make([]uint64, 200)
	bVals := make([]uint64, 200)
	dVals := make([]uint64, 200)
	for i := 0; i < 200; i++ {
		aVals[i] = uint64(i * 2)
		bVals[i] = uint64(10000 + i*2)
		dVals[i] = uint64(50000 + i*2)
	}
	bVals[0] = 0
	bVals[1] = 2

	a := mustFromSorted(t, aVals)
	defer ReleaseSet(a)
	b := mustFromSorted(t, bVals)
	defer ReleaseSet(b)
	dst := mustFromSorted(t, dVals)
	if dst.Kind() != KindRoaring32 {
		t.Fatalf("dst.Kind() = %v, want Roaring32", dst.Kind())
	}
	origBM := dst.epoch0

	// Demote populated Roaring32 destination to 2-element SmallSorted.
	And(dst, a, b)
	if dst.Kind() != KindSmallSorted || dst.Count() != 2 {
		t.Fatalf("after And demote: kind=%v count=%d, want SmallSorted(2)", dst.Kind(), dst.Count())
	}

	// Drain up to 8 pooled bitmaps and verify origBM is returned at most once.
	seen := 0
	var held []*goaring.Bitmap
	for i := 0; i < 8; i++ {
		bm := acquireBitmap()
		held = append(held, bm)
		if bm == origBM {
			seen++
		}
	}
	for _, bm := range held {
		releaseBitmap(bm)
	}
	if seen > 1 {
		t.Fatalf("reused destination bitmap returned to pool %d times (double-release!)", seen)
	}
	ReleaseSet(dst)

	// Also verify empty demotion on a populated Roaring32 destination.
	dst2 := mustFromSorted(t, dVals)
	empty := Empty()
	origBM2 := dst2.epoch0
	And(dst2, dst2, empty)
	if !dst2.IsEmpty() {
		t.Fatalf("expected empty after And with Empty")
	}
	seen2 := 0
	held = held[:0]
	for i := 0; i < 8; i++ {
		bm := acquireBitmap()
		held = append(held, bm)
		if bm == origBM2 {
			seen2++
		}
	}
	for _, bm := range held {
		releaseBitmap(bm)
	}
	if seen2 > 1 {
		t.Fatalf("empty-demoted bitmap returned to pool %d times (double-release!)", seen2)
	}
	ReleaseSet(dst2)
}

func TestReviewFix_MultiEpochRangeAndMaterializePreflightBudget(t *testing.T) {
	// 4,096 full epochs would consume ~4.8 GiB; must fail closed immediately.
	hiLimit := uint64(maxEpochsDefault) << 32
	if _, err := FromRange(1<<32, hiLimit); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("FromRange(4095 full epochs) err = %v, want ErrOrdinalSetMemoryLimit", err)
	}
	var b Builder
	b.AddRange(1<<32, hiLimit)
	if _, err := b.Build(); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("Builder.AddRange(4095 full epochs) err = %v, want ErrOrdinalSetMemoryLimit", err)
	}
	if _, err := materializeAll(hiLimit); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("materializeAll(4096 full epochs) err = %v, want ErrOrdinalSetMemoryLimit", err)
	}
}

func TestReviewFix_32BitPreflightLimits(t *testing.T) {
	if err := checkSortedInputLimit(true, maxSorted32BitInputLen+1); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("checkSortedInputLimit(32-bit over) = %v, want ErrOrdinalSetMemoryLimit", err)
	}
	if err := checkSortedInputLimit(false, maxSorted32BitInputLen+1); err != nil {
		t.Fatalf("checkSortedInputLimit(64-bit) = %v, want nil", err)
	}
	if err := checkEncodedDecodeLimit(true, maxSingleBitmapBytes/estDecoded32BitGrowthFactor+1); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("checkEncodedDecodeLimit(32-bit over) = %v, want ErrOrdinalSetMemoryLimit", err)
	}
	if err := checkEncodedDecodeLimit(false, maxSingleBitmapBytes/estDecoded32BitGrowthFactor+1); err != nil {
		t.Fatalf("checkEncodedDecodeLimit(64-bit) = %v, want nil", err)
	}
}

func TestReviewFix_BuilderPoolRetentionUsesInputBound(t *testing.T) {
	if !shouldDropBuilder(1024, maxPooledBuilderItems+1, false) {
		t.Fatal("expected builder with addedItems > maxPooledBuilderItems to drop despite small result")
	}
	if !shouldDropBuilder(1024, 0, true) {
		t.Fatal("expected oversize builder to drop despite small result")
	}
	if shouldDropBuilder(1024, 125_000, false) {
		t.Fatal("expected normal 125k-item builder to remain pool-eligible")
	}
}

func TestReviewFix_AllFastPathsAndOrAllCovering(t *testing.T) {
	const bigLimit = uint64(maxEpochsDefault+10) << 32

	// Disjoint AndNot(All(bigLimit), {bigLimit, bigLimit+5}) must stay O(1) All.
	disjoint := mustFromSorted(t, []uint64{bigLimit, bigLimit + 5})
	defer ReleaseSet(disjoint)
	res := AndNot(nil, All(bigLimit), disjoint)
	defer ReleaseSet(res)
	if !res.IsAll() || res.Count() != bigLimit {
		t.Fatalf("disjoint AndNot(All) = (%v, %d), want (All, %d)", res.Kind(), res.Count(), bigLimit)
	}

	// Contiguous Or(All(bigLimit), {bigLimit, bigLimit+1}) must stay O(1) All(bigLimit+2).
	contig := mustFromSorted(t, []uint64{bigLimit, bigLimit + 1})
	defer ReleaseSet(contig)
	resOr := Or(nil, All(bigLimit), contig)
	defer ReleaseSet(resOr)
	if !resOr.IsAll() || resOr.Count() != bigLimit+2 {
		t.Fatalf("contiguous Or(All) = (%v, %d), want (All, %d)", resOr.Kind(), resOr.Count(), bigLimit+2)
	}

	// OrAll with late covering All operand must not panic on earlier large-epoch sets.
	s1 := mustFromSorted(t, []uint64{10})
	defer ReleaseSet(s1)
	s2 := mustFromSorted(t, []uint64{bigLimit - 10})
	defer ReleaseSet(s2)
	resAll := OrAll(nil, s1, s2, All(bigLimit))
	defer ReleaseSet(resAll)
	if !resAll.IsAll() || resAll.Count() != bigLimit {
		t.Fatalf("OrAll covering All = (%v, %d), want (All, %d)", resAll.Kind(), resAll.Count(), bigLimit)
	}
}

func TestReviewFix_MemBytesDropsBackingCapOnAllAndEmpty(t *testing.T) {
	vals := []uint64{1, uint64(1) << 32, uint64(2) << 32}
	s := mustFromSorted(t, vals)
	defer ReleaseSet(s)
	// Also build a multi-epoch roaring set so s.epochs has capacity.
	var b Builder
	b.AddRange(0, 100)
	b.AddRange(uint64(1)<<32, (uint64(1)<<32)+100)
	ep, err := b.Build()
	if err != nil {
		t.Fatalf("b.Build: %v", err)
	}
	if ep.MemBytes() == 0 {
		t.Fatal("expected non-zero MemBytes for multi-epoch set")
	}
	ep.setAll(500)
	if got := ep.MemBytes(); got != 0 {
		t.Fatalf("after setAll, MemBytes() = %d, want 0 (retained cap=%d/%d)", got, cap(ep.small), cap(ep.epochs))
	}
	ep.setEmpty()
	if got := ep.MemBytes(); got != 0 {
		t.Fatalf("after setEmpty, MemBytes() = %d, want 0", got)
	}
	ReleaseSet(ep)
}

func TestReviewFix_BuilderCumulativeRangeBudget(t *testing.T) {
	// Overlapping AddRange calls on the same container must NOT double-charge.
	var bOverlap Builder
	for i := 0; i < 20; i++ {
		bOverlap.AddRange(1<<32, (1<<32)+100)
	}
	s, err := bOverlap.Build()
	if err != nil {
		t.Fatalf("overlapping AddRange failed: %v", err)
	}
	ReleaseSet(s)

	// Disjoint AddRange calls that individually stay under 256 MiB but
	// cumulatively exceed 256 MiB must latch ErrOrdinalSetMemoryLimit.
	// Using container spans directly avoids allocating huge bitmaps in unit test.
	var bCum Builder
	const effBytesPerContainer = estBuilderBytesPerContainer + estBuilderBytesPerLookupPage/256
	const containersPerBatch = (maxBuilderScratchBytes/effBytesPerContainer)/2 - 200
	const batchSpan = containersPerBatch << 16
	if !bCum.chargeRangeBudget(0, batchSpan) {
		t.Fatal("first half batch unexpectedly rejected")
	}
	if !bCum.chargeRangeBudget(batchSpan, 2*batchSpan) {
		t.Fatal("second half batch unexpectedly rejected")
	}
	if bCum.chargeRangeBudget(2*batchSpan, 2*batchSpan+(500<<16)) {
		t.Fatal("overflowing cumulative batch unexpectedly accepted")
	}
	// Repeated disjoint AddRange calls on already-charged containers must also
	// charge per-call growth instead of staying free.
	prevEst := bCum.rangeEstBytes
	if !bCum.chargeRangeBudget(0, 100) {
		t.Fatal("small same-container call unexpectedly rejected")
	}
	if bCum.rangeEstBytes <= prevEst {
		t.Fatalf("same-container AddRange did not charge growth: before=%d after=%d", prevEst, bCum.rangeEstBytes)
	}
	// Reset clears budget tracking cleanly.
	bCum.Reset()
	if !bCum.chargeRangeBudget(0, batchSpan) {
		t.Fatal("budget not cleared after Reset")
	}

	// 200 full epochs (~250 MiB finished, ~600 MiB builder scratch) must fail
	// closed before calling epoch builders.
	var bBig Builder
	bBig.AddRange(0, uint64(200)<<32)
	if _, err := bBig.Build(); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("AddRange(200 epochs) err = %v, want ErrOrdinalSetMemoryLimit", err)
	}
}

func TestReviewFix_OrAllCollectivelyContiguousExtensions(t *testing.T) {
	const bigLimit = uint64(maxEpochsDefault+10) << 32
	sL := mustFromSorted(t, []uint64{bigLimit})
	defer ReleaseSet(sL)
	sL1 := mustFromSorted(t, []uint64{bigLimit + 1})
	defer ReleaseSet(sL1)
	sEven := mustFromSorted(t, []uint64{bigLimit, bigLimit + 2})
	defer ReleaseSet(sEven)

	for _, tc := range []struct {
		name string
		sets []*Set
		want uint64
	}{
		{"ascending", []*Set{All(bigLimit), sL, sL1}, bigLimit + 2},
		{"descending", []*Set{All(bigLimit), sL1, sL}, bigLimit + 2},
		{"all_last", []*Set{sL1, sL, All(bigLimit)}, bigLimit + 2},
		{"interleaved_1", []*Set{All(bigLimit), sEven, sL1}, bigLimit + 3},
		{"interleaved_2", []*Set{All(bigLimit), sL1, sEven}, bigLimit + 3},
		{"interleaved_3", []*Set{sEven, All(bigLimit), sL1}, bigLimit + 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := OrAll(nil, tc.sets...)
			defer ReleaseSet(res)
			if !res.IsAll() || res.Count() != tc.want {
				t.Fatalf("OrAll(%s) = (%v, %d), want (All, %d)", tc.name, res.Kind(), res.Count(), tc.want)
			}
		})
	}
}

func TestReviewFix_AndNotSuffixAnd32BitUnionBudget(t *testing.T) {
	const bigLimit = uint64(maxEpochsDefault+1) << 32
	end := mustFromSorted(t, []uint64{bigLimit - 1})
	defer ReleaseSet(end)
	res := AndNot(nil, All(bigLimit), end)
	defer ReleaseSet(res)
	if !res.IsAll() || res.Count() != bigLimit-1 {
		t.Fatalf("AndNot(All(%d), {%d}) = (%v, %d), want (All, %d)", bigLimit, bigLimit-1, res.Kind(), res.Count(), bigLimit-1)
	}

	// Verify 32-bit union preflight rejects nil/normal safely and never panics
	// on small bitmaps.
	small := mustFromSorted(t, []uint64{1, 2, 3, 4})
	defer ReleaseSet(small)
	if err := check32BitUnionBudget(true, small.epoch0, small.epoch0); err != nil {
		t.Fatalf("small 32-bit union rejected: %v", err)
	}
	if err := check32BitUnionBudget(false, nil, nil); err != nil {
		t.Fatalf("64-bit union rejected: %v", err)
	}
}

func TestReviewFix_OrCountOverflowPanics(t *testing.T) {
	allMax := All(math.MaxUint64)
	last := mustFromSorted(t, []uint64{math.MaxUint64})
	defer ReleaseSet(last)

	for _, pair := range [][2]*Set{{allMax, last}, {last, allMax}} {
		func() {
			defer func() {
				r := recover()
				err, ok := r.(error)
				if !ok || !errors.Is(err, ErrOrdinalSetCardinalityOverflow) {
					t.Fatalf("OrCount overflow panic = %v, want ErrOrdinalSetCardinalityOverflow", r)
				}
			}()
			_ = OrCount(pair[0], pair[1])
		}()
	}
}

func TestReviewFix_AlignedDenseBoundaryAndPrefixAndNot(t *testing.T) {
	const boundary = uint64(2) << 32 // aligned to 2^32
	var b Builder
	b.Add(10)
	b.AddRange(uint64(1)<<32, (uint64(1)<<32)+100)
	b.AddRange(boundary, boundary+50)
	s, err := b.Build()
	if err != nil {
		t.Fatalf("b.Build: %v", err)
	}
	defer ReleaseSet(s)

	// And with aligned All(boundary) keeps epochs 0 and 1, drops epoch 2.
	inter := And(nil, All(boundary), s)
	defer ReleaseSet(inter)
	if inter.Count() != 101 || inter.Contains(boundary) || !inter.Contains((uint64(1)<<32)+99) {
		t.Fatalf("And(All(boundary), s) count=%d unexpected", inter.Count())
	}

	// AndNot by aligned All(boundary) drops epochs 0 and 1, keeps epoch 2.
	diff := AndNot(nil, s, All(boundary))
	defer ReleaseSet(diff)
	if diff.Count() != 50 || !diff.Contains(boundary) || diff.Contains((uint64(1)<<32)+99) {
		t.Fatalf("AndNot(s, All(boundary)) count=%d unexpected", diff.Count())
	}

	// AndNot(All(N+1), densePrefix([0, N))) returns singleton {N} without
	// materializing [0, N+1), even when N > maxTotalMaterializedBytes estimate.
	const n = uint64(maxEpochsDefault+10) << 32
	tail := AndNot(nil, All(n+1), All(n))
	defer ReleaseSet(tail)
	if tail.Count() != 1 || !tail.Contains(n) {
		t.Fatalf("AndNot(All(n+1), All(n)) = count %d, want {n}", tail.Count())
	}
	// Non-All dense prefix represented as KindRoaring32.
	prefixR32, err := FromRange(1, 200)
	if err != nil {
		t.Fatalf("FromRange: %v", err)
	}
	defer ReleaseSet(prefixR32)
	var bPrefix Builder
	bPrefix.AddRange(0, 200)
	fullPrefix, err := bPrefix.Build()
	if err != nil {
		t.Fatalf("bPrefix.Build: %v", err)
	}
	defer ReleaseSet(fullPrefix)
	subTail := AndNot(nil, All(201), fullPrefix)
	defer ReleaseSet(subTail)
	if subTail.Count() != 1 || !subTail.Contains(200) {
		t.Fatalf("AndNot(All(201), fullPrefix) = count %d, want {200}", subTail.Count())
	}

	// Out-of-universe MaxUint64 outlier must not disable prefix shortcut or wrap.
	var bOutlier Builder
	bOutlier.AddRange(0, 200)
	bOutlier.Add(math.MaxUint64)
	withOutlier, err := bOutlier.Build()
	if err != nil {
		t.Fatalf("bOutlier.Build: %v", err)
	}
	defer ReleaseSet(withOutlier)
	subOutlier := AndNot(nil, All(201), withOutlier)
	defer ReleaseSet(subOutlier)
	if subOutlier.Count() != 1 || !subOutlier.Contains(200) {
		t.Fatalf("AndNot(All(201), fullPrefix+{MaxUint64}) = count %d, want {200}", subOutlier.Count())
	}
}

func TestReviewFix_BuilderPointBudgetAndDescendingRanges(t *testing.T) {
	// Point inserts across containers must charge the same scratch budget.
	var bp Builder
	for i := uint64(0); i < maxSmallSorted+1; i++ {
		bp.Add(i << 16)
	}
	if bp.rangeEstBytes == 0 {
		t.Fatal("promoted point inserts did not charge builder scratch budget")
	}
	bp.Reset()
	if bp.rangeEstBytes != 0 {
		t.Fatalf("Reset did not clear rangeEstBytes: %d", bp.rangeEstBytes)
	}

	// Descending disjoint ranges must insert in sublinear time without quadratic moves.
	var bd Builder
	const numRanges = 20000
	for i := numRanges; i > 0; i-- {
		lo := uint64(i) * (2 << 16)
		bd.AddRange(lo, lo+65)
	}
	s, err := bd.Build()
	if err != nil {
		t.Fatalf("descending disjoint AddRange Build: %v", err)
	}
	defer ReleaseSet(s)
	if s.Count() != numRanges*65 {
		t.Fatalf("count = %d, want %d", s.Count(), numRanges*65)
	}
}

func TestReviewFix_OrAllContiguousRuns(t *testing.T) {
	// Contiguous dense bitmap tails extending All(1) should collapse cleanly in O(runs).
	r1, err := FromRange(1, 1<<20)
	if err != nil {
		t.Fatalf("FromRange r1: %v", err)
	}
	defer ReleaseSet(r1)
	r2, err := FromRange(1<<20, 1<<21)
	if err != nil {
		t.Fatalf("FromRange r2: %v", err)
	}
	defer ReleaseSet(r2)
	u := OrAll(nil, All(1), r1, r2)
	defer ReleaseSet(u)
	if u.Kind() != KindAll || u.Count() != 1<<21 {
		t.Fatalf("OrAll contiguous runs = kind %v count %d, want KindAll count %d", u.Kind(), u.Count(), 1<<21)
	}

	// Interleaved sparse tails must stay exact even when bounded prefix passes exit early.
	var be, bo Builder
	for i := uint64(1); i <= 400; i++ {
		if i%2 == 0 {
			be.Add(i)
		} else {
			bo.Add(i)
		}
	}
	even, _ := be.Build()
	odd, _ := bo.Build()
	defer ReleaseSet(even)
	defer ReleaseSet(odd)
	uSparse := OrAll(nil, All(1), even, odd)
	defer ReleaseSet(uSparse)
	if uSparse.Count() != 401 || !uSparse.Contains(400) || uSparse.Contains(401) {
		t.Fatalf("OrAll sparse tails count=%d contains(400)=%t contains(401)=%t", uSparse.Count(), uSparse.Contains(400), uSparse.Contains(401))
	}

	// Ten descending singletons past a huge All(L) must collapse to All(L+10)
	// regardless of operand order (regression for Codex P2).
	const L = uint64(maxEpochsDefault+10) << 32
	ops := make([]*Set, 0, 11)
	ops = append(ops, All(L))
	for i := uint64(9); ; i-- {
		s, err := FromSorted([]uint64{L + i})
		if err != nil {
			t.Fatalf("FromSorted singleton: %v", err)
		}
		defer ReleaseSet(s)
		ops = append(ops, s)
		if i == 0 {
			break
		}
	}
	uDesc := OrAll(nil, ops...)
	defer ReleaseSet(uDesc)
	if uDesc.Kind() != KindAll || uDesc.Count() != L+10 {
		t.Fatalf("OrAll descending singletons = kind %v count %d, want KindAll count %d", uDesc.Kind(), uDesc.Count(), L+10)
	}

	// Dense run followed by an isolated math.MaxUint64 outlier must still jump
	// across the run in O(log len) instead of stepping through every ordinal.
	var bOut Builder
	bOut.AddRange(1, 1<<24)
	bOut.Add(math.MaxUint64)
	sOut, err := bOut.Build()
	if err != nil {
		t.Fatalf("bOut.Build: %v", err)
	}
	defer ReleaseSet(sOut)
	uOut := OrAll(nil, All(1), sOut, All(1))
	defer ReleaseSet(uOut)
	if uOut.Count() != (1<<24)+1 || !uOut.Contains((1<<24)-1) || uOut.Contains(1<<24) || !uOut.Contains(math.MaxUint64) {
		t.Fatalf("OrAll dense+MaxUint64 outlier count=%d want %d", uOut.Count(), (1<<24)+1)
	}
}

func TestReviewFix_SymmetricCodec32BitLimit(t *testing.T) {
	limit32 := maxEncodedBitmapBytes(true)
	if err := checkEncodedSizeLimit(true, limit32); err != nil {
		t.Fatalf("32-bit exact limit rejected: %v", err)
	}
	if err := checkEncodedSizeLimit(true, limit32+1); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("32-bit limit+1 err = %v, want ErrOrdinalSetMemoryLimit", err)
	}
	if err := checkEncodedSizeLimit(false, uint64(math.MaxUint32)); err != nil {
		t.Fatalf("64-bit MaxUint32 rejected: %v", err)
	}
	if err := checkEncodedSizeLimit(true, 0); !errors.Is(err, ErrCorruptOrdinalSet) {
		t.Fatalf("zero encoded size err = %v, want ErrCorruptOrdinalSet", err)
	}
}

func TestReviewFix_ClipSparseAndRejectNonCanonicalCodec(t *testing.T) {
	// Sparse Roaring32 clipped near the end of epoch 0 must match exact semantics
	// without materializing empty prefix containers.
	var b Builder
	for i := uint64(0); i < 100; i++ {
		b.Add(i * 40000000)
	}
	s, err := b.Build()
	if err != nil {
		t.Fatalf("b.Build(): %v", err)
	}
	defer ReleaseSet(s)
	clipped := And(nil, s, All(uint64(math.MaxUint32)-5))
	defer ReleaseSet(clipped)
	if clipped.Count() != s.Count() {
		t.Fatalf("andAllWith sparse clip count=%d want %d", clipped.Count(), s.Count())
	}
	suffix := AndNot(nil, s, All(2_000_000_000))
	defer ReleaseSet(suffix)
	wantSuffix := uint64(0)
	s.ForEach(func(v uint64) bool {
		if v >= 2_000_000_000 {
			wantSuffix++
		}
		return true
	})
	if suffix.Count() != wantSuffix {
		t.Fatalf("andNotByAll sparse clip count=%d want %d", suffix.Count(), wantSuffix)
	}

	// Non-canonical codec encodings must fail closed with ErrCorruptOrdinalSet.
	wrapCodec := func(kind Kind, payload []byte) []byte {
		buf := make([]byte, 0, codecHeaderSize+len(payload)+codecTrailerSize)
		buf = append(buf, codecMagic[0], codecMagic[1], codecMagic[2], codecMagic[3], codecVersion, byte(kind), 0, 0)
		buf = append(buf, payload...)
		buf = binary.LittleEndian.AppendUint32(buf, crc.Checksum(buf))
		return buf
	}
	smallBm := goaring.Of(1, 2, 3)
	rawSmall, err := smallBm.AppendBinary(nil)
	if err != nil {
		t.Fatalf("AppendBinary smallBm: %v", err)
	}
	pR32 := binary.LittleEndian.AppendUint32(nil, uint32(len(rawSmall)))
	pR32 = append(pR32, rawSmall...)
	if _, err := UnmarshalBinary(wrapCodec(KindRoaring32, pR32)); !errors.Is(err, ErrCorruptOrdinalSet) {
		t.Fatalf("non-canonical KindRoaring32 err = %v, want ErrCorruptOrdinalSet", err)
	}

	// Non-canonical KindEpochRoaring (sole epoch 0, even with > maxSmallSorted) must fail closed.
	var bigVals []uint32
	for i := uint32(0); i < maxSmallSorted+10; i++ {
		bigVals = append(bigVals, i*2)
	}
	bigBm := goaring.Of(bigVals...)
	rawBig, err := bigBm.AppendBinary(nil)
	if err != nil {
		t.Fatalf("AppendBinary bigBm: %v", err)
	}
	pEpoch0 := binary.LittleEndian.AppendUint32(nil, 1) // epochCount = 1
	pEpoch0 = binary.LittleEndian.AppendUint32(pEpoch0, 0)
	pEpoch0 = binary.LittleEndian.AppendUint32(pEpoch0, uint32(len(rawBig)))
	pEpoch0 = append(pEpoch0, rawBig...)
	if _, err := UnmarshalBinary(wrapCodec(KindEpochRoaring, pEpoch0)); !errors.Is(err, ErrCorruptOrdinalSet) {
		t.Fatalf("sole-epoch-0 KindEpochRoaring err = %v, want ErrCorruptOrdinalSet", err)
	}

	// Non-canonical KindEpochRoaring (card <= maxSmallSorted on non-zero epoch) must fail closed.
	pEpochSmall := binary.LittleEndian.AppendUint32(nil, 1)
	pEpochSmall = binary.LittleEndian.AppendUint32(pEpochSmall, 1)
	pEpochSmall = binary.LittleEndian.AppendUint32(pEpochSmall, uint32(len(rawSmall)))
	pEpochSmall = append(pEpochSmall, rawSmall...)
	if _, err := UnmarshalBinary(wrapCodec(KindEpochRoaring, pEpochSmall)); !errors.Is(err, ErrCorruptOrdinalSet) {
		t.Fatalf("small KindEpochRoaring err = %v, want ErrCorruptOrdinalSet", err)
	}
}

func TestReviewFix_BuilderBitsetPromotionBudgetAndReset(t *testing.T) {
	// Seeding 40,000 single-point containers followed by 4,096 adjacent values
	// per container can promote array containers to 8 KiB bitsets (312.5 MiB);
	// Builder must fail closed before allocating past maxBuilderScratchBytes.
	var b Builder
	for i := uint64(0); i < 40000; i++ {
		b.Add(i * 65536)
	}
	for i := uint64(0); i < 40000; i++ {
		base := i * 65536
		b.AddRange(base+1, base+4097)
		if b.err != nil {
			break
		}
	}
	if _, err := b.Build(); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("expected ErrOrdinalSetMemoryLimit on mixed point+range bitset promotion, got %v", err)
	}

	// Reset must clear retained epoch-0 builder state cleanly.
	b.Reset()
	b.Add(uint64(1)<<32 + 7)
	s, err := b.Build()
	if err != nil {
		t.Fatalf("Build after Reset: %v", err)
	}
	defer ReleaseSet(s)
	if s.Count() != 1 || !s.Contains(uint64(1)<<32+7) {
		t.Fatalf("unexpected set after Reset: count=%d", s.Count())
	}

	// Dense full-epoch run suffix clip must preserve run-level traversal.
	dense, err := FromRange(1, uint64(1)<<32)
	if err != nil {
		t.Fatalf("FromRange dense: %v", err)
	}
	defer ReleaseSet(dense)
	denseSuffix := AndNot(nil, dense, All(2))
	defer ReleaseSet(denseSuffix)
	if denseSuffix.Count() != (uint64(1)<<32)-2 || denseSuffix.Contains(1) || !denseSuffix.Contains(2) {
		t.Fatalf("denseSuffix count=%d want %d", denseSuffix.Count(), (uint64(1)<<32)-2)
	}

	// Seeded point followed by container-aligned full-epoch AddRange requires
	// zero bitset promotions and must succeed.
	var bAligned Builder
	bAligned.Add(0)
	bAligned.AddRange(0, uint64(1)<<32)
	sAligned, err := bAligned.Build()
	if err != nil {
		t.Fatalf("Add(0)+AddRange(0, 1<<32) unexpectedly failed: %v", err)
	}
	ReleaseSet(sAligned)

	// Range-seeded containers followed by point inserts that promote to 8 KiB
	// bitsets must also fail closed before exceeding maxBuilderScratchBytes.
	var bPtPromo Builder
	for i := uint64(0); i < 40000; i++ {
		base := i * 65536
		bPtPromo.AddRange(base, base+5000)
	}
	for i := uint64(0); i < 40000; i++ {
		bPtPromo.Add(i*65536 + 6000)
		if bPtPromo.err != nil {
			break
		}
	}
	if _, err := bPtPromo.Build(); !errors.Is(err, ErrOrdinalSetMemoryLimit) {
		t.Fatalf("expected ErrOrdinalSetMemoryLimit on range-seed + Add promo, got %v", err)
	}

	// OrAll run-level extension: All(1) + [1, 1<<31) + [1<<31, 1<<32) must
	// complete instantaneously as All(1<<32) without per-ordinal iteration.
	r1, err := FromRange(1, uint64(1)<<31)
	if err != nil {
		t.Fatalf("FromRange r1: %v", err)
	}
	defer ReleaseSet(r1)
	r2, err := FromRange(uint64(1)<<31, uint64(1)<<32)
	if err != nil {
		t.Fatalf("FromRange r2: %v", err)
	}
	defer ReleaseSet(r2)
	uDense := OrAll(nil, All(1), r1, r2)
	defer ReleaseSet(uDense)
	if uDense.Kind() != KindAll || uDense.Count() != uint64(1)<<32 {
		t.Fatalf("uDense kind=%v count=%d want KindAll/%d", uDense.Kind(), uDense.Count(), uint64(1)<<32)
	}

	// Cross-epoch OrAll extension must reset the pull iterator when advancing epochs.
	crossTail, err := FromRange((uint64(1)<<32)-64, (uint64(1)<<32)+64)
	if err != nil {
		t.Fatalf("FromRange crossTail: %v", err)
	}
	defer ReleaseSet(crossTail)
	uCross := OrAll(nil, All((uint64(1)<<32)-64), crossTail, All(1))
	defer ReleaseSet(uCross)
	if uCross.Kind() != KindAll || uCross.Count() != (uint64(1)<<32)+64 {
		t.Fatalf("uCross kind=%v count=%d want KindAll/%d", uCross.Kind(), uCross.Count(), (uint64(1)<<32)+64)
	}

	// Duplicate Add into existing range-backed containers must not charge 8 KiB
	// bitmap promotions or latch ErrOrdinalSetMemoryLimit.
	var bDup Builder
	bDup.AddRange(0, uint64(1)<<31)
	for c := uint64(0); c < (uint64(1)<<31)>>16; c++ {
		bDup.Add(c << 16)
	}
	sDup, err := bDup.Build()
	if err != nil {
		t.Fatalf("duplicate Add after AddRange failed: %v", err)
	}
	ReleaseSet(sDup)

	// AndNot clipping exact-256 and 257-value suffixes on a REAL KindRoaring32
	// operand (FromRange(1, ...)) must stay exact and clamp maskHi to src.Max()+1.
	for _, tailLen := range []uint64{256, 257} {
		const prefixHi = uint64(1) << 20
		r32, err := FromRange(1, prefixHi)
		if err != nil {
			t.Fatalf("FromRange r32: %v", err)
		}
		if r32.Kind() != KindRoaring32 {
			ReleaseSet(r32)
			t.Fatalf("expected KindRoaring32, got %v", r32.Kind())
		}
		clipped := AndNot(nil, r32, All(prefixHi-tailLen))
		ReleaseSet(r32)
		if clipped.Count() != tailLen {
			ReleaseSet(clipped)
			t.Fatalf("tailLen=%d count=%d want %d", tailLen, clipped.Count(), tailLen)
		}
		ReleaseSet(clipped)
	}

	// OrAll with a covering All(maxAll) and repeated references to a REAL
	// KindRoaring32 operand must deduplicate and never exceed the scratch budget.
	rFull, err := FromRange(1, uint64(1)<<32)
	if err != nil {
		t.Fatalf("FromRange rFull: %v", err)
	}
	defer ReleaseSet(rFull)
	if rFull.Kind() != KindRoaring32 {
		t.Fatalf("expected KindRoaring32 for rFull, got %v", rFull.Kind())
	}
	orArgs := make([]*Set, 0, 128)
	orArgs = append(orArgs, All(2))
	for i := 0; i < 120; i++ {
		orArgs = append(orArgs, rFull)
	}
	uSkip := OrAll(nil, orArgs...)
	defer ReleaseSet(uSkip)
	if uSkip.Kind() != KindAll || uSkip.Count() != uint64(1)<<32 {
		t.Fatalf("uSkip kind=%v count=%d want KindAll/%d", uSkip.Kind(), uSkip.Count(), uint64(1)<<32)
	}

	// Multi-epoch UnmarshalBinary must succeed even after large unrelated
	// bitmaps have been returned to the pool (fresh-bitmap retry on capacity limit).
	var bEp Builder
	for e := uint64(0); e < 80; e++ {
		bEp.Add((e << 32) | 7)
	}
	sEp, err := bEp.Build()
	if err != nil {
		t.Fatalf("build multi-epoch: %v", err)
	}
	frame, err := sEp.MarshalBinaryAppend(nil)
	ReleaseSet(sEp)
	if err != nil {
		t.Fatalf("marshal multi-epoch: %v", err)
	}
	// Preload large bitmaps into the pool.
	var bigs []*goaring.Bitmap
	for i := 0; i < 70; i++ {
		var mb goaring.Builder
		for k := uint64(0); k < 1024; k++ {
			mb.AddRange(k*65536, k*65536+4096)
		}
		bm := acquireBitmap()
		mb.Bitmap(bm)
		bigs = append(bigs, bm)
	}
	for _, bm := range bigs {
		releaseBitmap(bm)
	}
	decodedEp, err := UnmarshalBinary(frame)
	if err != nil {
		t.Fatalf("UnmarshalBinary with preloaded pool failed: %v", err)
	}
	if decodedEp.Count() != 80 {
		ReleaseSet(decodedEp)
		t.Fatalf("decodedEp count=%d want 80", decodedEp.Count())
	}
	ReleaseSet(decodedEp)
}
