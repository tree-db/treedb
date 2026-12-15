package proofs_test

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"math/rand/v2"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/proofs"
)

type crcDataReq struct {
	DataHex string `json:"data_hex"`
}

type crcUpdateReq struct {
	CRC     uint32 `json:"crc"`
	DataHex string `json:"data_hex"`
}

type crcAppendZerosReq struct {
	CRC uint32 `json:"crc"`
	N   uint64 `json:"n"`
}

type crcCombineReq struct {
	CRC1 uint32 `json:"crc1"`
	CRC2 uint32 `json:"crc2"`
	Len2 uint64 `json:"len2"`
}

type crcPageZeroGapReq struct {
	PrefixHex string `json:"prefix_hex"`
	Gap       uint64 `json:"gap"`
	SuffixHex string `json:"suffix_hex"`
}

type crcShiftBasisReq struct {
	N uint64 `json:"n"`
}

type crcResultResp struct {
	CRC uint32 `json:"crc"`
}

type crcShiftBasisResp struct {
	Basis []uint32 `json:"basis"`
}

func callLeanCRC(t testing.TB, client *proofs.OracleClient, op string, payload any) uint32 {
	t.Helper()
	raw, err := client.Call("crc", op, payload)
	if err != nil {
		t.Fatalf("lean crc/%s call failed: %v", op, err)
	}
	var resp crcResultResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode lean crc/%s response %q: %v", op, string(raw), err)
	}
	return resp.CRC
}

func callLeanShiftBasis(t testing.TB, client *proofs.OracleClient, n uint64) [32]uint32 {
	t.Helper()
	raw, err := client.Call("crc", "shift_basis", crcShiftBasisReq{N: n})
	if err != nil {
		t.Fatalf("lean crc/shift_basis(n=%d) call failed: %v", n, err)
	}
	var resp crcShiftBasisResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode lean crc/shift_basis response %q: %v", string(raw), err)
	}
	if len(resp.Basis) != 32 {
		t.Fatalf("lean crc/shift_basis(n=%d) returned %d entries, want 32", n, len(resp.Basis))
	}
	var out [32]uint32
	copy(out[:], resp.Basis)
	return out
}

func mustRawJSON(t testing.TB, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal JSON: %v", err)
	}
	return json.RawMessage(b)
}

func reconstructZeroedPage(prefix []byte, gap int, suffix []byte) []byte {
	full := make([]byte, len(prefix)+gap+len(suffix))
	copy(full, prefix)
	copy(full[len(prefix)+gap:], suffix)
	if len(full) >= 12 {
		full[8] = 0
		full[9] = 0
		full[10] = 0
		full[11] = 0
	}
	return full
}

func buildCRCSeedVectors(t testing.TB) []proofs.GoldenVector {
	t.Helper()
	var vecs []proofs.GoldenVector
	add := func(name, op string, in any) {
		vecs = append(vecs, proofs.GoldenVector{
			Name:  name,
			Op:    op,
			Input: mustRawJSON(t, in),
		})
	}

	// Standard IEEE vectors
	add("ieee_empty", "ieee", crcDataReq{DataHex: ""})
	add("ieee_check_123456789", "ieee", crcDataReq{DataHex: hex.EncodeToString([]byte("123456789"))})
	add("ieee_zeros_16", "ieee", crcDataReq{DataHex: hex.EncodeToString(make([]byte, 16))})

	// Update vectors
	c1234 := crc32.ChecksumIEEE([]byte("1234"))
	add("update_1234_56789", "update", crcUpdateReq{CRC: c1234, DataHex: hex.EncodeToString([]byte("56789"))})
	add("update_empty", "update", crcUpdateReq{CRC: 0xdeadbeef, DataHex: ""})

	// AppendZeros vectors
	add("append_zeros_0_n0", "append_zeros", crcAppendZerosReq{CRC: 0, N: 0})
	add("append_zeros_0_n1", "append_zeros", crcAppendZerosReq{CRC: 0, N: 1})
	add("append_zeros_1234_n64", "append_zeros", crcAppendZerosReq{CRC: c1234, N: 64})
	add("append_zeros_allones_n4088", "append_zeros", crcAppendZerosReq{CRC: 0xffffffff, N: 4088})
	add("append_zeros_large_1MiB", "append_zeros", crcAppendZerosReq{CRC: 0x12345678, N: 1 << 20})
	add("append_zeros_maxint64", "append_zeros", crcAppendZerosReq{CRC: 0x87654321, N: math.MaxInt64})

	// Combine vectors
	c56789 := crc32.ChecksumIEEE([]byte("56789"))
	add("combine_1234_56789", "combine", crcCombineReq{CRC1: c1234, CRC2: c56789, Len2: 5})
	add("combine_zero_len", "combine", crcCombineReq{CRC1: 0xabcdef01, CRC2: 0x0, Len2: 0})
	add("combine_zero_len_nonzero_crc2", "combine", crcCombineReq{CRC1: 1, CRC2: 2, Len2: 0})
	add("combine_page_cancel_4088", "combine", crcCombineReq{CRC1: 0xdeadbeef, CRC2: 0, Len2: page.PageSize - 8})
	add("combine_maxint64", "combine", crcCombineReq{CRC1: 0x01234567, CRC2: 0x89abcdef, Len2: math.MaxInt64})

	// Page checksum vectors (short < 16B header boundary + valid >= 16B with non-zero bytes [8:12])
	hdr16 := make([]byte, 16)
	binary.LittleEndian.PutUint64(hdr16[0:8], 42)
	binary.LittleEndian.PutUint32(hdr16[8:12], 0xdeadbeef)
	binary.LittleEndian.PutUint16(hdr16[12:14], 0x0001)
	binary.LittleEndian.PutUint16(hdr16[14:16], 0x0007)
	add("page_checksum_12b_short", "page_checksum", crcDataReq{DataHex: hex.EncodeToString(hdr16[:12])})
	add("page_checksum_15b_short", "page_checksum", crcDataReq{DataHex: hex.EncodeToString(hdr16[:15])})
	add("page_checksum_16b_nonzero_hdr", "page_checksum", crcDataReq{DataHex: hex.EncodeToString(hdr16)})

	page64 := make([]byte, 64)
	copy(page64, hdr16)
	for i := 16; i < len(page64); i++ {
		page64[i] = byte(i*37 + 13)
	}
	add("page_checksum_64b_nonzero_hdr", "page_checksum", crcDataReq{DataHex: hex.EncodeToString(page64)})

	// Page zero-gap vectors: eager (non-full page) and deferred (full 4096B page)
	suffix16 := []byte{0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xa0, 0xb0, 0xc0, 0xd0, 0xe0, 0xf0, 0xff}
	add("page_zero_gap_full_4096", "page_zero_gap", crcPageZeroGapReq{
		PrefixHex: hex.EncodeToString(hdr16),
		Gap:       uint64(page.PageSize - len(hdr16) - len(suffix16)),
		SuffixHex: hex.EncodeToString(suffix16),
	})
	add("page_zero_gap_eager_small", "page_zero_gap", crcPageZeroGapReq{
		PrefixHex: hex.EncodeToString(hdr16),
		Gap:       64,
		SuffixHex: hex.EncodeToString(suffix16),
	})
	add("page_zero_gap_eager_large_gt4096", "page_zero_gap", crcPageZeroGapReq{
		PrefixHex: hex.EncodeToString(hdr16),
		Gap:       4080,
		SuffixHex: hex.EncodeToString(suffix16),
	})
	add("page_zero_gap_1MiB", "page_zero_gap", crcPageZeroGapReq{
		PrefixHex: hex.EncodeToString(hdr16),
		Gap:       1 << 20,
		SuffixHex: hex.EncodeToString(suffix16),
	})

	// Key GF(2) shift_basis golden vectors (compact subset for zero-Lean fallback)
	for _, n := range []uint64{
		0, 1, 2, 4, 8, 16,
		page.PageSize - 8, page.PageSize,
		65535,
		(1 << 32) + 7,
		1 << 40,
		1 << 62,
		math.MaxInt64,
	} {
		add(fmt.Sprintf("shift_basis_n_%d", n), "shift_basis", crcShiftBasisReq{N: n})
	}

	return vecs
}

func verifyGoldenVectorAgainstGo(t *testing.T, v proofs.GoldenVector) {
	t.Helper()
	switch v.Op {
	case "ieee":
		var in crcDataReq
		var exp crcResultResp
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("%s: decode input: %v", v.Name, err)
		}
		if err := json.Unmarshal(v.Expected, &exp); err != nil {
			t.Fatalf("%s: decode expected: %v", v.Name, err)
		}
		data, err := hex.DecodeString(in.DataHex)
		if err != nil {
			t.Fatalf("%s: decode hex: %v", v.Name, err)
		}
		gotStd := crc32.ChecksumIEEE(data)
		gotCRC := crc.Checksum(data)
		if gotStd != exp.CRC || gotCRC != exp.CRC {
			t.Fatalf("%s: mismatch lean=%#x stdlib=%#x treedb=%#x", v.Name, exp.CRC, gotStd, gotCRC)
		}
	case "update":
		var in crcUpdateReq
		var exp crcResultResp
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("%s: decode input: %v", v.Name, err)
		}
		if err := json.Unmarshal(v.Expected, &exp); err != nil {
			t.Fatalf("%s: decode expected: %v", v.Name, err)
		}
		data, err := hex.DecodeString(in.DataHex)
		if err != nil {
			t.Fatalf("%s: decode hex: %v", v.Name, err)
		}
		gotStd := crc32.Update(in.CRC, crc32.IEEETable, data)
		gotCRC := crc.Update(in.CRC, data)
		if gotStd != exp.CRC || gotCRC != exp.CRC {
			t.Fatalf("%s: mismatch lean=%#x stdlib=%#x treedb=%#x", v.Name, exp.CRC, gotStd, gotCRC)
		}
	case "append_zeros":
		var in crcAppendZerosReq
		var exp crcResultResp
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("%s: decode input: %v", v.Name, err)
		}
		if err := json.Unmarshal(v.Expected, &exp); err != nil {
			t.Fatalf("%s: decode expected: %v", v.Name, err)
		}
		if in.N <= uint64(math.MaxInt) {
			gotCRC := crc.AppendZeros(in.CRC, int(in.N))
			if gotCRC != exp.CRC {
				t.Fatalf("%s: mismatch lean=%#x treedb=%#x", v.Name, exp.CRC, gotCRC)
			}
			if in.N <= 1<<20 {
				gotStd := crc32.Update(in.CRC, crc32.IEEETable, make([]byte, int(in.N)))
				if gotStd != exp.CRC {
					t.Fatalf("%s: stdlib mismatch lean=%#x stdlib=%#x", v.Name, exp.CRC, gotStd)
				}
			}
		}
	case "combine":
		var in crcCombineReq
		var exp crcResultResp
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("%s: decode input: %v", v.Name, err)
		}
		if err := json.Unmarshal(v.Expected, &exp); err != nil {
			t.Fatalf("%s: decode expected: %v", v.Name, err)
		}
		if in.Len2 <= uint64(math.MaxInt) {
			gotCRC := crc.Combine(in.CRC1, in.CRC2, int(in.Len2))
			if gotCRC != exp.CRC {
				t.Fatalf("%s: mismatch lean=%#x treedb=%#x", v.Name, exp.CRC, gotCRC)
			}
		}
	case "page_checksum":
		var in crcDataReq
		var exp crcResultResp
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("%s: decode input: %v", v.Name, err)
		}
		if err := json.Unmarshal(v.Expected, &exp); err != nil {
			t.Fatalf("%s: decode expected: %v", v.Name, err)
		}
		data, err := hex.DecodeString(in.DataHex)
		if err != nil {
			t.Fatalf("%s: decode hex: %v", v.Name, err)
		}
		gotPage := page.CalculateChecksum(data)
		if len(data) < page.PageHeaderSize {
			if exp.CRC != 0 || gotPage != 0 {
				t.Fatalf("%s: short page (%d bytes) mismatch lean=%#x page=%#x want=0", v.Name, len(data), exp.CRC, gotPage)
			}
		} else {
			zeroed := reconstructZeroedPage(data, 0, nil)
			gotStd := crc32.ChecksumIEEE(zeroed)
			gotCRC := crc.Checksum(zeroed)
			if gotStd != exp.CRC || gotCRC != exp.CRC || gotPage != exp.CRC {
				t.Fatalf("%s: mismatch lean=%#x stdlib=%#x crc=%#x page=%#x", v.Name, exp.CRC, gotStd, gotCRC, gotPage)
			}
		}
	case "page_zero_gap":
		var in crcPageZeroGapReq
		var exp crcResultResp
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("%s: decode input: %v", v.Name, err)
		}
		if err := json.Unmarshal(v.Expected, &exp); err != nil {
			t.Fatalf("%s: decode expected: %v", v.Name, err)
		}
		pfx, err := hex.DecodeString(in.PrefixHex)
		if err != nil {
			t.Fatalf("%s: decode prefix hex: %v", v.Name, err)
		}
		sfx, err := hex.DecodeString(in.SuffixHex)
		if err != nil {
			t.Fatalf("%s: decode suffix hex: %v", v.Name, err)
		}
		if in.Gap <= uint64(math.MaxInt) {
			zeroed := reconstructZeroedPage(pfx, int(in.Gap), sfx)
			gotStd := crc32.ChecksumIEEE(zeroed)
			gotCRC := crc.Checksum(zeroed)
			gotPage := page.CalculateChecksumWithZeroGap(pfx, int(in.Gap), sfx)
			if gotStd != exp.CRC || gotCRC != exp.CRC || gotPage != exp.CRC {
				t.Fatalf("%s: mismatch lean=%#x stdlib=%#x crc=%#x page=%#x", v.Name, exp.CRC, gotStd, gotCRC, gotPage)
			}
		}
	case "shift_basis":
		var in crcShiftBasisReq
		var exp crcShiftBasisResp
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("%s: decode input: %v", v.Name, err)
		}
		if err := json.Unmarshal(v.Expected, &exp); err != nil {
			t.Fatalf("%s: decode expected: %v", v.Name, err)
		}
		if len(exp.Basis) != 32 {
			t.Fatalf("%s: expected 32 basis entries, got %d", v.Name, len(exp.Basis))
		}
		if in.N <= uint64(math.MaxInt) {
			for b := 0; b < 32; b++ {
				got := crc.Combine(uint32(1)<<b, 0, int(in.N))
				if got != exp.Basis[b] {
					t.Fatalf("%s: bit %d mismatch lean=%#x treedb=%#x", v.Name, b, exp.Basis[b], got)
				}
			}
		}
	default:
		t.Fatalf("unknown golden vector op %q", v.Op)
	}
}

func verifyCRCZeroShiftBasis(
	t testing.TB,
	client *proofs.OracleClient,
	shiftFn func(sum uint32, n int) uint32,
	appendZerosFn func(sum uint32, n int) uint32,
) error {
	t.Helper()

	maxPow := bits.UintSize - 2 // 62 on 64-bit, 30 on 32-bit
	var lengths []uint64
	lengths = append(lengths, 0, 1, 2, 3, 4, 7, 8, 15, 16, page.PageSize-8, page.PageSize, 65535, (1<<32)+7, uint64(math.MaxInt), math.MaxInt64)
	for k := 0; k <= 62; k++ {
		lengths = append(lengths, uint64(1)<<k)
	}

	if client != nil {
		for _, n := range lengths {
			basis := callLeanShiftBasis(t, client, n)
			if n > uint64(math.MaxInt) {
				// On 32-bit platforms, skip Go int-parameterized calls while retaining Lean oracle coverage.
				for _, seedCRC := range []uint32{0, 0xffffffff, 0x12345678} {
					_ = callLeanCRC(t, client, "append_zeros", crcAppendZerosReq{CRC: seedCRC, N: n})
				}
				continue
			}
			for b := 0; b < 32; b++ {
				got := shiftFn(uint32(1)<<b, int(n))
				if got != basis[b] {
					return fmt.Errorf("shift_basis mismatch n=%d bit=%d: lean=%#x got=%#x", n, b, basis[b], got)
				}
			}
			// Also verify AppendZeros against Lean for each boundary/power-of-two n.
			if appendZerosFn != nil {
				for _, seedCRC := range []uint32{0, 0xffffffff, 0x12345678} {
					leanAZ := callLeanCRC(t, client, "append_zeros", crcAppendZerosReq{CRC: seedCRC, N: n})
					goAZ := appendZerosFn(seedCRC, int(n))
					if goAZ != leanAZ {
						return fmt.Errorf("append_zeros mismatch crc=%#x n=%d: lean=%#x got=%#x", seedCRC, n, leanAZ, goAZ)
					}
				}
			}
		}
		return nil
	}

	// Zero-Lean fallback: verify algebraic squaring consistency Z^(2^(k+1)) == Z^(2^k) ∘ Z^(2^k)
	// across all k=0..maxPow-1 and all 32 basis vectors.
	for k := 0; k < maxPow; k++ {
		n := 1 << k
		n2 := 1 << (k + 1)
		for b := 0; b < 32; b++ {
			v1 := shiftFn(uint32(1)<<b, n)
			v2 := shiftFn(v1, n)
			direct := shiftFn(uint32(1)<<b, n2)
			if v2 != direct {
				return fmt.Errorf("squaring recurrence mismatch k=%d bit=%d: composed=%#x direct=%#x", k, b, v2, direct)
			}
		}
	}
	return nil
}

func TestCRCLeanDifferential(t *testing.T) {
	client := proofs.OpenOracle(t)

	t.Run("GoldenVectors", func(t *testing.T) {
		seed := buildCRCSeedVectors(t)
		vecs := proofs.CheckOrUpdateVectors(t, client, "crc", seed)
		if len(vecs) == 0 {
			t.Fatal("expected non-empty golden vectors")
		}
		for _, v := range vecs {
			verifyGoldenVectorAgainstGo(t, v)
		}
	})

	t.Run("GF2Linearity", func(t *testing.T) {
		maxPow := bits.UintSize - 2 // 62 on 64-bit, 30 on 32-bit
		lengths := []int{0, 1, 2, 3, 4, 7, 8, 15, 16, page.PageSize - 8, page.PageSize}
		for k := 0; k <= maxPow; k++ {
			lengths = append(lengths, 1<<k)
		}
		lengths = append(lengths, math.MaxInt)

		rng := rand.New(rand.NewPCG(0x46563420, 0x43524333))
		pairs := [][2]uint32{
			{0, 0},
			{0, 1},
			{0xffffffff, 0xffffffff},
			{0xaaaaaaaa, 0x55555555},
			{0x01234567, 0x89abcdef},
		}
		for i := 0; i < 16; i++ {
			pairs = append(pairs, [2]uint32{rng.Uint32(), rng.Uint32()})
		}

		for _, n := range lengths {
			if got := crc.Combine(0, 0, n); got != 0 {
				t.Fatalf("Combine(0, 0, %d) = %#x, want 0", n, got)
			}
			for _, p := range pairs {
				x, y := p[0], p[1]
				lhs := crc.Combine(x^y, 0, n)
				rhs := crc.Combine(x, 0, n) ^ crc.Combine(y, 0, n)
				if lhs != rhs {
					t.Fatalf("GF(2) additivity failed for n=%d x=%#x y=%#x: %#x != %#x", n, x, y, lhs, rhs)
				}
				if n > 0 {
					z := x ^ 0x5a5a5a5a
					if got, want := crc.Combine(x, z, n), crc.Combine(x, 0, n)^z; got != want {
						t.Fatalf("Combine(x, z, %d) mismatch: %#x != %#x", n, got, want)
					}
				}
			}
		}
	})

	t.Run("ExhaustiveBasis2Pow62", func(t *testing.T) {
		prodShift := func(sum uint32, n int) uint32 {
			return crc.Combine(sum, 0, n)
		}
		if err := verifyCRCZeroShiftBasis(t, client, prodShift, crc.AppendZeros); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("Page4096BasisCancellation", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(0x70616765, 0x34303936))
		basePage := make([]byte, page.PageSize)
		for i := range basePage {
			basePage[i] = byte(rng.Uint32())
		}
		basePage[8], basePage[9], basePage[10], basePage[11] = 0, 0, 0, 0
		expectedStd := crc32.ChecksumIEEE(basePage)
		expectedCRC := crc.Checksum(basePage)
		if expectedStd != expectedCRC {
			t.Fatalf("base page checksum mismatch: stdlib=%#x crc=%#x", expectedStd, expectedCRC)
		}

		var leanBasis4088 [32]uint32
		if client != nil {
			leanBasis4088 = callLeanShiftBasis(t, client, page.PageSize-8)
		}

		// Valid checksum verifies cleanly via VerifyChecksumNonMutating
		validPage := append([]byte(nil), basePage...)
		binary.LittleEndian.PutUint32(validPage[8:12], expectedStd)
		if !page.VerifyChecksumNonMutating(validPage) {
			t.Fatal("VerifyChecksumNonMutating returned false for valid 4096B page")
		}

		for b := 0; b < 32; b++ {
			stored := uint32(1) << b
			buf := append([]byte(nil), basePage...)
			binary.LittleEndian.PutUint32(buf[8:12], stored)

			gotPage := page.CalculateChecksum(buf)
			gotCombine := crc.Checksum(buf) ^ crc.Combine(stored, 0, page.PageSize-8)
			if gotPage != expectedStd || gotCombine != expectedStd {
				t.Fatalf("4096B basis bit %d mismatch: stdlib=%#x page=%#x combine=%#x", b, expectedStd, gotPage, gotCombine)
			}
			if client != nil {
				gotLeanCancel := crc.Checksum(buf) ^ leanBasis4088[b]
				if gotLeanCancel != expectedStd {
					t.Fatalf("4096B basis bit %d lean cancel mismatch: stdlib=%#x leanCancel=%#x", b, expectedStd, gotLeanCancel)
				}
			}

			// Perturbing valid checksum by 1<<b must fail VerifyChecksumNonMutating
			badPage := append([]byte(nil), validPage...)
			binary.LittleEndian.PutUint32(badPage[8:12], expectedStd^stored)
			if page.VerifyChecksumNonMutating(badPage) {
				t.Fatalf("VerifyChecksumNonMutating accepted corrupted checksum (bit %d flipped)", b)
			}
		}
	})

	t.Run("BoundaryAndRandomized4Way", func(t *testing.T) {
		// Edge cases: empty slices & n <= 0
		if got := crc.Checksum(nil); got != crc32.ChecksumIEEE(nil) {
			t.Fatalf("Checksum(nil) = %#x, want %#x", got, crc32.ChecksumIEEE(nil))
		}
		for _, neg := range []int{0, -1, -4096, math.MinInt} {
			if got := crc.Combine(0x13579bdf, 0x2468ace0, neg); got != 0x13579bdf {
				t.Fatalf("Combine(x, y, %d) = %#x, want %#x", neg, got, uint32(0x13579bdf))
			}
			if got := crc.AppendZeros(0x13579bdf, neg); got != 0x13579bdf {
				t.Fatalf("AppendZeros(x, %d) = %#x, want %#x", neg, got, uint32(0x13579bdf))
			}
		}
		// Zero-length combine with non-zero crc2 must return crc1 unchanged in both Go and Lean.
		for _, pair := range [][2]uint32{{1, 2}, {0x13579bdf, 0x2468ace0}, {0, 0xffffffff}} {
			gotGo := crc.Combine(pair[0], pair[1], 0)
			if gotGo != pair[0] {
				t.Fatalf("Combine(%#x, %#x, 0) = %#x, want %#x", pair[0], pair[1], gotGo, pair[0])
			}
			if client != nil {
				gotLean := callLeanCRC(t, client, "combine", crcCombineReq{CRC1: pair[0], CRC2: pair[1], Len2: 0})
				if gotLean != pair[0] {
					t.Fatalf("lean combine(%#x, %#x, 0) = %#x, want %#x", pair[0], pair[1], gotLean, pair[0])
				}
			}
		}

		// Page-header 16-byte boundary checks (lengths 12, 15, and 16).
		hdrBoundary := make([]byte, page.PageHeaderSize)
		binary.LittleEndian.PutUint64(hdrBoundary[0:8], 99)
		binary.LittleEndian.PutUint32(hdrBoundary[8:12], 0xdeadbeef)
		binary.LittleEndian.PutUint16(hdrBoundary[12:14], 0x0002)
		binary.LittleEndian.PutUint16(hdrBoundary[14:16], 0x0005)
		for _, n := range []int{12, 15, 16} {
			buf := hdrBoundary[:n]
			gotPage := page.CalculateChecksum(buf)
			if n < page.PageHeaderSize {
				if gotPage != 0 {
					t.Fatalf("CalculateChecksum(len=%d) = %#x, want 0", n, gotPage)
				}
				if client != nil {
					gotLean := callLeanCRC(t, client, "page_checksum", crcDataReq{DataHex: hex.EncodeToString(buf)})
					if gotLean != 0 {
						t.Fatalf("lean page_checksum(len=%d) = %#x, want 0", n, gotLean)
					}
				}
				// page_zero_gap must panic in Go and return an error in Lean for prefix len < 16.
				panicked := false
				func() {
					defer func() {
						if r := recover(); r != nil {
							panicked = true
						}
					}()
					_ = page.CalculateChecksumWithZeroGap(buf, 0, nil)
				}()
				if !panicked {
					t.Fatalf("CalculateChecksumWithZeroGap(len=%d) did not panic, want panic", n)
				}
				if client != nil {
					if _, err := client.Call("crc", "page_zero_gap", crcPageZeroGapReq{
						PrefixHex: hex.EncodeToString(buf),
						Gap:       0,
						SuffixHex: "",
					}); err == nil {
						t.Fatalf("lean page_zero_gap(len=%d) succeeded, want error for prefix length < 16", n)
					}
				}
			} else {
				want := crc32.ChecksumIEEE(reconstructZeroedPage(buf, 0, nil))
				if gotPage != want {
					t.Fatalf("CalculateChecksum(len=%d) = %#x, want %#x", n, gotPage, want)
				}
				gotGap := page.CalculateChecksumWithZeroGap(buf, 0, nil)
				if gotGap != want {
					t.Fatalf("CalculateChecksumWithZeroGap(len=%d) = %#x, want %#x", n, gotGap, want)
				}
				if client != nil {
					gotLeanPC := callLeanCRC(t, client, "page_checksum", crcDataReq{DataHex: hex.EncodeToString(buf)})
					if gotLeanPC != want {
						t.Fatalf("lean page_checksum(len=%d) = %#x, want %#x", n, gotLeanPC, want)
					}
					gotLeanGap := callLeanCRC(t, client, "page_zero_gap", crcPageZeroGapReq{
						PrefixHex: hex.EncodeToString(buf),
						Gap:       0,
						SuffixHex: "",
					})
					if gotLeanGap != want {
						t.Fatalf("lean page_zero_gap(len=%d) = %#x, want %#x", n, gotLeanGap, want)
					}
				}
			}
		}

		// Explicit page_zero_gap boundary matrix: len(prefix)=16, non-zero [8:12],
		// isFullPage true/false (<4096, ==4096, >4096), gapLen in {0, 1, 64, 4080, 1<<20}.
		type gapCase struct {
			name      string
			prefixLen int
			gapLen    int
			suffixLen int
			stored    uint32
		}
		cases := []gapCase{
			{name: "min_hdr_gap0_lt4096", prefixLen: page.PageHeaderSize, gapLen: 0, suffixLen: 0, stored: 0xdeadbeef},
			{name: "min_hdr_gap1_lt4096", prefixLen: page.PageHeaderSize, gapLen: 1, suffixLen: 7, stored: 0x01020304},
			{name: "min_hdr_gap64_lt4096", prefixLen: page.PageHeaderSize, gapLen: 64, suffixLen: 32, stored: 0xffffffff},
			{name: "min_hdr_gap4080_eq4096_full", prefixLen: page.PageHeaderSize, gapLen: 4080, suffixLen: 0, stored: 0xa5a5a5a5},
			{name: "mid_hdr_gap64_eq4096_full", prefixLen: 1024, gapLen: 64, suffixLen: 3008, stored: 0x55aa33cc},
			{name: "min_hdr_gap4080_gt4096", prefixLen: page.PageHeaderSize, gapLen: 4080, suffixLen: 16, stored: 0x80000001},
			{name: "min_hdr_gap1MiB_gt4096", prefixLen: page.PageHeaderSize, gapLen: 1 << 20, suffixLen: 24, stored: 0xfeedface},
		}

		rng := rand.New(rand.NewPCG(0x67617034, 0x77617921))
		for _, tc := range cases {
			pfx := make([]byte, tc.prefixLen)
			for i := range pfx {
				pfx[i] = byte(rng.Uint32())
			}
			binary.LittleEndian.PutUint32(pfx[8:12], tc.stored)
			sfx := make([]byte, tc.suffixLen)
			for i := range sfx {
				sfx[i] = byte(rng.Uint32())
			}

			zeroed := reconstructZeroedPage(pfx, tc.gapLen, sfx)
			gotStd := crc32.ChecksumIEEE(zeroed)
			gotCRC := crc.Checksum(zeroed)
			gotPage := page.CalculateChecksumWithZeroGap(pfx, tc.gapLen, sfx)
			if gotStd != gotCRC || gotStd != gotPage {
				t.Fatalf("%s: Go 3-way mismatch stdlib=%#x crc=%#x page=%#x", tc.name, gotStd, gotCRC, gotPage)
			}

			// Also verify non-mutating page checksum on the physically reconstructed page with stored header restored
			physWithHdr := append([]byte(nil), zeroed...)
			binary.LittleEndian.PutUint32(physWithHdr[8:12], tc.stored)
			if gotCalc := page.CalculateChecksum(physWithHdr); gotCalc != gotStd {
				t.Fatalf("%s: CalculateChecksum mismatch got=%#x want=%#x", tc.name, gotCalc, gotStd)
			}
			binary.LittleEndian.PutUint32(physWithHdr[8:12], gotStd)
			if !page.VerifyChecksumNonMutating(physWithHdr) {
				t.Fatalf("%s: VerifyChecksumNonMutating failed on reconstructed page", tc.name)
			}

			if client != nil {
				gotLean := callLeanCRC(t, client, "page_zero_gap", crcPageZeroGapReq{
					PrefixHex: hex.EncodeToString(pfx),
					Gap:       uint64(tc.gapLen),
					SuffixHex: hex.EncodeToString(sfx),
				})
				if gotLean != gotStd {
					t.Fatalf("%s: 4-way Lean mismatch lean=%#x stdlib=%#x", tc.name, gotLean, gotStd)
				}
			}
		}

		// Randomized 4-way differential matrix (combine, update, append_zeros, page_checksum, page_zero_gap)
		for i := 0; i < 32; i++ {
			aLen := rng.IntN(96)
			bLen := rng.IntN(96)
			a := make([]byte, aLen)
			b := make([]byte, bLen)
			for j := range a {
				a[j] = byte(rng.Uint32())
			}
			for j := range b {
				b[j] = byte(rng.Uint32())
			}

			ab := append(append([]byte(nil), a...), b...)
			stdAB := crc32.ChecksumIEEE(ab)
			crcA := crc.Checksum(a)
			crcB := crc.Checksum(b)
			combAB := crc.Combine(crcA, crcB, len(b))
			updAB := crc.Update(crcA, b)
			if combAB != stdAB || updAB != stdAB {
				t.Fatalf("rand[%d]: combine/update mismatch std=%#x comb=%#x upd=%#x", i, stdAB, combAB, updAB)
			}

			if client != nil {
				leanIEEE := callLeanCRC(t, client, "ieee", crcDataReq{DataHex: hex.EncodeToString(ab)})
				leanComb := callLeanCRC(t, client, "combine", crcCombineReq{CRC1: crcA, CRC2: crcB, Len2: uint64(len(b))})
				leanUpd := callLeanCRC(t, client, "update", crcUpdateReq{CRC: crcA, DataHex: hex.EncodeToString(b)})
				if leanIEEE != stdAB || leanComb != stdAB || leanUpd != stdAB {
					t.Fatalf("rand[%d]: lean mismatch std=%#x ieee=%#x comb=%#x upd=%#x", i, stdAB, leanIEEE, leanComb, leanUpd)
				}
			}

			// Random page_zero_gap (mix of full 4096B and arbitrary lengths)
			pfxLen := page.PageHeaderSize + rng.IntN(64)
			var gapLen, sfxLen int
			if i%2 == 0 {
				sfxLen = rng.IntN(64)
				gapLen = page.PageSize - pfxLen - sfxLen
			} else {
				gapLen = rng.IntN(256)
				sfxLen = rng.IntN(64)
			}
			pfx := make([]byte, pfxLen)
			sfx := make([]byte, sfxLen)
			for j := range pfx {
				pfx[j] = byte(rng.Uint32())
			}
			for j := range sfx {
				sfx[j] = byte(rng.Uint32())
			}
			zeroed := reconstructZeroedPage(pfx, gapLen, sfx)
			stdGap := crc32.ChecksumIEEE(zeroed)
			pageGap := page.CalculateChecksumWithZeroGap(pfx, gapLen, sfx)
			if pageGap != stdGap {
				t.Fatalf("rand[%d]: page_zero_gap mismatch std=%#x page=%#x", i, stdGap, pageGap)
			}
			if client != nil {
				leanGap := callLeanCRC(t, client, "page_zero_gap", crcPageZeroGapReq{
					PrefixHex: hex.EncodeToString(pfx),
					Gap:       uint64(gapLen),
					SuffixHex: hex.EncodeToString(sfx),
				})
				if leanGap != stdGap {
					t.Fatalf("rand[%d]: lean page_zero_gap mismatch std=%#x lean=%#x", i, stdGap, leanGap)
				}
			}
		}
	})
}

// Mutation negative control (a): omitting 0xFFFFFFFF pre/post XOR in AppendZeros
// must be caught and killed by our differential invariant check.
func TestCRCMutationKillsOmittedAppendZerosMask(t *testing.T) {
	client := proofs.OpenOracle(t)

	mutatedAppendZeros := func(sum uint32, n int) uint32 {
		if n <= 0 {
			return sum
		}
		// Buggy mutant: omits pre-XOR and post-XOR with 0xFFFFFFFF.
		return crc.Combine(sum, 0, n)
	}

	const seedCRC uint32 = 0x12345678
	const n = 64

	expected := crc32.Update(seedCRC, crc32.IEEETable, make([]byte, n))
	if client != nil {
		leanExpected := callLeanCRC(t, client, "append_zeros", crcAppendZerosReq{CRC: seedCRC, N: n})
		if leanExpected != expected {
			t.Fatalf("oracle/stdlib disagreement: lean=%#x stdlib=%#x", leanExpected, expected)
		}
	}

	gotMutant := mutatedAppendZeros(seedCRC, n)
	if gotMutant == expected {
		t.Fatalf("mutation survived: omitted 0xFFFFFFFF mask in AppendZeros unexpectedly matched %#x", expected)
	}
}

// Mutation negative control (b): shifting by PageSize-12 instead of PageSize-8
// when cancelling bytes [8:12] must be caught and killed.
func TestCRCMutationKillsWrongPageCancelShift(t *testing.T) {
	client := proofs.OpenOracle(t)

	buf := make([]byte, page.PageSize)
	for i := range buf {
		buf[i] = byte((i*17 + 5) & 0xff)
	}
	const stored uint32 = 0xdeadbeef
	binary.LittleEndian.PutUint32(buf[8:12], stored)

	expected := crc32.ChecksumIEEE(reconstructZeroedPage(buf, 0, nil))
	if client != nil {
		// Confirm via Lean shift_basis(PageSize-8)
		basis := callLeanShiftBasis(t, client, page.PageSize-8)
		var cancel uint32
		for b := 0; b < 32; b++ {
			if (stored>>b)&1 != 0 {
				cancel ^= basis[b]
			}
		}
		if gotLean := crc.Checksum(buf) ^ cancel; gotLean != expected {
			t.Fatalf("oracle/stdlib disagreement: lean=%#x stdlib=%#x", gotLean, expected)
		}
	}

	// Buggy mutant: shifts by PageSize-12 instead of PageSize-8.
	gotMutant := crc.Checksum(buf) ^ crc.Combine(stored, 0, page.PageSize-12)
	if gotMutant == expected {
		t.Fatalf("mutation survived: PageSize-12 cancel shift unexpectedly matched %#x", expected)
	}
}

// Mutation negative control (c): flipping 1 bit in a GF(2) basis shift must be
// caught and killed by the shared exhaustive basis verification helper.
func TestCRCMutationKillsFlippedBasisBit(t *testing.T) {
	client := proofs.OpenOracle(t)

	const targetBit = 7
	const targetLen = 1 << 10

	mutatedShift := func(sum uint32, n int) uint32 {
		got := crc.Combine(sum, 0, n)
		if sum == uint32(1)<<targetBit && n == targetLen {
			return got ^ 1
		}
		return got
	}

	err := verifyCRCZeroShiftBasis(t, client, mutatedShift, crc.AppendZeros)
	if err == nil {
		t.Fatalf("mutation survived: flipped LSB for basis bit %d at n=%d was not caught by verifyCRCZeroShiftBasis", targetBit, targetLen)
	}
}
