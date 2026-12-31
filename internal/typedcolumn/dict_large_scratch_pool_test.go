package typedcolumn

import (
	"bytes"
	"fmt"
	"runtime/debug"
	"sync"
	"testing"
)

func buildTestIndexedDictSection(t testing.TB, cols []struct {
	name       string
	entryCount int
	flags      uint16
	codec      Compression
	rawBlock   []byte
}) []byte {
	t.Helper()

	type prepared struct {
		name          string
		entryCount    int
		flags         uint16
		codec         Compression
		payload       []byte
		rawLen        int
		compressedLen int
	}
	prepped := make([]prepared, len(cols))
	for i, c := range cols {
		var payload []byte
		switch c.codec {
		case CompressionNone:
			payload = c.rawBlock
		case CompressionZSTD:
			enc, err := getAutoCodecZstdEncoder(false)
			if err != nil {
				t.Fatalf("getAutoCodecZstdEncoder: %v", err)
			}
			payload = enc.EncodeAll(c.rawBlock, nil)
			putAutoCodecZstdEncoder(false, enc)
		case CompressionMinLZ:
			sel, err := compressPayload(c.rawBlock, EncodingDictionaryDense, CompressionMinLZ)
			if err != nil {
				t.Fatalf("compressPayload(MinLZ): %v", err)
			}
			if sel.Actual != CompressionMinLZ {
				t.Fatalf("expected MinLZ compression, got %s", sel.Actual)
			}
			payload = sel.Payload
		default:
			t.Fatalf("unsupported codec %s", c.codec)
		}
		prepped[i] = prepared{
			name:          c.name,
			entryCount:    c.entryCount,
			flags:         c.flags,
			codec:         c.codec,
			payload:       payload,
			rawLen:        len(c.rawBlock),
			compressedLen: len(payload),
		}
	}

	// Calculate header + table byte length so offsets are exact.
	// Header: magic(4) + version(2) + reserved(2) + count(4) = 12 bytes.
	headerLen := 12
	for _, p := range prepped {
		// str(name): 4+len(name), u32 entryCount(4), u16 flags(2), u16 codec(2), u64 offset(8), u64 compLen(8), u64 rawLen(8)
		headerLen += 4 + len(p.name) + 4 + 2 + 2 + 8 + 8 + 8
	}

	var enc columnPartImageEncoder
	enc.u32(dictionaryDenseMagic)
	enc.u16(dictionaryIndexedVersion)
	enc.u16(0) // reserved
	enc.u32(uint32(len(prepped)))

	off := headerLen
	for _, p := range prepped {
		enc.str(p.name)
		enc.u32(uint32(p.entryCount))
		enc.u16(p.flags)
		enc.u16(uint16(p.codec))
		enc.u64(uint64(off))
		enc.u64(uint64(p.compressedLen))
		enc.u64(uint64(p.rawLen))
		off += p.compressedLen
	}
	if len(enc.buf) != headerLen {
		t.Fatalf("headerLen=%d actual=%d", headerLen, len(enc.buf))
	}
	for _, p := range prepped {
		enc.buf = append(enc.buf, p.payload...)
	}
	return enc.bytes()
}

func decodeTestIndexedDictSection(section []byte, modes map[string]DictionaryDecodeMode) (DecodedDictionaries, error) {
	dec := columnPartImageDecoder{data: section}
	magic, err := dec.u32()
	if err != nil {
		return DecodedDictionaries{}, err
	}
	if magic != dictionaryDenseMagic {
		return DecodedDictionaries{}, fmt.Errorf("bad magic 0x%x", magic)
	}
	ver, err := dec.u16()
	if err != nil {
		return DecodedDictionaries{}, err
	}
	if ver != dictionaryIndexedVersion {
		return DecodedDictionaries{}, fmt.Errorf("bad version %d", ver)
	}
	if _, err := dec.u16(); err != nil {
		return DecodedDictionaries{}, err
	}
	count, err := dec.u32()
	if err != nil {
		return DecodedDictionaries{}, err
	}
	return decodeIndexedDictionarySectionForModes(section, &dec, count, modes, nil)
}

func makeDenseDictBlock(vals []string) []byte {
	size := 0
	for _, v := range vals {
		size += 4 + len(v)
	}
	enc := columnPartImageEncoder{buf: make([]byte, 0, size)}
	for _, v := range vals {
		enc.str(v)
	}
	return enc.bytes()
}

func makeLargeSortedStrings(prefix string, targetRawBytes int) ([]string, uint64) {
	const suffixTemplate = "/2026/clickbench/article-details/item-%07d?utm_source=organic&utm_campaign=summer&page=42"
	out := make([]string, 0, targetRawBytes/100)
	var total uint64
	for i := 0; int(total) < targetRawBytes; i++ {
		s := fmt.Sprintf("%s"+suffixTemplate, prefix, i)
		out = append(out, s)
		total += uint64(len(s))
	}
	return out, total
}

func TestDictBlockLargeScratchPool_TieredRoutingAndCaps(t *testing.T) {
	// Disable GC for the duration of this pool routing test so GC cannot clear
	// sync.Pool mid-check. Under -race, sync.Pool.Put randomly drops ~25% of
	// entries, so positive hit checks retry up to 32 times (miss prob < 1e-19).
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	// Drain both pools best-effort before testing tier routing.
	for dictBlockScratchPool.Get() != nil {
	}
	for dictBlockLargeScratchPool.Get() != nil {
	}

	// 1. Small buffer (<= 8 MiB) routes to dictBlockScratchPool and never large pool.
	gotSmallHit := false
	for i := 0; i < 32; i++ {
		smallBuf := make([]byte, 0, 1<<20)
		smallHolder := new([]byte)
		putDictBlockScratch(smallHolder, smallBuf)
		if _, bLarge := getDictBlockScratchFor(12 << 20); cap(bLarge) != 0 && cap(bLarge) <= zstdDecoderRingMaxMemory {
			t.Fatalf("large pool unexpectedly returned small buffer cap=%d", cap(bLarge))
		}
		if _, bSmall := getDictBlockScratchFor(1 << 20); cap(bSmall) >= 1<<20 && cap(bSmall) <= zstdDecoderRingMaxMemory {
			gotSmallHit = true
			break
		}
	}
	if !gotSmallHit {
		t.Fatalf("small pool never returned 1 MiB buffer")
	}

	// 2. Large buffer in (8 MiB, 64 MiB + 64 KiB] routes to dictBlockLargeScratchPool
	// and never leaks into dictBlockScratchPool.
	gotLargeHit := false
	for i := 0; i < 32; i++ {
		largeBuf := make([]byte, 0, 12<<20)
		largeHolder := new([]byte)
		putDictBlockScratch(largeHolder, largeBuf)
		if _, bSmall := getDictBlockScratchFor(1 << 20); cap(bSmall) > zstdDecoderRingMaxMemory {
			t.Fatalf("small request unexpectedly pulled large buffer cap=%d", cap(bSmall))
		}
		if _, bLarge := getDictBlockScratchFor(12 << 20); cap(bLarge) == 12<<20 {
			gotLargeHit = true
			break
		}
	}
	if !gotLargeHit {
		t.Fatalf("large pool never returned 12 MiB buffer")
	}

	// 3. Exact 64 MiB + 8 KiB (typical ZSTD rounded cap for 64 MiB rawLen) is accepted.
	edgeCap := DefaultAutoCodecMaxDecodeBytes + 8<<10
	gotEdgeHit := false
	for i := 0; i < 32; i++ {
		edgeBuf := make([]byte, 0, edgeCap)
		edgeHolder := new([]byte)
		putDictBlockScratch(edgeHolder, edgeBuf)
		if _, gotEdge := getDictBlockScratchFor(DefaultAutoCodecMaxDecodeBytes); cap(gotEdge) == edgeCap {
			gotEdgeHit = true
			break
		}
	}
	if !gotEdgeHit {
		t.Fatalf("expected 64 MiB+8KiB buffer to be pooled")
	}

	// 4. Oversized buffer (> dictBlockLargeScratchMaxCap) is always rejected.
	for dictBlockLargeScratchPool.Get() != nil {
	}
	overBuf := make([]byte, 0, dictBlockLargeScratchMaxCap+8<<10)
	overHolder := new([]byte)
	putDictBlockScratch(overHolder, overBuf)
	_, gotOver := getDictBlockScratchFor(DefaultAutoCodecMaxDecodeBytes)
	if cap(gotOver) > dictBlockLargeScratchMaxCap {
		t.Fatalf("oversized buffer cap=%d must never be pooled", cap(gotOver))
	}

	// 5. Direct deterministic scratch reuse + no capacity clipping in
	// decompressDictionaryColumnBlockInto for >8 MiB followed by small ZSTD blocks.
	largeRaw := bytes.Repeat([]byte("https://cdn.example.org/assets/2026/bundle-hash-0123456789abcdef\n"), (9<<20)/65+1)[:9<<20]
	smallRaw := bytes.Repeat([]byte("small-dict-entry\n"), (64<<10)/17+1)[:64<<10]
	zEnc, err := getAutoCodecZstdEncoder(false)
	if err != nil {
		t.Fatalf("getAutoCodecZstdEncoder: %v", err)
	}
	largeZSTD := zEnc.EncodeAll(largeRaw, nil)
	smallZSTD := zEnc.EncodeAll(smallRaw, nil)
	putAutoCodecZstdEncoder(false, zEnc)

	out1, next1, err := decompressDictionaryColumnBlockInto("big", largeZSTD, CompressionZSTD, len(largeRaw), nil)
	if err != nil {
		t.Fatalf("decompress large #1: %v", err)
	}
	if !bytes.Equal(out1, largeRaw) {
		t.Fatalf("decompress large #1 content mismatch")
	}
	if cap(next1) < len(largeRaw)+zstdDecodeFastSlack || cap(next1) > dictBlockLargeScratchMaxCap {
		t.Fatalf("unexpected next1 cap=%d for rawLen=%d", cap(next1), len(largeRaw))
	}
	out2, next2, err := decompressDictionaryColumnBlockInto("big", largeZSTD, CompressionZSTD, len(largeRaw), next1)
	if err != nil {
		t.Fatalf("decompress large #2: %v", err)
	}
	if &out2[0] != &out1[0] {
		t.Fatalf("expected second >8 MiB ZSTD decode to reuse scratch backing array")
	}
	if cap(next2) != cap(next1) {
		t.Fatalf("next2 cap=%d != next1 cap=%d", cap(next2), cap(next1))
	}
	// Following with a small 64 KiB ZSTD block must NOT clip scratch capacity down!
	outSmall, next3, err := decompressDictionaryColumnBlockInto("small", smallZSTD, CompressionZSTD, len(smallRaw), next2)
	if err != nil {
		t.Fatalf("decompress small: %v", err)
	}
	if !bytes.Equal(outSmall, smallRaw) {
		t.Fatalf("decompress small content mismatch")
	}
	if cap(next3) != cap(next1) {
		t.Fatalf("small ZSTD dict decode clipped scratch cap from %d to %d", cap(next1), cap(next3))
	}
}

func TestDecodeIndexedDictionarySectionForModes_LargeScratchReuseAndNoAliasing(t *testing.T) {
	// Build two distinct >8 MiB (~9.5 MiB uncompressed) dictionaries so ZSTD
	// decode exercises dictBlockLargeScratchPool (> zstdDecoderRingMaxMemory).
	valsA, totalA := makeLargeSortedStrings("https://alpha.example.org/p", 9500<<10)
	valsB, totalB := makeLargeSortedStrings("https://omega.example.net/q", 9600<<10)

	frontA, ok := encodeFrontCodedDictionaryBlock(nil, valsA, totalA, 0)
	if !ok {
		t.Fatalf("encodeFrontCodedDictionaryBlock(A) failed")
	}
	frontB, ok := encodeFrontCodedDictionaryBlock(nil, valsB, totalB, 0)
	if !ok {
		t.Fatalf("encodeFrontCodedDictionaryBlock(B) failed")
	}
	// Front-coded blocks compress strings well, so make sure rawLen > 8 MiB
	// by verifying or using dense blocks when front-coded rawLen <= 8 MiB.
	// Build a second high-entropy front-coded block guaranteed > 8 MiB rawLen.
	if len(frontA) <= zstdDecoderRingMaxMemory {
		// Pad unique tails so raw front-coded block itself exceeds 8 MiB.
		valsA, totalA = makeLargeSortedStrings("https://alpha.example.org/p", 20<<20)
		frontA, ok = encodeFrontCodedDictionaryBlock(nil, valsA, totalA, 0)
		if !ok {
			t.Fatalf("encodeFrontCodedDictionaryBlock(A large) failed")
		}
	}
	if len(frontB) <= zstdDecoderRingMaxMemory {
		valsB, totalB = makeLargeSortedStrings("https://omega.example.net/q", 20<<20)
		frontB, ok = encodeFrontCodedDictionaryBlock(nil, valsB, totalB, 0)
		if !ok {
			t.Fatalf("encodeFrontCodedDictionaryBlock(B large) failed")
		}
	}
	// Ensure front-coded raw blocks are strictly > 8 MiB if possible; if prefix
	// compression shrank them below 8 MiB, also explicitly test dense > 8 MiB below.
	t.Logf("frontA rawLen=%d frontB rawLen=%d", len(frontA), len(frontB))

	denseValsA, _ := makeLargeSortedStrings("https://dense-a.example.org/x", 9<<20)
	denseValsB, _ := makeLargeSortedStrings("https://dense-b.example.net/y", 9<<20)
	denseRawA := makeDenseDictBlock(denseValsA)
	denseRawB := makeDenseDictBlock(denseValsB)
	if len(denseRawA) <= zstdDecoderRingMaxMemory || len(denseRawB) <= zstdDecoderRingMaxMemory {
		t.Fatalf("expected denseRaw > 8 MiB, got A=%d B=%d", len(denseRawA), len(denseRawB))
	}

	// Build a >8 MiB front-coded block with low prefix overlap so its rawLen > 8 MiB.
	fcLargeValsA := make([]string, 0, 140000)
	fcLargeValsB := make([]string, 0, 140000)
	var fcTotalA, fcTotalB uint64
	for i := 0; i < 140000; i++ {
		// Unique 64-byte suffix after a short varied prefix forces rawLen > 8 MiB.
		sa := fmt.Sprintf("a%06d-%064x", i, uint64(i)*0x9e3779b97f4a7c15)
		sb := fmt.Sprintf("b%06d-%064x", i, uint64(i)*0xbf58476d1ce4e5b9)
		fcLargeValsA = append(fcLargeValsA, sa)
		fcLargeValsB = append(fcLargeValsB, sb)
		fcTotalA += uint64(len(sa))
		fcTotalB += uint64(len(sb))
	}
	fcLargeRawA, ok := encodeFrontCodedDictionaryBlock(nil, fcLargeValsA, fcTotalA, 0)
	if !ok || len(fcLargeRawA) <= zstdDecoderRingMaxMemory {
		t.Fatalf("expected fcLargeRawA > 8 MiB, ok=%v len=%d", ok, len(fcLargeRawA))
	}
	fcLargeRawB, ok := encodeFrontCodedDictionaryBlock(nil, fcLargeValsB, fcTotalB, 0)
	if !ok || len(fcLargeRawB) <= zstdDecoderRingMaxMemory {
		t.Fatalf("expected fcLargeRawB > 8 MiB, ok=%v len=%d", ok, len(fcLargeRawB))
	}

	smallVals := []string{"alpha", "beta", "gamma", "delta", "epsilon"}
	smallDenseRaw := makeDenseDictBlock(smallVals)

	// Section 1: >8 MiB front-coded + small dense in the same section.
	secMixedA := buildTestIndexedDictSection(t, []struct {
		name       string
		entryCount int
		flags      uint16
		codec      Compression
		rawBlock   []byte
	}{
		{name: "small_tag", entryCount: len(smallVals), flags: dictionaryIndexedFlagDense, codec: CompressionZSTD, rawBlock: smallDenseRaw},
		{name: "big_url", entryCount: len(fcLargeValsA), flags: dictionaryIndexedFlagFrontCoded, codec: CompressionZSTD, rawBlock: fcLargeRawA},
	})
	secMixedB := buildTestIndexedDictSection(t, []struct {
		name       string
		entryCount int
		flags      uint16
		codec      Compression
		rawBlock   []byte
	}{
		{name: "small_tag", entryCount: len(smallVals), flags: dictionaryIndexedFlagDense, codec: CompressionZSTD, rawBlock: smallDenseRaw},
		{name: "big_url", entryCount: len(fcLargeValsB), flags: dictionaryIndexedFlagFrontCoded, codec: CompressionZSTD, rawBlock: fcLargeRawB},
	})

	// Section 2: >8 MiB dense (exercises in-place consumed=true ownership transfer!).
	secDenseA := buildTestIndexedDictSection(t, []struct {
		name       string
		entryCount int
		flags      uint16
		codec      Compression
		rawBlock   []byte
	}{
		{name: "dense_url", entryCount: len(denseValsA), flags: dictionaryIndexedFlagDense, codec: CompressionZSTD, rawBlock: denseRawA},
	})
	secDenseB := buildTestIndexedDictSection(t, []struct {
		name       string
		entryCount int
		flags      uint16
		codec      Compression
		rawBlock   []byte
	}{
		{name: "dense_url", entryCount: len(denseValsB), flags: dictionaryIndexedFlagDense, codec: CompressionZSTD, rawBlock: denseRawB},
	})

	modesMixed := map[string]DictionaryDecodeMode{
		"small_tag": {FlatValuesByCode: true, SkipUTF8Validation: true},
		"big_url":   {FlatValuesByCode: true, SkipUTF8Validation: true},
	}
	modesDense := map[string]DictionaryDecodeMode{
		"dense_url": {FlatValuesByCode: true, SkipUTF8Validation: true},
	}

	// Verify mixed decode: small_tag must NOT pin the >8 MiB scratch buffer,
	// and decoding secMixedB after secMixedA must never corrupt secMixedA's output.
	outMixedA, err := decodeTestIndexedDictSection(secMixedA, modesMixed)
	if err != nil {
		t.Fatalf("decode secMixedA: %v", err)
	}
	outMixedB, err := decodeTestIndexedDictSection(secMixedB, modesMixed)
	if err != nil {
		t.Fatalf("decode secMixedB: %v", err)
	}
	smallFlatA := outMixedA.FlatValuesByCode["small_tag"]
	if cap(smallFlatA.Arena) > 64<<10 {
		t.Fatalf("small_tag pinned oversized scratch buffer cap=%d", cap(smallFlatA.Arena))
	}
	assertFlatMatches(t, "mixedA.small_tag", smallFlatA, smallVals)
	assertFlatMatches(t, "mixedA.big_url", outMixedA.FlatValuesByCode["big_url"], fcLargeValsA)
	assertFlatMatches(t, "mixedB.big_url", outMixedB.FlatValuesByCode["big_url"], fcLargeValsB)

	// Verify dense >8 MiB ownership transfer: when secDenseA is decoded with
	// consumed=true, its backing array is owned by FlatDictionary and MUST NOT
	// be returned to dictBlockLargeScratchPool. Decoding secDenseB afterwards
	// must NEVER overwrite secDenseA's strings!
	outDenseA, err := decodeTestIndexedDictSection(secDenseA, modesDense)
	if err != nil {
		t.Fatalf("decode secDenseA: %v", err)
	}
	outDenseB, err := decodeTestIndexedDictSection(secDenseB, modesDense)
	if err != nil {
		t.Fatalf("decode secDenseB: %v", err)
	}
	assertFlatMatches(t, "denseA.dense_url", outDenseA.FlatValuesByCode["dense_url"], denseValsA)
	assertFlatMatches(t, "denseB.dense_url", outDenseB.FlatValuesByCode["dense_url"], denseValsB)

	// Functional check: selecting only big_url exercises skipping small_tag in a
	// multi-column section, so keep it enabled under -race as well.
	modesBigOnly := map[string]DictionaryDecodeMode{
		"big_url": {FlatValuesByCode: true, SkipUTF8Validation: true},
	}
	outBigOnly, err := decodeTestIndexedDictSection(secMixedA, modesBigOnly)
	if err != nil {
		t.Fatalf("decode big_url only: %v", err)
	}
	if outBigOnly.FlatValuesByCode["big_url"].Len() != len(fcLargeValsA) {
		t.Fatalf("big_url only len=%d want %d", outBigOnly.FlatValuesByCode["big_url"].Len(), len(fcLargeValsA))
	}

	// Verify steady-state large scratch reuse on repeated >8 MiB front-coded decodes:
	// after warming dictBlockLargeScratchPool, decoding big_url must NOT allocate
	// the >8 MiB ZSTD decompression buffer again. Skip the byte-rate assertion
	// under -race because Go's race detector intentionally discards ~25% of
	// sync.Pool.Put calls and 10.6 MiB/op outputs trigger frequent GC sweeps.
	if !queryReadyTestRaceEnabled {
		if _, err := decodeTestIndexedDictSection(secMixedA, modesBigOnly); err != nil {
			t.Fatalf("warm big_url: %v", err)
		}
		res := testing.Benchmark(func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				out, derr := decodeTestIndexedDictSection(secMixedA, modesBigOnly)
				if derr != nil {
					b.Fatal(derr)
				}
				if out.FlatValuesByCode["big_url"].Len() != len(fcLargeValsA) {
					b.Fatalf("unexpected len")
				}
			}
		})
		// Output FlatDictionary itself is fcTotalA (~10.0 MiB) + offsets (~0.56 MiB) ≈ 10.6 MiB.
		// Without dictBlockLargeScratchPool, ZSTD decode allocates an EXTRA ~9.5 MiB/op
		// (~20.1 MiB/op total). With pooling, steady-state B/op is ~10.6 MiB/op.
		// Bound at output + 60% of rawLen so unpooled (~100% of rawLen) reliably fails.
		maxExpectedBPerOp := int64(fcTotalA) + int64((len(fcLargeValsA)+1)*4) + int64(len(fcLargeRawA)*3/5) + (1 << 20)
		t.Logf("large front-coded (>8 MiB ZSTD) decode: %d B/op (maxExpected=%d B/op, rawLen=%d)",
			res.AllocedBytesPerOp(), maxExpectedBPerOp, len(fcLargeRawA))
		if res.AllocedBytesPerOp() > maxExpectedBPerOp {
			t.Fatalf("large front-coded ZSTD decode allocated %d B/op > %d B/op (large scratch pool not reused)",
				res.AllocedBytesPerOp(), maxExpectedBPerOp)
		}
	}

	// Parallel -race stress test across 8 goroutines mixing front-coded and dense >8 MiB blocks.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var kept []FlatDictionary
			var wants [][]string
			for iter := 0; iter < 3; iter++ {
				if (id+iter)%2 == 0 {
					out, derr := decodeTestIndexedDictSection(secMixedA, modesMixed)
					if derr != nil {
						errCh <- derr
						return
					}
					kept = append(kept, out.FlatValuesByCode["big_url"])
					wants = append(wants, fcLargeValsA)
				} else {
					out, derr := decodeTestIndexedDictSection(secDenseB, modesDense)
					if derr != nil {
						errCh <- derr
						return
					}
					kept = append(kept, out.FlatValuesByCode["dense_url"])
					wants = append(wants, denseValsB)
				}
			}
			// Verify all retained FlatDictionaries AFTER all decodes complete.
			for k, flat := range kept {
				want := wants[k]
				if flat.Len() != len(want) {
					errCh <- fmt.Errorf("goroutine %d kept[%d] len=%d want %d", id, k, flat.Len(), len(want))
					return
				}
				for _, idx := range []int{0, len(want) / 3, len(want) / 2, len(want) - 1} {
					got := string(flat.Arena[flat.Offsets[idx]:flat.Offsets[idx+1]])
					if got != want[idx] {
						errCh <- fmt.Errorf("goroutine %d kept[%d] idx=%d got=%q want=%q", id, k, idx, got, want[idx])
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for derr := range errCh {
		t.Fatalf("parallel large dict decode: %v", derr)
	}
}

func assertFlatMatches(t *testing.T, label string, flat FlatDictionary, want []string) {
	t.Helper()
	if flat.Len() != len(want) {
		t.Fatalf("%s len=%d want %d", label, flat.Len(), len(want))
	}
	// Check head, tail, and sampled indices thoroughly.
	step := 1
	if len(want) > 4096 {
		step = len(want) / 2048
	}
	for i := 0; i < len(want); i += step {
		got := string(flat.Arena[flat.Offsets[i]:flat.Offsets[i+1]])
		if got != want[i] {
			t.Fatalf("%s idx=%d got=%q want=%q", label, i, got, want[i])
		}
	}
	if len(want) > 0 {
		last := len(want) - 1
		got := string(flat.Arena[flat.Offsets[last]:flat.Offsets[last+1]])
		if got != want[last] {
			t.Fatalf("%s last=%d got=%q want=%q", label, last, got, want[last])
		}
	}
}

func TestGranuleReader_ZSTDAlternatingSizesPreservesScratchCap(t *testing.T) {
	// Verify GranuleReader.decompressPayload neither double-allocates nor shrinks
	// cap(r.raw) when decoding alternating ZSTD granule sizes (64 KiB -> 16 KiB -> 64 KiB).
	makeZSTDGranule := func(rows int, seed int64) EncodedGranule {
		vals := make([]int64, rows)
		for i := range vals {
			vals[i] = seed + int64(i%37)*1000
		}
		g, err := EncodeInt64(nil, vals, Config{Encoding: EncodingRawInt64, Compression: CompressionZSTD})
		if err != nil {
			t.Fatalf("EncodeInt64: %v", err)
		}
		if g.Compression != CompressionZSTD {
			t.Fatalf("expected ZSTD compression, got %s", g.Compression)
		}
		return g
	}

	gLarge := makeZSTDGranule(8192, 1000) // 64 KiB raw
	gSmall := makeZSTDGranule(2048, 2000) // 16 KiB raw

	var reader GranuleReader
	out1, err := reader.decompressPayload(gLarge)
	if err != nil || len(out1) != gLarge.RawBytes {
		t.Fatalf("large decode: len=%d want %d err=%v", len(out1), gLarge.RawBytes, err)
	}
	capAfterLarge := cap(reader.raw)
	if capAfterLarge < gLarge.RawBytes+zstdDecodeFastSlack {
		t.Fatalf("expected cap(reader.raw) >= %d, got %d", gLarge.RawBytes+zstdDecodeFastSlack, capAfterLarge)
	}

	out2, err := reader.decompressPayload(gSmall)
	if err != nil || len(out2) != gSmall.RawBytes {
		t.Fatalf("small decode: len=%d want %d err=%v", len(out2), gSmall.RawBytes, err)
	}
	if cap(reader.raw) != capAfterLarge {
		t.Fatalf("small ZSTD granule shrank reader.raw cap from %d to %d", capAfterLarge, cap(reader.raw))
	}

	if &out2[0] != &out1[0] {
		t.Fatalf("small ZSTD granule did not reuse reader.raw backing array")
	}

	// Subsequent alternating decodes must reuse the exact same backing array
	// with zero raw-buffer reallocation (note: under -race, sync.Pool drops ~25%
	// of zstd.Decoder puts, so pointer identity + bounded B/op << 64 KiB checks
	// raw-buffer reuse deterministically).
	for i := 0; i < 8; i++ {
		oL, derr := reader.decompressPayload(gLarge)
		if derr != nil || len(oL) != gLarge.RawBytes {
			t.Fatalf("iter %d large decode: len=%d err=%v", i, len(oL), derr)
		}
		if &oL[0] != &out1[0] {
			t.Fatalf("iter %d large ZSTD granule reallocated reader.raw", i)
		}
		oS, derr := reader.decompressPayload(gSmall)
		if derr != nil || len(oS) != gSmall.RawBytes {
			t.Fatalf("iter %d small decode: len=%d err=%v", i, len(oS), derr)
		}
		if &oS[0] != &out1[0] {
			t.Fatalf("iter %d small ZSTD granule reallocated reader.raw", i)
		}
		if cap(reader.raw) != capAfterLarge {
			t.Fatalf("iter %d cap(reader.raw)=%d want %d", i, cap(reader.raw), capAfterLarge)
		}
	}
	res := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, derr := reader.decompressPayload(gLarge); derr != nil {
				b.Fatal(derr)
			}
			if _, derr := reader.decompressPayload(gSmall); derr != nil {
				b.Fatal(derr)
			}
		}
	})
	t.Logf("alternating ZSTD granule decode (64KiB+16KiB): %d B/op, %d allocs/op", res.AllocedBytesPerOp(), res.AllocsPerOp())
	if res.AllocedBytesPerOp() >= int64(gLarge.RawBytes) {
		t.Fatalf("alternating ZSTD granule decode allocated %d B/op >= %d (raw buffer reallocated)", res.AllocedBytesPerOp(), gLarge.RawBytes)
	}
}

func TestDictionaryEntriesForColumnInto_OuterZSTDNoAliasing(t *testing.T) {
	vals := []string{
		"alpha-entry-0001", "beta-entry-0002", "gamma-entry-0003", "delta-entry-0004",
		"epsilon-entry-0005", "zeta-entry-0006", "eta-entry-0007", "theta-entry-0008",
		"iota-entry-0009", "kappa-entry-0010", "lambda-entry-0011", "mu-entry-0012",
		"nu-entry-0013", "xi-entry-0014", "omicron-entry-0015", "pi-entry-0016",
	}
	// Make the inner block large enough to trigger ZSTD/MinLZ compression and
	// verify outer ZSTD-wrapped DICT v2 does not alias inner decode scratch.
	longVals := make([]string, 256)
	for i := range longVals {
		longVals[i] = fmt.Sprintf("https://example.org/outer-zstd/item-%04d/%s", i, vals[i%len(vals)])
	}
	rawDense := makeDenseDictBlock(longVals)
	for _, innerCodec := range []Compression{CompressionZSTD, CompressionMinLZ} {
		t.Run(innerCodec.String(), func(t *testing.T) {
			innerSection := buildTestIndexedDictSection(t, []struct {
				name       string
				entryCount int
				flags      uint16
				codec      Compression
				rawBlock   []byte
			}{
				{name: "other_col", entryCount: len(vals), flags: dictionaryIndexedFlagDense, codec: CompressionZSTD, rawBlock: makeDenseDictBlock(vals)},
				{name: "target_col", entryCount: len(longVals), flags: dictionaryIndexedFlagDense, codec: innerCodec, rawBlock: rawDense},
			})
			zEnc, err := getAutoCodecZstdEncoder(false)
			if err != nil {
				t.Fatalf("getAutoCodecZstdEncoder: %v", err)
			}
			outerPayload := zEnc.EncodeAll(innerSection, nil)
			putAutoCodecZstdEncoder(false, zEnc)

			imgBytes := make([]byte, ColumnPartImageManifestHeaderBytes+len(outerPayload))
			copy(imgBytes[ColumnPartImageManifestHeaderBytes:], outerPayload)
			img := ColumnPartImage{
				Version:       columnPartImageVersion,
				ManifestBytes: ColumnPartImageManifestHeaderBytes,
				Bytes:         imgBytes,
				Sections: []ColumnPartImageSection{
					{
						Kind:        ColumnPartImageSectionDictionaries,
						Category:    ColumnPartImageCategoryDictionaries,
						Encoding:    EncodingDictionaryDense,
						Compression: CompressionZSTD,
						Offset:      ColumnPartImageManifestHeaderBytes,
						Length:      len(outerPayload),
						RawBytes:    len(innerSection),
					},
				},
			}

			// Pre-size scratch so outer ZSTD decode writes directly into it and
			// dictionaryBytes aliases nextScratch.
			outerScratch := make([]byte, 0, len(innerSection)+zstdDecodeFastSlack+4096)
			got, nextScratch, found, err := img.DictionaryEntriesForColumnInto("target_col", outerScratch)
			if err != nil || !found {
				t.Fatalf("DictionaryEntriesForColumnInto(target_col): found=%v err=%v", found, err)
			}
			if len(got) != len(longVals) {
				t.Fatalf("len(got)=%d want %d", len(got), len(longVals))
			}
			for i, want := range longVals {
				if got[i].code != int64(i) || got[i].value != want {
					t.Fatalf("idx=%d got={%d %q} want={%d %q}", i, got[i].code, got[i].value, i, want)
				}
			}
			// Second lookup on the same outer section using returned nextScratch
			// proves outer bytes and scratch remain uncorrupted and reusable.
			gotOther, _, foundOther, err := img.DictionaryEntriesForColumnInto("other_col", nextScratch)
			if err != nil || !foundOther {
				t.Fatalf("DictionaryEntriesForColumnInto(other_col): found=%v err=%v", foundOther, err)
			}
			if len(gotOther) != len(vals) {
				t.Fatalf("len(gotOther)=%d want %d", len(gotOther), len(vals))
			}
			for i, want := range vals {
				if gotOther[i].code != int64(i) || gotOther[i].value != want {
					t.Fatalf("other idx=%d got={%d %q} want={%d %q}", i, gotOther[i].code, gotOther[i].value, i, want)
				}
			}
		})
	}
}

func TestDictBlockLargeScratchFreelist_ByteBudgetAndBestFit(t *testing.T) {
	f := &dictBlockLargeScratchFreelist{maxBytes: 24 << 20}
	b10a := make([]byte, 0, 10<<20)
	b10b := make([]byte, 0, 10<<20)
	b12 := make([]byte, 0, 12<<20)
	bOver := make([]byte, 0, dictBlockLargeScratchMaxCap+1)

	if !f.Put(&b10a) {
		t.Fatalf("expected 10 MiB #1 to fit within 24 MiB budget")
	}
	if !f.Put(&b12) {
		t.Fatalf("expected 12 MiB to fit within 24 MiB budget (22/24 MiB)")
	}
	if f.Put(&b10b) {
		t.Fatalf("expected 10 MiB #2 to be dropped (would exceed 24 MiB budget)")
	}
	if f.Put(&bOver) {
		t.Fatalf("expected oversized buffer > dictBlockLargeScratchMaxCap to be rejected")
	}
	if got := f.totalBytes(); got != 22<<20 {
		t.Fatalf("totalBytes=%d want %d", got, 22<<20)
	}
	// Best-fit: requesting 9 MiB picks 10 MiB rather than 12 MiB.
	picked, ok := f.GetFor(9 << 20).(*[]byte)
	if !ok || picked == nil || cap(*picked) != 10<<20 {
		t.Fatalf("GetFor(9MiB) got cap=%d want 10MiB", func() int {
			if picked == nil {
				return -1
			}
			return cap(*picked)
		}())
	}
	if got := f.totalBytes(); got != 12<<20 {
		t.Fatalf("totalBytes after GetFor=%d want %d", got, 12<<20)
	}
	if picked2, ok := f.GetFor(1 << 20).(*[]byte); !ok || picked2 == nil || cap(*picked2) != 12<<20 {
		t.Fatalf("expected remaining 12 MiB buffer")
	}
	if got := f.totalBytes(); got != 0 {
		t.Fatalf("totalBytes after drain=%d want 0", got)
	}
}

func TestQueryReadyDictScratchBudget_CapsTotalAndReleases(t *testing.T) {
	b := &queryReadyDictScratchBudget{maxTotal: 20 << 20}
	s1, r1 := b.cap(make([]byte, 0, 12<<20), 0)
	if s1 == nil || r1 != 12<<20 || b.inUse.Load() != 12<<20 {
		t.Fatalf("worker1 unexpected s1=%v r1=%d inUse=%d", s1 != nil, r1, b.inUse.Load())
	}
	// Second worker asking for 10 MiB would exceed 20 MiB total -> dropped.
	s2, r2 := b.cap(make([]byte, 0, 10<<20), 0)
	if s2 != nil || r2 != 0 || b.inUse.Load() != 12<<20 {
		t.Fatalf("worker2 should drop over budget: s2=%v r2=%d inUse=%d", s2 != nil, r2, b.inUse.Load())
	}
	// Oversized buffer (> dictBlockLargeScratchMaxCap) releases previous hold and drops.
	s1, r1 = b.cap(make([]byte, 0, dictBlockLargeScratchMaxCap+1), r1)
	if s1 != nil || r1 != 0 || b.inUse.Load() != 0 {
		t.Fatalf("oversized should drop and release: s1=%v r1=%d inUse=%d", s1 != nil, r1, b.inUse.Load())
	}
}
