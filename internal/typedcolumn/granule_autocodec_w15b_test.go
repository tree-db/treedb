package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"testing"
)

func refUnpackDeltaVarints(out []int64, raw []byte, rows int) error {
	pos := 0
	for i := 0; i < rows; i++ {
		if pos >= len(raw) {
			return errMalformedDeltaVarint()
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
	}
	if pos != len(raw) {
		return errTrailingDeltaBytes()
	}
	return nil
}

// legacyUnpackDeltaVarints preserves the pre-W15B cascading multi-byte bulk
// loop strictly for benchmark A/B comparison.
func legacyUnpackDeltaVarints(out []int64, raw []byte, rows int) error {
	nraw := len(raw)
	pos := 0
	i := 0
	for i < rows && pos+5 <= nraw {
		b0 := raw[pos]
		if b0 < 0x80 {
			u := uint64(b0)
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos++
			i++
			continue
		}
		b1 := raw[pos+1]
		if b1 < 0x80 {
			u := uint64(b0&0x7f) | uint64(b1)<<7
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos += 2
			i++
			continue
		}
		b2 := raw[pos+2]
		if b2 < 0x80 {
			u := uint64(b0&0x7f) | uint64(b1&0x7f)<<7 | uint64(b2)<<14
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos += 3
			i++
			continue
		}
		b3 := raw[pos+3]
		if b3 < 0x80 {
			u := uint64(b0&0x7f) | uint64(b1&0x7f)<<7 | uint64(b2&0x7f)<<14 | uint64(b3)<<21
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos += 4
			i++
			continue
		}
		b4 := raw[pos+4]
		if b4 < 0x80 {
			u := uint64(b0&0x7f) | uint64(b1&0x7f)<<7 | uint64(b2&0x7f)<<14 | uint64(b3&0x7f)<<21 | uint64(b4)<<28
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos += 5
			i++
			continue
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
		i++
	}
	for ; i < rows; i++ {
		if pos >= nraw {
			return errMalformedDeltaVarint()
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
	}
	if pos != nraw {
		return errTrailingDeltaBytes()
	}
	return nil
}

func encodeZigzagDeltaStream(deltas []int64) []byte {
	var raw []byte
	for _, d := range deltas {
		raw = appendZigzagVarint(raw, d)
	}
	return raw
}

func TestW15BUnpackDeltaVarintsExhaustiveParity(t *testing.T) {
	// Boundary values spanning 1..10 byte zigzag varints.
	boundaryVals := []int64{
		0, -1, 1, -2, 2,
		63, -64, 64, -65,
		(1 << 13) - 1, -(1 << 13), 1 << 13, -(1 << 13) - 1,
		(1 << 20) - 1, -(1 << 20), 1 << 20, -(1 << 20) - 1,
		(1 << 27) - 1, -(1 << 27), 1 << 27, -(1 << 27) - 1,
		(1 << 34) - 1, -(1 << 34), 1 << 34, -(1 << 34) - 1,
		(1 << 41) - 1, -(1 << 41), 1 << 41, -(1 << 41) - 1,
		(1 << 48) - 1, -(1 << 48), 1 << 48, -(1 << 48) - 1,
		(1 << 55) - 1, -(1 << 55), 1 << 55, -(1 << 55) - 1,
		(1 << 62) - 1, -(1 << 62),
		math.MaxInt64, math.MaxInt64 - 1,
		math.MinInt64, math.MinInt64 + 1,
	}

	for _, doubleDelta := range []bool{false, true} {
		raw := encodeZigzagDeltaStream(boundaryVals)
		got := make([]int64, len(boundaryVals))
		if err := unpackDeltaVarints(got, raw, len(boundaryVals), doubleDelta); err != nil {
			t.Fatalf("boundary values doubleDelta=%v: %v", doubleDelta, err)
		}
		for i, want := range boundaryVals {
			if got[i] != want {
				t.Fatalf("boundary[%d] doubleDelta=%v: got=%d want=%d", i, doubleDelta, got[i], want)
			}
		}
	}

	// Random mixed-width streams across all tail lengths and width profiles.
	rng := rand.New(rand.NewSource(15042026))
	rowCounts := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65, 513, 4096}
	for _, rows := range rowCounts {
		for _, mode := range []string{"1to4", "2to4", "1to10", "5to8", "mostly1"} {
			deltas := make([]int64, rows)
			for i := 0; i < rows; i++ {
				switch mode {
				case "1to4":
					shift := uint(rng.Intn(28))
					v := int64(1) << shift
					if rng.Intn(2) == 0 {
						v = -v
					}
					deltas[i] = v ^ int64(rng.Intn(255))
				case "2to4":
					shift := uint(7 + rng.Intn(20))
					v := int64(1) << shift
					if rng.Intn(2) == 0 {
						v = -v
					}
					deltas[i] = v + int64(rng.Intn(127))
				case "1to10":
					shift := uint(rng.Intn(63))
					v := int64(rng.Uint64() >> (64 - shift - 1))
					if rng.Intn(2) == 0 {
						v = -v
					}
					deltas[i] = v
				case "5to8":
					shift := uint(28 + rng.Intn(28))
					v := int64(1) << shift
					if rng.Intn(2) == 0 {
						v = -v
					}
					deltas[i] = v ^ int64(rng.Intn(1<<20))
				case "mostly1":
					if rng.Intn(32) == 0 {
						deltas[i] = int64(rng.Intn(1 << 20))
					} else {
						deltas[i] = int64(rng.Intn(60)) - 30
					}
				}
			}
			raw := encodeZigzagDeltaStream(deltas)
			got := make([]int64, rows)
			want := make([]int64, rows)
			if err := refUnpackDeltaVarints(want, raw, rows); err != nil {
				t.Fatalf("ref rows=%d mode=%s: %v", rows, mode, err)
			}
			for _, dd := range []bool{false, true} {
				if err := unpackDeltaVarints(got, raw, rows, dd); err != nil {
					t.Fatalf("unpack rows=%d mode=%s dd=%v: %v", rows, mode, dd, err)
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("mismatch rows=%d mode=%s dd=%v idx=%d: got=%d want=%d", rows, mode, dd, i, got[i], want[i])
					}
				}
			}
		}
	}
}

func TestW15BUnpackDeltaVarintsMalformedErrors(t *testing.T) {
	cases := []struct {
		name     string
		rows     int
		raw      []byte
		wantKind string // "malformed" or "trailing"
	}{
		{"rows0_trailing", 0, []byte{0x01}, "trailing"},
		{"short_raw", 4, []byte{0x01, 0x02}, "malformed"},
		{"trunc_2b_tail", 1, []byte{0x80}, "malformed"},
		{"trunc_4b_bulk", 2, []byte{0x01, 0x80, 0x80, 0x80, 0x80}, "malformed"},
		{"trunc_8b_bulk", 2, []byte{0x01, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80}, "malformed"},
		{"overflow_10b", 1, []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02}, "malformed"},
		{"overflow_11b", 1, []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01}, "malformed"},
		{"trailing_after_bulk", 5, append(encodeZigzagDeltaStream([]int64{300, -4000, 90000, -120000, 5}), 0x00), "trailing"},
		{"trailing_8b_after_bulk", 5, append(encodeZigzagDeltaStream([]int64{300, -4000, 90000, -120000, 5}), make([]byte, 8)...), "trailing"},
	}
	for _, tc := range cases {
		for _, dd := range []bool{false, true} {
			out := make([]int64, tc.rows)
			err := unpackDeltaVarints(out, tc.raw, tc.rows, dd)
			if err == nil {
				t.Fatalf("%s dd=%v: expected error, got nil", tc.name, dd)
			}
			var wantErr error
			if tc.wantKind == "trailing" {
				if dd {
					wantErr = errTrailingDoubleDeltaBytes()
				} else {
					wantErr = errTrailingDeltaBytes()
				}
			} else {
				if dd {
					wantErr = errMalformedDoubleDeltaVarint()
				} else {
					wantErr = errMalformedDeltaVarint()
				}
			}
			if err.Error() != wantErr.Error() {
				t.Fatalf("%s dd=%v: got err=%q want=%q", tc.name, dd, err.Error(), wantErr.Error())
			}
		}
	}
}

func makeW15BURLDictBlock(size int) []byte {
	var buf bytes.Buffer
	buf.Grow(size + 256)
	domains := []string{
		"https://www.example-news.com",
		"https://shop.global-market.org",
		"https://blog.engineering-notes.net",
		"https://cdn.static-content.io",
		"https://docs.cloud-platform.dev",
		"https://search.web-portal.co",
	}
	sections := []string{"articles", "products", "categories", "reviews", "guides", "search", "trending", "archive"}
	words := []string{"summer", "winter", "update", "report", "launch", "design", "market", "system", "mobile", "server", "client", "stream", "record", "filter", "metric", "schema"}
	state := uint64(0x9e3779b97f4a7c15)
	for i := 0; buf.Len() < size; i++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		dom := domains[state%uint64(len(domains))]
		sec := sections[(state>>8)%uint64(len(sections))]
		w1 := words[(state>>16)%uint64(len(words))]
		w2 := words[(state>>24)%uint64(len(words))]
		w3 := words[(state>>32)%uint64(len(words))]
		fmt.Fprintf(&buf, "%s/%s/2026/%s-%s-%s-%d?utm_source=%s&page=%d&id=%d\n",
			dom, sec, w1, w2, w3, (state>>40)&0xfff, w2, (i%40)+1, i)
	}
	return append([]byte(nil), buf.Bytes()[:size]...)
}

func TestW15BAutoCodecLargeDictionaryPolicy(t *testing.T) {
	urlDict1M := makeW15BURLDictBlock(1 << 20)

	balCodec, balOut, err := EncodeAutoBlock(nil, urlDict1M, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced, 1MiB URL dict): %v", err)
	}
	denCodec, denOut, err := EncodeAutoBlock(nil, urlDict1M, AutoCodecOptions{Profile: AutoCodecDensity})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(density, 1MiB URL dict): %v", err)
	}
	if balCodec != CompressionMinLZ {
		t.Fatalf("AutoCodecBalanced on 1MiB URL dict chose %s (len=%d), want %s", balCodec, len(balOut), CompressionMinLZ)
	}
	if denCodec != CompressionZSTD {
		t.Fatalf("AutoCodecDensity on 1MiB URL dict chose %s (len=%d), want %s", denCodec, len(denOut), CompressionZSTD)
	}

	// Verify round-trip parity for both profiles.
	for _, tc := range []struct {
		name  string
		codec Compression
		enc   []byte
	}{
		{"balanced", balCodec, balOut},
		{"density", denCodec, denOut},
	} {
		dec, err := DecodeAutoBlock(nil, tc.codec, len(urlDict1M), tc.enc, 0)
		if err != nil {
			t.Fatalf("DecodeAutoBlock(%s): %v", tc.name, err)
		}
		if !bytes.Equal(dec, urlDict1M) {
			t.Fatalf("DecodeAutoBlock(%s): round-trip mismatch", tc.name)
		}
	}

	// Explicit ZSTDExtraSavingsRatio override on AutoCodecBalanced must still be honored.
	overrideCodec, _, err := EncodeAutoBlock(nil, urlDict1M, AutoCodecOptions{
		Profile:               AutoCodecBalanced,
		ZSTDExtraSavingsRatio: 0.05,
	})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced explicit 0.05): %v", err)
	}
	if overrideCodec != CompressionZSTD {
		t.Fatalf("explicit ZSTDExtraSavingsRatio=0.05 chose %s, want %s", overrideCodec, CompressionZSTD)
	}

	// Regular 64 KiB log body block must still choose ZSTD under AutoCodecBalanced.
	log64k := makeAutoCodecLogBodyBlock(64 << 10)
	logCodec, _, err := EncodeAutoBlock(nil, log64k, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced, 64KiB log): %v", err)
	}
	if logCodec != CompressionZSTD {
		t.Fatalf("AutoCodecBalanced on 64KiB log chose %s, want %s", logCodec, CompressionZSTD)
	}

	// Verify the exact threshold boundary on a 512 KiB log/text block (>= 256 KiB):
	// explicit 0.12 (legacy Balanced threshold) upgrades to ZSTD while default
	// AutoCodecBalanced (0.25 large-block threshold) stays on fast-decode MinLZ.
	log512k := makeAutoCodecLogBodyBlock(512 << 10)
	bal512Codec, _, err := EncodeAutoBlock(nil, log512k, AutoCodecOptions{Profile: AutoCodecBalanced})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced, 512KiB log): %v", err)
	}
	if bal512Codec != CompressionMinLZ {
		t.Fatalf("AutoCodecBalanced on 512KiB log chose %s, want %s", bal512Codec, CompressionMinLZ)
	}
	legacyThreshCodec, _, err := EncodeAutoBlock(nil, log512k, AutoCodecOptions{
		Profile:               AutoCodecBalanced,
		ZSTDExtraSavingsRatio: DefaultAutoCodecBalancedZSTDExtraSavingsRatio,
	})
	if err != nil {
		t.Fatalf("EncodeAutoBlock(balanced explicit 0.12, 512KiB log): %v", err)
	}
	if legacyThreshCodec != CompressionZSTD {
		t.Fatalf("explicit ZSTDExtraSavingsRatio=0.12 on 512KiB log chose %s, want %s", legacyThreshCodec, CompressionZSTD)
	}

	// Concurrent encode/decode under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			prof := AutoCodecBalanced
			if id%2 == 1 {
				prof = AutoCodecDensity
			}
			c, enc, err := EncodeAutoBlock(nil, urlDict1M, AutoCodecOptions{Profile: prof})
			if err != nil {
				t.Errorf("concurrent encode: %v", err)
				return
			}
			dec, err := DecodeAutoBlock(nil, c, len(urlDict1M), enc, 0)
			if err != nil || !bytes.Equal(dec, urlDict1M) {
				t.Errorf("concurrent decode mismatch: err=%v", err)
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkW15BUnpackDeltaVarints(b *testing.B) {
	makeStream := func(rows int, mode string) []byte {
		rng := rand.New(rand.NewSource(4215))
		deltas := make([]int64, rows)
		for i := 0; i < rows; i++ {
			switch mode {
			case "Mixed1To4B":
				switch rng.Intn(4) {
				case 0:
					deltas[i] = int64(rng.Intn(60)) - 30
				case 1:
					deltas[i] = int64(rng.Intn(8000)) - 4000
				case 2:
					deltas[i] = int64(rng.Intn(1<<19)) - (1 << 18)
				default:
					deltas[i] = int64(rng.Intn(1<<26)) - (1 << 25)
				}
			case "Mixed2To4B":
				switch rng.Intn(3) {
				case 0:
					deltas[i] = int64(rng.Intn(8000)) + 100
				case 1:
					deltas[i] = int64(rng.Intn(1<<19)) + 10000
				default:
					deltas[i] = int64(rng.Intn(1<<26)) + (1 << 20)
				}
			case "Mixed5To8B":
				shift := uint(28 + rng.Intn(27))
				deltas[i] = (int64(1) << shift) ^ int64(rng.Intn(1<<20))
			}
		}
		return encodeZigzagDeltaStream(deltas)
	}

	for _, rows := range []int{8192, 65536} {
		for _, mode := range []string{"Mixed1To4B", "Mixed2To4B", "Mixed5To8B"} {
			raw := makeStream(rows, mode)
			out := make([]int64, rows)
			prefix := fmt.Sprintf("%s_%d", mode, rows)
			b.Run(prefix+"/LegacyCascading", func(b *testing.B) {
				b.SetBytes(int64(rows * 8))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := legacyUnpackDeltaVarints(out, raw, rows); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(prefix+"/W15BBranchlessSWAR", func(b *testing.B) {
				b.SetBytes(int64(rows * 8))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := unpackDeltaVarints(out, raw, rows, false); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkW15BAutoCodecURLDict(b *testing.B) {
	urlDict := makeW15BURLDictBlock(1 << 20)
	for _, prof := range []AutoCodecProfile{AutoCodecBalanced, AutoCodecDensity} {
		codec, encoded, err := EncodeAutoBlock(nil, urlDict, AutoCodecOptions{Profile: prof})
		if err != nil {
			b.Fatalf("EncodeAutoBlock(%s): %v", prof, err)
		}
		name := fmt.Sprintf("URLDict1MiB_%s_%s", strings.ToUpper(prof.String()), codec.String())
		b.Run(name+"/decode", func(b *testing.B) {
			dst := make([]byte, 0, len(urlDict)+zstdDecodeFastSlack)
			b.SetBytes(int64(len(urlDict)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := DecodeAutoBlock(dst[:0], codec, len(urlDict), encoded, 0)
				if err != nil || len(out) != len(urlDict) {
					b.Fatalf("DecodeAutoBlock: err=%v len=%d", err, len(out))
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(len(encoded)), "stored_B")
			b.ReportMetric(float64(len(encoded))*100.0/float64(len(urlDict)), "ratio_%")
		})
	}
}
