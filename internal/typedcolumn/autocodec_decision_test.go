package typedcolumn

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"testing"

	"treedb.dev/internal/compresspolicy"
)

func TestAutoColumnClassCompetition(t *testing.T) {
	// Empty and tiny blocks stay raw with bounded attribution.
	for _, raw := range [][]byte{nil, {}, []byte("tiny")} {
		codec, out, dec, err := EncodeAutoBlockWithDecision(nil, raw, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockRegular)
		if err != nil {
			t.Fatalf("EncodeAutoBlockWithDecision(len=%d): %v", len(raw), err)
		}
		if codec != CompressionNone || dec.ActualCodec != "raw" || dec.FallbackReason != "below_min_compress_bytes" {
			t.Fatalf("len=%d got codec=%v dec=%+v", len(raw), codec, dec)
		}
		decoded, err := DecodeAutoBlock(nil, codec, len(raw), out, 0)
		if err != nil || !bytes.Equal(decoded, raw) {
			t.Fatalf("DecodeAutoBlock(len=%d): err=%v", len(raw), err)
		}
	}

	// GoalOff skips compressor and reports policy_disabled.
	var logBuf bytes.Buffer
	for i := 0; logBuf.Len() < 64<<10; i++ {
		fmt.Fprintf(&logBuf, `{"level":"info","service":"svc-%02d","region":"us-east-1","req":%d,"lat":%d,"msg":"processed columnar auto competition event"}`+"\n", i%12, i*17, 10+(i*13)%900)
	}
	log64k := append([]byte(nil), logBuf.Bytes()[:64<<10]...)
	codec, out, dec, err := EncodeAutoBlockWithDecision(nil, log64k, AutoCodecOptions{
		Goal:    compresspolicy.GoalOff,
		HasGoal: true,
		Tier:    compresspolicy.TierGen1ColumnL1,
	}, compresspolicy.ColumnarBlockRegular)
	if err != nil || codec != CompressionNone || dec.FallbackReason != "policy_disabled" || dec.Counters.SkipReason != "policy_disabled" {
		t.Fatalf("GoalOff got codec=%v dec=%+v err=%v", codec, dec, err)
	}
	if !bytes.Equal(out, log64k) {
		t.Fatal("GoalOff output mismatch")
	}

	// Compressed ZSTD winner vs noisy raw winner.
	zCodec, zOut, zDec, err := EncodeAutoBlockWithDecision(nil, log64k, AutoCodecOptions{
		Goal:    compresspolicy.GoalBalanced,
		HasGoal: true,
		Tier:    compresspolicy.TierGen1ColumnL1,
	}, compresspolicy.ColumnarBlockRegular)
	if err != nil || zCodec != CompressionZSTD || zDec.ActualCodec != "zstd" || zDec.EligibleChoices != 3 {
		t.Fatalf("expected ZSTD winner, got codec=%v dec=%+v err=%v", zCodec, zDec, err)
	}
	if got, err := DecodeAutoBlock(nil, zCodec, len(log64k), zOut, 0); err != nil || !bytes.Equal(got, log64k) {
		t.Fatalf("decode ZSTD failed: err=%v", err)
	}

	noisy := make([]byte, 64<<10)
	if _, err := rand.Read(noisy); err != nil {
		t.Fatal(err)
	}
	nCodec, nOut, nDec, err := EncodeAutoBlockWithDecision(nil, noisy, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockRegular)
	if err != nil || nCodec != CompressionNone || nDec.ActualCodec != "raw" || nDec.FallbackReason != "incompressible" {
		t.Fatalf("expected noisy raw winner, got codec=%v dec=%+v err=%v", nCodec, nDec, err)
	}
	if !bytes.Equal(nOut, noisy) {
		t.Fatal("noisy round-trip mismatch")
	}

	// Large logical string dictionary reports observed_class=large_dictionary.
	var dictBuf bytes.Buffer
	for i := 0; dictBuf.Len() < DefaultAutoCodecBalancedLargeBlockBytes+1024; i++ {
		fmt.Fprintf(&dictBuf, "https://example.org/assets/namespace-%02d/item-%06d/segment\n", i%32, i)
	}
	dRaw := dictBuf.Bytes()
	dCodec, dOut, dDec, err := EncodeAutoBlockWithDecision(nil, dRaw, AutoCodecOptions{Profile: AutoCodecBalanced}, compresspolicy.ColumnarBlockDictionary)
	if err != nil {
		t.Fatalf("large dict encode: %v", err)
	}
	if dDec.ObservedClass != "large_dictionary" {
		t.Fatalf("expected observed_class=large_dictionary, got %+v", dDec)
	}
	if got, err := DecodeAutoBlock(nil, dCodec, len(dRaw), dOut, 0); err != nil || !bytes.Equal(got, dRaw) {
		t.Fatalf("large dict decode failed: err=%v", err)
	}

	// Malformed and oversized decode fail closed.
	if _, err := DecodeAutoBlock(nil, CompressionZSTD, len(log64k), zOut[:len(zOut)/2], 0); err == nil {
		t.Fatal("expected error for truncated ZSTD payload")
	}
	if _, err := DecodeAutoBlock(nil, CompressionZSTD, len(log64k), zOut, 1024); err == nil {
		t.Fatal("expected error for oversized rawLen > maxDecodeBytes")
	}
	if _, err := DecodeAutoBlock(nil, Compression(99), 16, make([]byte, 16), 0); err == nil {
		t.Fatal("expected error for unsupported compression tag")
	}
}

func BenchmarkAutoColumnClassProfiles(b *testing.B) {
	intRaw := make([]byte, 64<<10)
	for i := 0; i < len(intRaw); i += 8 {
		binary.LittleEndian.PutUint64(intRaw[i:], uint64(i/8)*17)
	}
	strRaw := bytes.Repeat([]byte(`{"service":"api","region":"us-east-1","status":200,"msg":"ok"}`+"\n"), 1024)
	noisyRaw := make([]byte, 64<<10)
	_, _ = rand.Read(noisyRaw)

	classes := []struct {
		name string
		raw  []byte
		cls  compresspolicy.ColumnarBlockClass
	}{
		{"integer", intRaw, compresspolicy.ColumnarBlockRegular},
		{"string", strRaw, compresspolicy.ColumnarBlockRegular},
		{"noisy", noisyRaw, compresspolicy.ColumnarBlockRegular},
	}
	profiles := []AutoCodecProfile{AutoCodecBalanced, AutoCodecSpeed, AutoCodecDensity}
	var encBuf, decBuf []byte
	for _, tc := range classes {
		for _, prof := range profiles {
			b.Run(fmt.Sprintf("%s/%s/encode", tc.name, prof), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(tc.raw)))
				var lastC Compression
				var lastOut []byte
				for i := 0; i < b.N; i++ {
					var err error
					lastC, lastOut, _, err = EncodeAutoBlockWithDecision(encBuf[:0], tc.raw, AutoCodecOptions{Profile: prof}, tc.cls)
					if err != nil {
						b.Fatal(err)
					}
					encBuf = lastOut[:0]
				}
				b.ReportMetric(float64(len(lastOut))/float64(len(tc.raw)), "ratio")
				b.ReportMetric(float64(lastC), "codec_id")
			})
			c, out, _, err := EncodeAutoBlockWithDecision(nil, tc.raw, AutoCodecOptions{Profile: prof}, tc.cls)
			if err != nil {
				b.Fatal(err)
			}
			b.Run(fmt.Sprintf("%s/%s/decode", tc.name, prof), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(tc.raw)))
				for i := 0; i < b.N; i++ {
					var err error
					decBuf, err = DecodeAutoBlock(decBuf[:0], c, len(tc.raw), out, 0)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
