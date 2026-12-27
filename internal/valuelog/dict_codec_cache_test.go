package valuelog

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/tree-db/compress/zstd"
)

func buildTestLeafDictSamples(count, pageBytes int) [][]byte {
	samples := make([][]byte, count)
	for i := 0; i < count; i++ {
		var buf bytes.Buffer
		buf.Grow(pageBytes)
		for entry := 0; buf.Len() < pageBytes; entry++ {
			fmt.Fprintf(&buf, "acct/v1/shard/%02d/addr/%08x/%06d={\"region\":\"us-west-%d\",\"tenant\":\"t%03d\",\"seq\":%d,\"flags\":\"active,verified\"}|",
				(i+entry)%32, uint32((i*131+entry*17)*2654435761), i*64+entry, entry%8, (i+entry)%128, i*100+entry)
		}
		samples[i] = buf.Bytes()[:pageBytes]
	}
	return samples
}

func TestDictCodecCache_256KiBWindowRoundTripAndRatioParity(t *testing.T) {
	if dictCodecEncoderWindowSize != 256<<10 {
		t.Fatalf("dictCodecEncoderWindowSize=%d, want %d", dictCodecEncoderWindowSize, 256<<10)
	}

	samples := buildTestLeafDictSamples(24, 4096)
	var history []byte
	for _, s := range samples[:8] {
		history = append(history, s...)
	}
	if len(history) > 32<<10 {
		history = history[:32<<10]
	}
	dict, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       1630,
		Contents: samples,
		History:  history,
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil {
		t.Fatalf("BuildDict: %v", err)
	}

	const testDictID uint64 = 16300001
	t.Cleanup(func() { EvictDictCodecs([]uint64{testDictID}) })

	standaloneDec, err := zstd.NewReader(nil, zstd.WithDecoderDicts(dict), zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatalf("standalone zstd.NewReader: %v", err)
	}
	defer standaloneDec.Close()

	// Build 128 KiB (K=32 outer-leaf frame), 256 KiB (exact window), and
	// 384 KiB (>256 KiB sliding-window) test payloads.
	payload128K := bytes.Join(buildTestLeafDictSamples(32, 4096), nil)
	payload256K := bytes.Join(buildTestLeafDictSamples(64, 4096), nil)
	payload384K := bytes.Join(buildTestLeafDictSamples(96, 4096), nil)

	levels := []zstd.EncoderLevel{
		zstd.SpeedFastest,
		zstd.SpeedDefault,
		zstd.SpeedBetterCompression,
	}

	for _, lvl := range levels {
		for _, noEntropy := range []bool{false, true} {
			name := fmt.Sprintf("level=%v/noEntropy=%v", lvl, noEntropy)
			t.Run(name, func(t *testing.T) {
				entry := getDictCodecsWithProfile(testDictID, dict, lvl, noEntropy, true)
				if entry == nil || entry.encPool == nil || entry.decPool == nil {
					t.Fatalf("getDictCodecsWithProfile(compactWindow=true) returned nil entry/pools")
				}
				if !entry.key.compactWindow {
					t.Fatalf("expected compactWindow=true key on leaf-pack profile")
				}
				defaultEntry := getDictCodecsWithOpts(testDictID, dict, lvl, noEntropy)
				if defaultEntry == nil || defaultEntry.key.compactWindow {
					t.Fatalf("expected getDictCodecsWithOpts to preserve compactWindow=false (1 MiB window)")
				}
				if defaultEntry == entry {
					t.Fatalf("expected distinct cache entries for compactWindow=false vs true")
				}
				enc := entry.encPool.Get().(*zstd.Encoder)
				defer entry.encPool.Put(enc)
				dec := entry.decPool.Get().(*zstd.Decoder)
				defer entry.decPool.Put(dec)

				for _, tc := range []struct {
					label string
					raw   []byte
				}{
					{"128KiB_K32", payload128K},
					{"256KiB_window", payload256K},
					{"384KiB_over_window", payload384K},
				} {
					encoded := enc.EncodeAll(tc.raw, nil)
					if len(encoded) >= len(tc.raw) {
						t.Fatalf("%s: expected compression, raw=%d encoded=%d", tc.label, len(tc.raw), len(encoded))
					}
					gotPool, err := dec.DecodeAll(encoded, make([]byte, 0, len(tc.raw)+32))
					if err != nil {
						t.Fatalf("%s: pooled DecodeAll: %v", tc.label, err)
					}
					if !bytes.Equal(gotPool, tc.raw) {
						t.Fatalf("%s: pooled DecodeAll mismatch", tc.label)
					}
					gotStandalone, err := standaloneDec.DecodeAll(encoded, nil)
					if err != nil {
						t.Fatalf("%s: standalone DecodeAll: %v", tc.label, err)
					}
					if !bytes.Equal(gotStandalone, tc.raw) {
						t.Fatalf("%s: standalone DecodeAll mismatch", tc.label)
					}
				}

				// Verify lossless ratio parity against a 1 MiB reference encoder
				// on K=32 (128 KiB) frames: 256 KiB window covers 100% of frame + dict.
				refEnc, err := zstd.NewWriter(nil,
					zstd.WithEncoderDict(dict),
					zstd.WithEncoderLevel(lvl),
					zstd.WithWindowSize(1<<20),
					zstd.WithEncoderConcurrency(1),
					zstd.WithEncoderCRC(false),
					zstd.WithNoEntropyCompression(noEntropy),
					zstd.WithDictFastDecode(true),
				)
				if err != nil {
					t.Fatalf("ref zstd.NewWriter: %v", err)
				}
				defer refEnc.Close()

				got128 := enc.EncodeAll(payload128K, nil)
				ref128 := refEnc.EncodeAll(payload128K, nil)
				if len(got128) != len(ref128) {
					t.Fatalf("128KiB K=32 ratio mismatch vs 1MiB reference: got=%dB ref=%dB", len(got128), len(ref128))
				}
			})
		}
	}
}
