package collections

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/tree-db/minlz"
	"treedb.dev/internal/valuelog"
)

func isCollectionsMinLZSIMD(t *testing.T, enc []byte) bool {
	t.Helper()
	if len(enc) < 2 || enc[0] != 0 {
		t.Fatalf("unexpected MinLZ stream header: len=%d first=%#x", len(enc), enc[0])
	}
	v, n := binary.Uvarint(enc[1:])
	if n <= 0 {
		t.Fatalf("invalid MinLZ length varint")
	}
	return v >= 1<<24
}

func TestCollectionsMinLZCalibration(t *testing.T) {
	sizes := []struct {
		name     string
		size     int
		wantSIMD bool
	}{
		{name: "16KiB_scalar", size: 16 << 10, wantSIMD: false},
		{name: "64KiB_simd", size: valuelog.MinLZSIMDMinBytes, wantSIMD: true},
	}

	for _, tc := range sizes {
		t.Run("RetainedSemanticStream/"+tc.name, func(t *testing.T) {
			raw := make([]byte, 0, tc.size)
			raw = append(raw, columnRetainedSemanticStreamV1BlockMagic...)
			pat := []byte("semantic-stream-v1-compressible-record-entry-0123456789-")
			for len(raw) < tc.size {
				raw = append(raw, pat...)
			}
			raw = raw[:tc.size]

			enc := &columnRetainedSemanticStreamV1StoredBlockEncoder{codec: TypedColumnCompressionMinLZ}
			stored, err := enc.encodeWithRawLimit(raw, 0)
			if err != nil {
				t.Fatalf("encodeWithRawLimit: %v", err)
			}
			if !bytes.HasPrefix(stored, columnRetainedSemanticStreamV1BlockMinLZMagic) {
				t.Fatalf("expected MinLZ wrapped retained block")
			}
			afterMagic := stored[len(columnRetainedSemanticStreamV1BlockMinLZMagic):]
			rawLen, n := binary.Uvarint(afterMagic)
			if n <= 0 || int(rawLen) != len(raw) {
				t.Fatalf("unexpected wrapped rawLen=%d (n=%d), want %d", rawLen, n, len(raw))
			}
			payload := afterMagic[n:]
			if got := isCollectionsMinLZSIMD(t, payload); got != tc.wantSIMD {
				t.Fatalf("retained block(%d B) SIMD=%v want %v", tc.size, got, tc.wantSIMD)
			}
			dec, err := minlz.Decode(nil, payload)
			if err != nil {
				t.Fatalf("minlz.Decode: %v", err)
			}
			if !bytes.Equal(dec, raw) {
				t.Fatalf("retained block round-trip mismatch")
			}
		})

		t.Run("AggregateMetadataTCAMV5/"+tc.name, func(t *testing.T) {
			raw := bytes.Repeat([]byte("tcam-v5-aggregate-metadata-entry-alpha-beta-gamma-"), tc.size/50+1)[:tc.size]
			framed, ok, err := compressTCAMV5PayloadMinLZ(raw)
			if err != nil || !ok {
				t.Fatalf("compressTCAMV5PayloadMinLZ(%d B): ok=%v err=%v", tc.size, ok, err)
			}
			if len(framed) < 6 {
				t.Fatalf("unexpected short framed TCAM payload: %d", len(framed))
			}
			chunkLen := binary.BigEndian.Uint32(framed[:4])
			chunk := framed[4 : 4+chunkLen]
			if got := isCollectionsMinLZSIMD(t, chunk); got != tc.wantSIMD {
				t.Fatalf("TCAM v5(%d B) SIMD=%v want %v", tc.size, got, tc.wantSIMD)
			}
			var scratch tcamV5DecodeScratch
			dec, err := decompressTCAMV5PayloadMinLZ(framed, uint32(len(raw)), &scratch)
			if err != nil {
				t.Fatalf("decompressTCAMV5PayloadMinLZ: %v", err)
			}
			if !bytes.Equal(dec, raw) {
				t.Fatalf("TCAM v5 round-trip mismatch")
			}
		})

		t.Run("TextV3TCA/"+tc.name, func(t *testing.T) {
			raw := bytes.Repeat([]byte("text-v3-positions-lexicon-compressible-entry-0123-"), tc.size/50+1)[:tc.size]
			comp, err := textV3MinLZCompress(nil, raw)
			if err != nil {
				t.Fatalf("textV3MinLZCompress: %v", err)
			}
			if got := isCollectionsMinLZSIMD(t, comp); got != tc.wantSIMD {
				t.Fatalf("textV3MinLZCompress(%d B) SIMD=%v want %v", tc.size, got, tc.wantSIMD)
			}
			dec, err := textV3MinLZDecompress(nil, comp)
			if err != nil {
				t.Fatalf("textV3MinLZDecompress: %v", err)
			}
			if !bytes.Equal(dec, raw) {
				t.Fatalf("textV3MinLZ round-trip mismatch")
			}
		})
	}
}
