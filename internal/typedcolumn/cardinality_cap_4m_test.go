package typedcolumn

import (
	"slices"
	"testing"
)

func TestHighCardinalityCodeCap4M(t *testing.T) {
	// Ensure 4M-row compacted parts with >1,048,576 distinct dictionary codes
	// (up to maxCodeCardinality = 4,194,304) encode, decode, PFOR-roundtrip,
	// and aggregate cleanly while still rejecting maxCodeCardinality+1 fail-closed.
	const card = uint32((1 << 20) + 65536) // 1,114,112 > old 1<<20 cap
	if card > maxCodeCardinality {
		t.Fatalf("test cardinality %d exceeds maxCodeCardinality %d", card, maxCodeCardinality)
	}
	codes := []uint32{0, 1, 42, (1 << 20) - 1, 1 << 20, card - 1, 0, card - 1}

	gb := NewGranuleBuilder(Config{Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone})
	g, err := gb.BuildUint32Codes(codes, card)
	if err != nil {
		t.Fatalf("BuildUint32Codes(card=%d): %v", card, err)
	}
	var gr GranuleReader
	got, err := gr.DecodeUint32Codes(g)
	if err != nil {
		t.Fatalf("DecodeUint32Codes(card=%d): %v", card, err)
	}
	if !slices.Equal(got, codes) {
		t.Fatalf("decoded codes=%v want %v", got, codes)
	}

	pforPayload, err := EncodeUint32PFOR(codes, card)
	if err != nil {
		t.Fatalf("EncodeUint32PFOR(card=%d): %v", card, err)
	}
	gotPFOR, gotCard, err := DecodeUint32PFOR(pforPayload, len(codes))
	if err != nil {
		t.Fatalf("DecodeUint32PFOR(card=%d): %v", card, err)
	}
	if gotCard != card || !slices.Equal(gotPFOR, codes) {
		t.Fatalf("PFOR roundtrip card=%d codes=%v want card=%d codes=%v", gotCard, gotPFOR, card, codes)
	}

	var arena AggregateArena
	distinct, err := arena.ExactDistinctCodes([]EncodedGranule{g}, card)
	if err != nil {
		t.Fatalf("ExactDistinctCodes(card=%d): %v", card, err)
	}
	if distinct != 6 {
		t.Fatalf("ExactDistinctCodes=%d want 6", distinct)
	}

	if _, err := gb.BuildUint32Codes([]uint32{0}, maxCodeCardinality+1); err == nil {
		t.Fatalf("expected BuildUint32Codes to reject cardinality > maxCodeCardinality (%d)", maxCodeCardinality)
	}
	if _, err := EncodeUint32PFOR([]uint32{0}, maxCodeCardinality+1); err == nil {
		t.Fatalf("expected EncodeUint32PFOR to reject cardinality > maxCodeCardinality (%d)", maxCodeCardinality)
	}
}
