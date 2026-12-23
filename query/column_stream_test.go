package query

import (
	"context"
	"errors"
	"testing"

	"treedb.dev/collections"
)

func TestStreamColumnBatches_ValidationAndEncoding(t *testing.T) {
	ctx := context.Background()

	// Nil collection -> ErrColumnStreamUnsupported with zero emits.
	emits := 0
	err := StreamColumnBatches(ctx, ColumnStreamRequest{
		Columns: []ColumnStreamColumn{{Name: "a", OutputName: "a", SQLType: "BIGINT", Kind: ColumnBatchInt64}},
		Limit:   -1,
	}, func(*ColumnBatch) error {
		emits++
		return nil
	})
	if !errors.Is(err, ErrColumnStreamUnsupported) {
		t.Fatalf("nil collection err=%v want ErrColumnStreamUnsupported", err)
	}
	if emits != 0 {
		t.Fatalf("emits=%d want 0", emits)
	}

	// Empty columns -> ErrColumnStreamUnsupported.
	col, cleanup := buildAlwaysTrueZoneQueryCollection(t, 1, 8, false)
	defer cleanup()

	err = StreamColumnBatches(ctx, ColumnStreamRequest{
		Collection: col,
		Limit:      -1,
	}, func(*ColumnBatch) error {
		emits++
		return nil
	})
	if !errors.Is(err, ErrColumnStreamUnsupported) {
		t.Fatalf("empty columns err=%v want ErrColumnStreamUnsupported", err)
	}
	if emits != 0 {
		t.Fatalf("emits=%d want 0", emits)
	}

	// Limit == 0 -> nil, zero emits.
	err = StreamColumnBatches(ctx, ColumnStreamRequest{
		Collection: col,
		Columns:    []ColumnStreamColumn{{Name: "CounterID", OutputName: "CounterID", SQLType: "BIGINT", Kind: ColumnBatchInt64}},
		Limit:      0,
	}, func(*ColumnBatch) error {
		emits++
		return nil
	})
	if err != nil {
		t.Fatalf("limit=0 err=%v want nil", err)
	}
	if emits != 0 {
		t.Fatalf("limit=0 emits=%d want 0", emits)
	}

	// Mismatched ColumnBatchKind (signedness mismatch) -> ErrColumnStreamUnsupported with zero emits.
	err = StreamColumnBatches(ctx, ColumnStreamRequest{
		Collection: col,
		Columns:    []ColumnStreamColumn{{Name: "CounterID", OutputName: "CounterID", SQLType: "UBIGINT", Kind: ColumnBatchUint64}},
		Limit:      -1,
	}, func(*ColumnBatch) error {
		emits++
		return nil
	})
	if !errors.Is(err, ErrColumnStreamUnsupported) {
		t.Fatalf("mismatched kind err=%v want ErrColumnStreamUnsupported", err)
	}
	if emits != 0 {
		t.Fatalf("mismatched kind emits=%d want 0", emits)
	}

	// Unit test encodeBytesChunk Arrow offsets & LSB-first validity.
	var dst ColumnVector
	var buf columnStreamColBuf
	dst.Name = "raw"
	dst.Kind = ColumnBatchBytes
	src := &collections.ProjectedColumnSlice{
		Bytes: [][]byte{[]byte("ab"), nil, []byte("cde"), {}},
		Valid: []bool{true, false, true, true},
	}
	if err := encodeBytesChunk(&dst, &buf, src, nil, src.Valid, nil, 0, 4, 4); err != nil {
		t.Fatalf("encodeBytesChunk: %v", err)
	}
	if !dst.HasNulls {
		t.Fatalf("expected HasNulls=true")
	}
	// Validity bits LSB-first: row 0=1, row 1=0, row 2=1, row 3=1 => 0b1101 = 0x0d
	if len(dst.Validity) != 1 || dst.Validity[0] != 0x0d {
		t.Fatalf("validity=%v want [0x0d]", dst.Validity)
	}
	wantOff := []int32{0, 2, 2, 5, 5}
	for i, w := range wantOff {
		if dst.Offsets[i] != w {
			t.Fatalf("offsets[%d]=%d want %d (all=%v)", i, dst.Offsets[i], w, dst.Offsets)
		}
	}
	if string(dst.Data) != "abcde" {
		t.Fatalf("data=%q want %q", string(dst.Data), "abcde")
	}
}
