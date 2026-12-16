package collections

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func TestRowSecondaryReadSnapshot(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mgr := NewCollectionManager(db)
	t.Cleanup(func() { _ = mgr.Close() })
	pk := RowColumnDef{Name: "id", Type: RowColInt64, PrimaryKey: true}
	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "items",
		Options: CollectionOptions{
			Engine: EngineRow, DocumentFormat: DocumentFormatTemplateV1,
			RowSchema: &RowSchema{OrderedPrimaryKeyIDs: true, Columns: []RowColumnDef{
				pk, {Name: "bucket", Type: RowColInt64}, {Name: "payload", Type: RowColBytes},
			}},
		},
		Indexes: []IndexDefinition{{
			Name: "items_bucket_id", Field: "bucket", ValueType: IndexValueBSONOrderedV2,
			Components: []IndexComponent{
				{Field: "bucket", Direction: IndexDirectionAscending}, {Field: "id", Direction: IndexDirectionAscending},
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatal(err)
	}
	keys := []int64{math.MinInt64, -123, 0, math.MaxInt64}
	ids := make([][]byte, len(keys))
	rows := make([][]RowValue, len(keys))
	for i, key := range keys {
		id, err := EncodeRowPrimaryKeyID(pk, RowInt64(key))
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
		bucket := int64(-8)
		if key == 0 {
			bucket = 9
		}
		rows[i] = []RowValue{RowInt64(key), RowInt64(bucket), RowBytes([]byte{byte(i), 0xff})}
	}
	if _, err := col.InsertRowBatch(ids, rows); err != nil {
		t.Fatal(err)
	}
	bounds := RowSecondaryRange{
		PrefixField: "bucket", PrimaryField: "id", Prefix: -8,
		Lower: math.MinInt64, Upper: math.MaxInt64, LowerInclusive: true, UpperInclusive: true,
	}
	open := func(fields ...string) *RowSecondaryRead {
		t.Helper()
		read, err := col.OpenRowSecondaryRead(bounds, fields)
		if err != nil || read == nil {
			t.Fatalf("open %v: read=%v err=%v", fields, read, err)
		}
		t.Cleanup(func() {
			if err := read.Close(); err != nil {
				t.Error(err)
			}
		})
		return read
	}
	covered := open("bucket", "id")
	payload := open("bucket", "id", "payload")

	// Change both the indexed value and payload, then remove the index while
	// the readers still own their original snapshot.
	changed, _, err := col.PatchRow(ids[1], []RowFieldPatch{
		{Column: "bucket", Value: RowInt64(9)}, {Column: "payload", Value: RowBytes([]byte{0xee})},
	})
	if err != nil || !changed {
		t.Fatalf("patch changed=%v err=%v", changed, err)
	}
	if _, err := col.DropIndex("items_bucket_id"); err != nil {
		t.Fatal(err)
	}
	if read, err := col.OpenRowSecondaryRead(bounds, []string{"id"}); read != nil || err != nil {
		t.Fatalf("new read after drop=%v err=%v", read, err)
	}
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		read *RowSecondaryRead
		docs int
	}{
		{"covered", covered, 0}, {"payload", payload, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []int64
			docs, err := tc.read.Visit(ctx, func(row []ProjectedScalar) error {
				if row[0].Kind != ProjectedScalarInt64 || row[0].Int64 != -8 || row[1].Kind != ProjectedScalarInt64 {
					t.Fatalf("unexpected row %v", row)
				}
				if tc.docs > 0 {
					want := byte(len(got))
					if want >= 2 {
						want++
					}
					if row[2].Kind != ProjectedScalarBytes || !bytes.Equal(row[2].Bytes, []byte{want, 0xff}) {
						t.Fatalf("payload %x, want %02xff", row[2].Bytes, want)
					}
				}
				got = append(got, row[1].Int64)
				return nil
			})
			if err != nil || docs != tc.docs || !slices.Equal(got, []int64{math.MinInt64, -123, math.MaxInt64}) {
				t.Fatalf("rows=%v docs=%d err=%v", got, docs, err)
			}
		})
	}

	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	emitted := 0
	if docs, err := payload.Visit(canceled, func([]ProjectedScalar) error {
		emitted++
		cancel()
		return nil
	}); docs != 1 || emitted != 1 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled visit read=%d emitted=%d err=%v", docs, emitted, err)
	}
	lastRow, cancelLast := context.WithCancel(ctx)
	defer cancelLast()
	emitted = 0
	if docs, err := payload.Visit(lastRow, func([]ProjectedScalar) error {
		emitted++
		if emitted == 3 {
			cancelLast()
		}
		return nil
	}); docs != 3 || emitted != 3 || !errors.Is(err, context.Canceled) {
		t.Fatalf("final row canceled read=%d emitted=%d err=%v", docs, emitted, err)
	}
	stop := errors.New("stop secondary projection")
	if _, err := covered.Visit(ctx, func([]ProjectedScalar) error { return stop }); !errors.Is(err, stop) {
		t.Fatalf("callback error=%v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true})
	if _, err := covered.Visit(ctx, func([]ProjectedScalar) error {
		t.Fatal("emitted after RLS activation")
		return nil
	}); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("visit after RLS activation: %v", err)
	}
}
