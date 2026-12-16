package collections

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func newBSONFirstLeafProjector(tb testing.TB, paths ...string) *RowFieldProjector {
	tb.Helper()
	root, err := buildProjectorTrie(paths)
	if err != nil {
		tb.Fatal(err)
	}
	p := &RowFieldProjector{format: DocumentFormatBSON, numPaths: len(paths), root: root}
	tb.Cleanup(func() { _ = p.Close() })
	return p
}

func TestBSONFirstLeafSingleAndMultiple(t *testing.T) {
	raw := mustBSONCollectionDocument(t, bson.D{
		{Key: "id", Value: int32(1)},
		{Key: "id", Value: int32(2)},
		{Key: "bucket", Value: int32(3)},
		{Key: "payload", Value: bson.Binary{Data: []byte{4}}},
	})
	for _, paths := range [][]string{{"id"}, {"id", "bucket", "payload"}} {
		p := newBSONFirstLeafProjector(t, paths...)
		out := make([]ProjectedScalar, len(paths))
		if ok, err := p.Extract(raw, out); err != nil || !ok {
			t.Fatalf("Extract(%v) = %t, %v", paths, ok, err)
		}
		if out[0].Kind != ProjectedScalarInt64 || out[0].Int64 != 1 {
			t.Errorf("Extract(%v) id = %+v, want 1", paths, out[0])
		}
		if len(paths) > 1 && (out[1].Kind != ProjectedScalarInt64 || out[1].Int64 != 3 || out[2].Kind != ProjectedScalarOther) {
			t.Errorf("Extract(%v) later slots = %+v", paths, out[1:])
		}
	}
}

func TestBSONFirstLeafAgainstRawLookup(t *testing.T) {
	p := newBSONFirstLeafProjector(t, "id", "bucket", "payload", "id", "missing")
	out := make([]ProjectedScalar, 5)
	rng := rand.New(rand.NewPCG(384, 324))
	bucket := bson.E{Key: "bucket", Value: int32(3)}
	payload := bson.E{Key: "payload", Value: bson.Binary{Data: []byte{4}}}
	for _, tc := range []struct {
		name    string
		entries bson.D
	}{
		{"reverse", bson.D{{Key: "id", Value: int32(2)}, payload, {Key: "id", Value: int32(1)}}},
		{"null first", bson.D{{Key: "id", Value: nil}, {Key: "id", Value: int32(2)}, payload}},
		{"wrong type second", bson.D{{Key: "id", Value: int32(1)}, {Key: "id", Value: "two"}, payload}},
		{"document first", bson.D{{Key: "id", Value: bson.D{{Key: "nested", Value: true}}}, {Key: "id", Value: int32(2)}, payload}},
		{"other first", bson.D{payload, {Key: "id", Value: bson.A{true}}, {Key: "id", Value: int32(2)}}},
		{"string first", bson.D{payload, {Key: "id", Value: "first"}, {Key: "id", Value: "second"}}},
		{"missing after reuse", bson.D{payload}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := append(bson.D{{Key: "unrelated", Value: true}}, tc.entries...)
			doc = append(doc, bucket)
			for visit := range 20 {
				if visit != 0 {
					rng.Shuffle(len(doc), func(i, j int) { doc[i], doc[j] = doc[j], doc[i] })
				}
				raw := bson.Raw(mustBSONCollectionDocument(t, doc))
				if ok, err := p.Extract(raw, out); err != nil || !ok {
					t.Fatalf("Extract = %t, %v", ok, err)
				}
				id := raw.Lookup("id")
				for _, slot := range []int{0, 3} {
					got := out[slot]
					switch id.Type {
					case 0:
						if got.Kind != ProjectedScalarMissing {
							t.Fatalf("missing id in slot %d: %+v", slot, got)
						}
					case bson.TypeNull:
						if got.Kind != ProjectedScalarNull {
							t.Fatalf("null id in slot %d: %+v", slot, got)
						}
					case bson.TypeInt32:
						if got.Kind != ProjectedScalarInt64 || got.Int64 != int64(id.Int32()) {
							t.Fatalf("id in slot %d = %+v, want %d", slot, got, id.Int32())
						}
					case bson.TypeString:
						if got.Kind != ProjectedScalarString || string(got.Bytes) != id.StringValue() {
							t.Fatalf("id in slot %d = %+v, want %q", slot, got, id.StringValue())
						}
					default:
						if got.Kind != ProjectedScalarOther {
							t.Fatalf("other id (%s) in slot %d: %+v", id.Type, slot, got)
						}
					}
				}
				if out[1].Kind != ProjectedScalarInt64 || out[1].Int64 != 3 || out[2].Kind != ProjectedScalarOther || out[4].Kind != ProjectedScalarMissing {
					t.Fatalf("bucket, payload, or missing slot changed: %+v", out)
				}
			}
		})
	}
}

func TestBSONFirstLeafNestedControls(t *testing.T) {
	raw := mustBSONCollectionDocument(t, bson.D{
		{Key: "root", Value: int32(1)},
		{Key: "root", Value: bson.D{
			{Key: "child", Value: int32(2)},
			{Key: "child", Value: int32(3)},
			{Key: "tail", Value: int32(4)},
		}},
	})
	p := newBSONFirstLeafProjector(t, "root", "root.child", "root.tail")
	var out [3]ProjectedScalar
	if ok, err := p.Extract(raw, out[:]); err != nil || !ok {
		t.Fatalf("Extract = %t, %v", ok, err)
	}
	if out[0].Kind != ProjectedScalarOther || out[1].Kind != ProjectedScalarInt64 || out[1].Int64 != 3 ||
		out[2].Kind != ProjectedScalarInt64 || out[2].Int64 != 4 {
		t.Fatalf("mixed parent and nested slots changed: %+v", out)
	}
}

func TestBSONFirstLeafMalformedTail(t *testing.T) {
	raw := mustBSONCollectionDocument(t, bson.D{
		{Key: "id", Value: int32(1)},
		{Key: "id", Value: "malformed"},
		{Key: "bucket", Value: int32(3)},
	})
	start := bytes.Index(raw, []byte("malformed\x00"))
	if start < 0 {
		t.Fatal("encoded duplicate string is missing")
	}
	raw[start+len("malformed")] = 1 // Preserve the encoded length and corrupt the duplicate string terminator.
	single := newBSONFirstLeafProjector(t, "id")
	multiple := newBSONFirstLeafProjector(t, "id", "bucket")
	var out [2]ProjectedScalar
	if ok, err := single.Extract(raw, out[:]); err != nil || !ok || out[0].Int64 != 1 {
		t.Fatalf("resolved projection should stop early: %t, %v, %+v", ok, err, out)
	}
	if ok, err := multiple.Extract(raw, out[:]); err == nil || ok {
		t.Fatalf("malformed element visited before all slots resolve: %t, %v", ok, err)
	}
}

func BenchmarkBSONFirstLeaf(b *testing.B) {
	for _, name := range []string{"clean", "duplicate"} {
		b.Run(name, func(b *testing.B) {
			doc := bson.D{{Key: "id", Value: int32(1)}}
			if name == "duplicate" {
				doc = append(doc, bson.E{Key: "id", Value: int32(2)})
			}
			doc = append(doc,
				bson.E{Key: "bucket", Value: int32(3)},
				bson.E{Key: "payload", Value: bson.Binary{Data: []byte{4}}},
			)
			raw := mustBSONCollectionDocument(b, doc)
			p := newBSONFirstLeafProjector(b, "id", "bucket", "payload")
			var out [3]ProjectedScalar
			b.ReportAllocs()
			for b.Loop() {
				if ok, err := p.Extract(raw, out[:]); err != nil || !ok {
					b.Fatalf("Extract = %t, %v", ok, err)
				}
			}
		})
	}
}
