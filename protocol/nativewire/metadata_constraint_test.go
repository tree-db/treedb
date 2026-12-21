package nativewire

import (
	"testing"

	"treedb.dev/collections"
)

func TestEncodeDecodeIndexDefinitionConstraint(t *testing.T) {
	in := collections.IndexDefinition{
		Name:       "t_email_key",
		Field:      "email",
		ValueType:  collections.IndexValueString,
		Unique:     true,
		Sparse:     true,
		Constraint: true,
	}
	raw, err := encodeIndexDefinition(in)
	if err != nil {
		t.Fatalf("encodeIndexDefinition: %v", err)
	}
	out, err := decodeIndexDefinition(raw)
	if err != nil {
		t.Fatalf("decodeIndexDefinition: %v", err)
	}
	if !out.Constraint || !out.Unique || !out.Sparse || out.Name != in.Name || out.Field != in.Field {
		t.Fatalf("decoded IndexDefinition mismatch: got %+v, want %+v", out, in)
	}
}
