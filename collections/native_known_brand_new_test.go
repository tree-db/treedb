package collections

import (
	"errors"
	"fmt"
	"testing"
)

func TestNativeKnownBrandNewDomainPredicate(t *testing.T) {
	cases := []struct {
		domain string
		want   bool
	}{
		{domain: "primary", want: true},
		{domain: "index-state", want: true},
		{domain: "index/email", want: true},
		{domain: "index/city", want: true},
		{domain: "index_state", want: false},
		{domain: "templates", want: false},
		{domain: "column/manifest", want: false},
		{domain: "vector/graph", want: false},
		{domain: "", want: false},
	}
	for _, tc := range cases {
		if got := nativeKnownBrandNewDomain(tc.domain); got != tc.want {
			t.Errorf("nativeKnownBrandNewDomain(%q) = %v, want %v", tc.domain, got, tc.want)
		}
	}
}

func TestNativeBulkInsertIndexStateKnownBrandNewSafety(t *testing.T) {
	_, manager, cols := openNativePrepareSingleFixture(t, []CollectionMeta{
		{
			Name: "users_kbn",
			Indexes: []IndexDefinition{
				{Name: "email", Field: "email", ValueType: IndexValueString, Unique: true},
				{Name: "city", Field: "city", ValueType: IndexValueString},
			},
		},
	})
	col := cols[0]

	makeBatch := func(indices []int) (ids, docs [][]byte) {
		ids = make([][]byte, len(indices))
		docs = make([][]byte, len(indices))
		for i, idx := range indices {
			ids[i] = []byte(fmt.Sprintf("doc/%06d", idx))
			docs[i] = []byte(fmt.Sprintf(`{"email":"u%06d@example.com","city":"c%d"}`, idx, idx%5))
		}
		return ids, docs
	}

	assertIndexStateLen := func(want int) {
		t.Helper()
		capRead, err := manager.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("capture: %v", err)
		}
		defer func() { _ = capRead.Close() }()
		dom, ok := capRead.collection.domains.Get("index-state")
		if !ok || dom == nil || dom.pending == nil {
			t.Fatalf("missing pending index-state domain: ok=%v dom=%v", ok, dom)
		}
		if got := dom.pending.Len(); got != want {
			t.Fatalf("index-state pending Len() = %d, want %d", got, want)
		}
		prim, ok := capRead.collection.domains.Get("primary")
		if !ok || prim == nil || prim.pending == nil {
			t.Fatalf("missing pending primary domain: ok=%v dom=%v", ok, prim)
		}
		if got := prim.pending.Len(); got != want {
			t.Fatalf("primary pending Len() = %d, want %d", got, want)
		}
	}

	assertUniqueLookup := func(email, wantID string) {
		t.Helper()
		got, err := col.FindByIndex("email", email)
		if err != nil {
			t.Fatalf("FindByIndex(email, %q): %v", email, err)
		}
		if wantID == "" {
			if len(got) != 0 {
				t.Fatalf("FindByIndex(email, %q) = %q, want empty", email, got)
			}
			return
		}
		if len(got) != 1 || string(got[0]) != wantID {
			t.Fatalf("FindByIndex(email, %q) = %q, want [%q]", email, got, wantID)
		}
	}

	// Batch 1 (serial path, < 1500 total domain rows): even indices 0..198.
	even := make([]int, 0, 100)
	for i := 0; i < 200; i += 2 {
		even = append(even, i)
	}
	ids1, docs1 := makeBatch(even)
	if _, err := col.InsertBatch(ids1, docs1); err != nil {
		t.Fatalf("batch 1 InsertBatch: %v", err)
	}
	assertIndexStateLen(len(even))

	// Batch 2 (serial path, interleaved brand-new keys): odd indices 1..199.
	// Exercises knownBrandNew=true on index-state with keys strictly < maxKey.
	odd := make([]int, 0, 100)
	for i := 1; i < 200; i += 2 {
		odd = append(odd, i)
	}
	ids2, docs2 := makeBatch(odd)
	if _, err := col.InsertBatch(ids2, docs2); err != nil {
		t.Fatalf("batch 2 InsertBatch: %v", err)
	}
	assertIndexStateLen(200)
	assertUniqueLookup("u000001@example.com", "doc/000001")
	assertUniqueLookup("u000198@example.com", "doc/000198")

	// Batch 3 (parallel prepare path, >= 1500 total domain rows across
	// primary + index-state + 2 secondary indexes): 450 docs => 1800 domain rows.
	large := make([]int, 0, 450)
	for i := 200; i < 650; i++ {
		large = append(large, i)
	}
	ids3, docs3 := makeBatch(large)
	if _, err := col.InsertBatch(ids3, docs3); err != nil {
		t.Fatalf("batch 3 InsertBatch: %v", err)
	}
	assertIndexStateLen(650)
	assertUniqueLookup("u000512@example.com", "doc/000512")

	// Duplicate primary ID and duplicate unique index value must still fail.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("doc/000001"), []byte("doc/999001")},
		[][]byte{[]byte(`{"email":"dup1@example.com","city":"c0"}`), []byte(`{"email":"dup2@example.com","city":"c0"}`)},
	); !errors.Is(err, ErrDocumentExists) {
		t.Fatalf("duplicate primary ID err = %v, want %v", err, ErrDocumentExists)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("doc/999002")},
		[][]byte{[]byte(`{"email":"u000001@example.com","city":"c0"}`)},
	); !errors.Is(err, ErrUniqueIndexConflict) {
		t.Fatalf("duplicate unique email err = %v, want %v", err, ErrUniqueIndexConflict)
	}
	assertIndexStateLen(650)

	// Delete introduces tombstones on primary, index-state, and secondary indexes;
	// COWWriter must disable knownBrandNew automatically when w.hasTombstones is true.
	if err := col.Delete([]byte("doc/000042")); err != nil {
		t.Fatalf("Delete doc/000042: %v", err)
	}
	assertUniqueLookup("u000042@example.com", "")
	// Re-insert the deleted ID alongside a fresh ID with a new email.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("doc/000042"), []byte("doc/000700")},
		[][]byte{
			[]byte(`{"email":"reborn42@example.com","city":"c9"}`),
			[]byte(`{"email":"u000700@example.com","city":"c9"}`),
		},
	); err != nil {
		t.Fatalf("reinsert batch InsertBatch: %v", err)
	}
	assertUniqueLookup("u000042@example.com", "")
	assertUniqueLookup("reborn42@example.com", "doc/000042")
	assertUniqueLookup("u000700@example.com", "doc/000700")
	// Verify live index-state entry count matches live primary count (651).
	assertIndexStateLen(651)
	city9, err := col.FindByIndex("city", "c9")
	if err != nil {
		t.Fatalf("FindByIndex(city, c9): %v", err)
	}
	if len(city9) != 2 {
		t.Fatalf("FindByIndex(city, c9) len = %d (%q), want 2", len(city9), city9)
	}
}
