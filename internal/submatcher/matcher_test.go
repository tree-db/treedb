package submatcher

import (
	"fmt"
	"slices"
	"sync"
	"testing"
)

func naiveMatches(sub Subscription, ev Event) bool {
	evColl := ev.routingScope()
	if sub.ExactCollection != "" && evColl != sub.ExactCollection {
		return false
	}
	if sub.PrefixCollection != "" && (len(evColl) < len(sub.PrefixCollection) || evColl[:len(sub.PrefixCollection)] != sub.PrefixCollection) {
		return false
	}
	if ev.IsLifecycle {
		return true
	}
	for _, c := range sub.Clauses {
		if len(c.Values) == 0 {
			continue
		}
		if c.Negate {
			switch c.Attr {
			case AttrOpType:
				if ev.OperationType != "" && slices.Contains(c.Values, StringKey(ev.OperationType)) {
					return false
				}
			case AttrCollection:
				if ev.Collection != "" && slices.Contains(c.Values, StringKey(ev.Collection)) {
					return false
				}
			}
			continue
		}
		switch c.Attr {
		case AttrOpType:
			if ev.OperationType != "" && !slices.Contains(c.Values, StringKey(ev.OperationType)) {
				return false
			}
		case AttrCollection:
			if ev.Collection != "" && !slices.Contains(c.Values, StringKey(ev.Collection)) {
				return false
			}
		case AttrDatabase:
			if ev.Database != "" && !slices.Contains(c.Values, StringKey(ev.Database)) {
				return false
			}
		case AttrDocID:
			if ev.HasDocID && !slices.Contains(c.Values, ev.DocID) {
				return false
			}
		case AttrFullDocField:
			if ev.OperationType == "update" && !sub.FullDocumentUpdateLookup {
				// Without updateLookup, delivered update events have fullDocument=nil.
				continue
			}
			found := false
			hasComplex := false
			for _, ef := range ev.FullDocFields {
				if ef.Field != c.Field {
					continue
				}
				if ef.HasComplex {
					hasComplex = true
					break
				}
				for _, v := range ef.Values {
					if slices.Contains(c.Values, v) {
						found = true
						break
					}
				}
			}
			if !hasComplex && !found {
				return false
			}
		}
	}
	return true
}

func TestSubmatcherSoundnessRules(t *testing.T) {
	m := NewMatcher(1)

	// Sub 1: insert/update with fullDocument.status == "ok" and updateLookup=true.
	m.Upsert(Subscription{
		ID:                       1,
		ExactCollection:          "orders",
		FullDocumentUpdateLookup: true,
		Clauses: []Clause{
			{Attr: AttrFullDocField, Field: "status", Values: []ScalarKey{StringKey("ok")}},
		},
	})
	// Sub 2: default update (no updateLookup) with fullDocument.status == "ok" (must stay candidate on update!).
	m.Upsert(Subscription{
		ID:                       2,
		ExactCollection:          "orders",
		FullDocumentUpdateLookup: false,
		Clauses: []Clause{
			{Attr: AttrFullDocField, Field: "status", Values: []ScalarKey{StringKey("ok")}},
		},
	})
	// Sub 3: negative opType == "delete".
	m.Upsert(Subscription{
		ID:               3,
		PrefixCollection: "ord",
		Clauses: []Clause{
			{Attr: AttrOpType, Values: []ScalarKey{StringKey("delete")}, Negate: true},
		},
	})
	// Sub 4: array tag "urgent" & numeric code 200.
	m.Upsert(Subscription{
		ID:              4,
		ExactCollection: "orders",
		Clauses: []Clause{
			{Attr: AttrFullDocField, Field: "tag", Values: []ScalarKey{StringKey("urgent")}},
			{Attr: AttrFullDocField, Field: "code", Values: []ScalarKey{IntKey(200)}},
		},
	})

	// Rule 1: at fan-out time (FullDocAfterLookup==false), update events must keep
	// ALL watchers (including updateLookup=true) as candidates because delivery-time
	// lookup may observe a newer document than the committed event.
	updFanout := Event{
		OperationType: "update",
		Collection:    "orders",
		FullDocFields: []EventField{{Field: "status", Values: []ScalarKey{StringKey("bad")}}},
	}
	gotFanout := m.Match(updFanout)
	if !slices.Contains(gotFanout, 1) || !slices.Contains(gotFanout, 2) || !slices.Contains(gotFanout, 3) {
		t.Fatalf("update fan-out must keep updateLookup watcher 1: got=%v", gotFanout)
	}
	// After lookup (FullDocAfterLookup==true), updateLookup=true may be pruned while default stays candidate.
	updLookup := Event{
		OperationType:      "update",
		Collection:         "orders",
		FullDocAfterLookup: true,
		FullDocFields:      []EventField{{Field: "status", Values: []ScalarKey{StringKey("bad")}}},
	}
	got := m.Match(updLookup)
	if slices.Contains(got, 1) || !slices.Contains(got, 2) || !slices.Contains(got, 3) {
		t.Fatalf("post-lookup update soundness mismatch: got=%v", got)
	}

	// Rule 2: lifecycle event ignores opType/fullDocument filters and routes by exact/prefix scope equality.
	inv := Event{OperationType: "invalidate", ScopeKey: "orders", Collection: "orders", IsLifecycle: true}
	gotInv := m.Match(inv)
	wantInv := []uint32{1, 2, 4} // Sub 3 watches prefix "ord", NOT exact "orders"
	if !slices.Equal(gotInv, wantInv) {
		t.Fatalf("invalidate exact routing got=%v want=%v", gotInv, wantInv)
	}
	// Repeated EventFields preserve earlier matching values and HasComplex flags in both orders.
	rep1 := Event{
		OperationType: "insert",
		Collection:    "orders",
		FullDocFields: []EventField{
			{Field: "status", Values: []ScalarKey{StringKey("ok")}},
			{Field: "status", Values: []ScalarKey{StringKey("bad")}},
		},
	}
	if !slices.Contains(m.Match(rep1), 1) {
		t.Fatalf("repeated scalar EventField dropped match: got=%v", m.Match(rep1))
	}
	rep2 := Event{
		OperationType: "insert",
		Collection:    "orders",
		FullDocFields: []EventField{
			{Field: "status", HasComplex: true},
			{Field: "status", Values: []ScalarKey{StringKey("bad")}},
		},
	}
	if !slices.Contains(m.Match(rep2), 1) {
		t.Fatalf("repeated complex EventField dropped match: got=%v", m.Match(rep2))
	}

	// Separate ScopeKey ("db.orders") from presented Mongo ns.coll ("orders").
	m.Upsert(Subscription{
		ID:              5,
		ExactCollection: "db.orders",
		Clauses:         []Clause{{Attr: AttrCollection, Values: []ScalarKey{StringKey("orders")}}},
	})
	m.Upsert(Subscription{
		ID:              6,
		ExactCollection: "db.orders",
		Clauses:         []Clause{{Attr: AttrCollection, Values: []ScalarKey{StringKey("orders")}, Negate: true}},
	})
	sepEv := Event{OperationType: "insert", ScopeKey: "db.orders", Collection: "orders"}
	gotSep := m.Match(sepEv)
	if !slices.Contains(gotSep, 5) || slices.Contains(gotSep, 6) {
		t.Fatalf("ScopeKey vs ns.coll mismatch: got=%v", gotSep)
	}

	// Rule 3: array element + canonicalized float64(200.0) matches Sub 4.
	codeKey, ok := CanonicalScalar(float64(200.0))
	if !ok || codeKey != IntKey(200) {
		t.Fatalf("CanonicalScalar(200.0)=(%v,%v)", codeKey, ok)
	}
	if _, ok := CanonicalScalar(200.5); ok {
		t.Fatal("non-integral float should return ok=false")
	}
	ins := Event{
		OperationType: "insert",
		Collection:    "orders",
		FullDocFields: []EventField{
			{Field: "tag", Values: []ScalarKey{StringKey("info"), StringKey("urgent")}},
			{Field: "code", Values: []ScalarKey{codeKey}},
		},
	}
	gotIns := m.Match(ins)
	if !slices.Contains(gotIns, 4) || slices.Contains(gotIns, 1) {
		t.Fatalf("array/numeric match mismatch: got=%v", gotIns)
	}

	// Delete event excludes Sub 3.
	del := Event{OperationType: "delete", Collection: "orders"}
	gotDel := m.Match(del)
	if slices.Contains(gotDel, 3) {
		t.Fatalf("negative opType failed to exclude sub 3: got=%v", gotDel)
	}

	// Complex field keeps Sub 4 as candidate (0 false negatives).
	complexIns := Event{
		OperationType: "insert",
		Collection:    "orders",
		FullDocFields: []EventField{
			{Field: "tag", HasComplex: true},
			{Field: "code", HasComplex: true},
		},
	}
	if !slices.Contains(m.Match(complexIns), 4) {
		t.Fatal("complex field dropped sub 4")
	}
}

func TestSubmatcherThresholdAndConcurrency(t *testing.T) {
	m := NewMatcher(16)
	for i := uint32(1); i <= 15; i++ {
		m.Upsert(Subscription{ID: i, ExactCollection: "other"})
	}
	// Below threshold (15 < 16): ordinary events return all active IDs, lifecycle events enforce scope.
	if got := len(m.Match(Event{Collection: "orders"})); got != 15 {
		t.Fatalf("below threshold len=%d want 15", got)
	}
	if got := m.Match(Event{OperationType: "invalidate", ScopeKey: "orders", IsLifecycle: true}); len(got) != 0 {
		t.Fatalf("below threshold lifecycle leaked out-of-scope subs: got=%v", got)
	}

	// Lifecycle parity: unscoped, exact-only, prefix-only, and dual-scope watches.
	lm := NewMatcher(1)
	lm.Upsert(Subscription{ID: 1})                                                        // unscoped
	lm.Upsert(Subscription{ID: 2, ExactCollection: "db.orders"})                          // exact-only
	lm.Upsert(Subscription{ID: 3, PrefixCollection: "db."})                               // prefix-only
	lm.Upsert(Subscription{ID: 4, ExactCollection: "db.orders", PrefixCollection: "db."}) // dual-scope
	if got := lm.Match(Event{OperationType: "dropDatabase", ScopeKey: "db.", IsLifecycle: true}); !slices.Equal(got, []uint32{3, 4}) {
		t.Fatalf("dropDatabase db. got=%v want [3 4]", got)
	}
	if got := lm.Match(Event{OperationType: "dropDatabase", ScopeKey: "db.orders", IsLifecycle: true}); len(got) != 0 {
		t.Fatalf("dropDatabase db.orders got=%v want []", got)
	}
	if got := lm.Match(Event{OperationType: "invalidate", ScopeKey: "db.", IsLifecycle: true}); !slices.Equal(got, []uint32{3, 4}) {
		t.Fatalf("invalidate db. got=%v want [3 4]", got)
	}
	if got := lm.Match(Event{OperationType: "invalidate", ScopeKey: "db.orders", IsLifecycle: true}); !slices.Equal(got, []uint32{2, 4}) {
		t.Fatalf("invalidate db.orders got=%v want [2 4]", got)
	}
	m.Upsert(Subscription{ID: 16, ExactCollection: "orders"})
	// At threshold (16): scopes down to ID 16.
	if got := m.Match(Event{Collection: "orders"}); !slices.Equal(got, []uint32{16}) {
		t.Fatalf("at threshold got=%v want [16]", got)
	}

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(base uint32) {
			defer wg.Done()
			for i := uint32(0); i < 32; i++ {
				id := 100 + base*32 + i
				m.Upsert(Subscription{ID: id, ExactCollection: "orders"})
				_ = m.Match(Event{OperationType: "insert", Collection: "orders"})
				if i%4 == 0 {
					m.Remove(id)
				}
			}
		}(uint32(g))
	}
	wg.Wait()
}

func FuzzSubmatcherCNFParity(f *testing.F) {
	f.Add(uint8(0), uint8(1), uint8(2), uint8(0), true)
	f.Add(uint8(1), uint8(0), uint8(1), uint8(1), false)
	ops := []string{"insert", "update", "replace", "delete"}
	colls := []string{"orders", "users", "audit"}
	vals := []string{"ok", "bad", "urgent"}
	f.Fuzz(func(t *testing.T, opIdx, collIdx, valIdx, mode uint8, updateLookup bool) {
		m := NewMatcher(1)
		sub := Subscription{
			ID:                       1,
			ExactCollection:          colls[int(collIdx)%len(colls)],
			FullDocumentUpdateLookup: updateLookup,
			Clauses: []Clause{
				{Attr: AttrOpType, Values: []ScalarKey{StringKey(ops[int(opIdx)%len(ops)])}, Negate: mode&1 == 1},
				{Attr: AttrFullDocField, Field: "status", Values: []ScalarKey{StringKey(vals[int(valIdx)%len(vals)])}},
			},
		}
		m.Upsert(sub)
		ev := Event{
			OperationType: ops[int((opIdx+mode)%uint8(len(ops)))],
			Collection:    colls[int((collIdx+(mode>>1))%uint8(len(colls)))],
			FullDocFields: []EventField{{Field: "status", Values: []ScalarKey{StringKey(vals[int((valIdx+(mode>>2))%uint8(len(vals)))])}}},
			IsLifecycle:   mode&8 != 0,
		}
		got := slices.Contains(m.Match(ev), 1)
		want := naiveMatches(sub, ev)
		if want && !got {
			t.Fatalf("FALSE NEGATIVE: sub=%+v ev=%+v", sub, ev)
		}
	})
}

func BenchmarkSubmatcher_1000Watchers(b *testing.B) {
	const numWatchers = 1000
	m := NewMatcher(16)
	subs := make([]Subscription, numWatchers)
	for i := 0; i < numWatchers; i++ {
		sub := Subscription{
			ID:                       uint32(i + 1),
			ExactCollection:          fmt.Sprintf("col-%d", i%20),
			FullDocumentUpdateLookup: true,
			Clauses: []Clause{
				{Attr: AttrFullDocField, Field: "status", Values: []ScalarKey{StringKey(fmt.Sprintf("s-%d", i%7))}},
			},
		}
		subs[i] = sub
		m.Upsert(sub)
	}
	ev := Event{
		OperationType: "insert",
		Collection:    "col-7",
		FullDocFields: []EventField{{Field: "status", Values: []ScalarKey{StringKey("s-3")}}},
	}
	b.Run("NaiveLinearScan", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			hits := 0
			for _, sub := range subs {
				if naiveMatches(sub, ev) {
					hits++
				}
			}
			if hits != 7 {
				b.Fatalf("hits=%d", hits)
			}
		}
	})
	b.Run("RoaringCNF", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			got := m.Match(ev)
			if len(got) != 7 {
				b.Fatalf("hits=%d want 7", len(got))
			}
		}
	})
}
