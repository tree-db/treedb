// Package submatcher implements a Goarbell-style CNF Roaring subscription
// pre-filter backed by internal/ordinalset for ChangeStream fan-out.
//
// Soundness contract (0 false negatives allowed):
//   - Callers MUST still run RLS, projection, and full residual $match
//     evaluation on every candidate subscription ID returned by Match.
//   - Positive fullDocument.<field> clauses are scoped separately for
//     insert/replace vs update+updateLookup so update watchers without
//     fullDocument:"updateLookup" are never falsely pruned.
//   - Negations (NotIn) are indexed ONLY on immutable top-level envelope
//     attributes (operationType and ns.coll), never on fullDocument.*.
//   - Lifecycle control events (invalidate, drop, rename, dropDatabase) are
//     filtered strictly by collection/prefix scope, bypassing $match clauses.
//   - Non-integral floats, complex/nested values, and unknown types mark the
//     event field as wildcard-present so all watchers on that field remain
//     candidates.
package submatcher

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/internal/ordinalset"
)

// DefaultActivationThreshold is the minimum number of active subscriptions
// before Roaring CNF indexing is used instead of returning all active IDs.
const DefaultActivationThreshold = 16

// Attr identifies an indexed subscription attribute.
type Attr uint8

const (
	AttrOpType Attr = iota + 1
	AttrCollection
	AttrDatabase
	AttrDocID
	// AttrFullDocField indexes top-level fullDocument.<field> positive clauses.
	// On update events, only watchers with FullDocumentUpdateLookup=true are
	// eligible to be pruned by these clauses.
	AttrFullDocField
)

// ScalarKey is a canonicalized scalar attribute value.
type ScalarKey struct {
	kind uint8 // 1=string, 2=int64
	str  string
	i64  int64
}

// StringKey returns a canonical string scalar key.
func StringKey(s string) ScalarKey {
	return ScalarKey{kind: 1, str: s}
}

// IntKey returns a canonical integer scalar key.
func IntKey(v int64) ScalarKey {
	return ScalarKey{kind: 2, i64: v}
}

// CanonicalScalar converts supported scalar Go types (string, signed/unsigned
// ints fitting in int64, and integral float64 fitting in int64) into a
// canonical ScalarKey. Unsupported or non-integral values return (zero, false).
func CanonicalScalar(v any) (ScalarKey, bool) {
	switch x := v.(type) {
	case string:
		return StringKey(x), true
	case int:
		return IntKey(int64(x)), true
	case int32:
		return IntKey(int64(x)), true
	case int64:
		return IntKey(x), true
	case uint32:
		return IntKey(int64(x)), true
	case uint64:
		if x > math.MaxInt64 {
			return ScalarKey{}, false
		}
		return IntKey(int64(x)), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || math.Trunc(x) != x {
			return ScalarKey{}, false
		}
		if x < float64(math.MinInt64) || x >= 9223372036854775808.0 {
			return ScalarKey{}, false
		}
		return IntKey(int64(x)), true
	default:
		return ScalarKey{}, false
	}
}

// Clause is a single CNF constraint on a subscription.
// Positive clauses match if the event contains any value in Values (OR).
// Negated clauses (Negate=true) are honored strictly on AttrOpType and
// AttrCollection; negations on any other attribute are ignored (wildcarded).
type Clause struct {
	Attr   Attr
	Field  string // used when Attr == AttrFullDocField
	Values []ScalarKey
	Negate bool
}

// Subscription describes one watcher's sound superset pre-filter.
type Subscription struct {
	ID                       uint32
	ExactCollection          string // if non-empty, only exact collection matches
	PrefixCollection         string // if non-empty, only collections with this prefix match
	FullDocumentUpdateLookup bool   // true if watcher delivers fullDocument on update
	Clauses                  []Clause
}

// EventField describes a single top-level fullDocument.<field> extracted from
// an event. Scalar/array values are placed in Values; if the field contains a
// nested/complex/non-integral value, HasComplex must be true so watchers
// constraining that field remain candidates.
type EventField struct {
	Field      string
	Values     []ScalarKey
	HasComplex bool
}

// Event describes a committed ChangeStream event for pre-filtering.
type Event struct {
	OperationType string
	Collection    string
	Database      string
	DocID         ScalarKey
	HasDocID      bool
	IsLifecycle   bool // invalidate, drop, rename, dropDatabase
	FullDocFields []EventField
}

type fieldKey struct {
	attr  Attr
	field string
	val   ScalarKey
}

type compiledNegClause struct {
	attr Attr
	val  ScalarKey
}

type fieldConstraint struct {
	field string
}

// Snapshot is an immutable compiled subscription index safe for concurrent reads.
type Snapshot struct {
	allIDs      *ordinalset.Set
	activeIDs   []uint32
	threshold   int
	exactScope  map[string]*ordinalset.Set
	prefixScope map[string]*ordinalset.Set
	anyScope    *ordinalset.Set

	// Inverted index: positive (attr, field, val) -> watchers matching that term.
	posIndex map[fieldKey]*ordinalset.Set
	// Watchers that do NOT constrain a given attr/field (wildcards).
	wildcards map[string]*ordinalset.Set
	// Negative index (strictly AttrOpType and AttrCollection): watchers excluding val.
	negOpType map[ScalarKey]*ordinalset.Set
	negColl   map[ScalarKey]*ordinalset.Set

	// Watchers with positive fullDocument.<field> constraints that lack updateLookup.
	nonUpdateLookupFullDoc *ordinalset.Set
	// Per-field set of watchers constraining fullDocument.<field>.
	fullDocFieldConstrained map[string]*ordinalset.Set
	// Per-attr set of watchers constraining AttrOpType, AttrCollection, AttrDatabase, AttrDocID.
	attrConstrained map[Attr]*ordinalset.Set
}

// Matcher manages live subscriptions and atomically publishes immutable Snapshots.
type Matcher struct {
	mu        sync.Mutex
	threshold int
	subs      map[uint32]Subscription
	snap      atomic.Pointer[Snapshot]
}

// NewMatcher creates a Matcher with the given activation threshold (<=0 uses default).
func NewMatcher(threshold int) *Matcher {
	if threshold <= 0 {
		threshold = DefaultActivationThreshold
	}
	m := &Matcher{
		threshold: threshold,
		subs:      make(map[uint32]Subscription),
	}
	m.snap.Store(buildSnapshot(nil, threshold))
	return m
}

// Upsert inserts or replaces a subscription and publishes a new immutable Snapshot.
func (m *Matcher) Upsert(sub Subscription) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.subs[sub.ID] = cloneSubscription(sub)
	m.snap.Store(buildSnapshot(m.subs, m.threshold))
}

// Remove deletes a subscription and publishes a new immutable Snapshot.
func (m *Matcher) Remove(id uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.subs[id]; !ok {
		return
	}
	delete(m.subs, id)
	m.snap.Store(buildSnapshot(m.subs, m.threshold))
}

// Len returns the number of registered subscriptions.
func (m *Matcher) Len() int {
	m.mu.Lock()
	n := len(m.subs)
	m.mu.Unlock()
	return n
}

// Match returns a sound superset of subscription IDs that may match ev.
// Returned IDs are strictly sorted ascending.
func (m *Matcher) Match(ev Event) []uint32 {
	if m == nil {
		return nil
	}
	s := m.snap.Load()
	if s == nil {
		return nil
	}
	return s.Match(ev)
}

// Match evaluates ev against the immutable Snapshot and appends candidate IDs.
func (s *Snapshot) Match(ev Event) []uint32 {
	if s == nil || len(s.activeIDs) == 0 {
		return nil
	}
	if len(s.activeIDs) < s.threshold {
		out := make([]uint32, len(s.activeIDs))
		copy(out, s.activeIDs)
		return out
	}

	// Scope filter applies to ALL events including lifecycle control events.
	candidates := s.scopeCandidates(ev.Collection)
	if candidates.IsEmpty() {
		return nil
	}

	// Rule 2: lifecycle events bypass all opType/document $match clauses.
	if ev.IsLifecycle {
		return ordinalSetToSortedU32(candidates)
	}

	var scratch *ordinalset.Set
	defer func() {
		if scratch != nil {
			ordinalset.ReleaseSet(scratch)
		}
	}()
	// Rule 1 & 3: build candidate set as a guaranteed superset.
	// Start from scoped candidates; intersect with (matches_attr_clause OR unconstrained_on_attr).
	// For negative clauses on immutable envelope attrs (OpType, Collection), exclude via AndNot.
	applyAnd := func(allow *ordinalset.Set) {
		if allow == nil || allow.IsEmpty() {
			candidates = ordinalset.Empty()
			return
		}
		dst := ordinalset.AcquireSet()
		next := ordinalset.And(dst, candidates, allow)
		if scratch != nil {
			ordinalset.ReleaseSet(scratch)
		}
		if next == dst {
			scratch = dst
		} else {
			ordinalset.ReleaseSet(dst)
			scratch = nil
		}
		candidates = next
	}
	applyAndNot := func(exclude *ordinalset.Set) {
		if exclude == nil || exclude.IsEmpty() || candidates.IsEmpty() {
			return
		}
		dst := ordinalset.AcquireSet()
		next := ordinalset.AndNot(dst, candidates, exclude)
		if scratch != nil {
			ordinalset.ReleaseSet(scratch)
		}
		if next == dst {
			scratch = dst
		} else {
			ordinalset.ReleaseSet(dst)
			scratch = nil
		}
		candidates = next
	}

	// 1. Envelope immutable attributes: operationType & ns.coll (positive + negative).
	if ev.OperationType != "" {
		opKey := StringKey(ev.OperationType)
		if constrained := s.attrConstrained[AttrOpType]; constrained != nil && !constrained.IsEmpty() {
			matched := s.posIndex[fieldKey{attr: AttrOpType, val: opKey}]
			unconstrained := notIn(s.allIDs, constrained)
			allow := unionTwo(matched, unconstrained)
			applyAnd(allow)
			releaseTemp(unconstrained)
			releaseTemp(allow)
		}
		if excl := s.negOpType[opKey]; excl != nil && !excl.IsEmpty() {
			applyAndNot(excl)
		}
	}
	if candidates.IsEmpty() {
		return nil
	}

	if ev.Collection != "" {
		collKey := StringKey(ev.Collection)
		if constrained := s.attrConstrained[AttrCollection]; constrained != nil && !constrained.IsEmpty() {
			matched := s.posIndex[fieldKey{attr: AttrCollection, val: collKey}]
			unconstrained := notIn(s.allIDs, constrained)
			allow := unionTwo(matched, unconstrained)
			applyAnd(allow)
			releaseTemp(unconstrained)
			releaseTemp(allow)
		}
		if excl := s.negColl[collKey]; excl != nil && !excl.IsEmpty() {
			applyAndNot(excl)
		}
	}
	if candidates.IsEmpty() {
		return nil
	}

	if ev.Database != "" {
		if constrained := s.attrConstrained[AttrDatabase]; constrained != nil && !constrained.IsEmpty() {
			matched := s.posIndex[fieldKey{attr: AttrDatabase, val: StringKey(ev.Database)}]
			unconstrained := notIn(s.allIDs, constrained)
			allow := unionTwo(matched, unconstrained)
			applyAnd(allow)
			releaseTemp(unconstrained)
			releaseTemp(allow)
		}
	}
	if candidates.IsEmpty() {
		return nil
	}

	if ev.HasDocID {
		if constrained := s.attrConstrained[AttrDocID]; constrained != nil && !constrained.IsEmpty() {
			matched := s.posIndex[fieldKey{attr: AttrDocID, val: ev.DocID}]
			unconstrained := notIn(s.allIDs, constrained)
			allow := unionTwo(matched, unconstrained)
			applyAnd(allow)
			releaseTemp(unconstrained)
			releaseTemp(allow)
		}
	}
	if candidates.IsEmpty() {
		return nil
	}

	// 2. fullDocument.<field> positive clauses (Rule 1: on "update", keep
	// non-updateLookup watchers with fullDocument constraints as candidates).
	isUpdate := ev.OperationType == "update"
	if len(s.fullDocFieldConstrained) > 0 {
		present := make(map[string]EventField, len(ev.FullDocFields))
		for _, ef := range ev.FullDocFields {
			present[ef.Field] = ef
		}
		for field, constrained := range s.fullDocFieldConstrained {
			if constrained == nil || constrained.IsEmpty() {
				continue
			}
			ef, hasField := present[field]
			// If complex/non-integral value present, every watcher on this field stays a candidate.
			if hasField && ef.HasComplex {
				continue
			}
			// Build set of watchers satisfied by this event's field values.
			var matched *ordinalset.Set
			var matchedOwned bool
			if hasField {
				for _, val := range ef.Values {
					hit := s.posIndex[fieldKey{attr: AttrFullDocField, field: field, val: val}]
					if hit == nil || hit.IsEmpty() {
						continue
					}
					if matched == nil {
						matched = hit
						continue
					}
					next := ordinalset.Or(nil, matched, hit)
					if matchedOwned {
						ordinalset.ReleaseSet(matched)
					}
					matched = next
					matchedOwned = true
				}
			}
			// Always keep unconstrained watchers.
			unconstrained := notIn(s.allIDs, constrained)
			allow := unionTwo(matched, unconstrained)
			if matchedOwned {
				ordinalset.ReleaseSet(matched)
			}
			releaseTemp(unconstrained)
			// Rule 1: on update events, non-updateLookup watchers see fullDocument=nil,
			// so never prune them via fullDocument positive clauses.
			if isUpdate && s.nonUpdateLookupFullDoc != nil && !s.nonUpdateLookupFullDoc.IsEmpty() {
				next := unionTwo(allow, s.nonUpdateLookupFullDoc)
				releaseTemp(allow)
				allow = next
			}
			applyAnd(allow)
			releaseTemp(allow)
			if candidates.IsEmpty() {
				return nil
			}
		}
	}

	return ordinalSetToSortedU32(candidates)
}

func (s *Snapshot) scopeCandidates(coll string) *ordinalset.Set {
	var out *ordinalset.Set
	var owned bool
	add := func(set *ordinalset.Set) {
		if set == nil || set.IsEmpty() {
			return
		}
		if out == nil {
			out = set
			return
		}
		next := ordinalset.Or(nil, out, set)
		if owned {
			ordinalset.ReleaseSet(out)
		}
		out = next
		owned = true
	}
	add(s.anyScope)
	if coll != "" {
		add(s.exactScope[coll])
		for prefix, set := range s.prefixScope {
			if strings.HasPrefix(coll, prefix) {
				add(set)
			}
		}
	}
	if out == nil {
		return ordinalset.Empty()
	}
	return out
}

func notIn(universe, sub *ordinalset.Set) *ordinalset.Set {
	if universe == nil || universe.IsEmpty() {
		return ordinalset.Empty()
	}
	if sub == nil || sub.IsEmpty() {
		return universe.Clone()
	}
	dst := ordinalset.AcquireSet()
	return ordinalset.AndNot(dst, universe, sub)
}

func unionTwo(a, b *ordinalset.Set) *ordinalset.Set {
	if a == nil || a.IsEmpty() {
		if b == nil || b.IsEmpty() {
			return ordinalset.Empty()
		}
		return b.Clone()
	}
	if b == nil || b.IsEmpty() {
		return a.Clone()
	}
	dst := ordinalset.AcquireSet()
	return ordinalset.Or(dst, a, b)
}

func releaseTemp(s *ordinalset.Set) {
	if s != nil {
		ordinalset.ReleaseSet(s)
	}
}

func ordinalSetToSortedU32(s *ordinalset.Set) []uint32 {
	if s == nil || s.IsEmpty() {
		return nil
	}
	out := make([]uint32, 0, int(s.Count()))
	s.ForEach(func(v uint64) bool {
		out = append(out, uint32(v))
		return true
	})
	return out
}

func cloneSubscription(sub Subscription) Subscription {
	out := sub
	if len(sub.Clauses) > 0 {
		out.Clauses = make([]Clause, len(sub.Clauses))
		for i, c := range sub.Clauses {
			c.Values = slices.Clone(c.Values)
			out.Clauses[i] = c
		}
	}
	return out
}

func buildSnapshot(subs map[uint32]Subscription, threshold int) *Snapshot {
	if len(subs) == 0 {
		return &Snapshot{allIDs: ordinalset.Empty(), threshold: threshold}
	}
	ids := make([]uint32, 0, len(subs))
	for id := range subs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	allSet, err := ordinalset.FromSortedU32(ids)
	if err != nil {
		panic(fmt.Sprintf("submatcher: build allIDs: %v", err))
	}

	s := &Snapshot{
		allIDs:                  allSet,
		activeIDs:               ids,
		threshold:               threshold,
		exactScope:              make(map[string]*ordinalset.Set),
		prefixScope:             make(map[string]*ordinalset.Set),
		posIndex:                make(map[fieldKey]*ordinalset.Set),
		negOpType:               make(map[ScalarKey]*ordinalset.Set),
		negColl:                 make(map[ScalarKey]*ordinalset.Set),
		fullDocFieldConstrained: make(map[string]*ordinalset.Set),
		attrConstrained:         make(map[Attr]*ordinalset.Set),
	}

	var anyScopeB ordinalset.Builder
	exactB := make(map[string]*ordinalset.Builder)
	prefixB := make(map[string]*ordinalset.Builder)
	posB := make(map[fieldKey]*ordinalset.Builder)
	negOpB := make(map[ScalarKey]*ordinalset.Builder)
	negCollB := make(map[ScalarKey]*ordinalset.Builder)
	fullDocConstrainedB := make(map[string]*ordinalset.Builder)
	attrConstrainedB := make(map[Attr]*ordinalset.Builder)
	var nonUpdateLookupFullDocB ordinalset.Builder

	getB := func(m map[string]*ordinalset.Builder, k string) *ordinalset.Builder {
		b, ok := m[k]
		if !ok {
			b = &ordinalset.Builder{}
			m[k] = b
		}
		return b
	}
	getFB := func(m map[fieldKey]*ordinalset.Builder, k fieldKey) *ordinalset.Builder {
		b, ok := m[k]
		if !ok {
			b = &ordinalset.Builder{}
			m[k] = b
		}
		return b
	}
	getSB := func(m map[ScalarKey]*ordinalset.Builder, k ScalarKey) *ordinalset.Builder {
		b, ok := m[k]
		if !ok {
			b = &ordinalset.Builder{}
			m[k] = b
		}
		return b
	}
	getAB := func(m map[Attr]*ordinalset.Builder, k Attr) *ordinalset.Builder {
		b, ok := m[k]
		if !ok {
			b = &ordinalset.Builder{}
			m[k] = b
		}
		return b
	}

	for _, id := range ids {
		sub := subs[id]
		switch {
		case sub.ExactCollection != "":
			getB(exactB, sub.ExactCollection).AddU32(id)
		case sub.PrefixCollection != "":
			getB(prefixB, sub.PrefixCollection).AddU32(id)
		default:
			anyScopeB.AddU32(id)
		}

		// Track whether an attribute already has a positive clause for this sub;
		// multiple clauses on the same attribute stay sound (AND of constraints).
		hasFullDoc := false
		for _, c := range sub.Clauses {
			if len(c.Values) == 0 {
				continue
			}
			if c.Negate {
				// Rule 1: honor negations strictly on immutable envelope attrs.
				switch c.Attr {
				case AttrOpType:
					for _, v := range c.Values {
						getSB(negOpB, v).AddU32(id)
					}
				case AttrCollection:
					for _, v := range c.Values {
						getSB(negCollB, v).AddU32(id)
					}
				}
				continue
			}
			switch c.Attr {
			case AttrFullDocField:
				if c.Field == "" {
					continue
				}
				hasFullDoc = true
				getB(fullDocConstrainedB, c.Field).AddU32(id)
				for _, v := range c.Values {
					getFB(posB, fieldKey{attr: AttrFullDocField, field: c.Field, val: v}).AddU32(id)
				}
			case AttrOpType, AttrCollection, AttrDatabase, AttrDocID:
				getAB(attrConstrainedB, c.Attr).AddU32(id)
				for _, v := range c.Values {
					getFB(posB, fieldKey{attr: c.Attr, val: v}).AddU32(id)
				}
			}
		}
		if hasFullDoc && !sub.FullDocumentUpdateLookup {
			nonUpdateLookupFullDocB.AddU32(id)
		}
	}

	mustBuild := func(b *ordinalset.Builder) *ordinalset.Set {
		set, buildErr := b.Build()
		if buildErr != nil {
			panic(fmt.Sprintf("submatcher: build set: %v", buildErr))
		}
		return set
	}
	s.anyScope = mustBuild(&anyScopeB)
	s.nonUpdateLookupFullDoc = mustBuild(&nonUpdateLookupFullDocB)
	for k, b := range exactB {
		s.exactScope[k] = mustBuild(b)
	}
	for k, b := range prefixB {
		s.prefixScope[k] = mustBuild(b)
	}
	for k, b := range posB {
		s.posIndex[k] = mustBuild(b)
	}
	for k, b := range negOpB {
		s.negOpType[k] = mustBuild(b)
	}
	for k, b := range negCollB {
		s.negColl[k] = mustBuild(b)
	}
	for k, b := range fullDocConstrainedB {
		s.fullDocFieldConstrained[k] = mustBuild(b)
	}
	for k, b := range attrConstrainedB {
		s.attrConstrained[k] = mustBuild(b)
	}
	return s
}
