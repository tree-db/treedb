// Package submatcher implements a Goarbell-style CNF Roaring subscription
// pre-filter backed by internal/ordinalset for ChangeStream fan-out.
//
// Soundness contract (0 false negatives allowed):
//   - Callers MUST still run RLS, projection, and full residual $match
//     evaluation on every candidate subscription ID returned by Match.
//   - On update events, fullDocument.<field> clauses are bypassed unless the
//     caller sets FullDocAfterLookup=true (because ChangeStream.TryNext may
//     read a newer document in maybePopulateUpdateLookup than the committed
//     event at fan-out time).
//   - Negations (NotIn) are indexed ONLY on immutable top-level envelope
//     attributes (operationType and ns.coll), never on fullDocument.*.
//   - Lifecycle control events (invalidate, drop, rename, dropDatabase) are
//     filtered strictly by operation-specific scope rules, bypassing $match
//     clauses (even below the activation threshold).
//   - ScopeKey (qualified routing key e.g. "db.orders") is strictly separated
//     from Collection (presented Mongo ns.coll e.g. "orders").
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
// before Roaring CNF indexing is used instead of returning all active IDs for
// non-lifecycle events.
const DefaultActivationThreshold = 16

// Attr identifies an indexed subscription attribute.
type Attr uint8

const (
	AttrOpType Attr = iota + 1
	AttrCollection
	AttrDatabase
	AttrDocID
	// AttrFullDocField indexes top-level fullDocument.<field> positive clauses.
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
	ExactCollection          string // if non-empty, qualified exact scope key (e.g. "db.orders")
	PrefixCollection         string // if non-empty, qualified prefix scope key (e.g. "db.")
	FullDocumentUpdateLookup bool   // true if watcher delivers fullDocument on update
	Clauses                  []Clause
}

// EventField describes a single top-level fullDocument.<field> extracted from
// an event. Repeated EventFields for the same Field name are merged (values
// combined, HasComplex OR-ed).
type EventField struct {
	Field      string
	Values     []ScalarKey
	HasComplex bool
}

// Event describes a committed ChangeStream event for pre-filtering.
type Event struct {
	OperationType      string
	ScopeKey           string // qualified routing scope (e.g. "db.orders"); falls back to Collection if empty
	Collection         string // presented ns.coll (e.g. "orders") for AttrCollection clauses
	Database           string
	DocID              ScalarKey
	HasDocID           bool
	IsLifecycle        bool // invalidate, drop, rename, dropDatabase
	FullDocAfterLookup bool // true ONLY when FullDocFields came from the delivered post-lookup document
	FullDocFields      []EventField
}

func (ev Event) routingScope() string {
	if ev.ScopeKey != "" {
		return ev.ScopeKey
	}
	return ev.Collection
}

type fieldKey struct {
	attr  Attr
	field string
	val   ScalarKey
}

type mergedEventField struct {
	values     []ScalarKey
	hasComplex bool
}

// Snapshot is an immutable compiled subscription index safe for concurrent reads.
type Snapshot struct {
	allIDs               *ordinalset.Set
	activeIDs            []uint32
	threshold            int
	exactScope           map[string]*ordinalset.Set
	prefixScope          map[string]*ordinalset.Set
	lifecyclePrefixScope map[string]*ordinalset.Set
	anyScope             *ordinalset.Set

	posIndex  map[fieldKey]*ordinalset.Set
	negOpType map[ScalarKey]*ordinalset.Set
	negColl   map[ScalarKey]*ordinalset.Set

	fullDocFieldConstrained map[string]*ordinalset.Set
	attrConstrained         map[Attr]*ordinalset.Set
	nonUpdateLookupFullDoc  *ordinalset.Set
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

// Match evaluates ev against the immutable Snapshot and returns candidate IDs.
func (s *Snapshot) Match(ev Event) []uint32 {
	if s == nil || len(s.activeIDs) == 0 {
		return nil
	}

	// Rule 2: lifecycle control events enforce operation-specific scope routing
	// even BELOW the activation threshold, and bypass all $match clauses.
	if ev.IsLifecycle {
		cands, owned := s.lifecycleScopeCandidates(ev.OperationType, ev.routingScope())
		if owned {
			defer ordinalset.ReleaseSet(cands)
		}
		return ordinalSetToSortedU32(cands)
	}

	if len(s.activeIDs) < s.threshold {
		out := make([]uint32, len(s.activeIDs))
		copy(out, s.activeIDs)
		return out
	}

	candidates, candOwned := s.scopeCandidates(ev.routingScope())
	if candidates.IsEmpty() {
		if candOwned {
			ordinalset.ReleaseSet(candidates)
		}
		return nil
	}
	defer func() {
		if candOwned && candidates != nil {
			ordinalset.ReleaseSet(candidates)
		}
	}()

	setCandidates := func(next *ordinalset.Set, owned bool) {
		if candOwned && candidates != nil && candidates != next {
			ordinalset.ReleaseSet(candidates)
		}
		candidates = next
		candOwned = owned
	}

	// pruneMissing subtracts (constrained \ allow) from candidates without
	// ever materializing a global (allIDs \ constrained) complement.
	pruneMissing := func(constrained, allow *ordinalset.Set) {
		if constrained == nil || constrained.IsEmpty() || candidates.IsEmpty() {
			return
		}
		if ordinalset.AndCount(candidates, constrained) == 0 {
			return
		}
		var drop *ordinalset.Set
		var dropOwned bool
		if allow == nil || allow.IsEmpty() {
			drop = constrained
		} else {
			dst := ordinalset.AcquireSet()
			drop = ordinalset.AndNot(dst, constrained, allow)
			dropOwned = (drop == dst)
			if !dropOwned {
				ordinalset.ReleaseSet(dst)
			}
		}
		if drop != nil && !drop.IsEmpty() {
			dst := ordinalset.AcquireSet()
			next := ordinalset.AndNot(dst, candidates, drop)
			if next == dst {
				setCandidates(next, true)
			} else {
				ordinalset.ReleaseSet(dst)
				setCandidates(next, false)
			}
		}
		if dropOwned {
			ordinalset.ReleaseSet(drop)
		}
	}

	applyAndNot := func(exclude *ordinalset.Set) {
		if exclude == nil || exclude.IsEmpty() || candidates.IsEmpty() {
			return
		}
		if ordinalset.AndCount(candidates, exclude) == 0 {
			return
		}
		dst := ordinalset.AcquireSet()
		next := ordinalset.AndNot(dst, candidates, exclude)
		if next == dst {
			setCandidates(next, true)
		} else {
			ordinalset.ReleaseSet(dst)
			setCandidates(next, false)
		}
	}

	// 1. Envelope immutable attributes: operationType & ns.coll (positive + negative).
	if ev.OperationType != "" {
		opKey := StringKey(ev.OperationType)
		if constrained := s.attrConstrained[AttrOpType]; constrained != nil {
			pruneMissing(constrained, s.posIndex[fieldKey{attr: AttrOpType, val: opKey}])
		}
		if excl := s.negOpType[opKey]; excl != nil {
			applyAndNot(excl)
		}
	}
	if candidates.IsEmpty() {
		return nil
	}

	if ev.Collection != "" {
		collKey := StringKey(ev.Collection)
		if constrained := s.attrConstrained[AttrCollection]; constrained != nil {
			pruneMissing(constrained, s.posIndex[fieldKey{attr: AttrCollection, val: collKey}])
		}
		if excl := s.negColl[collKey]; excl != nil {
			applyAndNot(excl)
		}
	}
	if candidates.IsEmpty() {
		return nil
	}

	if ev.Database != "" {
		if constrained := s.attrConstrained[AttrDatabase]; constrained != nil {
			pruneMissing(constrained, s.posIndex[fieldKey{attr: AttrDatabase, val: StringKey(ev.Database)}])
		}
	}
	if candidates.IsEmpty() {
		return nil
	}

	if ev.HasDocID {
		if constrained := s.attrConstrained[AttrDocID]; constrained != nil {
			pruneMissing(constrained, s.posIndex[fieldKey{attr: AttrDocID, val: ev.DocID}])
		}
	}
	if candidates.IsEmpty() {
		return nil
	}

	// 2. fullDocument.<field> positive clauses.
	// Rule 1: at fan-out time on update events (FullDocAfterLookup==false),
	// bypass fullDocument pruning entirely because maybePopulateUpdateLookup
	// may later read a newer document than the committed event.
	isUpdate := ev.OperationType == "update"
	if len(s.fullDocFieldConstrained) > 0 && (!isUpdate || ev.FullDocAfterLookup) {
		var present map[string]mergedEventField
		if len(ev.FullDocFields) > 0 {
			present = make(map[string]mergedEventField, len(ev.FullDocFields))
			for _, ef := range ev.FullDocFields {
				prev := present[ef.Field]
				prev.hasComplex = prev.hasComplex || ef.HasComplex
				if len(ef.Values) > 0 {
					prev.values = append(prev.values, ef.Values...)
				}
				present[ef.Field] = prev
			}
		}
		for field, constrained := range s.fullDocFieldConstrained {
			if constrained == nil || constrained.IsEmpty() {
				continue
			}
			if ordinalset.AndCount(candidates, constrained) == 0 {
				continue
			}
			ef, hasField := present[field]
			if hasField && ef.hasComplex {
				continue
			}
			var allow *ordinalset.Set
			var allowOwned bool
			addAllow := func(set *ordinalset.Set) {
				if set == nil || set.IsEmpty() {
					return
				}
				if allow == nil {
					allow = set
					return
				}
				dst := ordinalset.AcquireSet()
				next := ordinalset.Or(dst, allow, set)
				if allowOwned {
					ordinalset.ReleaseSet(allow)
				}
				if next == dst {
					allow = next
					allowOwned = true
				} else {
					ordinalset.ReleaseSet(dst)
					allow = next
					allowOwned = false
				}
			}
			if hasField {
				for _, val := range ef.values {
					addAllow(s.posIndex[fieldKey{attr: AttrFullDocField, field: field, val: val}])
				}
			}
			// On post-lookup update evaluation, non-updateLookup watchers still
			// see fullDocument=nil and must not be pruned by fullDocument clauses.
			if isUpdate && s.nonUpdateLookupFullDoc != nil && !s.nonUpdateLookupFullDoc.IsEmpty() {
				addAllow(s.nonUpdateLookupFullDoc)
			}
			pruneMissing(constrained, allow)
			if allowOwned {
				ordinalset.ReleaseSet(allow)
			}
			if candidates.IsEmpty() {
				return nil
			}
		}
	}

	return ordinalSetToSortedU32(candidates)
}

func (s *Snapshot) lifecycleScopeCandidates(opType, scopeKey string) (*ordinalset.Set, bool) {
	if scopeKey == "" {
		if opType == "invalidate" || opType == "dropDatabase" {
			return ordinalset.Empty(), false
		}
		return s.scopeCandidates(scopeKey)
	}
	switch opType {
	case "dropDatabase":
		// Match collections/change_stream.go:1046-1057: only matching nonempty prefix.
		if set := s.lifecyclePrefixScope[scopeKey]; set != nil && !set.IsEmpty() {
			return set, false
		}
		return ordinalset.Empty(), false
	case "invalidate":
		// Match collections/change_stream.go:1046-1057: exact scope or prefix equality
		// (never unscoped anyScope or arbitrary prefix containment).
		exact := s.exactScope[scopeKey]
		prefix := s.lifecyclePrefixScope[scopeKey]
		if exact == nil || exact.IsEmpty() {
			if prefix != nil && !prefix.IsEmpty() {
				return prefix, false
			}
			return ordinalset.Empty(), false
		}
		if prefix == nil || prefix.IsEmpty() {
			return exact, false
		}
		dst := ordinalset.AcquireSet()
		next := ordinalset.Or(dst, exact, prefix)
		if next == dst {
			return next, true
		}
		ordinalset.ReleaseSet(dst)
		return next, false
	default:
		return s.scopeCandidates(scopeKey)
	}
}

func (s *Snapshot) scopeCandidates(scopeKey string) (*ordinalset.Set, bool) {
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
		dst := ordinalset.AcquireSet()
		next := ordinalset.Or(dst, out, set)
		if owned {
			ordinalset.ReleaseSet(out)
		}
		if next == dst {
			out = next
			owned = true
		} else {
			ordinalset.ReleaseSet(dst)
			out = next
			owned = false
		}
	}
	add(s.anyScope)
	if scopeKey != "" {
		add(s.exactScope[scopeKey])
		for prefix, set := range s.prefixScope {
			if strings.HasPrefix(scopeKey, prefix) {
				add(set)
			}
		}
	}
	if out == nil {
		return ordinalset.Empty(), false
	}
	return out, owned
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
		lifecyclePrefixScope:    make(map[string]*ordinalset.Set),
		posIndex:                make(map[fieldKey]*ordinalset.Set),
		negOpType:               make(map[ScalarKey]*ordinalset.Set),
		negColl:                 make(map[ScalarKey]*ordinalset.Set),
		fullDocFieldConstrained: make(map[string]*ordinalset.Set),
		attrConstrained:         make(map[Attr]*ordinalset.Set),
	}

	var anyScopeB ordinalset.Builder
	exactB := make(map[string]*ordinalset.Builder)
	prefixB := make(map[string]*ordinalset.Builder)
	lifecyclePrefixB := make(map[string]*ordinalset.Builder)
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
		if sub.PrefixCollection != "" {
			getB(lifecyclePrefixB, sub.PrefixCollection).AddU32(id)
		}
		switch {
		case sub.ExactCollection != "":
			getB(exactB, sub.ExactCollection).AddU32(id)
		case sub.PrefixCollection != "":
			getB(prefixB, sub.PrefixCollection).AddU32(id)
		default:
			anyScopeB.AddU32(id)
		}

		hasFullDoc := false
		for _, c := range sub.Clauses {
			if len(c.Values) == 0 {
				continue
			}
			if c.Negate {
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
	for k, b := range lifecyclePrefixB {
		s.lifecyclePrefixScope[k] = mustBuild(b)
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
