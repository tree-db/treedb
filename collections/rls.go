package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/buger/jsonparser"
	"go.mongodb.org/mongo-driver/v2/bson"
	backenddb "treedb.dev/engine/db"
)

const (
	// DefaultRLSTenantField is the default JSON/BSON document field used to
	// bind document ownership when RLSPolicy.TenantField is empty.
	DefaultRLSTenantField = "tenant_id"
)

var (
	// ErrNotFound is returned when a point lookup or targeted mutation cannot
	// locate a visible document (including when a document exists for another
	// tenant under RLS, so existence is not leaked).
	ErrNotFound = errors.New("collections: document not found")

	// ErrRLSDenied is returned when a write or mutation violates the
	// collection's Row-Level Security policy.
	ErrRLSDenied = errors.New("collections: row-level security denied")

	// ErrRLSMissingPrincipal is returned fail-closed when RLS is enabled on a
	// collection and the caller context lacks a valid Principal (or has an
	// empty TenantID without AllowBypass).
	ErrRLSMissingPrincipal = errors.New("collections: row-level security missing principal")

	errRLSHiddenTarget = errors.New("collections: rls hidden target")
)

// RLSPredicateOp identifies a declarative, engine-pushable RLS predicate operator.
type RLSPredicateOp uint8

const (
	// RLSPredicateEq requires a document/column field to equal a single literal value.
	RLSPredicateEq RLSPredicateOp = iota + 1
	// RLSPredicateIn requires a document/column field to match one of a non-empty literal set.
	RLSPredicateIn
	// RLSPredicateContainsAny requires a string_list array field to contain at least one element in StrVals.
	RLSPredicateContainsAny
)

// RLSPredicate describes a single declarative, pushable Row-Level Security
// conjunct. Unlike an opaque Go ReadPredicate closure, declarative predicates
// can be pushed down into columnar zone-map pruning, dictionary filtering,
// secondary indexes, and query-ready sidecar operators without materializing
// full row documents.
type RLSPredicate struct {
	Field           string
	Op              RLSPredicateOp
	IsInt64         bool
	StrVal          string
	StrVals         []string
	IntVal          int64
	IntVals         []int64
	CaseInsensitive bool
}

// ToZonePredicate converts a declarative RLSPredicate into a ColumnZonePredicate
// suitable for part-level and granule-level pruning in ScanProjectedColumnsParallel.
func (p RLSPredicate) ToZonePredicate(colName string) (ColumnZonePredicate, bool) {
	if colName == "" {
		colName = p.Field
	}
	if colName == "" {
		return ColumnZonePredicate{}, false
	}
	if p.CaseInsensitive && (p.Op != RLSPredicateContainsAny || p.IsInt64) {
		return ColumnZonePredicate{}, false
	}
	if p.IsInt64 {
		switch p.Op {
		case RLSPredicateEq:
			return ColumnZonePredicate{Column: colName, Op: ColumnZoneOpEq, IntVal: p.IntVal}, true
		case RLSPredicateIn:
			if len(p.IntVals) == 0 {
				return ColumnZonePredicate{}, false
			}
			return ColumnZonePredicate{Column: colName, Op: ColumnZoneOpIn, IntSet: p.IntVals}, true
		}
		return ColumnZonePredicate{}, false
	}
	switch p.Op {
	case RLSPredicateEq:
		return ColumnZonePredicate{Column: colName, Op: ColumnZoneOpEq, IsString: true, StrVal: p.StrVal}, true
	case RLSPredicateIn:
		if len(p.StrVals) == 0 {
			return ColumnZonePredicate{}, false
		}
		return ColumnZonePredicate{Column: colName, Op: ColumnZoneOpIn, IsString: true, StrSet: p.StrVals}, true
	case RLSPredicateContainsAny:
		return ColumnZonePredicate{
			Column:          colName,
			Op:              ColumnZoneOpContainsAny,
			IsString:        true,
			StrSet:          p.StrVals,
			CaseInsensitive: p.CaseInsensitive,
		}, true
	}
	return ColumnZonePredicate{}, false
}

// Principal identifies the authenticated caller bound to a request context for
// engine-level Row-Level Security enforcement.
type Principal struct {
	TenantID string
	// TenantIDs optionally lists multiple authorized tenant/organization IDs for
	// read access (multi-org / workspace-switching callers). Duplicate or empty
	// entries are ignored; write checks continue to bind against TenantID unless
	// a custom WriteCheck is configured.
	TenantIDs []string
	SubjectID string
	Roles     []string
	// ACLGroups optionally carries ACL group memberships distinct from RBAC
	// Roles (for example, team/group grants evaluated via RLSPredicateContainsAny).
	ACLGroups   []string
	AllowBypass bool
}

// EffectiveTenantIDs returns the deduplicated non-empty tenant IDs authorized
// for reads by p, preserving TenantID first when set.
func (p Principal) EffectiveTenantIDs() []string {
	if len(p.TenantIDs) == 0 {
		if p.TenantID == "" {
			return nil
		}
		return []string{p.TenantID}
	}
	seen := make(map[string]struct{}, len(p.TenantIDs)+1)
	out := make([]string, 0, len(p.TenantIDs)+1)
	if p.TenantID != "" {
		seen[p.TenantID] = struct{}{}
		out = append(out, p.TenantID)
	}
	for _, id := range p.TenantIDs {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// HasTenant reports whether p grants read access to tenantID (single or multi-tenant).
func (p Principal) HasTenant(tenantID string) bool {
	if tenantID == "" {
		return false
	}
	if p.TenantID == tenantID {
		return true
	}
	for _, id := range p.TenantIDs {
		if id == tenantID {
			return true
		}
	}
	return false
}

type rlsPrincipalContextKey struct{}

// WithPrincipal returns a derived context carrying p for RLS enforcement.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, rlsPrincipalContextKey{}, p)
}

// PrincipalFromContext extracts the RLS Principal bound to ctx, if any.
func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	if ctx == nil {
		return Principal{}, false
	}
	p, ok := ctx.Value(rlsPrincipalContextKey{}).(Principal)
	return p, ok
}

// RLSPolicy configures engine-level Row-Level Security on a Collection.
type RLSPolicy struct {
	Enabled     bool
	TenantField string
	// ReadFilter optionally returns additional declarative, pushable conjuncts
	// (e.g., project_id IN (...), region = 'us', dept IN (...)) combined with
	// AND on top of the tenant isolation predicate. Returning ok=false denies
	// the read fail-closed with ErrRLSDenied. Ignored when ReadPredicate != nil.
	ReadFilter    func(p Principal) ([]RLSPredicate, bool)
	ReadPredicate func(ctx context.Context, p Principal, doc []byte) (bool, error)
	// WriteCheck validates new or replacement documents before insert, update,
	// or replace commits. It is not invoked on existing preimage documents.
	WriteCheck func(ctx context.Context, p Principal, doc []byte) error
	// WritePreimageCheck optionally authorizes mutation of an existing stored
	// document (Replace, Update, Delete, DeleteBatch) after ReadPredicate has
	// succeeded. When nil and WriteCheck is nil, the default ownership check
	// requires the existing document's tenant field to match p.TenantID.
	WritePreimageCheck func(ctx context.Context, p Principal, doc []byte) error
	FailClosed         bool
}

// RLSResolvedRead holds the canonical fail-closed RLS read decision for one call.
type RLSResolvedRead struct {
	Principal        Principal
	Policy           RLSPolicy
	Bypass           bool
	Predicates       []RLSPredicate
	RowCheckRequired bool
}

// EffectiveTenantField returns TenantField or DefaultRLSTenantField when unset.
func (p RLSPolicy) EffectiveTenantField() string {
	if p.TenantField != "" {
		return p.TenantField
	}
	return DefaultRLSTenantField
}

func normalizeRLSPolicy(policy RLSPolicy) RLSPolicy {
	if !policy.Enabled {
		return RLSPolicy{}
	}
	if policy.TenantField == "" {
		policy.TenantField = DefaultRLSTenantField
	}
	// FailClosed is always enforced when Enabled is true.
	policy.FailClosed = true
	return policy
}

type rlsPolicySlot struct {
	enabled atomic.Bool
	policy  atomic.Pointer[RLSPolicy]
}

func (s *rlsPolicySlot) store(policy RLSPolicy) {
	norm := normalizeRLSPolicy(policy)
	s.policy.Store(&norm)
	s.enabled.Store(norm.Enabled)
}

func (s *rlsPolicySlot) load() RLSPolicy {
	if !s.enabled.Load() {
		return RLSPolicy{}
	}
	p := s.policy.Load()
	if p == nil {
		return RLSPolicy{}
	}
	return *p
}

type swapBackupRLSBinding struct {
	token                uint64
	incarnation          uint64
	prev                 RLSPolicy
	hadSlot              bool
	prevExplicitDisabled bool
}

type swapBackupRLSKey struct {
	db          *backenddb.DB
	name        string
	incarnation uint64
}

type dbSwapBackupRLSNameKey struct {
	db   *backenddb.DB
	name string
}

type dbSwapBackupRLSEntry struct {
	incarnation uint64
	policy      RLSPolicy
}

var (
	swapBackupRLSRegistryMu sync.Mutex
	swapBackupRLSRegistry   = make(map[swapBackupRLSKey][]*CollectionManager)

	dbSwapBackupRLSMu         sync.RWMutex
	dbSwapBackupRLS           = make(map[dbSwapBackupRLSNameKey]dbSwapBackupRLSEntry)
	dbSwapBackupRLSCloseHooks = make(map[*backenddb.DB]struct{})
	dbSwapBackupRLSCount      atomic.Int64
)

func clearDBSwapBackupRLSPoliciesForDB(db *backenddb.DB) {
	if db == nil {
		return
	}
	dbSwapBackupRLSMu.Lock()
	for k := range dbSwapBackupRLS {
		if k.db == db {
			delete(dbSwapBackupRLS, k)
			dbSwapBackupRLSCount.Add(-1)
		}
	}
	delete(dbSwapBackupRLSCloseHooks, db)
	dbSwapBackupRLSMu.Unlock()

	swapBackupRLSRegistryMu.Lock()
	for k := range swapBackupRLSRegistry {
		if k.db == db {
			delete(swapBackupRLSRegistry, k)
		}
	}
	swapBackupRLSRegistryMu.Unlock()
}

func setDBSwapBackupRLSPolicy(db *backenddb.DB, name string, incarnation uint64, policy RLSPolicy) {
	if db == nil || name == "" || incarnation == 0 {
		return
	}
	norm := normalizeRLSPolicy(policy)
	if !norm.Enabled {
		return
	}
	key := dbSwapBackupRLSNameKey{db: db, name: name}
	dbSwapBackupRLSMu.Lock()
	if _, registered := dbSwapBackupRLSCloseHooks[db]; registered {
		if _, existed := dbSwapBackupRLS[key]; !existed {
			dbSwapBackupRLSCount.Add(1)
		}
		dbSwapBackupRLS[key] = dbSwapBackupRLSEntry{
			incarnation: incarnation,
			policy:      norm,
		}
		dbSwapBackupRLSMu.Unlock()
		return
	}
	dbSwapBackupRLSMu.Unlock()

	// Register backend-lifetime cleanup atomically with inserting the first
	// entry for db so closed backends never retain policies or closures while
	// surviving managers sharing an open backend keep protection intact.
	_, _ = db.RegisterCloseHookIfOpenAfter(func() bool {
		dbSwapBackupRLSMu.Lock()
		defer dbSwapBackupRLSMu.Unlock()
		if _, existed := dbSwapBackupRLS[key]; !existed {
			dbSwapBackupRLSCount.Add(1)
		}
		dbSwapBackupRLS[key] = dbSwapBackupRLSEntry{
			incarnation: incarnation,
			policy:      norm,
		}
		if _, registered := dbSwapBackupRLSCloseHooks[db]; registered {
			return false
		}
		dbSwapBackupRLSCloseHooks[db] = struct{}{}
		return true
	}, func() error {
		clearDBSwapBackupRLSPoliciesForDB(db)
		return nil
	})
}

func deleteDBSwapBackupRLSPolicy(db *backenddb.DB, name string, incarnation uint64) {
	if db == nil || name == "" {
		return
	}
	key := dbSwapBackupRLSNameKey{db: db, name: name}
	dbSwapBackupRLSMu.Lock()
	if cur, ok := dbSwapBackupRLS[key]; ok && (incarnation == 0 || cur.incarnation == incarnation) {
		delete(dbSwapBackupRLS, key)
		dbSwapBackupRLSCount.Add(-1)
	}
	dbSwapBackupRLSMu.Unlock()
}

func lookupDBSwapBackupRLSPolicy(db *backenddb.DB, name string) (RLSPolicy, bool) {
	if db == nil || name == "" || dbSwapBackupRLSCount.Load() == 0 {
		return RLSPolicy{}, false
	}
	key := dbSwapBackupRLSNameKey{db: db, name: name}
	dbSwapBackupRLSMu.RLock()
	cur, ok := dbSwapBackupRLS[key]
	dbSwapBackupRLSMu.RUnlock()
	if !ok || !cur.policy.Enabled {
		return RLSPolicy{}, false
	}
	return cur.policy, true
}

func hasDBSwapBackupRLSForScopeExcluding(db *backenddb.DB, exact, prefix string, excluded map[string]struct{}) bool {
	if db == nil || dbSwapBackupRLSCount.Load() == 0 {
		return false
	}
	dbSwapBackupRLSMu.RLock()
	defer dbSwapBackupRLSMu.RUnlock()
	if exact != "" {
		if _, off := excluded[exact]; off {
			return false
		}
		cur, ok := dbSwapBackupRLS[dbSwapBackupRLSNameKey{db: db, name: exact}]
		return ok && cur.policy.Enabled
	}
	for k, cur := range dbSwapBackupRLS {
		if k.db != db || !cur.policy.Enabled {
			continue
		}
		if _, off := excluded[k.name]; off {
			continue
		}
		if prefix == "" || strings.HasPrefix(k.name, prefix) {
			return true
		}
	}
	return false
}

func moveSwapBackupRLSPolicyForDBIncarnation(db *backenddb.DB, from string, fromInc uint64, to string, toInc uint64) {
	if db == nil || from == "" || to == "" || from == to || fromInc == 0 {
		return
	}
	if toInc == 0 {
		toInc = fromInc
	}
	// Move DB-scoped backup RLS entry atomically from (db, from) to (db, to).
	var movedDBPolicy RLSPolicy
	var hadDBPolicy bool
	fromNameKey := dbSwapBackupRLSNameKey{db: db, name: from}
	toNameKey := dbSwapBackupRLSNameKey{db: db, name: to}
	dbSwapBackupRLSMu.Lock()
	if cur, ok := dbSwapBackupRLS[fromNameKey]; ok && cur.incarnation == fromInc {
		movedDBPolicy = cur.policy
		hadDBPolicy = cur.policy.Enabled
		delete(dbSwapBackupRLS, fromNameKey)
		if _, toExisted := dbSwapBackupRLS[toNameKey]; toExisted {
			// Net count decreases by 1 because from was removed and to replaced.
			dbSwapBackupRLSCount.Add(-1)
		}
		dbSwapBackupRLS[toNameKey] = dbSwapBackupRLSEntry{
			incarnation: toInc,
			policy:      cur.policy,
		}
	}
	dbSwapBackupRLSMu.Unlock()

	// Move every registered manager's temporary swap-backup binding from `from`
	// to `to`, restoring `from`'s prior policy so reusing `from` never inherits
	// the stale backup policy.
	oldKey := swapBackupRLSKey{db: db, name: from, incarnation: fromInc}
	swapBackupRLSRegistryMu.Lock()
	list := swapBackupRLSRegistry[oldKey]
	delete(swapBackupRLSRegistry, oldKey)
	swapBackupRLSRegistryMu.Unlock()

	for _, mgr := range list {
		if mgr == nil {
			continue
		}
		mgr.moveSwapBackupRLSPolicyByIncarnation(from, fromInc, to, toInc, movedDBPolicy, hadDBPolicy)
	}
}

func (m *CollectionManager) moveSwapBackupRLSPolicyByIncarnation(from string, fromInc uint64, to string, toInc uint64, fallbackPolicy RLSPolicy, hasFallback bool) {
	if m == nil || from == "" || to == "" || fromInc == 0 {
		return
	}
	db := m.rawBackendDB()
	var (
		moved       bool
		restoredOff bool
		bindTo      bool
		policyTo    RLSPolicy
		oldToInc    uint64
	)
	m.rlsMu.Lock()
	b, ok := m.swapBackupRLS[from]
	if ok && b.incarnation == fromInc {
		moved = true
		if slot, hasSlot := m.rlsPolicies[from]; hasSlot && slot != nil {
			policyTo = slot.load()
		}
		if !policyTo.Enabled && hasFallback {
			policyTo = fallbackPolicy
		}
		delete(m.swapBackupRLS, from)
		m.restoreSwapBackupRLSBindingLocked(from, b)
		restoredOff = !b.hadSlot || !b.prev.Enabled
		if policyTo.Enabled {
			// Preserve any explicit non-temporary policy already set on `to`,
			// otherwise carry the temporary binding onto `to`.
			var prevTo RLSPolicy
			var hadToSlot bool
			var prevToExplicitDisabled bool
			var hasExplicitTo bool
			if existingTo, hasTempTo := m.swapBackupRLS[to]; hasTempTo {
				oldToInc = existingTo.incarnation
				prevTo = existingTo.prev
				hadToSlot = existingTo.hadSlot
				prevToExplicitDisabled = existingTo.prevExplicitDisabled
			} else {
				_, prevToExplicitDisabled = m.rlsExplicitDisabled[to]
				if slot, hasSlot := m.rlsPolicies[to]; hasSlot && slot != nil {
					prevTo = slot.load()
					hadToSlot = true
					hasExplicitTo = prevTo.Enabled
				}
			}
			if !hasExplicitTo {
				m.setExplicitRLSDisabledLocked(to, false)
				m.setCollectionRLSPolicyLocked(to, policyTo)
				m.swapBackupRLSSeq++
				tok := m.swapBackupRLSSeq
				if m.swapBackupRLS == nil {
					m.swapBackupRLS = make(map[string]swapBackupRLSBinding)
				}
				m.swapBackupRLS[to] = swapBackupRLSBinding{
					token:                tok,
					incarnation:          toInc,
					prev:                 prevTo,
					hadSlot:              hadToSlot,
					prevExplicitDisabled: prevToExplicitDisabled,
				}
				bindTo = true
			}
		}
	}
	m.rlsMu.Unlock()
	if !moved {
		return
	}
	m.rlsBitmapCache.InvalidateCollection(from)
	m.rlsBitmapCache.InvalidateCollection(to)
	if oldToInc != 0 && oldToInc != toInc {
		unregisterSwapBackupRLSManager(db, to, oldToInc, m)
	}
	if bindTo && toInc != 0 {
		registerSwapBackupRLSManager(db, to, toInc, m)
	}
	if restoredOff {
		m.invalidatePersistedChangeStreamHistoryForCollection(from)
	}
}

func registerSwapBackupRLSManager(db *backenddb.DB, name string, incarnation uint64, m *CollectionManager) {
	if db == nil || name == "" || incarnation == 0 || m == nil {
		return
	}
	key := swapBackupRLSKey{db: db, name: name, incarnation: incarnation}
	swapBackupRLSRegistryMu.Lock()
	list := swapBackupRLSRegistry[key]
	found := false
	for _, existing := range list {
		if existing == m {
			found = true
			break
		}
	}
	if !found {
		swapBackupRLSRegistry[key] = append(list, m)
	}
	swapBackupRLSRegistryMu.Unlock()
}

func unregisterSwapBackupRLSManager(db *backenddb.DB, name string, incarnation uint64, m *CollectionManager) {
	if db == nil || name == "" || incarnation == 0 || m == nil {
		return
	}
	key := swapBackupRLSKey{db: db, name: name, incarnation: incarnation}
	swapBackupRLSRegistryMu.Lock()
	list := swapBackupRLSRegistry[key]
	for i := 0; i < len(list); {
		if list[i] == m {
			list[i] = list[len(list)-1]
			list[len(list)-1] = nil
			list = list[:len(list)-1]
			continue
		}
		i++
	}
	if len(list) == 0 {
		delete(swapBackupRLSRegistry, key)
	} else {
		swapBackupRLSRegistry[key] = list
	}
	swapBackupRLSRegistryMu.Unlock()
}

func restoreSwapBackupRLSPolicyForDBIncarnation(db *backenddb.DB, name string, incarnation uint64) {
	restoreSwapBackupRLSPolicyForDBIncarnationWithHistory(db, name, incarnation, true)
}

func restoreSwapBackupRLSPolicyForDBIncarnationWithHistory(db *backenddb.DB, name string, incarnation uint64, invalidateHistory bool) {
	if db == nil || name == "" || incarnation == 0 {
		return
	}
	deleteDBSwapBackupRLSPolicy(db, name, incarnation)
	key := swapBackupRLSKey{db: db, name: name, incarnation: incarnation}
	swapBackupRLSRegistryMu.Lock()
	list := swapBackupRLSRegistry[key]
	delete(swapBackupRLSRegistry, key)
	swapBackupRLSRegistryMu.Unlock()
	for _, mgr := range list {
		if mgr != nil {
			mgr.restoreSwapBackupRLSPolicyByIncarnationWithHistory(name, incarnation, invalidateHistory)
		}
	}
}

func (m *CollectionManager) clearSwapBackupRLSRegistry() {
	if m == nil {
		return
	}
	db := m.rawBackendDB()
	m.rlsMu.Lock()
	if len(m.swapBackupRLS) == 0 {
		m.rlsMu.Unlock()
		return
	}
	type entry struct {
		name string
		inc  uint64
	}
	entries := make([]entry, 0, len(m.swapBackupRLS))
	for name, b := range m.swapBackupRLS {
		if b.incarnation != 0 {
			entries = append(entries, entry{name: name, inc: b.incarnation})
		}
	}
	m.rlsMu.Unlock()
	for _, e := range entries {
		unregisterSwapBackupRLSManager(db, e.name, e.inc, m)
	}
}

func (m *CollectionManager) recomputeRLSAnyEnabledLocked() {
	anyEnabled := false
	for _, s := range m.rlsPolicies {
		if s != nil && s.enabled.Load() {
			anyEnabled = true
			break
		}
	}
	m.rlsAnyEnabled.Store(anyEnabled)
}

func (m *CollectionManager) setCollectionRLSPolicyLocked(name string, norm RLSPolicy) {
	if m.rlsPolicies == nil {
		m.rlsPolicies = make(map[string]*rlsPolicySlot)
	}
	slot, ok := m.rlsPolicies[name]
	if !ok {
		slot = &rlsPolicySlot{}
		m.rlsPolicies[name] = slot
	}
	slot.store(norm)
	m.recomputeRLSAnyEnabledLocked()
}

func (m *CollectionManager) setExplicitRLSDisabledLocked(name string, disabled bool) {
	if disabled {
		if m.rlsExplicitDisabled == nil {
			m.rlsExplicitDisabled = make(map[string]struct{})
		}
		if _, exists := m.rlsExplicitDisabled[name]; !exists {
			m.rlsExplicitDisabled[name] = struct{}{}
			m.rlsExplicitDisabledCount.Add(1)
		}
		return
	}
	if _, exists := m.rlsExplicitDisabled[name]; exists {
		delete(m.rlsExplicitDisabled, name)
		m.rlsExplicitDisabledCount.Add(-1)
	}
}

func (m *CollectionManager) isRLSExplicitlyDisabled(name string) bool {
	if m == nil || name == "" || m.rlsExplicitDisabledCount.Load() == 0 {
		return false
	}
	m.rlsMu.RLock()
	_, off := m.rlsExplicitDisabled[name]
	m.rlsMu.RUnlock()
	return off
}

func (m *CollectionManager) snapshotExplicitRLSDisabled() map[string]struct{} {
	if m == nil || m.rlsExplicitDisabledCount.Load() == 0 {
		return nil
	}
	m.rlsMu.RLock()
	if len(m.rlsExplicitDisabled) == 0 {
		m.rlsMu.RUnlock()
		return nil
	}
	out := make(map[string]struct{}, len(m.rlsExplicitDisabled))
	for name := range m.rlsExplicitDisabled {
		out[name] = struct{}{}
	}
	m.rlsMu.RUnlock()
	return out
}

func (m *CollectionManager) restoreSwapBackupRLSBindingLocked(name string, b swapBackupRLSBinding) {
	m.setExplicitRLSDisabledLocked(name, b.prevExplicitDisabled)
	if b.hadSlot {
		m.setCollectionRLSPolicyLocked(name, b.prev)
		return
	}
	if slot, ok := m.rlsPolicies[name]; ok && slot != nil {
		slot.store(RLSPolicy{})
		delete(m.rlsPolicies, name)
	}
	m.recomputeRLSAnyEnabledLocked()
}

func (m *CollectionManager) bindSwapBackupRLSPolicy(name string, policy RLSPolicy, incarnation uint64) uint64 {
	if m == nil || name == "" {
		return 0
	}
	norm := normalizeRLSPolicy(policy)
	if norm.Enabled && incarnation == 0 {
		// Cleanup and reverse-swap restoration match temporary backup bindings
		// strictly by nonzero incarnation, so never install an enabled
		// temporary policy without a persisted incarnation.
		return 0
	}
	db := m.rawBackendDB()
	var oldInc uint64
	m.rlsMu.Lock()
	var prev RLSPolicy
	var hadSlot bool
	var prevExplicitDisabled bool
	if existing, ok := m.swapBackupRLS[name]; ok {
		if incarnation == 0 || existing.incarnation != incarnation {
			oldInc = existing.incarnation
		}
		// Preserve the original pre-temporary baseline across both same- and
		// cross-incarnation temporary rebinds so restoration never snapshots a
		// superseded temporary binding as the permanent policy.
		prev = existing.prev
		hadSlot = existing.hadSlot
		prevExplicitDisabled = existing.prevExplicitDisabled
	} else {
		_, prevExplicitDisabled = m.rlsExplicitDisabled[name]
		if slot, ok := m.rlsPolicies[name]; ok && slot != nil {
			prev = slot.load()
			hadSlot = true
		}
	}
	m.setExplicitRLSDisabledLocked(name, false)
	m.setCollectionRLSPolicyLocked(name, norm)
	m.swapBackupRLSSeq++
	tok := m.swapBackupRLSSeq
	if m.swapBackupRLS == nil {
		m.swapBackupRLS = make(map[string]swapBackupRLSBinding)
	}
	m.swapBackupRLS[name] = swapBackupRLSBinding{
		token:                tok,
		incarnation:          incarnation,
		prev:                 prev,
		hadSlot:              hadSlot,
		prevExplicitDisabled: prevExplicitDisabled,
	}
	m.rlsMu.Unlock()
	m.rlsBitmapCache.InvalidateCollection(name)
	if oldInc != 0 && oldInc != incarnation {
		unregisterSwapBackupRLSManager(db, name, oldInc, m)
		deleteDBSwapBackupRLSPolicy(db, name, oldInc)
	}
	if incarnation != 0 {
		registerSwapBackupRLSManager(db, name, incarnation, m)
		if norm.Enabled {
			setDBSwapBackupRLSPolicy(db, name, incarnation, norm)
		} else {
			// On a disabled rebind for the same lease incarnation, clear the
			// matching backend entry while keeping manager registration and
			// restoration state intact so incarnation cleanup restores the
			// pre-temporary baseline.
			deleteDBSwapBackupRLSPolicy(db, name, incarnation)
		}
	}
	return tok
}

func (m *CollectionManager) restoreSwapBackupRLSPolicyByToken(name string, token uint64) {
	if m == nil || name == "" || token == 0 {
		return
	}
	db := m.rawBackendDB()
	m.rlsMu.Lock()
	b, ok := m.swapBackupRLS[name]
	if !ok || b.token != token {
		m.rlsMu.Unlock()
		return
	}
	delete(m.swapBackupRLS, name)
	m.restoreSwapBackupRLSBindingLocked(name, b)
	m.rlsMu.Unlock()
	m.rlsBitmapCache.InvalidateCollection(name)
	if b.incarnation != 0 {
		unregisterSwapBackupRLSManager(db, name, b.incarnation, m)
		deleteDBSwapBackupRLSPolicy(db, name, b.incarnation)
	}
	// Token-based restoration is only used when rolling back or reconciling a
	// swap that did not install, so the backup never became visible or emitted
	// events; do not trim durable change-stream history for prior public names.
}

func (m *CollectionManager) restoreSwapBackupRLSPolicyByIncarnation(name string, incarnation uint64) {
	m.restoreSwapBackupRLSPolicyByIncarnationWithHistory(name, incarnation, true)
}

func (m *CollectionManager) restoreSwapBackupRLSPolicyByIncarnationWithHistory(name string, incarnation uint64, invalidateHistory bool) {
	if m == nil || name == "" || incarnation == 0 {
		return
	}
	db := m.rawBackendDB()
	m.rlsMu.Lock()
	b, ok := m.swapBackupRLS[name]
	if !ok || b.incarnation == 0 || b.incarnation != incarnation {
		m.rlsMu.Unlock()
		return
	}
	delete(m.swapBackupRLS, name)
	m.restoreSwapBackupRLSBindingLocked(name, b)
	m.rlsMu.Unlock()
	m.rlsBitmapCache.InvalidateCollection(name)
	unregisterSwapBackupRLSManager(db, name, incarnation, m)
	deleteDBSwapBackupRLSPolicy(db, name, incarnation)
	if invalidateHistory && (!b.hadSlot || !b.prev.Enabled) {
		m.invalidatePersistedChangeStreamHistoryForCollection(name)
	}
}

// SetCollectionRLSPolicy sets the RLS policy for a named collection on this
// manager. All existing and future Collection handles for that name observe
// the updated policy immediately.
func (m *CollectionManager) SetCollectionRLSPolicy(name string, policy RLSPolicy) {
	if m == nil || name == "" {
		return
	}
	norm := normalizeRLSPolicy(policy)
	db := m.rawBackendDB()
	m.rlsMu.Lock()
	var oldInc uint64
	if b, ok := m.swapBackupRLS[name]; ok {
		oldInc = b.incarnation
		delete(m.swapBackupRLS, name)
	}
	m.setCollectionRLSPolicyLocked(name, norm)
	m.setExplicitRLSDisabledLocked(name, !norm.Enabled)
	if oldInc != 0 {
		unregisterSwapBackupRLSManager(db, name, oldInc, m)
	}
	m.rlsMu.Unlock()
	m.rlsBitmapCache.InvalidateCollection(name)
}

func (m *CollectionManager) hasAnyRLSEnabled() bool {
	return m != nil && (m.rlsAnyEnabled.Load() || dbSwapBackupRLSCount.Load() > 0)
}

func (m *CollectionManager) collectionRequiresUnavailableRLS(meta CollectionMeta) bool {
	return meta.RequiresRLS && !m.CollectionRLSPolicy(meta.Name).Enabled
}

// hasExplicitPublicRLSPolicy reports whether name has an enabled RLS policy
// explicitly configured via SetCollectionRLSPolicy on this manager (distinguished
// from temporary swap-backup or private-staging bindings).
func (m *CollectionManager) hasExplicitPublicRLSPolicy(name string) bool {
	if m == nil || name == "" || !m.rlsAnyEnabled.Load() {
		return false
	}
	m.rlsMu.RLock()
	slot := m.rlsPolicies[name]
	_, isTempBackup := m.swapBackupRLS[name]
	m.rlsMu.RUnlock()
	if isTempBackup || slot == nil {
		return false
	}
	return slot.enabled.Load()
}

// CollectionRLSPolicy returns the effective RLS policy for a named collection.
func (m *CollectionManager) CollectionRLSPolicy(name string) RLSPolicy {
	if m == nil || name == "" || !m.hasAnyRLSEnabled() {
		return RLSPolicy{}
	}
	if m.isRLSExplicitlyDisabled(name) {
		return RLSPolicy{}
	}
	if m.rlsAnyEnabled.Load() {
		m.rlsMu.RLock()
		slot := m.rlsPolicies[name]
		m.rlsMu.RUnlock()
		if slot != nil {
			if pol := slot.load(); pol.Enabled {
				return pol
			}
		}
	}
	if pol, ok := lookupDBSwapBackupRLSPolicy(m.rawBackendDB(), name); ok {
		return pol
	}
	return RLSPolicy{}
}

func (m *CollectionManager) rlsEnabledForCollection(name string) bool {
	if m == nil || name == "" || !m.hasAnyRLSEnabled() {
		return false
	}
	if m.isRLSExplicitlyDisabled(name) {
		return false
	}
	if m.rlsAnyEnabled.Load() {
		m.rlsMu.RLock()
		slot := m.rlsPolicies[name]
		m.rlsMu.RUnlock()
		if slot != nil && slot.enabled.Load() {
			return true
		}
	}
	_, ok := lookupDBSwapBackupRLSPolicy(m.rawBackendDB(), name)
	return ok
}

func (m *CollectionManager) rlsEnabledForScope(exact, prefix string) bool {
	if m == nil || !m.hasAnyRLSEnabled() {
		return false
	}
	if exact != "" && m.isRLSExplicitlyDisabled(exact) {
		return false
	}
	if m.rlsAnyEnabled.Load() {
		m.rlsMu.RLock()
		if exact != "" {
			slot := m.rlsPolicies[exact]
			enabled := slot != nil && slot.enabled.Load()
			m.rlsMu.RUnlock()
			if enabled {
				return true
			}
		} else {
			for name, slot := range m.rlsPolicies {
				if !slot.enabled.Load() {
					continue
				}
				if prefix == "" || strings.HasPrefix(name, prefix) {
					m.rlsMu.RUnlock()
					return true
				}
			}
			m.rlsMu.RUnlock()
		}
	}
	return hasDBSwapBackupRLSForScopeExcluding(m.rawBackendDB(), exact, prefix, m.snapshotExplicitRLSDisabled())
}

// SetRLSPolicy configures engine-level Row-Level Security for this collection.
// It is safe for concurrent use.
func (c *Collection) SetRLSPolicy(policy RLSPolicy) {
	if c == nil {
		return
	}
	if c.manager != nil && c.name != "" {
		c.manager.SetCollectionRLSPolicy(c.name, policy)
		return
	}
	c.rlsLocal.store(policy)
}

// RLSPolicy returns the current RLSPolicy configured on this collection.
func (c *Collection) RLSPolicy() RLSPolicy {
	if c == nil {
		return RLSPolicy{}
	}
	if c.manager != nil && c.name != "" {
		return c.manager.CollectionRLSPolicy(c.name)
	}
	return c.rlsLocal.load()
}

// RLSEnabled reports whether Row-Level Security is currently enabled on this
// collection. When false, callers incur only a single atomic load with zero
// allocations.
func (c *Collection) RLSEnabled() bool {
	if c == nil {
		return false
	}
	if c.manager != nil && c.name != "" {
		if c.manager.rlsEnabledForCollection(c.name) {
			return true
		}
		return c.currentMeta().RequiresRLS
	}
	return c.rlsLocal.enabled.Load() || c.currentMeta().RequiresRLS
}

// ResolveRLSPrincipal validates the caller's RLS Principal from ctx.
// When RLS is disabled or p.AllowBypass is true, bypass is true and err is nil.
// When RLS is enabled and the principal is missing or has no valid TenantID /
// TenantIDs without AllowBypass, ErrRLSMissingPrincipal is returned fail-closed.
func (c *Collection) ResolveRLSPrincipal(ctx context.Context) (p Principal, policy RLSPolicy, bypass bool, err error) {
	if !c.RLSEnabled() {
		return Principal{}, RLSPolicy{}, true, nil
	}
	return c.resolveRLSPrincipalForMeta(ctx, c.currentMeta())
}

func (c *Collection) resolveRLSPrincipalForMeta(ctx context.Context, meta CollectionMeta) (p Principal, policy RLSPolicy, bypass bool, err error) {
	policy = c.RLSPolicy()
	if !policy.Enabled {
		if meta.RequiresRLS {
			p, ok := PrincipalFromContext(ctx)
			if ok && p.AllowBypass {
				return p, RLSPolicy{}, true, nil
			}
			return Principal{}, RLSPolicy{}, false, ErrRLSMissingPrincipal
		}
		return Principal{}, RLSPolicy{}, true, nil
	}
	p, ok := PrincipalFromContext(ctx)
	if !ok {
		return Principal{}, policy, false, ErrRLSMissingPrincipal
	}
	if p.AllowBypass {
		return p, policy, true, nil
	}
	if len(p.EffectiveTenantIDs()) == 0 {
		return Principal{}, policy, false, ErrRLSMissingPrincipal
	}
	return p, policy, false, nil
}

// ResolveRLSRead resolves the caller's Principal and compiles declarative,
// pushable read predicates when policy.ReadPredicate is nil. It is the single
// canonical seam shared by collections, query, and sql.
func (c *Collection) ResolveRLSRead(ctx context.Context) (RLSResolvedRead, error) {
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return RLSResolvedRead{}, err
	}
	if bypass {
		return RLSResolvedRead{Principal: p, Policy: policy, Bypass: true}, nil
	}
	if policy.ReadPredicate != nil {
		return RLSResolvedRead{
			Principal:        p,
			Policy:           policy,
			RowCheckRequired: true,
		}, nil
	}
	tenantIDs := p.EffectiveTenantIDs()
	tenantField := policy.EffectiveTenantField()
	preds := make([]RLSPredicate, 0, 1)
	if len(tenantIDs) == 1 {
		preds = append(preds, RLSPredicate{
			Field:  tenantField,
			Op:     RLSPredicateEq,
			StrVal: tenantIDs[0],
		})
	} else {
		preds = append(preds, RLSPredicate{
			Field:   tenantField,
			Op:      RLSPredicateIn,
			StrVals: tenantIDs,
		})
	}
	if policy.ReadFilter != nil {
		extra, ok := policy.ReadFilter(p)
		if !ok {
			return RLSResolvedRead{}, ErrRLSDenied
		}
		for _, ep := range extra {
			if ep.Field == "" {
				return RLSResolvedRead{}, ErrRLSDenied
			}
			if ep.CaseInsensitive && (ep.Op != RLSPredicateContainsAny || ep.IsInt64) {
				return RLSResolvedRead{}, ErrRLSDenied
			}
			switch ep.Op {
			case RLSPredicateEq:
			case RLSPredicateIn:
				if (ep.IsInt64 && len(ep.IntVals) == 0) || (!ep.IsInt64 && len(ep.StrVals) == 0) {
					return RLSResolvedRead{}, ErrRLSDenied
				}
			case RLSPredicateContainsAny:
				if ep.IsInt64 {
					return RLSResolvedRead{}, ErrRLSDenied
				}
			default:
				return RLSResolvedRead{}, ErrRLSDenied
			}
			preds = append(preds, ep)
		}
	}
	return RLSResolvedRead{
		Principal:  p,
		Policy:     policy,
		Predicates: preds,
	}, nil
}

func (c *Collection) rlsDocFormat() DocumentFormat {
	if c == nil {
		return ""
	}
	if meta := c.meta.Load(); meta != nil {
		return normalizedDocumentFormat(meta.Options.DocumentFormat)
	}
	return ""
}

// CheckRLSRead evaluates the RLS read policy against doc for principal p.
func (c *Collection) CheckRLSRead(ctx context.Context, p Principal, policy RLSPolicy, doc []byte) (bool, error) {
	return c.checkRLSReadWithMaterializerBounded(ctx, p, policy, c.rlsDocFormat(), doc, nil, nil, 0)
}

// CheckRLSReadBounded evaluates the RLS read policy against doc while capping
// TemplateV1 JSON materialization to maxMaterializeBytes when > 0.
func (c *Collection) CheckRLSReadBounded(ctx context.Context, p Principal, policy RLSPolicy, doc []byte, maxMaterializeBytes int64) (bool, error) {
	return c.checkRLSReadWithMaterializerBounded(ctx, p, policy, c.rlsDocFormat(), doc, nil, nil, maxMaterializeBytes)
}

func (c *Collection) checkRLSReadWithMaterializer(
	ctx context.Context,
	p Principal,
	policy RLSPolicy,
	format DocumentFormat,
	doc []byte,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
) (bool, error) {
	return c.checkRLSReadWithMaterializerBounded(ctx, p, policy, format, doc, mat, jsonScratch, 0)
}

func (c *Collection) checkRLSReadWithMaterializerBounded(
	ctx context.Context,
	p Principal,
	policy RLSPolicy,
	format DocumentFormat,
	doc []byte,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
	maxMaterializeBytes int64,
) (bool, error) {
	if !policy.Enabled || p.AllowBypass {
		return true, nil
	}
	evalDoc, evalFormat, err := c.materializeRLSDocBounded(doc, format, mat, jsonScratch, maxMaterializeBytes)
	if err != nil {
		return false, err
	}
	return checkRLSDocRead(ctx, p, policy, evalFormat, evalDoc)
}

func checkRLSDocRead(ctx context.Context, p Principal, policy RLSPolicy, format DocumentFormat, doc []byte) (bool, error) {
	if !policy.Enabled || p.AllowBypass {
		return true, nil
	}
	if hasTemplateV1Magic(doc, templateV1InputMagic) {
		jsonDoc, err := materializeTemplateV1InputEnvelopeJSON(doc)
		if err != nil {
			return false, err
		}
		doc = jsonDoc
		format = DocumentFormatJSON
	}
	if policy.ReadPredicate != nil {
		return policy.ReadPredicate(ctx, p, doc)
	}
	tenantVal, ok := extractRLSTenantValue(doc, format, policy.EffectiveTenantField())
	if !ok || !p.HasTenant(tenantVal) {
		return false, nil
	}
	if policy.ReadFilter != nil {
		extra, ok := policy.ReadFilter(p)
		if !ok {
			return false, ErrRLSDenied
		}
		if !matchRLSDocPredicates(doc, format, extra) {
			return false, nil
		}
	}
	return true, nil
}

func matchRLSDocPredicates(doc []byte, format DocumentFormat, preds []RLSPredicate) bool {
	for _, pred := range preds {
		if pred.Field == "" {
			return false
		}
		if pred.CaseInsensitive && (pred.Op != RLSPredicateContainsAny || pred.IsInt64) {
			return false
		}
		if pred.Op == RLSPredicateContainsAny {
			if pred.IsInt64 || !matchRLSStringListContainsAny(doc, format, pred.Field, pred.StrVals, pred.CaseInsensitive) {
				return false
			}
			continue
		}
		if pred.IsInt64 {
			iv, ok := extractRLSInt64Value(doc, format, pred.Field)
			if !ok {
				return false
			}
			switch pred.Op {
			case RLSPredicateEq:
				if iv != pred.IntVal {
					return false
				}
			case RLSPredicateIn:
				matched := false
				for _, want := range pred.IntVals {
					if iv == want {
						matched = true
						break
					}
				}
				if !matched {
					return false
				}
			default:
				return false
			}
			continue
		}
		sv, ok := extractRLSTenantValue(doc, format, pred.Field)
		if !ok {
			return false
		}
		switch pred.Op {
		case RLSPredicateEq:
			if sv != pred.StrVal {
				return false
			}
		case RLSPredicateIn:
			matched := false
			for _, want := range pred.StrVals {
				if sv == want {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func extractRLSInt64Value(doc []byte, format DocumentFormat, field string) (int64, bool) {
	if len(doc) == 0 || field == "" {
		return 0, false
	}
	isBSON := format == DocumentFormatBSON || (format == "" && looksLikeBSONDoc(doc))
	if isBSON {
		var (
			rv  bson.RawValue
			err error
		)
		if strings.IndexByte(field, '.') < 0 {
			rv, err = bson.Raw(doc).LookupErr(field)
		} else {
			rv, err = bson.Raw(doc).LookupErr(strings.Split(field, ".")...)
		}
		if err != nil {
			return 0, false
		}
		switch rv.Type {
		case bson.TypeInt32:
			return int64(rv.Int32()), true
		case bson.TypeInt64:
			return rv.Int64(), true
		default:
			return 0, false
		}
	}
	if !utf8.Valid(doc) || bytes.Contains(doc, jsonUnicodeEscapeSeq) {
		raw, ok := extractJSONLastKeyValueFallback(doc, field)
		if !ok {
			return 0, false
		}
		num, isNum := raw.(json.Number)
		if !isNum {
			return 0, false
		}
		s := num.String()
		if len(s) == 0 || s[0] == '+' {
			return 0, false
		}
		iv, parseErr := strconv.ParseInt(s, 10, 64)
		if parseErr != nil {
			return 0, false
		}
		return iv, true
	}
	val, dataType, ok, err := extractJSONLastKeyValue(doc, field)
	if err != nil || !ok || dataType != jsonparser.Number || len(val) == 0 || val[0] == '+' {
		return 0, false
	}
	iv, err := strconv.ParseInt(string(val), 10, 64)
	if err != nil {
		return 0, false
	}
	return iv, true
}

func matchRLSPredicateSliceValue(col *ProjectedColumnSlice, rowIdx int, pred RLSPredicate) bool {
	if col == nil || rowIdx < 0 || pred.CaseInsensitive {
		return false
	}
	if col.Missing != nil && rowIdx < len(col.Missing) && col.Missing[rowIdx] {
		return false
	}
	if col.Valid != nil && rowIdx < len(col.Valid) && !col.Valid[rowIdx] {
		return false
	}
	if pred.IsInt64 {
		if col.Kind != ProjectedColumnInt64 || rowIdx >= len(col.Int64s) {
			return false
		}
		v := col.Int64s[rowIdx]
		if pred.Op == RLSPredicateEq {
			return v == pred.IntVal
		}
		if pred.Op == RLSPredicateIn {
			for _, want := range pred.IntVals {
				if v == want {
					return true
				}
			}
		}
		return false
	}
	if col.Kind != ProjectedColumnString {
		return false
	}
	var sv string
	if col.DictBytes != nil {
		if code, ok := projectedColumnDictCodeAt(col, rowIdx); ok && code >= 0 && code < len(col.DictBytes) {
			sv = string(col.DictBytes[code])
		} else {
			return false
		}
	} else if len(col.DictOffsets) > 1 {
		if code, ok := projectedColumnDictCodeAt(col, rowIdx); ok && code >= 0 && code+1 < len(col.DictOffsets) {
			start := int(col.DictOffsets[code])
			end := int(col.DictOffsets[code+1])
			if start >= 0 && start <= end && end <= len(col.DictArena) {
				sv = string(col.DictArena[start:end])
			} else {
				return false
			}
		} else {
			return false
		}
	} else if col.Dict != nil {
		if code, ok := projectedColumnDictCodeAt(col, rowIdx); ok && code >= 0 && code < len(col.Dict) {
			sv = col.Dict[code]
		} else {
			return false
		}
	} else if rowIdx < len(col.Strings) {
		sv = col.Strings[rowIdx]
	} else {
		return false
	}
	if pred.Op == RLSPredicateEq {
		return sv == pred.StrVal
	}
	if pred.Op == RLSPredicateIn {
		for _, want := range pred.StrVals {
			if sv == want {
				return true
			}
		}
	}
	return false
}

func projectedColumnDictCodeAt(col *ProjectedColumnSlice, rowIdx int) (int, bool) {
	if col.DictCodesU32 != nil {
		if rowIdx >= len(col.DictCodesU32) {
			return 0, false
		}
		return int(col.DictCodesU32[rowIdx]), true
	}
	if rowIdx >= len(col.DictCodes) {
		return 0, false
	}
	return int(col.DictCodes[rowIdx]), true
}

func rlsStringSliceContains(haystack []string, needle string) bool {
	for _, v := range haystack {
		if v == needle {
			return true
		}
	}
	return false
}

func rlsStringSliceContainsMatch(haystack []string, needle string, caseInsensitive bool) bool {
	if !caseInsensitive {
		return rlsStringSliceContains(haystack, needle)
	}
	for _, v := range haystack {
		if strings.EqualFold(v, needle) {
			return true
		}
	}
	return false
}

func rlsStringSliceSubset(sub, sup []string) bool {
	for _, v := range sub {
		if !rlsStringSliceContains(sup, v) {
			return false
		}
	}
	return true
}

func rlsInt64SliceSubset(sub, sup []int64) bool {
	for _, v := range sub {
		found := false
		for _, w := range sup {
			if v == w {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func columnZonePredicatesEqual(a, b ColumnZonePredicate) bool {
	if a.Column != b.Column || a.Op != b.Op || a.IsString != b.IsString || a.Negated != b.Negated || a.CaseInsensitive != b.CaseInsensitive || a.RequireNoNullsToPrune != b.RequireNoNullsToPrune {
		return false
	}
	if a.IsString {
		if a.Op == ColumnZoneOpIn || a.Op == ColumnZoneOpContainsAny {
			return len(a.StrSet) == len(b.StrSet) && rlsStringSliceSubset(a.StrSet, b.StrSet) && rlsStringSliceSubset(b.StrSet, a.StrSet)
		}
		return a.StrVal == b.StrVal
	}
	if a.Op == ColumnZoneOpIn {
		return len(a.IntSet) == len(b.IntSet) && rlsInt64SliceSubset(a.IntSet, b.IntSet) && rlsInt64SliceSubset(b.IntSet, a.IntSet)
	}
	return a.IntVal == b.IntVal
}

func (c *Collection) checkRLSMutatePreimageWithMaterializer(
	ctx context.Context,
	p Principal,
	policy RLSPolicy,
	format DocumentFormat,
	doc []byte,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
	hiddenErr error,
) error {
	allowed, err := c.checkRLSReadWithMaterializer(ctx, p, policy, format, doc, mat, jsonScratch)
	if err != nil {
		return err
	}
	if !allowed {
		return hiddenErr
	}
	// Independently enforce mutation authorization on the existing document so
	// read-only TenantIDs memberships can never authorize deleting or moving a
	// row owned by another tenant into the caller's writable TenantID.
	// Preserve replacement-only semantics for existing custom WriteCheck hooks:
	// never invoke WriteCheck on preimages; use WritePreimageCheck when
	// configured, otherwise enforce default tenant ownership.
	if policy.WritePreimageCheck != nil {
		evalDoc, _, err := c.materializeRLSDoc(doc, format, mat, jsonScratch)
		if err != nil {
			return err
		}
		return policy.WritePreimageCheck(ctx, p, evalDoc)
	}
	if p.TenantID == "" {
		return ErrRLSDenied
	}
	evalDoc, evalFormat, err := c.materializeRLSDoc(doc, format, mat, jsonScratch)
	if err != nil {
		return err
	}
	tenantVal, ok := extractRLSTenantValue(evalDoc, evalFormat, policy.EffectiveTenantField())
	if !ok || tenantVal != p.TenantID {
		return ErrRLSDenied
	}
	return nil
}

// CheckRLSWrite evaluates the RLS write policy against doc for principal p.
func (c *Collection) CheckRLSWrite(ctx context.Context, p Principal, policy RLSPolicy, doc []byte) error {
	return c.checkRLSWriteWithMaterializer(ctx, p, policy, c.rlsDocFormat(), doc, nil, nil)
}

func (c *Collection) checkRLSWriteWithMaterializer(
	ctx context.Context,
	p Principal,
	policy RLSPolicy,
	format DocumentFormat,
	doc []byte,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
) error {
	if !policy.Enabled || p.AllowBypass {
		return nil
	}
	evalDoc, evalFormat, err := c.materializeRLSDoc(doc, format, mat, jsonScratch)
	if err != nil {
		return err
	}
	if policy.WriteCheck != nil {
		return policy.WriteCheck(ctx, p, evalDoc)
	}
	if p.TenantID == "" {
		return ErrRLSDenied
	}
	tenantVal, ok := extractRLSTenantValue(evalDoc, evalFormat, policy.EffectiveTenantField())
	if !ok || tenantVal != p.TenantID {
		return ErrRLSDenied
	}
	return nil
}

func (c *Collection) materializeRLSDoc(
	doc []byte,
	format DocumentFormat,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
) ([]byte, DocumentFormat, error) {
	return c.materializeRLSDocBounded(doc, format, mat, jsonScratch, 0)
}

func (c *Collection) materializeRLSDocBounded(
	doc []byte,
	format DocumentFormat,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
	maxMaterializeBytes int64,
) ([]byte, DocumentFormat, error) {
	if len(doc) == 0 {
		return doc, format, nil
	}
	if hasTemplateV1Magic(doc, templateV1InputMagic) {
		var dst []byte
		if jsonScratch != nil {
			dst = (*jsonScratch)[:0]
		}
		jsonDoc, err := materializeTemplateV1InputEnvelopeJSONBounded(doc, dst, maxMaterializeBytes)
		if err != nil {
			return nil, "", err
		}
		if jsonScratch != nil {
			*jsonScratch = jsonDoc
		}
		return jsonDoc, DocumentFormatJSON, nil
	}
	if format == DocumentFormatTemplateV1 || hasTemplateV1Magic(doc, templateV1StoredMagic) {
		if !hasTemplateV1Magic(doc, templateV1StoredMagic) {
			return doc, DocumentFormatJSON, nil
		}
		if mat != nil {
			var dst []byte
			if jsonScratch != nil {
				dst = (*jsonScratch)[:0]
			}
			var (
				raw []byte
				err error
			)
			if maxMaterializeBytes > 0 {
				raw, err = mat.MaterializeJSONIntoWithMaxBytes(dst, doc, maxMaterializeBytes)
			} else {
				raw, err = mat.MaterializeJSONInto(dst, doc)
			}
			if err != nil {
				return nil, "", err
			}
			if jsonScratch != nil {
				*jsonScratch = raw
			}
			return raw, DocumentFormatJSON, nil
		}
		if c == nil {
			return nil, "", errCollectionNil
		}
		oneShot, err := c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, "", err
		}
		defer func() { _ = oneShot.Close() }()
		var raw []byte
		if maxMaterializeBytes > 0 {
			raw, err = oneShot.MaterializeJSONIntoWithMaxBytes(nil, doc, maxMaterializeBytes)
		} else {
			raw, err = oneShot.MaterializeJSONInto(nil, doc)
		}
		if err != nil {
			return nil, "", err
		}
		return raw, DocumentFormatJSON, nil
	}
	return doc, format, nil
}

func materializeTemplateV1InputEnvelopeJSON(doc []byte) ([]byte, error) {
	return materializeTemplateV1InputEnvelopeJSONBounded(doc, nil, 0)
}

func materializeTemplateV1InputEnvelopeJSONBounded(doc []byte, dst []byte, maxMaterializeBytes int64) ([]byte, error) {
	parsed, err := parseTemplateV1InsertEnvelope(doc)
	if err != nil {
		return nil, err
	}
	mem := &templateV1MemoryResolver{
		templatesByID:   make(map[uint64]*templateV1Template, len(parsed.records)),
		templatesByHash: make(map[[32]byte]*templateV1Template, len(parsed.records)),
	}
	for i, rec := range parsed.records {
		if rec.tpl == nil {
			return nil, errors.New("collections: malformed template-v1 template record")
		}
		tpl := &templateV1Template{
			id:     uint64(i + 1),
			hash:   rec.hash,
			fields: rec.tpl.fields,
		}
		if err := mem.addTemplate(tpl); err != nil {
			return nil, err
		}
	}
	stored, err := convertTemplateV1InsertDocumentToStored(doc[parsed.hashDocumentOffset:], mem)
	if err != nil {
		return nil, err
	}
	if maxMaterializeBytes > 0 {
		if _, err := templateV1StoredDocumentJSONLen(stored, mem, maxMaterializeBytes); err != nil {
			return nil, err
		}
	}
	return appendTemplateV1StoredDocumentJSON(dst, stored, mem)
}

func looksLikeBSONDoc(doc []byte) bool {
	if len(doc) < 5 {
		return false
	}
	// JSON objects begin with '{' (possibly preceded by ASCII whitespace).
	for _, b := range doc {
		switch b {
		case ' ', '\t', '\n', '\r':
			continue
		case '{':
			return false
		default:
			// Check BSON 4-byte little-endian document length + trailing NUL.
			size := int(uint32(doc[0]) | uint32(doc[1])<<8 | uint32(doc[2])<<16 | uint32(doc[3])<<24)
			return size == len(doc) && doc[len(doc)-1] == 0
		}
	}
	return false
}

func extractRLSTenantValue(doc []byte, format DocumentFormat, field string) (string, bool) {
	if len(doc) == 0 || field == "" {
		return "", false
	}
	isBSON := format == DocumentFormatBSON || (format == "" && looksLikeBSONDoc(doc))
	if isBSON {
		return extractRLSTenantValueBSON(doc, field)
	}
	if v, ok := extractRLSTenantValueJSON(doc, field); ok {
		return v, true
	}
	// Fallback: if format was not explicitly BSON (e.g. mixed/uninitialized handle)
	// and payload is BSON, try BSON lookup.
	if format != DocumentFormatJSON && looksLikeBSONDoc(doc) {
		return extractRLSTenantValueBSON(doc, field)
	}
	return "", false
}

func extractRLSTenantValueBSON(doc []byte, field string) (string, bool) {
	var (
		rv  bson.RawValue
		err error
	)
	if strings.IndexByte(field, '.') < 0 {
		rv, err = bson.Raw(doc).LookupErr(field)
	} else {
		rv, err = bson.Raw(doc).LookupErr(strings.Split(field, ".")...)
	}
	if err != nil || rv.Type != bson.TypeString {
		return "", false
	}
	return rv.StringValue(), true
}

var jsonUnicodeEscapeSeq = []byte(`\u`)

// hasJSONSurrogateEscape reports whether b contains a JSON \uD8xx..\uDFxx
// (case-insensitive) UTF-16 surrogate escape sequence — the exact escape class
// that buger/jsonparser mis-decodes or rejects differently from encoding/json.
func hasJSONSurrogateEscape(b []byte) bool {
	for i := 0; i+4 <= len(b); {
		idx := bytes.Index(b[i:], jsonUnicodeEscapeSeq)
		if idx < 0 {
			return false
		}
		pos := i + idx
		if pos+4 <= len(b) {
			h1 := b[pos+2]
			h2 := b[pos+3]
			if (h1 == 'd' || h1 == 'D') &&
				((h2 >= '8' && h2 <= '9') || (h2 >= 'a' && h2 <= 'f') || (h2 >= 'A' && h2 <= 'F')) {
				return true
			}
		}
		i = pos + 2
	}
	return false
}

// unescapeJSONStringExact unescapes raw JSON string content (without outer
// quotes) with exact encoding/json semantics: all UTF-16 surrogates (paired,
// unpaired, or malformed pairs like \uD800xxDC00 / \uD800\uE000 / \uDC00\uDC00)
// and raw invalid UTF-8 bytes normalize identically to encoding/json (each
// invalid byte -> U+FFFD). Valid-UTF-8 strings without \u stay on the
// zero-alloc fast path.
func unescapeJSONStringExact(raw []byte, dst []byte) ([]byte, error) {
	if !bytes.Contains(raw, jsonUnicodeEscapeSeq) && utf8.Valid(raw) {
		if bytes.IndexByte(raw, '\\') < 0 {
			return raw, nil
		}
		return jsonparser.Unescape(raw, dst)
	}
	quoted := make([]byte, 0, len(raw)+2)
	quoted = append(quoted, '"')
	quoted = append(quoted, raw...)
	quoted = append(quoted, '"')
	var s string
	if err := json.Unmarshal(quoted, &s); err != nil {
		return nil, err
	}
	return append(dst[:0], s...), nil
}

// extractJSONLastKeyValue walks a dot-separated field path through a JSON
// object using last-key-wins semantics (matching encoding/json, secondary
// index builders, and the typed column store). It validates the entire JSON
// document with json.Valid(doc) so trailing tokens, trailing commas, or
// malformed sibling values fail closed. Any parse error, missing segment, or
// non-object intermediate segment fails closed.
func extractJSONLastKeyValue(doc []byte, field string) ([]byte, jsonparser.ValueType, bool, error) {
	if len(doc) == 0 || field == "" || !json.Valid(doc) {
		return nil, jsonparser.NotExist, false, nil
	}
	cur := doc
	rest := field
	for {
		dot := strings.IndexByte(rest, '.')
		var seg string
		hasMore := dot >= 0
		if hasMore {
			seg = rest[:dot]
			rest = rest[dot+1:]
		} else {
			seg = rest
		}
		if seg == "" {
			return nil, jsonparser.NotExist, false, nil
		}
		var (
			found    bool
			lastVal  []byte
			lastType jsonparser.ValueType
		)
		err := jsonparser.ObjectEach(cur, func(key, value []byte, dataType jsonparser.ValueType, _ int) error {
			if len(key) == len(seg) && string(key) == seg {
				found = true
				lastVal = value
				lastType = dataType
			}
			return nil
		})
		if err != nil {
			return nil, jsonparser.NotExist, false, err
		}
		if !found {
			return nil, jsonparser.NotExist, false, nil
		}
		if !hasMore {
			return lastVal, lastType, true, nil
		}
		if lastType != jsonparser.Object {
			return nil, jsonparser.NotExist, false, nil
		}
		cur = lastVal
	}
}

// extractJSONLastKeyValueFallback decodes doc with encoding/json (UseNumber)
// so all UTF-16 surrogates (including malformed pairs like \uD800xxDC00,
// \uD800\uE000, \uDC00\uDC00) and raw invalid UTF-8 bytes normalize to U+FFFD
// identically to secondary index builders, RowFieldProjector, and ColumnStore
// extraction while staying strictly fail-closed on malformed JSON, invalid
// non-surrogate escapes, non-object roots, and trailing non-whitespace tokens.
func extractJSONLastKeyValueFallback(doc []byte, field string) (any, bool) {
	if len(doc) == 0 || field == "" {
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var root map[string]any
	if err := dec.Decode(&root); err != nil || root == nil {
		return nil, false
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, false
	}
	var cur any = root
	rest := field
	for {
		dot := strings.IndexByte(rest, '.')
		var seg string
		hasMore := dot >= 0
		if hasMore {
			seg = rest[:dot]
			rest = rest[dot+1:]
		} else {
			seg = rest
		}
		if seg == "" {
			return nil, false
		}
		obj, ok := cur.(map[string]any)
		if !ok || obj == nil {
			return nil, false
		}
		val, exists := obj[seg]
		if !exists {
			return nil, false
		}
		if !hasMore {
			return val, true
		}
		cur = val
	}
}

func extractRLSTenantValueJSON(doc []byte, field string) (string, bool) {
	if len(doc) == 0 || field == "" {
		return "", false
	}
	if !utf8.Valid(doc) || bytes.Contains(doc, jsonUnicodeEscapeSeq) {
		raw, ok := extractJSONLastKeyValueFallback(doc, field)
		if !ok {
			return "", false
		}
		s, isStr := raw.(string)
		return s, isStr
	}
	val, dataType, ok, err := extractJSONLastKeyValue(doc, field)
	if err != nil || !ok || dataType != jsonparser.String {
		return "", false
	}
	if bytes.IndexByte(val, '\\') >= 0 {
		unescaped, err := unescapeJSONStringExact(val, nil)
		if err != nil {
			return "", false
		}
		return string(unescaped), true
	}
	return string(val), true
}

func matchRLSStringListContainsAny(doc []byte, format DocumentFormat, field string, want []string, caseInsensitive bool) bool {
	if len(doc) == 0 || field == "" || len(want) == 0 {
		return false
	}
	isBSON := format == DocumentFormatBSON || (format == "" && looksLikeBSONDoc(doc))
	if isBSON {
		return matchRLSStringListContainsAnyBSON(doc, field, want, caseInsensitive)
	}
	if matched, handled := matchRLSStringListContainsAnyJSON(doc, field, want, caseInsensitive); handled {
		return matched
	}
	if format != DocumentFormatJSON && looksLikeBSONDoc(doc) {
		return matchRLSStringListContainsAnyBSON(doc, field, want, caseInsensitive)
	}
	return false
}

func matchRLSStringListContainsAnyBSON(doc []byte, field string, want []string, caseInsensitive bool) bool {
	var (
		rv  bson.RawValue
		err error
	)
	if strings.IndexByte(field, '.') < 0 {
		rv, err = bson.Raw(doc).LookupErr(field)
	} else {
		rv, err = bson.Raw(doc).LookupErr(strings.Split(field, ".")...)
	}
	if err != nil || rv.Type != bson.TypeArray {
		return false
	}
	vals, err := rv.Array().Values()
	if err != nil {
		return false
	}
	matched := false
	for _, elem := range vals {
		if elem.Type != bson.TypeString {
			return false
		}
		if !matched && rlsStringSliceContainsMatch(want, elem.StringValue(), caseInsensitive) {
			matched = true
		}
	}
	return matched
}

func matchRLSStringListContainsAnyJSON(doc []byte, field string, want []string, caseInsensitive bool) (matched bool, handled bool) {
	if !utf8.Valid(doc) || bytes.Contains(doc, jsonUnicodeEscapeSeq) {
		raw, ok := extractJSONLastKeyValueFallback(doc, field)
		if !ok {
			return false, true
		}
		arr, isArr := raw.([]any)
		if !isArr {
			return false, true
		}
		found := false
		for _, elem := range arr {
			s, isStr := elem.(string)
			if !isStr {
				return false, true
			}
			if !found && rlsStringSliceContainsMatch(want, s, caseInsensitive) {
				found = true
			}
		}
		return found, true
	}
	val, dataType, ok, err := extractJSONLastKeyValue(doc, field)
	if err != nil || !ok {
		return false, false
	}
	if dataType != jsonparser.Array {
		return false, true
	}
	var (
		found   bool
		invalid bool
		scratch []byte
	)
	_, arrErr := jsonparser.ArrayEach(val, func(elem []byte, elemType jsonparser.ValueType, _ int, elemErr error) {
		if invalid {
			return
		}
		if elemErr != nil || elemType != jsonparser.String {
			invalid = true
			return
		}
		if found {
			return
		}
		if bytes.IndexByte(elem, '\\') >= 0 {
			unescaped, uerr := unescapeJSONStringExact(elem, scratch[:0])
			if uerr != nil {
				invalid = true
				return
			}
			scratch = unescaped[:0]
			elem = unescaped
		}
		if caseInsensitive {
			elemStr := string(elem)
			for _, w := range want {
				if strings.EqualFold(elemStr, w) {
					found = true
					break
				}
			}
		} else {
			for _, w := range want {
				if len(elem) == len(w) && string(elem) == w {
					found = true
					break
				}
			}
		}
	})
	if invalid || arrErr != nil {
		return false, true
	}
	return found, true
}

// rlsTrustsSecondaryTenantIndex reports whether a secondary index on the
// collection's tenant field is guaranteed to agree with document-level RLS:
// strict RowSchema (with tenantField typed as RowColString, not RowColBytes),
// column-only RetainedPayload=none, or canonical JSON (last-key-wins on both
// index extraction and RLS). Schemaless template-v1 (where templateV1KindBytes
// indexes raw bytes into IndexValueString while RLS materializes base64 JSON)
// and BSON (first-key-wins) remain fail-closed.
func rlsTrustsSecondaryTenantIndex(meta CollectionMeta, tenantField string) bool {
	if tenantField == "" {
		return false
	}
	if meta.Options.RowSchema != nil {
		for _, col := range meta.Options.RowSchema.Columns {
			if col.Name == tenantField {
				return col.Type == RowColString
			}
		}
		return false
	}
	if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.RetainedPayload == ColumnRetainedPayloadNone {
		return true
	}
	return normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatJSON
}

func (c *Collection) getUnchecked(documentID []byte) ([]byte, error) {
	out, found, err := c.getIntoUnchecked(documentID, nil)
	if err != nil || !found {
		return nil, err
	}
	if len(out) == 0 {
		return []byte{}, nil
	}
	if cap(out) == len(out) {
		return out, nil
	}
	owned := make([]byte, len(out))
	copy(owned, out)
	return owned, nil
}

// GetIntoWithFormatContext reads one document by primary ID into dst while
// enforcing Row-Level Security using the Principal in ctx. When RLS is
// disabled, this delegates directly to GetIntoWithFormat with zero overhead.
// When RLS is enabled, missing principals return ErrRLSMissingPrincipal, and
// cross-tenant documents return (dst[:0], "", false, nil) so callers treat them
// identically to missing rows.
func (c *Collection) GetIntoWithFormatContext(ctx context.Context, documentID []byte, dst []byte) ([]byte, DocumentFormat, bool, error) {
	var (
		p      Principal
		policy RLSPolicy
		bypass bool
		err    error
	)
	if !c.RLSEnabled() {
		val, fmtID, found, fastErr := c.GetIntoWithFormat(documentID, dst)
		if !errors.Is(fastErr, ErrRLSMissingPrincipal) {
			return val, fmtID, found, fastErr
		}
		p, policy, bypass, err = c.resolveRLSPrincipalForMeta(ctx, CollectionMeta{RequiresRLS: true})
		if err != nil {
			return dst[:0], "", false, err
		}
	} else {
		p, policy, bypass, err = c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return dst[:0], "", false, err
		}
	}
	var (
		val   []byte
		fmtID DocumentFormat
		found bool
	)
	// Read into a private buffer for non-bypass callers so unauthorized document
	// bytes are never written into caller-owned dst backing arrays.
	readDst := dst
	if !bypass {
		readDst = nil
	}
	if c != nil && c.nativeJSON != nil {
		val, fmtID, found, err = c.nativeGetIntoWithFormatAccess(documentID, readDst, true)
	} else {
		val, found, err = c.getIntoUnchecked(documentID, readDst)
		if err == nil {
			fmtID = c.currentMeta().Options.DocumentFormat
		}
	}
	if err != nil || !found {
		if !bypass {
			return dst[:0], fmtID, found, err
		}
		return val, fmtID, found, err
	}
	if !bypass {
		allowed, checkErr := c.checkRLSReadWithMaterializer(ctx, p, policy, normalizedDocumentFormat(fmtID), val, nil, nil)
		if checkErr != nil {
			return dst[:0], "", false, checkErr
		}
		if !allowed {
			return dst[:0], "", false, nil
		}
		val = append(dst[:0], val...)
	}
	return val, fmtID, true, nil
}

// GetIntoWithFormatBoundedContext reads one document by primary ID into dst
// while enforcing Row-Level Security and bounding external value-log decodes,
// inline/reconstructed document reads, and TemplateV1 RLS materialization to
// the caller's remaining live headroom.
func (c *Collection) GetIntoWithFormatBoundedContext(
	ctx context.Context,
	documentID []byte,
	dst []byte,
	maxExternalDecodeBytes int64,
	remainingLiveBytes func() (int64, error),
) ([]byte, DocumentFormat, bool, error) {
	if maxExternalDecodeBytes <= 0 && remainingLiveBytes == nil {
		return c.GetIntoWithFormatContext(ctx, documentID, dst)
	}
	var (
		p      Principal
		policy RLSPolicy
		bypass bool
		err    error
	)
	if c.RLSEnabled() {
		p, policy, bypass, err = c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return dst[:0], "", false, err
		}
	} else {
		bypass = true
	}
	view, err := c.openCollectionReadViewUncheckedContext(ctx)
	if err != nil {
		return dst[:0], "", false, err
	}
	defer func() {
		_ = view.Close()
	}()
	// Read into a private buffer for non-bypass callers so unauthorized document
	// bytes are never written into caller-owned dst backing arrays.
	readDst := dst
	if !bypass {
		readDst = nil
	}
	val, fmtID, found, err := view.getIntoWithFormatUncheckedBounded(documentID, readDst, maxExternalDecodeBytes, remainingLiveBytes, remainingLiveBytes, 0, nil)
	if err != nil || !found {
		if !bypass {
			return dst[:0], fmtID, found, err
		}
		return val, fmtID, found, err
	}
	if !bypass {
		var rlsMatCap int64
		if remainingLiveBytes != nil && (hasTemplateV1Magic(val, templateV1StoredMagic) || hasTemplateV1Magic(val, templateV1InputMagic)) {
			rem, remErr := remainingLiveBytes()
			if remErr != nil {
				return dst[:0], "", false, remErr
			}
			// Account for val still being live while TemplateV1 RLS materializes JSON.
			avail := rem - int64(len(val))
			if avail <= 0 {
				return dst[:0], "", false, ErrIndexedRawDocBudgetExceeded
			}
			rlsMatCap = avail
		}
		allowed, checkErr := c.checkRLSReadWithMaterializerBounded(ctx, p, policy, normalizedDocumentFormat(fmtID), val, nil, nil, rlsMatCap)
		if checkErr != nil {
			return dst[:0], "", false, checkErr
		}
		if !allowed {
			return dst[:0], "", false, nil
		}
		if cap(dst) >= len(val) {
			val = append(dst[:0], val...)
		}
	}
	return val, fmtID, true, nil
}

// GetContext reads a document by ID while enforcing Row-Level Security using
// the Principal in ctx. When RLS is disabled, this delegates directly to Get
// with zero extra overhead. When RLS is enabled, missing principals return
// ErrRLSMissingPrincipal, and missing or cross-tenant documents return
// ErrNotFound so document existence is never leaked.
func (c *Collection) GetContext(ctx context.Context, documentID []byte) ([]byte, error) {
	var (
		p      Principal
		policy RLSPolicy
		bypass bool
		err    error
	)
	if !c.RLSEnabled() {
		out, fastErr := c.Get(documentID)
		if !errors.Is(fastErr, ErrRLSMissingPrincipal) {
			return out, fastErr
		}
		p, policy, bypass, err = c.resolveRLSPrincipalForMeta(ctx, CollectionMeta{RequiresRLS: true})
		if err != nil {
			return nil, err
		}
	} else {
		p, policy, bypass, err = c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return nil, err
		}
	}
	out, found, err := c.getIntoUnchecked(documentID, nil)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotFound
	}
	if !bypass {
		allowed, err := c.CheckRLSRead(ctx, p, policy, out)
		if err != nil {
			return nil, err
		}
		if !allowed {
			return nil, ErrNotFound
		}
	}
	if len(out) == 0 {
		return []byte{}, nil
	}
	if cap(out) == len(out) {
		return out, nil
	}
	owned := make([]byte, len(out))
	copy(owned, out)
	return owned, nil
}

// InsertContext inserts a document while enforcing Row-Level Security using
// the Principal in ctx.
func (c *Collection) InsertContext(ctx context.Context, id, document []byte) ([]byte, error) {
	var (
		p      Principal
		policy RLSPolicy
		bypass bool
		err    error
	)
	if !c.RLSEnabled() {
		outID, fastErr := c.Insert(id, document)
		if !errors.Is(fastErr, ErrRLSMissingPrincipal) {
			return outID, fastErr
		}
		p, policy, bypass, err = c.resolveRLSPrincipalForMeta(ctx, CollectionMeta{RequiresRLS: true})
		if err != nil {
			return nil, err
		}
	} else {
		p, policy, bypass, err = c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return nil, err
		}
	}
	if !bypass {
		if err := c.CheckRLSWrite(ctx, p, policy, document); err != nil {
			return nil, err
		}
	}
	return c.insertUnchecked(id, document)
}

// InsertBatchContext inserts a batch of documents while enforcing Row-Level
// Security. Every document is validated before mutating storage so a single
// unauthorized document rejects the entire batch atomically.
func (c *Collection) InsertBatchContext(ctx context.Context, ids, documents [][]byte) ([][]byte, error) {
	var (
		p      Principal
		policy RLSPolicy
		bypass bool
		err    error
	)
	if !c.RLSEnabled() {
		outIDs, fastErr := c.InsertBatch(ids, documents)
		if !errors.Is(fastErr, ErrRLSMissingPrincipal) {
			return outIDs, fastErr
		}
		p, policy, bypass, err = c.resolveRLSPrincipalForMeta(ctx, CollectionMeta{RequiresRLS: true})
		if err != nil {
			return nil, err
		}
	} else {
		p, policy, bypass, err = c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return nil, err
		}
	}
	if !bypass {
		for _, doc := range documents {
			if err := c.CheckRLSWrite(ctx, p, policy, doc); err != nil {
				return nil, err
			}
		}
	}
	return c.insertBatchUnchecked(ids, documents)
}

// ReplaceContext replaces an existing document by ID while enforcing RLS on
// both the existing stored document (ReadPredicate) and the replacement
// document (WriteCheck).
func (c *Collection) ReplaceContext(ctx context.Context, documentID, document []byte) (bool, error) {
	var (
		p      Principal
		policy RLSPolicy
		bypass bool
		err    error
	)
	if !c.RLSEnabled() {
		matched, fastErr := c.Replace(documentID, document)
		if !errors.Is(fastErr, ErrRLSMissingPrincipal) {
			return matched, fastErr
		}
		p, policy, bypass, err = c.resolveRLSPrincipalForMeta(ctx, CollectionMeta{RequiresRLS: true})
		if err != nil {
			return false, err
		}
	} else {
		p, policy, bypass, err = c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return false, err
		}
	}
	if bypass {
		matched, _, err := c.updateWithChangeOpUnchecked(documentID, func(current []byte) ([]byte, bool, error) {
			if bytes.Equal(current, document) {
				return current, false, nil
			}
			return document, true, nil
		}, ChangeOpReplace, document)
		return matched, err
	}
	if err := c.CheckRLSWrite(ctx, p, policy, document); err != nil {
		return false, err
	}
	format := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	matched, _, err := c.updateWithChangeOpUnchecked(documentID, func(current []byte) ([]byte, bool, error) {
		if err := c.checkRLSMutatePreimageWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch, errRLSHiddenTarget); err != nil {
			return nil, false, err
		}
		if bytes.Equal(current, document) {
			return current, false, nil
		}
		return document, true, nil
	}, ChangeOpReplace, document)
	if errors.Is(err, errRLSHiddenTarget) {
		return false, nil
	}
	return matched, err
}

// UpdateContext updates an existing document by ID while enforcing RLS: the
// existing stored document must satisfy ReadPredicate before update is invoked,
// and any modified replacement must satisfy WriteCheck before commit.
func (c *Collection) UpdateContext(ctx context.Context, documentID []byte, update func(current []byte) (replacement []byte, changed bool, err error)) (bool, bool, error) {
	var (
		p      Principal
		policy RLSPolicy
		bypass bool
		err    error
	)
	if !c.RLSEnabled() {
		matched, modified, fastErr := c.Update(documentID, update)
		if !errors.Is(fastErr, ErrRLSMissingPrincipal) {
			return matched, modified, fastErr
		}
		p, policy, bypass, err = c.resolveRLSPrincipalForMeta(ctx, CollectionMeta{RequiresRLS: true})
		if err != nil {
			return false, false, err
		}
	} else {
		p, policy, bypass, err = c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return false, false, err
		}
	}
	if bypass {
		return c.updateWithChangeOpUnchecked(documentID, update, ChangeOpUpdate, nil)
	}
	if update == nil {
		return false, false, errors.New("collections: update callback is nil")
	}
	format := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return false, false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	matched, modified, err := c.updateWithChangeOpUnchecked(documentID, func(current []byte) ([]byte, bool, error) {
		if err := c.checkRLSMutatePreimageWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch, errRLSHiddenTarget); err != nil {
			return nil, false, err
		}
		replacement, changed, err := update(current)
		if err != nil || !changed {
			return replacement, changed, err
		}
		if err := c.checkRLSWriteWithMaterializer(ctx, p, policy, format, replacement, mat, &jsonScratch); err != nil {
			return nil, false, err
		}
		return replacement, true, nil
	}, ChangeOpUpdate, nil)
	if errors.Is(err, errRLSHiddenTarget) {
		return false, false, nil
	}
	return matched, modified, err
}

// DeleteContext deletes a document by ID while enforcing RLS ReadPredicate
// against the existing stored document.
func (c *Collection) DeleteContext(ctx context.Context, documentID []byte) error {
	_, err := c.DeleteDocumentContext(ctx, documentID)
	return err
}

// DeleteDocumentContext removes a document by ID while enforcing RLS
// ReadPredicate against the existing stored document before deletion.
func (c *Collection) DeleteDocumentContext(ctx context.Context, documentID []byte) (bool, error) {
	var (
		p      Principal
		policy RLSPolicy
		bypass bool
		err    error
	)
	if !c.RLSEnabled() {
		deleted, fastErr := c.DeleteDocument(documentID)
		if !errors.Is(fastErr, ErrRLSMissingPrincipal) {
			return deleted, fastErr
		}
		p, policy, bypass, err = c.resolveRLSPrincipalForMeta(ctx, CollectionMeta{RequiresRLS: true})
		if err != nil {
			return false, err
		}
	} else {
		p, policy, bypass, err = c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return false, err
		}
	}
	if bypass {
		return c.deleteDocumentIfUnchecked(documentID, nil)
	}
	format := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	deleted, err := c.deleteDocumentIfUnchecked(documentID, func(current []byte) (bool, error) {
		if err := c.checkRLSMutatePreimageWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch, errRLSHiddenTarget); err != nil {
			return false, err
		}
		return true, nil
	})
	if errors.Is(err, errRLSHiddenTarget) {
		return false, nil
	}
	return deleted, err
}

// DeleteBatchContext deletes a batch of documents while enforcing RLS
// ReadPredicate on every existing document before removing it.
func (c *Collection) DeleteBatchContext(ctx context.Context, documentIDs [][]byte) (int, error) {
	var (
		p      Principal
		policy RLSPolicy
		bypass bool
		err    error
	)
	if !c.RLSEnabled() {
		deleted, fastErr := c.DeleteBatch(documentIDs)
		if !errors.Is(fastErr, ErrRLSMissingPrincipal) {
			return deleted, fastErr
		}
		p, policy, bypass, err = c.resolveRLSPrincipalForMeta(ctx, CollectionMeta{RequiresRLS: true})
		if err != nil {
			return 0, err
		}
	} else {
		p, policy, bypass, err = c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return 0, err
		}
	}
	if bypass {
		// Use the predicate batch-delete path so preimages are captured for
		// authorized tenant ChangeStream subscribers even on bypass deletes.
		return c.deleteBatchUncheckedWithPredicate(documentIDs, func([]byte) (bool, error) {
			return true, nil
		})
	}
	format := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return 0, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	return c.deleteBatchUncheckedWithPredicate(documentIDs, func(current []byte) (bool, error) {
		if err := c.checkRLSMutatePreimageWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch, ErrNotFound); err != nil {
			return false, err
		}
		return true, nil
	})
}

// SearchVectorIndexContext runs SearchVectorIndex with ctx bound for RLS.
func (c *Collection) SearchVectorIndexContext(ctx context.Context, opts VectorIndexSearchOptions) (VectorIndexSearchResponse, error) {
	opts.Context = ctx
	return c.SearchVectorIndex(opts)
}

// SearchVectorsExactContext runs SearchVectorsExact while enforcing RLS from ctx.
func (c *Collection) SearchVectorsExactContext(ctx context.Context, query []float32, opts VectorSearchOptions) ([]VectorSearchResult, error) {
	if !c.RLSEnabled() {
		return c.SearchVectorsExact(query, opts)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if !bypass {
		userFilter := opts.Filter
		opts.Filter = func(rec DocumentRecord) (bool, error) {
			allowed, err := c.CheckRLSRead(ctx, p, policy, rec.Document)
			if err != nil || !allowed {
				return false, err
			}
			if userFilter != nil {
				return userFilter(rec)
			}
			return true, nil
		}
	}
	return c.searchVectorsExactWithRead(query, opts, nil)
}

// SearchTextContext runs SearchText while honoring ctx cancellation and enforcing RLS from ctx.
func (c *Collection) SearchTextContext(ctx context.Context, opts TextSearchOptions) (TextSearchResponse, error) {
	if !c.RLSEnabled() {
		return c.searchTextUncheckedContext(ctx, opts)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return TextSearchResponse{}, err
	}
	if bypass {
		return c.searchTextUncheckedContext(ctx, opts)
	}
	wantDocs := opts.IncludeDocuments
	projected := len(opts.DocumentFetchOptions.IncludePaths) > 0 || len(opts.DocumentFetchOptions.ExcludePaths) > 0
	filterResults := func(results []TextSearchResult) (filtered []TextSearchResult, allAllowed bool, err error) {
		filtered = make([]TextSearchResult, 0, len(results))
		var scratch []byte
		allAllowed = true
		for _, r := range results {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, false, err
				}
			}
			doc := r.Document
			if projected || len(doc) == 0 {
				fetched, found, getErr := c.getIntoUnchecked(r.DocumentID, scratch[:0])
				if getErr != nil {
					return nil, false, getErr
				}
				scratch = fetched
				if !found {
					allAllowed = false
					continue
				}
				doc = fetched
			}
			allowed, checkErr := c.CheckRLSRead(ctx, p, policy, doc)
			if checkErr != nil {
				return nil, false, checkErr
			}
			if !allowed {
				allAllowed = false
				continue
			}
			if !wantDocs {
				r.Document = nil
			}
			r.Rank = len(filtered) + 1
			filtered = append(filtered, r)
		}
		return filtered, allAllowed, nil
	}

	// Fast path: probe top-K without materializing the full tenant allow-set.
	// On single-tenant collections (or queries whose top-K hits are all owned),
	// if every returned hit passes CheckRLSRead and the candidate search did not
	// truncate, no foreign document could have crowded out an owned hit. This
	// avoids scanning and bytes.Clone-ing the entire tenant posting list into a
	// SortedDocIDSet (#1222).
	if !opts.Explain {
		fastOpts := opts
		fastOpts.IncludeDocuments = true
		if fastResp, fastErr := c.searchTextUncheckedContext(ctx, fastOpts); fastErr == nil {
			if !fastResp.Stats.Truncated {
				filtered, allAllowed, fErr := filterResults(fastResp.Results)
				if fErr != nil {
					return TextSearchResponse{}, fErr
				}
				if allAllowed {
					fastResp.Results = filtered
					return fastResp, nil
				}
			}
		} else if ctx != nil && ctx.Err() != nil {
			return TextSearchResponse{}, ctx.Err()
		}
	}

	// Exact fallback: build the RLS-visible document ID set and apply it inside
	// text search before TopK truncation so foreign documents cannot crowd out
	// owned hits.
	allowedSet, err := c.buildRLSAllowedDocIDSet(ctx, p, policy, nil)
	if err != nil {
		return TextSearchResponse{}, err
	}
	fetchOpts := opts
	fetchOpts.IncludeDocuments = true
	rlsIDs := sortedScalarIDs(&allowedSet)
	fetchOpts.textV2AllowedIDs = rlsIDs
	fetchOpts.rlsAllowedIDs = rlsIDs
	resp, err := c.searchTextUncheckedContext(ctx, fetchOpts)
	if err != nil {
		return resp, err
	}
	filtered, _, err := filterResults(resp.Results)
	if err != nil {
		return TextSearchResponse{}, err
	}
	resp.Results = filtered
	return resp, nil
}

// buildRLSAllowedDocIDSet computes the sorted set of document IDs visible to
// principal p under policy. If candidateSet != nil, only IDs in candidateSet
// are evaluated (returning the intersection of candidateSet and RLS-visible IDs).
func (c *Collection) buildRLSAllowedDocIDSet(ctx context.Context, p Principal, policy RLSPolicy, candidateSet *SortedDocIDSet) (SortedDocIDSet, error) {
	if candidateSet != nil {
		if len(candidateSet.IDs) == 0 {
			return SortedDocIDSet{}, nil
		}
		allowedIDs := make([][]byte, 0, len(candidateSet.IDs))
		var scratch []byte
		for _, id := range candidateSet.IDs {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return SortedDocIDSet{}, err
				}
			}
			doc, found, err := c.getIntoUnchecked(id, scratch[:0])
			if err != nil {
				return SortedDocIDSet{}, err
			}
			scratch = doc
			if !found {
				continue
			}
			ok, err := c.CheckRLSRead(ctx, p, policy, doc)
			if err != nil {
				return SortedDocIDSet{}, err
			}
			if ok {
				allowedIDs = append(allowedIDs, bytes.Clone(id))
			}
		}
		return NewSortedDocIDSet(allowedIDs), nil
	}

	// Fast path: when using default equality/IN on TenantField (no ReadPredicate/ReadFilter)
	// and a complete single-field string secondary index covers TenantField on a
	// format guaranteed to agree with document-level RLS, use EvaluateIndexPredicate
	// directly and union results for multi-org principals.
	if policy.ReadPredicate == nil && policy.ReadFilter == nil {
		tenantField := policy.EffectiveTenantField()
		tenantIDs := p.EffectiveTenantIDs()
		meta := c.MetaView()
		if rlsTrustsSecondaryTenantIndex(meta, tenantField) {
			for _, idx := range meta.Indexes {
				if idx.PartialFilter != nil || idx.Sparse || shouldDedupeIndexDocumentIDs(idx, meta.Options) || len(idx.Components) > 1 {
					continue
				}
				firstField := idx.Field
				if len(idx.Components) == 1 {
					firstField = idx.Components[0].Field
				}
				if firstField == tenantField && idx.ValueType == IndexValueString && len(tenantIDs) > 0 {
					var merged [][]byte
					allOK := true
					for _, tid := range tenantIDs {
						set, err := c.evaluateIndexPredicateUnchecked(ctx, IndexedScalarPredicate{
							IndexName: idx.Name,
							Op:        IndexedPredicateEq,
							Value:     tid,
						})
						if err != nil {
							allOK = false
							break
						}
						merged = append(merged, set.IDs...)
					}
					if allOK {
						return NewSortedDocIDSet(merged), nil
					}
				}
			}
		}
	}

	// General fallback: scan live documents and collect RLS-eligible IDs.
	var allowedIDs [][]byte
	var mat *StoredDocumentJSONMaterializer
	var err error
	if c.rlsDocFormat() == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return SortedDocIDSet{}, err
		}
		defer mat.Close()
	}
	var matBuf []byte
	_, scanErr := c.scanBorrowedDocumentsFunc(nil, maxCollectionInt, func(rec BorrowedDocumentRecord) (bool, error) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		doc := rec.Document
		if mat != nil {
			var matErr error
			matBuf, matErr = mat.MaterializeJSONInto(matBuf[:0], doc)
			if matErr != nil {
				return false, matErr
			}
			doc = matBuf
		}
		ok, err := c.CheckRLSRead(ctx, p, policy, doc)
		if err != nil {
			return false, err
		}
		if ok {
			allowedIDs = append(allowedIDs, bytes.Clone(rec.ID))
		}
		return true, nil
	})
	if scanErr != nil {
		return SortedDocIDSet{}, scanErr
	}
	return NewSortedDocIDSet(allowedIDs), nil
}
