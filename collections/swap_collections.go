package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/cowbtree"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/txnhistory"
)

// CollectionFreshnessToken captures the exact committed identity, document
// generation / primary root, and schema fingerprint of a collection at a point
// in time so SwapCollections can verify atomically that a staged replacement
// was not mutated or rebound before publication.
type CollectionFreshnessToken struct {
	active            bool
	native            bool
	db                *backenddb.DB
	incarnation       uint64
	nativeDocGen      uint64
	nativeSchemaHash  [32]byte
	legacyPrimaryRoot uint64
	legacyCatalogHash [32]byte
}

func (tok *CollectionFreshnessToken) checkNativeCollection(db *backenddb.DB, live *nativeCollectionState) error {
	if tok == nil || !tok.active {
		return nil
	}
	if tok.db != nil && tok.db != db {
		return ErrTxnConflict
	}
	if !tok.native || live == nil || tok.incarnation == 0 || live.incarnation != tok.incarnation {
		return ErrTxnConflict
	}
	if live.documentGeneration != tok.nativeDocGen {
		return ErrTxnConflict
	}
	if live.schema == nil {
		return ErrTxnConflict
	}
	liveHash, err := live.schema.schemaFingerprint()
	if err != nil {
		return err
	}
	if liveHash != tok.nativeSchemaHash {
		return ErrTxnConflict
	}
	return nil
}

func (tok *CollectionFreshnessToken) checkLegacyCatalog(db *backenddb.DB, snap *backenddb.Snapshot, name string, cat *collectionCatalog) error {
	if tok == nil || !tok.active {
		return nil
	}
	if tok.db != nil && tok.db != db {
		return ErrTxnConflict
	}
	if tok.native || cat == nil || tok.incarnation == 0 {
		return ErrTxnConflict
	}
	liveInc, err := loadLegacyCatalogIncarnation(snap, name)
	if err != nil {
		return err
	}
	if liveInc == 0 {
		liveInc = 1
	}
	if liveInc != tok.incarnation {
		return ErrTxnConflict
	}
	if cat.rootID(cat.primaryRootName) != tok.legacyPrimaryRoot {
		return ErrTxnConflict
	}
	liveHash, err := legacyCatalogFingerprint(cat)
	if err != nil {
		return err
	}
	if liveHash != tok.legacyCatalogHash {
		return ErrTxnConflict
	}
	return nil
}

// CollectionSwapSpec describes one atomic collection swap within
// SwapCollections or SwapCollectionsIfTxFresh: the existing Target collection
// is moved to Backup (or dropped when Backup is empty) and Replacement is
// installed under Target inside the same storage-level catalog publication.
type CollectionSwapSpec struct {
	Target                         string
	Replacement                    string
	Backup                         string
	AllowTargetIdentityOnly        bool
	TargetWritesIncorporated       bool
	ExpectedTargetFreshness        *CollectionFreshnessToken
	ExpectedReplacementIncarnation uint64
	ExpectedReplacementFreshness   *CollectionFreshnessToken
	ReplacementLease               *PrivateStagingLease
	FenceBackupPrivateStaging      bool
	BackupRLSPolicy                *RLSPolicy
	PreserveTargetRLSOnBackup      bool
	ClearReplacementRLSIncarnation uint64
	allocateBackupIncarnation      bool
	requireBackupRLS               bool
	requireTargetRLS               bool
	overrideTargetRLS              bool
	targetRequiresRLS              bool
	origTargetHadRLSPolicy         bool
}

// CaptureCollectionFreshness returns a point-in-time freshness token for name
// capturing its incarnation, committed document state, and schema fingerprint.
func (m *CollectionManager) CaptureCollectionFreshness(name string) (CollectionFreshnessToken, error) {
	tok, _, err := m.captureCollectionFreshnessAndMetaWithPrivacy(name, nil)
	return tok, err
}

// CaptureCollectionFreshnessWithMeta captures both a target freshness token
// and an owned copy of the collection's metadata from the exact same catalog
// snapshot so DDL builders cannot pair stale metadata with a newer freshness token.
func (m *CollectionManager) CaptureCollectionFreshnessWithMeta(name string) (CollectionFreshnessToken, CollectionMeta, error) {
	return m.captureCollectionFreshnessAndMetaWithPrivacy(name, nil)
}

func (m *CollectionManager) captureCollectionFreshnessWithPrivacy(name string, lease *PrivateStagingLease) (CollectionFreshnessToken, error) {
	tok, _, err := m.captureCollectionFreshnessAndMetaWithPrivacy(name, lease)
	return tok, err
}

func (m *CollectionManager) captureCollectionFreshnessAndMetaWithPrivacy(name string, lease *PrivateStagingLease) (CollectionFreshnessToken, CollectionMeta, error) {
	if m == nil {
		return CollectionFreshnessToken{}, CollectionMeta{}, errCollectionManagerNil
	}
	if m.isClosing() {
		return CollectionFreshnessToken{}, CollectionMeta{}, backenddb.ErrClosed
	}
	if strings.TrimSpace(name) == "" {
		return CollectionFreshnessToken{}, CollectionMeta{}, ErrCollectionNotFound
	}
	if lease == nil && m.isPrivateStagingCollection(name) {
		return CollectionFreshnessToken{}, CollectionMeta{}, ErrCollectionNotFound
	}
	if m.nativeJSON != nil {
		if err := m.nativeJSON.db.SyncNativeSemanticPrefix(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			return CollectionFreshnessToken{}, CollectionMeta{}, err
		}
		read, err := m.nativeJSON.captureWithPrivateLease(name, lease)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return CollectionFreshnessToken{}, CollectionMeta{}, ErrCollectionNotFound
			}
			return CollectionFreshnessToken{}, CollectionMeta{}, err
		}
		defer func() { _ = read.Close() }()
		c := read.collection
		if c == nil || c.incarnation == 0 || c.schema == nil || c.schema.meta == nil {
			return CollectionFreshnessToken{}, CollectionMeta{}, ErrCollectionNotFound
		}
		schemaHash, err := c.schema.schemaFingerprint()
		if err != nil {
			return CollectionFreshnessToken{}, CollectionMeta{}, err
		}
		metaCopy := *c.schema.meta.copy()
		return CollectionFreshnessToken{
			active:           true,
			native:           true,
			db:               m.backingDB(),
			incarnation:      c.incarnation,
			nativeDocGen:     c.documentGeneration,
			nativeSchemaHash: schemaHash,
		}, metaCopy, nil
	}
	if m.db == nil {
		return CollectionFreshnessToken{}, CollectionMeta{}, errCollectionDBNil
	}
	coord := collectionSchemaCoordinatorForDBCollection(m.db, name)
	for _, domain := range collectRetiringDomainsForCollection(m, coord, name) {
		domain.waitIndexedAsyncFlush()
		if err := flushCollectionWriteDomain(m.db, domain); err != nil {
			return CollectionFreshnessToken{}, CollectionMeta{}, err
		}
	}
	snap := m.db.AcquireSnapshot()
	if snap == nil {
		return CollectionFreshnessToken{}, CollectionMeta{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	cat, err := loadCollectionCatalog(snap, name)
	if err != nil {
		return CollectionFreshnessToken{}, CollectionMeta{}, err
	}
	if cat == nil {
		return CollectionFreshnessToken{}, CollectionMeta{}, ErrCollectionNotFound
	}
	inc, err := loadLegacyCatalogIncarnation(snap, name)
	if err != nil {
		return CollectionFreshnessToken{}, CollectionMeta{}, err
	}
	if inc == 0 {
		inc = 1
	}
	if cat.meta.PrivateStaging || m.isPrivateStagingCollection(name) {
		if lease == nil || !lease.matchesDB(m.db, name, inc) {
			return CollectionFreshnessToken{}, CollectionMeta{}, ErrCollectionNotFound
		}
	}
	catHash, err := legacyCatalogFingerprint(cat)
	if err != nil {
		return CollectionFreshnessToken{}, CollectionMeta{}, err
	}
	metaCopy := *cat.meta.copy()
	return CollectionFreshnessToken{
		active:            true,
		native:            false,
		db:                m.backingDB(),
		incarnation:       inc,
		legacyPrimaryRoot: cat.rootID(cat.primaryRootName),
		legacyCatalogHash: catHash,
	}, metaCopy, nil
}

// CollectionIncarnation returns the persisted catalog incarnation for name,
// or (0, ErrCollectionNotFound) when the collection does not exist.
func (m *CollectionManager) CollectionIncarnation(name string) (uint64, error) {
	return m.collectionIncarnationWithPrivacy(name, false)
}

func (m *CollectionManager) collectionIncarnationWithPrivacy(name string, allowPrivateStaging bool) (uint64, error) {
	if m == nil {
		return 0, errCollectionManagerNil
	}
	if m.isClosing() {
		return 0, backenddb.ErrClosed
	}
	if strings.TrimSpace(name) == "" {
		return 0, ErrCollectionNotFound
	}
	if !allowPrivateStaging && m.isPrivateStagingCollection(name) {
		return 0, ErrCollectionNotFound
	}
	if m.nativeJSON != nil {
		col, err := m.openNativeCollection(name)
		if err != nil {
			return 0, err
		}
		if !allowPrivateStaging && (m.isPrivateStagingCollection(name) || col.currentMeta().PrivateStaging) {
			return 0, ErrCollectionNotFound
		}
		if col.nativeIncarnation == 0 {
			return 0, ErrCollectionNotFound
		}
		return col.nativeIncarnation, nil
	}
	if m.db == nil {
		return 0, errCollectionDBNil
	}
	snap := m.db.AcquireSnapshot()
	if snap == nil {
		return 0, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	cat, cErr := loadCollectionCatalog(snap, name)
	if cErr != nil {
		return 0, cErr
	}
	if cat == nil {
		return 0, ErrCollectionNotFound
	}
	if !allowPrivateStaging && cat.meta.PrivateStaging {
		return 0, ErrCollectionNotFound
	}
	inc, err := loadLegacyCatalogIncarnation(snap, name)
	if err != nil {
		return 0, err
	}
	return inc, nil
}

// prepareSwapSpecsForReplacementRLS enforces replacement RLS safety before
// catalog swap publication. A public replacement protected via
// SetCollectionRLSPolicy (distinguished from temporary staging/backup policies
// carrying ReplacementLease or ClearReplacementRLSIncarnation) cannot be
// swapped onto an unprotected target, and when swapped onto a policy-protected
// target persists RequiresRLS=true on the destination through Command WAL replay.
func prepareSwapSpecsForReplacementRLS(owner *CollectionManager, swaps []CollectionSwapSpec) ([]CollectionSwapSpec, error) {
	if owner == nil || len(swaps) == 0 {
		return swaps, nil
	}
	var cloned []CollectionSwapSpec
	ensureCloned := func() {
		if cloned == nil {
			cloned = append([]CollectionSwapSpec(nil), swaps...)
		}
	}
	for i, spec := range swaps {
		targetPolEnabled := owner.CollectionRLSPolicy(spec.Target).Enabled
		if targetPolEnabled {
			ensureCloned()
			cloned[i].origTargetHadRLSPolicy = true
		}
		// Never exempt based on the caller-supplied ClearReplacementRLSIncarnation
		// hint: hasExplicitPublicRLSPolicy already distinguishes explicit public
		// SetCollectionRLSPolicy bindings from verified temporary swap-backup bindings.
		if spec.overrideTargetRLS || spec.ReplacementLease != nil {
			continue
		}
		if !owner.hasExplicitPublicRLSPolicy(spec.Replacement) {
			continue
		}
		if !targetPolEnabled {
			return nil, fmt.Errorf("%w: cannot swap RLS-protected replacement %q into target %q without an enabled RLS policy", ErrRLSDenied, spec.Replacement, spec.Target)
		}
		ensureCloned()
		cloned[i].requireTargetRLS = true
	}
	if cloned != nil {
		return cloned, nil
	}
	return swaps, nil
}

// captureSwapBackupRLSPolicies captures the effective backup RLS policy for
// each swap spec once so backup incarnation allocation, Command-WAL encoding,
// and temporary backup RLS binding all observe the exact same policy decision
// even if SetCollectionRLSPolicy runs concurrently.
func captureSwapBackupRLSPolicies(owner *CollectionManager, swaps []CollectionSwapSpec) []RLSPolicy {
	if len(swaps) == 0 {
		return nil
	}
	policies := make([]RLSPolicy, len(swaps))
	for i, spec := range swaps {
		if spec.Backup == "" {
			continue
		}
		if spec.BackupRLSPolicy != nil {
			policies[i] = *spec.BackupRLSPolicy
		} else if (spec.PreserveTargetRLSOnBackup || !spec.FenceBackupPrivateStaging) && owner != nil {
			// Unfenced backups are publicly openable; inherit the target's RLS
			// policy by default unless the caller explicitly overrides it.
			policies[i] = owner.CollectionRLSPolicy(spec.Target)
		}
	}
	return policies
}

// bindSwapBackupRLSPolicies binds any BackupRLSPolicy / PreserveTargetRLSOnBackup
// specs onto their backup collection names AFTER storage has confirmed
// backup-name vacancy under the catalog swap lock. Each temporary binding
// records the prior policy on spec.Backup and the backup's installed
// incarnation so rollback restores the prior policy (only if the temporary
// binding is still current) and guarded drop / reverse-swap cleanup restores
// only the binding belonging to the removed backup incarnation.
func bindSwapBackupRLSPolicies(owner *CollectionManager, swaps []CollectionSwapSpec, installed []CollectionSwapInstalledState) func() {
	return bindSwapBackupRLSPoliciesWithCaptured(owner, swaps, installed, captureSwapBackupRLSPolicies(owner, swaps))
}

func bindSwapBackupRLSPoliciesWithCaptured(owner *CollectionManager, swaps []CollectionSwapSpec, installed []CollectionSwapInstalledState, capturedPolicies []RLSPolicy) func() {
	if owner == nil {
		return func() {}
	}
	type boundEntry struct {
		name  string
		token uint64
	}
	var bound []boundEntry
	for i, spec := range swaps {
		if i < len(installed) {
			installed[i].backupRLSToken = 0
		}
		if spec.Backup == "" {
			continue
		}
		var pol RLSPolicy
		if i < len(capturedPolicies) {
			pol = capturedPolicies[i]
		}
		if pol.Enabled {
			var bakInc uint64
			if i < len(installed) {
				bakInc = installed[i].BackupIncarnation()
			}
			if tok := owner.bindSwapBackupRLSPolicy(spec.Backup, pol, bakInc); tok != 0 {
				if i < len(installed) {
					installed[i].backupRLSToken = tok
				}
				bound = append(bound, boundEntry{name: spec.Backup, token: tok})
			}
		}
	}
	if len(bound) == 0 {
		return func() {}
	}
	rolledBack := false
	return func() {
		if rolledBack {
			return
		}
		rolledBack = true
		for _, entry := range bound {
			owner.restoreSwapBackupRLSPolicyByToken(entry.name, entry.token)
		}
	}
}

// swapCatalogHistoryEffects returns CatalogNamespace PointEffects for every
// collection name whose binding changes in swaps so native transaction history
// journals the swap and overlapping NativeJSONTxn readers detect conflicts.
func swapCatalogHistoryEffects(swaps []CollectionSwapSpec) []txnhistory.Effect {
	if len(swaps) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, 3*len(swaps))
	out := make([]txnhistory.Effect, 0, 3*len(swaps))
	add := func(name string) {
		if name == "" {
			return
		}
		if _, dup := seen[name]; dup {
			return
		}
		seen[name] = struct{}{}
		out = append(out, txnhistory.Effect{
			Namespace: txnhistory.Namespace{Kind: txnhistory.CatalogNamespace},
			Kind:      txnhistory.PointEffect,
			Key:       []byte(name),
		})
	}
	for _, spec := range swaps {
		add(spec.Target)
		add(spec.Replacement)
		add(spec.Backup)
	}
	return out
}

// CollectionSwapInstalledState captures the exact post-swap identity and
// committed state installed at both Target and Backup so
// RollbackSwappedCollections can conditionally reverse a published swap batch
// only if neither Target nor Backup has been mutated or rebound since the swap.
type CollectionSwapInstalledState struct {
	Target                       string
	Backup                       string
	native                       bool
	db                           *backenddb.DB
	replacementWasPrivate        bool
	origTargetRequiresRLS        bool
	nativeIncarnation            uint64
	nativeDocGen                 uint64
	nativeSchemaHash             [32]byte
	nativeSchemaHashValid        bool
	nativeBackupIncarnation      uint64
	nativeBackupDocGen           uint64
	nativeBackupSchemaHash       [32]byte
	nativeBackupSchemaHashValid  bool
	legacyIncarnation            uint64
	legacyPrimaryRoot            uint64
	legacyCatalogHash            [32]byte
	legacyCatalogHashValid       bool
	legacyBackupIncarnation      uint64
	legacyBackupPrimaryRoot      uint64
	legacyBackupCatalogHash      [32]byte
	legacyBackupCatalogHashValid bool
	backupLease                  *PrivateStagingLease
	backupRLSToken               uint64
}

// BackupLease returns the private staging lease attached to the backup
// collection when CollectionSwapSpec.FenceBackupPrivateStaging was set (or nil
// when the backup was not fenced as private staging).
func (s CollectionSwapInstalledState) BackupLease() *PrivateStagingLease {
	return s.backupLease
}

// BackupIncarnation returns the persisted catalog incarnation of the backup
// collection created by this swap (or 0 if no backup was created).
func (s CollectionSwapInstalledState) BackupIncarnation() uint64 {
	if s.native {
		return s.nativeBackupIncarnation
	}
	return s.legacyBackupIncarnation
}

func (s CollectionSwapInstalledState) installedIncarnation() uint64 {
	if s.native {
		return s.nativeIncarnation
	}
	return s.legacyIncarnation
}

// CanSwapCollectionMeta reports whether meta is eligible for atomic
// SwapCollections / RenameCollection catalog swaps.
func CanSwapCollectionMeta(meta CollectionMeta) bool {
	return validateRenameCollectionMeta(meta.Name, meta) == nil
}

// SwapCollectionsResult reports the storage publication outcome of
// SwapCollections / SwapCollectionsIfTxFresh so callers can distinguish
// pre-publication failures (no catalog state changed) from post-publication or
// ambiguous errors that require catalog reconciliation.
type SwapCollectionsResult struct {
	// Published is true when the swap became logically installed in the catalog
	// (even if a post-publication durability error was also returned).
	Published bool
	// Ambiguous is true when publication returned an uncertain/ambiguous
	// outcome after submission (for example, WAL assignment without confirmed
	// logical installation) and the catalog may or may not reflect the swap.
	Ambiguous bool
	// Installed captures the exact identity and committed state of each swapped
	// Target for conditional rollback via RollbackSwappedCollections.
	Installed []CollectionSwapInstalledState
}

var testSwapAfterPublishErrHook struct {
	mu sync.RWMutex
	fn func(native bool, swaps []CollectionSwapSpec) (SwapCollectionsResult, error)
}

func runTestSwapAfterPublishErrHook(native bool, swaps []CollectionSwapSpec) (SwapCollectionsResult, error, bool) {
	testSwapAfterPublishErrHook.mu.RLock()
	fn := testSwapAfterPublishErrHook.fn
	testSwapAfterPublishErrHook.mu.RUnlock()
	if fn == nil {
		return SwapCollectionsResult{}, nil, false
	}
	res, err := fn(native, swaps)
	return res, err, true
}

var testNativeSwapWriteHook struct {
	mu sync.RWMutex
	fn func(swaps []CollectionSwapSpec) (backenddb.NativePublicationResult, error, bool)
}

func runTestNativeSwapWriteHook(swaps []CollectionSwapSpec) (backenddb.NativePublicationResult, error, bool) {
	testNativeSwapWriteHook.mu.RLock()
	fn := testNativeSwapWriteHook.fn
	testNativeSwapWriteHook.mu.RUnlock()
	if fn == nil {
		return backenddb.NativePublicationResult{}, nil, false
	}
	return fn(swaps)
}

func classifyNativeSwapWriteOutcome(result backenddb.NativePublicationResult, err error) SwapCollectionsResult {
	var outcome SwapCollectionsResult
	if err == nil {
		outcome.Published = true
		return outcome
	}
	if result.LogicalInstalled || backenddb.CommitPublicationAccepted(err) {
		outcome.Published = true
	} else if result.Assigned || result.Uncertain || errors.Is(err, ErrCommitAmbiguous) {
		outcome.Ambiguous = true
	}
	return outcome
}

func validateCollectionSwapSpecs(swaps []CollectionSwapSpec) error {
	seen := make(map[string]struct{}, 3*len(swaps))
	addName := func(kind, name string) error {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("collections: swap %s name must be non-empty", kind)
		}
		if _, dup := seen[name]; dup {
			return fmt.Errorf("collections: duplicate or overlapping swap collection name %q", name)
		}
		seen[name] = struct{}{}
		return nil
	}
	for _, spec := range swaps {
		if err := addName("target", spec.Target); err != nil {
			return err
		}
		if err := addName("replacement", spec.Replacement); err != nil {
			return err
		}
		if spec.Backup != "" {
			if err := addName("backup", spec.Backup); err != nil {
				return err
			}
		}
	}
	return nil
}

func swapCollectionAllNames(swaps []CollectionSwapSpec) []string {
	names := make([]string, 0, 3*len(swaps))
	for _, spec := range swaps {
		names = append(names, spec.Target, spec.Replacement)
		if spec.Backup != "" {
			names = append(names, spec.Backup)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func swapSpecsToCommandWALEntries(swaps []CollectionSwapSpec) []commitlog.CatalogSwapCollectionEntry {
	return swapSpecsToCommandWALEntriesWithPolicies(swaps, nil)
}

func swapSpecsToCommandWALEntriesWithPolicies(swaps []CollectionSwapSpec, capturedPolicies []RLSPolicy) []commitlog.CatalogSwapCollectionEntry {
	entries := make([]commitlog.CatalogSwapCollectionEntry, len(swaps))
	for i, spec := range swaps {
		bakPolicyEnabled := i < len(capturedPolicies) && capturedPolicies[i].Enabled
		reqBackupRLS := spec.Backup != "" && (spec.requireBackupRLS || bakPolicyEnabled)
		allocBackupInc := spec.Backup != "" && (spec.FenceBackupPrivateStaging || spec.allocateBackupIncarnation || reqBackupRLS)
		entries[i] = commitlog.CatalogSwapCollectionEntry{
			Target:                    spec.Target,
			Replacement:               spec.Replacement,
			Backup:                    spec.Backup,
			FenceBackupPrivateStaging: spec.FenceBackupPrivateStaging,
			AllocateBackupIncarnation: allocBackupInc,
			RequireBackupRLS:          reqBackupRLS,
			RequireTargetRLS:          spec.requireTargetRLS,
			OverrideTargetRLS:         spec.overrideTargetRLS,
			TargetRequiresRLS:         spec.targetRequiresRLS,
		}
	}
	return entries
}

// SwapCollections atomically publishes all swaps in a single storage-level
// catalog commit without releasing the namespace lock between moving Target to
// Backup and installing Replacement under Target.
func (m *CollectionManager) SwapCollections(swaps []CollectionSwapSpec) (SwapCollectionsResult, error) {
	return m.swapCollectionsWithCommandWALIntentAndExpectations(swaps, nil, nil, nil, nil)
}

// SwapCollectionsIfTxFresh atomically validates tx's snapshot-captured
// freshness expectations for every swap Target and publishes all swaps together
// inside a single storage-level catalog commit. If tx belongs to a different
// database, lacks a snapshot baseline for any Target, or any Target was mutated
// concurrently, ErrTxnConflict is returned with zero catalog mutations.
func (m *CollectionManager) SwapCollectionsIfTxFresh(tx *Transaction, swaps []CollectionSwapSpec) (SwapCollectionsResult, error) {
	if m == nil || m.backingDB() == nil {
		return SwapCollectionsResult{}, fmt.Errorf("collections: nil manager")
	}
	if m.isClosing() {
		return SwapCollectionsResult{}, fmt.Errorf("collections: manager is closing")
	}
	if err := validateCollectionSwapSpecs(swaps); err != nil {
		return SwapCollectionsResult{}, err
	}
	if len(swaps) == 0 {
		// Still validate tx / manager identity when called with an empty batch.
		if tx == nil {
			return SwapCollectionsResult{}, ErrTxnClosed
		}
		tx.mu.Lock()
		closed := tx.closed
		txMgr := tx.manager
		tx.mu.Unlock()
		if closed {
			return SwapCollectionsResult{}, ErrTxnClosed
		}
		if txMgr == nil || txMgr.isClosing() {
			return SwapCollectionsResult{}, backenddb.ErrClosed
		}
		if !m.sameBackingDB(txMgr) {
			return SwapCollectionsResult{}, fmt.Errorf("%w: transaction belongs to a different database", ErrTxnConflict)
		}
		return SwapCollectionsResult{}, nil
	}
	expectations := make([]txnCollectionFreshnessExpectation, len(swaps))
	excludeTargets := make(map[string]struct{}, len(swaps))
	for i, spec := range swaps {
		excludeTargets[spec.Target] = struct{}{}
		exp, _, err := tx.captureFreshnessExpectationForManager(m, spec.Target, spec.AllowTargetIdentityOnly)
		if err != nil {
			return SwapCollectionsResult{}, err
		}
		if !exp.active {
			return SwapCollectionsResult{}, ErrTxnConflict
		}
		expectations[i] = exp
	}
	readExpectations, err := tx.captureReadDependencyFreshnessExpectationsForManager(m, excludeTargets)
	if err != nil {
		return SwapCollectionsResult{}, err
	}
	return m.swapCollectionsWithCommandWALIntentAndExpectations(swaps, nil, expectations, nil, readExpectations)
}

func (m *CollectionManager) swapInstalledStateMatchesTarget(st CollectionSwapInstalledState) (bool, error) {
	if st.native && m.nativeJSON != nil {
		if err := m.nativeJSON.db.SyncNativeSemanticPrefix(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			return false, err
		}
		capture, err := m.nativeJSON.db.CaptureNativeSemanticState()
		if err != nil {
			return false, err
		}
		defer func() { _ = capture.Close() }()
		basis := capture.State()
		base, ok := basis.(*nativeEngineVersion)
		if basis != nil && !ok {
			return false, backenddb.ErrNativeSemanticUnsupported
		}
		if base == nil {
			base, err = importNativeJSONCatalog(capture)
			if base != nil {
				defer func() { _ = finishPrivateNative(base.Release()) }()
			}
			if err != nil {
				return false, err
			}
		}
		target, found := base.names.Get(st.Target)
		if !found || target == nil {
			return false, nil
		}
		return target.incarnation == st.nativeIncarnation, nil
	}
	if m.db == nil {
		return false, nil
	}
	snap := m.db.AcquireSnapshot()
	if snap == nil {
		return false, fmt.Errorf("collections: database is closed")
	}
	defer func() { _ = snap.Close() }()
	cat, err := loadCollectionCatalog(snap, st.Target)
	if err != nil || cat == nil {
		return false, err
	}
	if st.legacyIncarnation != 0 {
		inc, incErr := loadLegacyCatalogIncarnation(snap, st.Target)
		if incErr != nil {
			return false, incErr
		}
		return inc == st.legacyIncarnation, nil
	}
	if st.legacyCatalogHashValid {
		h, fpErr := legacyCatalogFingerprint(cat)
		if fpErr != nil {
			return false, fpErr
		}
		return h == st.legacyCatalogHash, nil
	}
	return false, nil
}

// RollbackSwappedCollections conditionally and atomically reverses a published
// swap batch (moving each Backup back onto Target and dropping the aborted
// replacement) ONLY if every Target and every Backup still match the exact
// identity and committed generation/root/schema state captured in installed.
// Never falls back to an unconditional overwrite; if any Target or Backup
// received a concurrent write, rebind, or DDL mutation, ErrTxnConflict is
// returned with all backups intact. The returned SwapCollectionsResult preserves
// the exact publication outcome of the reverse swap.
func (m *CollectionManager) RollbackSwappedCollections(installed []CollectionSwapInstalledState, forwardPublished bool) (SwapCollectionsResult, error) {
	if m == nil || m.backingDB() == nil {
		return SwapCollectionsResult{}, fmt.Errorf("collections: nil manager")
	}
	if m.isClosing() {
		return SwapCollectionsResult{}, fmt.Errorf("collections: manager is closing")
	}
	if len(installed) == 0 {
		return SwapCollectionsResult{}, nil
	}
	bakPresent := 0
	for _, st := range installed {
		if st.db != nil && st.db != m.backingDB() {
			return SwapCollectionsResult{}, fmt.Errorf("%w: rollback state for %q belongs to a different database", ErrTxnConflict, st.Target)
		}
		if st.Backup == "" {
			return SwapCollectionsResult{}, fmt.Errorf("%w: rollback state for %q has no backup name", ErrTxnConflict, st.Target)
		}
		_, err := m.openCollectionWithCommandWALIntentAndPrivacy(st.Backup, nil, st.backupLease != nil)
		if err == nil {
			bakPresent++
		} else if !errors.Is(err, ErrCollectionNotFound) {
			return SwapCollectionsResult{}, err
		}
	}
	if bakPresent == 0 {
		if forwardPublished {
			return SwapCollectionsResult{}, fmt.Errorf("%w: published swap has 0/%d backups present for rollback", ErrTxnConflict, len(installed))
		}
		// Ambiguous forward swap: confirm via catalog state that none of the
		// targets actually reflect the installed swap before treating missing
		// backups as a clean no-op.
		for _, st := range installed {
			matched, err := m.swapInstalledStateMatchesTarget(st)
			if err != nil {
				return SwapCollectionsResult{}, err
			}
			if matched {
				return SwapCollectionsResult{}, fmt.Errorf("%w: swap installed on %q but 0/%d backups remain for rollback", ErrTxnConflict, st.Target, len(installed))
			}
		}
		for _, st := range installed {
			if st.Backup != "" && st.backupRLSToken != 0 {
				m.restoreSwapBackupRLSPolicyByToken(st.Backup, st.backupRLSToken)
			}
			if st.backupLease != nil {
				st.backupLease.Release()
			}
		}
		return SwapCollectionsResult{}, nil
	}
	if bakPresent != len(installed) {
		return SwapCollectionsResult{}, fmt.Errorf("%w: partial swap backup state (%d/%d backups present)", ErrTxnConflict, bakPresent, len(installed))
	}

	reverseSpecs := make([]CollectionSwapSpec, len(installed))
	targetExpectations := make([]txnCollectionFreshnessExpectation, len(installed))
	backupExpectations := make([]txnCollectionFreshnessExpectation, len(installed))
	for i, st := range installed {
		reverseSpecs[i] = CollectionSwapSpec{
			Target:                         st.Target,
			Replacement:                    st.Backup,
			ReplacementLease:               st.backupLease,
			ClearReplacementRLSIncarnation: st.BackupIncarnation(),
			overrideTargetRLS:              true,
			targetRequiresRLS:              st.origTargetRequiresRLS,
		}
		if st.native {
			targetExpectations[i] = txnCollectionFreshnessExpectation{
				active:                true,
				name:                  st.Target,
				nativeIncarnation:     st.nativeIncarnation,
				nativeDocGen:          st.nativeDocGen,
				nativeSchemaHash:      st.nativeSchemaHash,
				nativeSchemaHashValid: st.nativeSchemaHashValid,
			}
			backupExpectations[i] = txnCollectionFreshnessExpectation{
				active:                true,
				name:                  st.Backup,
				nativeIncarnation:     st.nativeBackupIncarnation,
				nativeDocGen:          st.nativeBackupDocGen,
				nativeSchemaHash:      st.nativeBackupSchemaHash,
				nativeSchemaHashValid: st.nativeBackupSchemaHashValid,
			}
		} else {
			targetExpectations[i] = txnCollectionFreshnessExpectation{
				active:                 true,
				name:                   st.Target,
				skipLegacyDomainCheck:  true,
				legacyIncarnation:      st.legacyIncarnation,
				legacyPrimaryRoot:      st.legacyPrimaryRoot,
				legacyCatalogBaseline:  st.legacyCatalogHashValid,
				legacyCatalogHash:      st.legacyCatalogHash,
				legacyCatalogHashValid: st.legacyCatalogHashValid,
			}
			backupExpectations[i] = txnCollectionFreshnessExpectation{
				active:                 true,
				name:                   st.Backup,
				skipLegacyDomainCheck:  true,
				legacyIncarnation:      st.legacyBackupIncarnation,
				legacyPrimaryRoot:      st.legacyBackupPrimaryRoot,
				legacyCatalogBaseline:  st.legacyBackupCatalogHashValid,
				legacyCatalogHash:      st.legacyBackupCatalogHash,
				legacyCatalogHashValid: st.legacyBackupCatalogHashValid,
			}
		}
	}
	res, err := m.swapCollectionsWithCommandWALIntentAndExpectations(reverseSpecs, nil, targetExpectations, backupExpectations, nil)
	if err != nil {
		return res, err
	}
	if !res.Published {
		return res, fmt.Errorf("%w: conditional rollback swap was not confirmed published", ErrCommitAmbiguous)
	}
	return res, nil
}

// ReconcileAmbiguousSwapNoInstall verifies whether an ambiguous swap batch
// definitely did not publish (every backup collection is absent and no target
// reflects the installed swap state). Only when non-publication is confirmed
// does it restore any temporary backup-name RLS policies by token before
// releasing backup private-staging leases, returning (true, nil). If any
// backup exists, any target matches, or catalog state cannot be verified, it
// leaves backup RLS policies and catalog state untouched and returns (false, err).
func (m *CollectionManager) ReconcileAmbiguousSwapNoInstall(installed []CollectionSwapInstalledState) (bool, error) {
	if m == nil || m.backingDB() == nil {
		return false, fmt.Errorf("collections: nil manager")
	}
	if m.isClosing() {
		return false, fmt.Errorf("collections: manager is closing")
	}
	if len(installed) == 0 {
		return true, nil
	}
	for _, st := range installed {
		if st.db != nil && st.db != m.backingDB() {
			return false, fmt.Errorf("%w: swap state for %q belongs to a different database", ErrTxnConflict, st.Target)
		}
		if st.Backup != "" {
			_, err := m.openCollectionWithCommandWALIntentAndPrivacy(st.Backup, nil, true)
			if err == nil {
				return false, nil
			}
			if !errors.Is(err, ErrCollectionNotFound) {
				return false, err
			}
		}
		matched, err := m.swapInstalledStateMatchesTarget(st)
		if err != nil {
			return false, err
		}
		if matched {
			return false, nil
		}
	}
	for _, st := range installed {
		if st.Backup != "" && st.backupRLSToken != 0 {
			m.restoreSwapBackupRLSPolicyByToken(st.Backup, st.backupRLSToken)
		}
		if st.backupLease != nil {
			st.backupLease.Release()
		}
	}
	return true, nil
}

func (m *CollectionManager) attachSwapBackupPrivateStagingLeases(swaps []CollectionSwapSpec, installed []CollectionSwapInstalledState) {
	if m == nil {
		return
	}
	for i, spec := range swaps {
		if spec.Backup == "" || !spec.FenceBackupPrivateStaging || i >= len(installed) {
			continue
		}
		if bakInc := installed[i].BackupIncarnation(); bakInc != 0 {
			installed[i].backupLease = m.registerPrivateStagingLease(spec.Backup, bakInc)
		}
	}
}

func buildSwapCollectionChangeEventDrafts(swaps []CollectionSwapSpec, installed []CollectionSwapInstalledState) []changeEventDraft {
	if len(swaps) == 0 {
		return nil
	}
	drafts := make([]changeEventDraft, 0, 4*len(swaps))
	for i, spec := range swaps {
		replPrivate := spec.ReplacementLease != nil || (i < len(installed) && installed[i].replacementWasPrivate)
		if replPrivate {
			if spec.Backup != "" && !spec.FenceBackupPrivateStaging {
				drafts = appendRenameCollectionChangeEventDrafts(drafts, spec.Target, spec.Backup, false)
			} else {
				drafts = append(drafts,
					changeEventDraft{
						op:             ChangeOpDrop,
						collection:     spec.Target,
						verifiedPublic: true,
					},
					changeEventDraft{
						op:             ChangeOpInvalidate,
						collection:     spec.Target,
						verifiedPublic: true,
					},
				)
			}
			continue
		}
		if spec.Backup != "" && !spec.FenceBackupPrivateStaging {
			drafts = appendRenameCollectionChangeEventDrafts(drafts, spec.Target, spec.Backup, false)
			drafts = appendRenameCollectionChangeEventDrafts(drafts, spec.Replacement, spec.Target, false)
		} else {
			drafts = appendRenameCollectionChangeEventDrafts(drafts, spec.Replacement, spec.Target, true)
		}
	}
	return drafts
}

func (m *CollectionManager) emitSwapCollectionChangeEvents(swaps []CollectionSwapSpec, installed []CollectionSwapInstalledState) {
	if !m.changeStreamEnabled() {
		return
	}
	if drafts := buildSwapCollectionChangeEventDrafts(swaps, installed); len(drafts) > 0 {
		m.emitChangeEvents(drafts)
	}
}

func (m *CollectionManager) swapCollectionsWithCommandWALIntent(swaps []CollectionSwapSpec, replay *backenddb.CommandWALIntent) (SwapCollectionsResult, error) {
	return m.swapCollectionsWithCommandWALIntentAndExpectations(swaps, replay, nil, nil, nil)
}

func (m *CollectionManager) swapCollectionsWithCommandWALIntentAndExpectations(
	swaps []CollectionSwapSpec,
	replay *backenddb.CommandWALIntent,
	expectations []txnCollectionFreshnessExpectation,
	replExpectations []txnCollectionFreshnessExpectation,
	readExpectations []txnCollectionFreshnessExpectation,
) (SwapCollectionsResult, error) {
	if m == nil {
		return SwapCollectionsResult{}, fmt.Errorf("collections: nil manager")
	}
	if m.isClosing() {
		return SwapCollectionsResult{}, fmt.Errorf("collections: manager is closing")
	}
	if err := validateCollectionSwapSpecs(swaps); err != nil {
		return SwapCollectionsResult{}, err
	}
	if len(swaps) == 0 {
		return SwapCollectionsResult{}, nil
	}
	if len(expectations) != 0 && len(expectations) != len(swaps) {
		return SwapCollectionsResult{}, fmt.Errorf("collections: swap expectation count mismatch (%d vs %d)", len(expectations), len(swaps))
	}
	if len(replExpectations) != 0 && len(replExpectations) != len(swaps) {
		return SwapCollectionsResult{}, fmt.Errorf("collections: swap replacement expectation count mismatch (%d vs %d)", len(replExpectations), len(swaps))
	}
	if m.nativeJSON != nil && replay == nil {
		return m.nativeJSON.swapCollectionsWithExpectations(m, swaps, expectations, replExpectations, readExpectations)
	}
	if m.db == nil {
		return SwapCollectionsResult{}, fmt.Errorf("collections: nil manager")
	}

	allNames := swapCollectionAllNames(swaps)
	lockNames := allNames
	if len(readExpectations) > 0 {
		lockNames = make([]string, 0, len(allNames)+len(readExpectations))
		lockNames = append(lockNames, allNames...)
		for _, re := range readExpectations {
			if re.active && re.name != "" {
				lockNames = append(lockNames, re.name)
			}
		}
		slices.Sort(lockNames)
		lockNames = slices.Compact(lockNames)
	}
	var lockedCoords []*collectionSchemaCoordinator
	coordsByName := make(map[string]*collectionSchemaCoordinator, len(lockNames))
	if replay == nil {
		seenCoords := make(map[*collectionSchemaCoordinator]struct{}, len(lockNames))
		lockedCoords = make([]*collectionSchemaCoordinator, 0, len(lockNames))
		for _, name := range lockNames {
			coord := collectionSchemaCoordinatorForDBCollection(m.db, name)
			coordsByName[name] = coord
			if coord == nil {
				continue
			}
			if _, dup := seenCoords[coord]; dup {
				continue
			}
			seenCoords[coord] = struct{}{}
			coord.schemaMu.Lock()
			lockedCoords = append(lockedCoords, coord)
		}
	}
	unlockSchemas := func() {
		for i := len(lockedCoords) - 1; i >= 0; i-- {
			lockedCoords[i].schemaMu.Unlock()
		}
		lockedCoords = nil
	}
	defer unlockSchemas()

	// Pre-flight freshness validation before flushing any write domains.
	for i, spec := range swaps {
		if i < len(expectations) && expectations[i].active {
			if err := expectations[i].checkLegacyDomain(m, spec.Target); err != nil {
				return SwapCollectionsResult{}, err
			}
			if err := expectations[i].checkColVerConflict(); err != nil {
				return SwapCollectionsResult{}, err
			}
		}
	}
	for _, re := range readExpectations {
		if re.active {
			if err := re.checkLegacyDomain(m, re.name); err != nil {
				return SwapCollectionsResult{}, err
			}
			if err := re.checkColVerConflict(); err != nil {
				return SwapCollectionsResult{}, err
			}
		}
	}

	snap := m.db.AcquireSnapshot()
	if snap == nil {
		return SwapCollectionsResult{}, fmt.Errorf("collections: database is closed")
	}
	for i, spec := range swaps {
		preTarget, err := loadCollectionCatalog(snap, spec.Target)
		if err != nil {
			_ = snap.Close()
			return SwapCollectionsResult{}, err
		}
		preRepl, err := loadCollectionCatalog(snap, spec.Replacement)
		if err != nil {
			_ = snap.Close()
			return SwapCollectionsResult{}, err
		}
		var preBak *collectionCatalog
		if spec.Backup != "" {
			preBak, err = loadCollectionCatalog(snap, spec.Backup)
			if err != nil {
				_ = snap.Close()
				return SwapCollectionsResult{}, err
			}
		}
		if preTarget == nil || preRepl == nil {
			_ = snap.Close()
			if replay != nil {
				if err := m.db.PublishStagedCommandWALNoop(replay, false); err != nil {
					return SwapCollectionsResult{}, err
				}
				return SwapCollectionsResult{Published: true}, nil
			}
			if preTarget == nil && ((i < len(expectations) && expectations[i].active) || (spec.ExpectedTargetFreshness != nil && spec.ExpectedTargetFreshness.active)) {
				return SwapCollectionsResult{}, ErrTxnConflict
			}
			if preRepl == nil && ((i < len(replExpectations) && replExpectations[i].active) || spec.ExpectedReplacementIncarnation != 0 || (spec.ExpectedReplacementFreshness != nil && spec.ExpectedReplacementFreshness.active)) {
				return SwapCollectionsResult{}, ErrTxnConflict
			}
			return SwapCollectionsResult{}, ErrCollectionNotFound
		}
		if i < len(expectations) && expectations[i].active {
			if err := expectations[i].checkLegacyIncarnation(snap, spec.Target); err != nil {
				_ = snap.Close()
				return SwapCollectionsResult{}, err
			}
		}
		if i < len(replExpectations) && replExpectations[i].active {
			if err := replExpectations[i].checkLegacyIncarnation(snap, spec.Replacement); err != nil {
				_ = snap.Close()
				return SwapCollectionsResult{}, err
			}
		}
		if err := validateRenameCollectionMeta(spec.Target, preTarget.meta); err != nil {
			_ = snap.Close()
			return SwapCollectionsResult{}, err
		}
		if err := validateRenameCollectionMeta(spec.Replacement, preRepl.meta); err != nil {
			_ = snap.Close()
			return SwapCollectionsResult{}, err
		}
		if preBak != nil {
			_ = snap.Close()
			return SwapCollectionsResult{}, ErrCollectionExists
		}
	}
	for _, re := range readExpectations {
		if !re.active {
			continue
		}
		preRead, err := loadCollectionCatalog(snap, re.name)
		if err != nil {
			_ = snap.Close()
			return SwapCollectionsResult{}, err
		}
		if preRead == nil {
			_ = snap.Close()
			return SwapCollectionsResult{}, ErrTxnConflict
		}
		if err := re.checkLegacyIncarnation(snap, re.name); err != nil {
			_ = snap.Close()
			return SwapCollectionsResult{}, err
		}
	}
	_ = snap.Close()

	// Collect and flush every write domain for all involved collections while
	// holding every schemaMu lock so no buffered writes are lost or slip in.
	domainsByName := make(map[string][]*collectionWriteDomain, len(allNames))
	if replay == nil {
		for _, name := range allNames {
			domains := collectRetiringDomainsForCollection(m, coordsByName[name], name)
			domainsByName[name] = domains
			for _, domain := range domains {
				if err := flushCollectionWriteDomain(m.db, domain); err != nil {
					return SwapCollectionsResult{}, err
				}
			}
		}
		for _, re := range readExpectations {
			if !re.active {
				continue
			}
			for _, domain := range collectRetiringDomainsForCollection(m, coordsByName[re.name], re.name) {
				if err := flushCollectionWriteDomain(m.db, domain); err != nil {
					return SwapCollectionsResult{}, err
				}
			}
		}
	}

	var capturedBackupPolicies []RLSPolicy
	if replay == nil {
		var rlsErr error
		swaps, rlsErr = prepareSwapSpecsForReplacementRLS(m, swaps)
		if rlsErr != nil {
			return SwapCollectionsResult{}, rlsErr
		}
		capturedBackupPolicies = captureSwapBackupRLSPolicies(m, swaps)
	}
	snap = m.db.AcquireSnapshot()
	if snap == nil {
		return SwapCollectionsResult{}, fmt.Errorf("collections: database is closed")
	}
	entryMap, loaded, installedStates, isNoop, err := loadAndBuildLegacySwapEntries(m, snap, swaps, expectations, replExpectations, readExpectations, capturedBackupPolicies, replay != nil)
	_ = snap.Close()
	if err != nil {
		return SwapCollectionsResult{}, err
	}
	if isNoop {
		if err := m.db.PublishStagedCommandWALNoop(replay, false); err != nil {
			return SwapCollectionsResult{}, err
		}
		return SwapCollectionsResult{Published: true}, nil
	}

	var intent *backenddb.CommandWALIntent
	if m.db.CommandWALEnabled() || replay != nil {
		intent = replay
		if intent == nil {
			payload, encErr := commitlog.EncodeCatalogSwapCollectionsPayload(swapSpecsToCommandWALEntriesWithPolicies(swaps, capturedBackupPolicies))
			if encErr != nil {
				return SwapCollectionsResult{}, encErr
			}
			var iErr error
			intent, iErr = m.db.NewCommandWALIntent(
				commitlog.CommandKindCatalogSwapCollections,
				commitlog.CommandScopeCatalog,
				commitlog.PayloadFormatCatalogSwapCollectionsV1,
				payload,
			)
			if iErr != nil {
				return SwapCollectionsResult{}, iErr
			}
		}
	}

	var (
		publishErr        error
		outcome           SwapCollectionsResult
		rollbackBackupRLS = func() {}
	)
	buildSwapDelta := func() (iterator.UnsafeIterator, error) {
		finalMap, incErr := finalizeLegacySwapBackupIncarnations(m.db, entryMap, loaded, installedStates)
		if incErr != nil {
			return nil, incErr
		}
		if replay == nil {
			rollbackBackupRLS()
			rollbackBackupRLS = bindSwapBackupRLSPoliciesWithCaptured(m, swaps, installedStates, capturedBackupPolicies)
		}
		entries := make([]systemTargetEntry, 0, len(finalMap))
		for _, entry := range finalMap {
			entries = append(entries, entry)
		}
		sort.Slice(entries, func(i, j int) bool {
			return bytes.Compare(entries[i].key, entries[j].key) < 0
		})
		return &systemTargetIterator{entries: entries}, nil
	}
	func() {
		var csCaptured bool
		if replay == nil {
			var csExclusive bool
			csCaptured, csExclusive = m.enterChangeStreamCommit()
			defer m.exitChangeStreamCommit(csExclusive)
		}
		if intent != nil {
			publishErr = retryOrderedRootPublishConflict(func() error {
				return m.withCommandWALPublishCoordinatorForIntent(intent, func() error {
					_, _, err := m.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder(nil, nil, intent, func(_ backenddb.CommandWALPublishContext, _ []uint64) (iterator.UnsafeIterator, error) {
						return buildSwapDelta()
					})
					return err
				})
			})
		} else {
			publishErr = retryOrderedRootPublishConflict(func() error {
				_, _, err := m.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
					return buildSwapDelta()
				})
				return err
			})
		}
		if publishErr == nil {
			outcome.Published = true
			if replay == nil {
				if hookRes, hookErr, fired := runTestSwapAfterPublishErrHook(false, swaps); fired && hookErr != nil {
					outcome = hookRes
					publishErr = hookErr
				}
			}
		} else if backenddb.CommitPublicationAccepted(publishErr) {
			outcome.Published = true
		} else if errors.Is(publishErr, ErrCommitAmbiguous) {
			outcome.Ambiguous = true
		}
		if replay == nil && (publishErr == nil || outcome.Published || outcome.Ambiguous) {
			m.attachSwapBackupPrivateStagingLeases(swaps, installedStates)
		}
		outcome.Installed = installedStates
		if replay == nil && (publishErr == nil || outcome.Published) {
			for i, spec := range swaps {
				clearInc := spec.ClearReplacementRLSIncarnation
				if clearInc == 0 && i < len(installedStates) {
					clearInc = installedStates[i].installedIncarnation()
				}
				if clearInc != 0 {
					invalidateHistory := spec.ReplacementLease == nil
					m.restoreSwapBackupRLSPolicyByIncarnationWithHistory(spec.Replacement, clearInc, invalidateHistory)
					restoreSwapBackupRLSPolicyForDBIncarnationWithHistory(m.rawBackendDB(), spec.Replacement, clearInc, invalidateHistory)
				}
				if spec.ReplacementLease != nil {
					spec.ReplacementLease.consumeOnSwapPublication()
				}
			}
		}
		if replay == nil && (publishErr == nil || outcome.Published) && csCaptured {
			m.emitSwapCollectionChangeEvents(swaps, installedStates)
		}
	}()

	if publishErr != nil && !outcome.Published && !outcome.Ambiguous {
		rollbackBackupRLS()
		return outcome, publishErr
	}

	// Invalidate counts, retire cached domains, bump namespace epochs, and
	// detach workers under schemaMu so subsequent opens/reconciliations observe
	// the new catalog.
	detachedBufs, detachedWorkers := m.retireLegacySwappedCollectionsLocked(allNames, loaded, coordsByName, domainsByName)
	// Unlock schemaMu before stopping update combiners / background workers.
	unlockSchemas()
	m.finishRetireLegacySwappedCollections(allNames, domainsByName, detachedBufs, detachedWorkers)
	return outcome, publishErr
}

type legacySwapLoaded struct {
	spec        CollectionSwapSpec
	targetCat   *collectionCatalog
	replCat     *collectionCatalog
	targetMeta  CollectionMeta
	targetBytes []byte
	backupMeta  CollectionMeta
	backupBytes []byte

	replDocGen        []byte
	hasReplDocGen     bool
	replIncarnation   []byte
	hasReplInc        bool
	replVecVers       map[string][]byte
	targetDocGen      []byte
	hasTargetDocGen   bool
	targetIncarnation []byte
	hasTargetInc      bool
	allocateBackupInc bool
	targetVecVers     map[string][]byte
	installedState    CollectionSwapInstalledState
}

type legacyDetachedSwapBuf struct {
	name string
	buf  *typedColumnL0BufferState
}

func (m *CollectionManager) retireLegacySwappedCollectionsLocked(
	allNames []string,
	loaded []legacySwapLoaded,
	coordsByName map[string]*collectionSchemaCoordinator,
	domainsByName map[string][]*collectionWriteDomain,
) ([]legacyDetachedSwapBuf, []*BackgroundColumnCompactionController) {
	for _, name := range allNames {
		if c := collectionSchemaCoordinatorForDBCollection(m.db, name); c != nil {
			c.liveDocCount.invalidate()
		}
	}
	for i := range loaded {
		item := &loaded[i]
		if c := coordsByName[item.spec.Target]; c != nil {
			c.secondaryIndexCount.Store(int32(len(item.targetMeta.Indexes)))
		}
		if item.spec.Backup != "" {
			if c := coordsByName[item.spec.Backup]; c != nil {
				c.secondaryIndexCount.Store(int32(len(item.backupMeta.Indexes)))
			}
		}
	}
	retireDomainsForName := func(name string, coord *collectionSchemaCoordinator, domains []*collectionWriteDomain) {
		for _, domain := range domains {
			domain.dropped.Store(true)
			domain.closingWrites.Store(true)
			if owner := domain.manager; owner != nil {
				owner.domainMu.Lock()
				if owner.domains != nil && owner.domains[name] == domain {
					delete(owner.domains, name)
				}
				owner.domainMu.Unlock()
			}
			if coord != nil {
				coord.unregisterDomain(domain)
			}
		}
		if len(domains) == 0 {
			m.domainMu.Lock()
			if m.domains != nil {
				delete(m.domains, name)
			}
			m.domainMu.Unlock()
		}
	}
	detachedBufs := make([]legacyDetachedSwapBuf, 0, len(allNames))
	detachedWorkers := make([]*BackgroundColumnCompactionController, 0, len(allNames))
	bumpedCoords := make(map[*collectionSchemaCoordinator]struct{}, len(allNames))
	for _, name := range allNames {
		coord := coordsByName[name]
		retireDomainsForName(name, coord, domainsByName[name])
		if buf := m.detachColumnarBufferForDrop(name); buf != nil {
			detachedBufs = append(detachedBufs, legacyDetachedSwapBuf{name: name, buf: buf})
		}
		if coord != nil {
			if _, bumped := bumpedCoords[coord]; !bumped {
				bumpedCoords[coord] = struct{}{}
				coord.namespaceEpoch.Add(1)
			}
		}
		if w := detachBackgroundColumnCompactionForCollection(m.db, name); w != nil {
			detachedWorkers = append(detachedWorkers, w)
		}
	}
	return detachedBufs, detachedWorkers
}

func (m *CollectionManager) finishRetireLegacySwappedCollections(
	allNames []string,
	domainsByName map[string][]*collectionWriteDomain,
	detachedBufs []legacyDetachedSwapBuf,
	detachedWorkers []*BackgroundColumnCompactionController,
) {
	for _, name := range allNames {
		for _, domain := range domainsByName[name] {
			domain.stopUpdateCombiner()
		}
	}
	for _, w := range detachedWorkers {
		w.Stop()
	}
	for _, dbuf := range detachedBufs {
		m.finishRetireColumnarBufferForDrop(dbuf.name, dbuf.buf)
	}
}

func loadAndBuildLegacySwapEntries(
	m *CollectionManager,
	snap *backenddb.Snapshot,
	swaps []CollectionSwapSpec,
	expectations []txnCollectionFreshnessExpectation,
	replExpectations []txnCollectionFreshnessExpectation,
	readExpectations []txnCollectionFreshnessExpectation,
	capturedBackupPolicies []RLSPolicy,
	isReplay bool,
) (map[string]systemTargetEntry, []legacySwapLoaded, []CollectionSwapInstalledState, bool, error) {
	loaded := make([]legacySwapLoaded, len(swaps))
	for _, re := range readExpectations {
		if !re.active {
			continue
		}
		readCat, err := loadCollectionCatalog(snap, re.name)
		if err != nil {
			return nil, nil, nil, false, err
		}
		if readCat == nil {
			return nil, nil, nil, false, ErrTxnConflict
		}
		if err := re.checkLegacyCatalog(m, re.name, snap, readCat); err != nil {
			return nil, nil, nil, false, err
		}
	}
	for i, spec := range swaps {
		targetCat, err := loadCollectionCatalog(snap, spec.Target)
		if err != nil {
			return nil, nil, nil, false, err
		}
		replCat, err := loadCollectionCatalog(snap, spec.Replacement)
		if err != nil {
			return nil, nil, nil, false, err
		}
		if targetCat == nil || replCat == nil {
			if isReplay {
				return nil, nil, nil, true, nil
			}
			if targetCat == nil && ((i < len(expectations) && expectations[i].active) || (spec.ExpectedTargetFreshness != nil && spec.ExpectedTargetFreshness.active)) {
				return nil, nil, nil, false, ErrTxnConflict
			}
			if replCat == nil && ((i < len(replExpectations) && replExpectations[i].active) || spec.ExpectedReplacementIncarnation != 0 || (spec.ExpectedReplacementFreshness != nil && spec.ExpectedReplacementFreshness.active)) {
				return nil, nil, nil, false, ErrTxnConflict
			}
			return nil, nil, nil, false, ErrCollectionNotFound
		}
		if i < len(expectations) && expectations[i].active {
			if err := expectations[i].checkLegacyCatalog(m, spec.Target, snap, targetCat); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if spec.ExpectedTargetFreshness != nil && spec.ExpectedTargetFreshness.active {
			if err := spec.ExpectedTargetFreshness.checkLegacyCatalog(m.db, snap, spec.Target, targetCat); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if i < len(replExpectations) && replExpectations[i].active {
			if err := replExpectations[i].checkLegacyCatalog(m, spec.Replacement, snap, replCat); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if spec.ExpectedReplacementFreshness != nil && spec.ExpectedReplacementFreshness.active {
			if err := spec.ExpectedReplacementFreshness.checkLegacyCatalog(m.db, snap, spec.Replacement, replCat); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if err := validateRenameCollectionMeta(spec.Target, targetCat.meta); err != nil {
			return nil, nil, nil, false, err
		}
		if err := validateRenameCollectionMeta(spec.Replacement, replCat.meta); err != nil {
			return nil, nil, nil, false, err
		}
		if !isReplay {
			if targetCat.meta.PrivateStaging || m.isPrivateStagingCollection(spec.Target) {
				return nil, nil, nil, false, ErrTxnConflict
			}
			if spec.Backup != "" && m.isPrivateStagingCollection(spec.Backup) {
				return nil, nil, nil, false, ErrTxnConflict
			}
		}
		if spec.Backup != "" {
			bakCat, err := loadCollectionCatalog(snap, spec.Backup)
			if err != nil {
				return nil, nil, nil, false, err
			}
			if bakCat != nil {
				return nil, nil, nil, false, ErrCollectionExists
			}
		}

		item := legacySwapLoaded{
			spec:      spec,
			targetCat: targetCat,
			replCat:   replCat,
		}
		item.replDocGen, item.hasReplDocGen, err = getSystemValue(snap, systemCollectionDocumentGenerationKey(spec.Replacement))
		if err != nil {
			return nil, nil, nil, false, err
		}
		item.replDocGen = bytes.Clone(item.replDocGen)
		item.replIncarnation, item.hasReplInc, err = getSystemValue(snap, nativeCatalogIncarnationPrefix+spec.Replacement)
		if err != nil {
			return nil, nil, nil, false, err
		}
		item.replIncarnation = bytes.Clone(item.replIncarnation)
		var curReplInc uint64
		if item.hasReplInc {
			var incErr error
			curReplInc, incErr = nativeCatalogIdentityValue(item.replIncarnation, false)
			if incErr != nil {
				return nil, nil, nil, false, ErrTxnConflict
			}
		}
		if !isReplay && spec.ExpectedReplacementIncarnation != 0 {
			if !item.hasReplInc || curReplInc != spec.ExpectedReplacementIncarnation {
				return nil, nil, nil, false, ErrTxnConflict
			}
		}
		if !isReplay {
			if spec.ReplacementLease != nil && !spec.ReplacementLease.matchesDB(m.db, spec.Replacement, curReplInc) {
				return nil, nil, nil, false, ErrTxnConflict
			}
			if (replCat.meta.PrivateStaging || m.isPrivateStagingCollection(spec.Replacement)) && spec.ReplacementLease == nil {
				return nil, nil, nil, false, ErrTxnConflict
			}
		}
		if len(replCat.meta.VectorIndexes) > 0 {
			item.replVecVers = make(map[string][]byte, len(replCat.meta.VectorIndexes))
			for _, vidx := range replCat.meta.VectorIndexes {
				raw, ok, vErr := getSystemValue(snap, nativeVectorVersionKey(spec.Replacement, vidx.Name))
				if vErr != nil {
					return nil, nil, nil, false, vErr
				}
				if ok {
					item.replVecVers[vidx.Name] = bytes.Clone(raw)
				}
			}
		}

		if spec.Backup != "" {
			item.targetDocGen, item.hasTargetDocGen, err = getSystemValue(snap, systemCollectionDocumentGenerationKey(spec.Target))
			if err != nil {
				return nil, nil, nil, false, err
			}
			item.targetDocGen = bytes.Clone(item.targetDocGen)
			item.targetIncarnation, item.hasTargetInc, err = getSystemValue(snap, nativeCatalogIncarnationPrefix+spec.Target)
			if err != nil {
				return nil, nil, nil, false, err
			}
			item.targetIncarnation = bytes.Clone(item.targetIncarnation)
			var curTargetInc uint64
			if item.hasTargetInc {
				if v, incErr := nativeCatalogIdentityValue(item.targetIncarnation, false); incErr == nil {
					curTargetInc = v
				}
			}
			if curTargetInc == 0 {
				var bakPolEnabled bool
				if i < len(capturedBackupPolicies) {
					bakPolEnabled = capturedBackupPolicies[i].Enabled
				}
				if spec.FenceBackupPrivateStaging || spec.allocateBackupIncarnation || bakPolEnabled {
					// Pre-incarnation legacy table: defer backup incarnation
					// allocation to finalizeLegacySwapBackupIncarnations under
					// the serialized publication lock so disjoint creates/swaps
					// and publish retries never collide on the counter.
					item.allocateBackupInc = true
				}
			}
			if len(targetCat.meta.VectorIndexes) > 0 {
				item.targetVecVers = make(map[string][]byte, len(targetCat.meta.VectorIndexes))
				for _, vidx := range targetCat.meta.VectorIndexes {
					raw, ok, vErr := getSystemValue(snap, nativeVectorVersionKey(spec.Target, vidx.Name))
					if vErr != nil {
						return nil, nil, nil, false, vErr
					}
					if ok {
						item.targetVecVers[vidx.Name] = bytes.Clone(raw)
					}
				}
			}
		}
		loaded[i] = item
	}

	entryMap := make(map[string]systemTargetEntry, 24*len(swaps))
	setTombstone := func(key string) {
		entryMap[key] = systemTargetEntry{
			key:   []byte(key),
			flags: node.FlagTombstone,
		}
	}
	setInline := func(key string, value []byte) {
		entryMap[key] = systemTargetEntry{
			key:   []byte(key),
			value: value,
			flags: node.FlagInline,
		}
	}

	for i := range loaded {
		item := &loaded[i]
		spec := item.spec

		targetMetaCopy := *item.replCat.meta.copy()
		targetMetaCopy.Name = spec.Target
		targetMetaCopy.PrivateStaging = false
		if spec.overrideTargetRLS {
			targetMetaCopy.RequiresRLS = spec.targetRequiresRLS
		} else {
			targetMetaCopy.RequiresRLS = item.replCat.meta.RequiresRLS || item.targetCat.meta.RequiresRLS || spec.requireTargetRLS
		}
		targetMeta, err := normalizeCollectionMeta(targetMetaCopy)
		if err != nil {
			return nil, nil, nil, false, err
		}
		targetMetaBytes, err := encodeCollectionMeta(targetMeta)
		if err != nil {
			return nil, nil, nil, false, err
		}
		item.targetMeta = targetMeta
		item.targetBytes = targetMetaBytes

		replRootNames := collectionRootNames(item.replCat.meta)
		newTargetRootNames := collectionRootNames(targetMeta)
		if len(replRootNames) != len(newTargetRootNames) {
			return nil, nil, nil, false, fmt.Errorf("collections: swap root count mismatch (%d vs %d)", len(replRootNames), len(newTargetRootNames))
		}

		oldTargetRootNames := collectionRootNames(item.targetCat.meta)
		var backupRootNames []string
		if spec.Backup != "" {
			backupMetaCopy := *item.targetCat.meta.copy()
			backupMetaCopy.Name = spec.Backup
			if spec.FenceBackupPrivateStaging {
				backupMetaCopy.PrivateStaging = true
			}
			if spec.requireBackupRLS || (i < len(capturedBackupPolicies) && capturedBackupPolicies[i].Enabled) {
				backupMetaCopy.RequiresRLS = true
			}
			backupMeta, err := normalizeCollectionMeta(backupMetaCopy)
			if err != nil {
				return nil, nil, nil, false, err
			}
			backupMetaBytes, err := encodeCollectionMeta(backupMeta)
			if err != nil {
				return nil, nil, nil, false, err
			}
			item.backupMeta = backupMeta
			item.backupBytes = backupMetaBytes
			backupRootNames = collectionRootNames(backupMeta)
			if len(oldTargetRootNames) != len(backupRootNames) {
				return nil, nil, nil, false, fmt.Errorf("collections: swap backup root count mismatch (%d vs %d)", len(oldTargetRootNames), len(backupRootNames))
			}
		}

		// 1. Tombstone old Target catalog & root entries.
		setTombstone(systemCollectionMetaKey(spec.Target))
		setTombstone(nativeCatalogIncarnationPrefix + spec.Target)
		setTombstone(systemCollectionDocumentGenerationKey(spec.Target))
		for _, rootName := range oldTargetRootNames {
			setTombstone(systemCollectionRootKey(rootName))
			setTombstone(systemCollectionRootOverlayKey(rootName))
		}
		for _, vidx := range item.targetCat.meta.VectorIndexes {
			setTombstone(nativeVectorVersionKey(spec.Target, vidx.Name))
		}

		// 2. Tombstone Replacement catalog & root entries.
		setTombstone(systemCollectionMetaKey(spec.Replacement))
		setTombstone(nativeCatalogIncarnationPrefix + spec.Replacement)
		setTombstone(systemCollectionDocumentGenerationKey(spec.Replacement))
		for _, rootName := range replRootNames {
			setTombstone(systemCollectionRootKey(rootName))
			setTombstone(systemCollectionRootOverlayKey(rootName))
		}
		for _, vidx := range item.replCat.meta.VectorIndexes {
			setTombstone(nativeVectorVersionKey(spec.Replacement, vidx.Name))
		}

		// 3. Populate Backup entries from old Target when Backup != "".
		var newBackupRoots map[string]uint64
		var newBackupOverlays map[string][]uint64
		if spec.Backup != "" {
			setInline(systemCollectionMetaKey(spec.Backup), item.backupBytes)
			if item.hasTargetInc {
				setInline(nativeCatalogIncarnationPrefix+spec.Backup, item.targetIncarnation)
			}
			if item.hasTargetDocGen {
				setInline(systemCollectionDocumentGenerationKey(spec.Backup), item.targetDocGen)
			}
			newBackupRoots = make(map[string]uint64, len(backupRootNames))
			for j, oldRootName := range oldTargetRootNames {
				bakRootName := backupRootNames[j]
				if rootID, ok := item.targetCat.roots[oldRootName]; ok {
					setInline(systemCollectionRootKey(bakRootName), encodeRootID(rootID))
					newBackupRoots[bakRootName] = rootID
				}
				if overlay, ok := item.targetCat.rootOverlays[oldRootName]; ok && len(overlay) > 0 {
					setInline(systemCollectionRootOverlayKey(bakRootName), encodeRootIDList(overlay))
					if newBackupOverlays == nil {
						newBackupOverlays = make(map[string][]uint64, len(item.targetCat.rootOverlays))
					}
					newBackupOverlays[bakRootName] = overlay
				}
			}
			for idxName, rawVer := range item.targetVecVers {
				setInline(nativeVectorVersionKey(spec.Backup, idxName), rawVer)
			}
		}

		// 4. Populate new Target entries from Replacement (overwriting step 1
		// tombstones on Target).
		setInline(systemCollectionMetaKey(spec.Target), item.targetBytes)
		if item.hasReplInc {
			setInline(nativeCatalogIncarnationPrefix+spec.Target, item.replIncarnation)
		}
		if item.hasReplDocGen {
			setInline(systemCollectionDocumentGenerationKey(spec.Target), item.replDocGen)
		}
		newTargetRoots := make(map[string]uint64, len(newTargetRootNames))
		var newTargetOverlays map[string][]uint64
		for j, replRootName := range replRootNames {
			newTargetRootName := newTargetRootNames[j]
			if rootID, ok := item.replCat.roots[replRootName]; ok {
				setInline(systemCollectionRootKey(newTargetRootName), encodeRootID(rootID))
				newTargetRoots[newTargetRootName] = rootID
			}
			if overlay, ok := item.replCat.rootOverlays[replRootName]; ok && len(overlay) > 0 {
				setInline(systemCollectionRootOverlayKey(newTargetRootName), encodeRootIDList(overlay))
				if newTargetOverlays == nil {
					newTargetOverlays = make(map[string][]uint64, len(item.replCat.rootOverlays))
				}
				newTargetOverlays[newTargetRootName] = overlay
			}
		}
		for idxName, rawVer := range item.replVecVers {
			setInline(nativeVectorVersionKey(spec.Target, idxName), rawVer)
		}
		installedCat := &collectionCatalog{
			meta:            item.targetMeta,
			primaryRootName: collectionPrimaryRootName(item.targetMeta.Name),
			roots:           newTargetRoots,
			rootOverlays:    newTargetOverlays,
		}
		var replInc uint64
		if item.hasReplInc {
			replInc, _ = nativeCatalogIdentityValue(item.replIncarnation, false)
		}
		catHash, fpErr := legacyCatalogFingerprint(installedCat)
		if fpErr != nil {
			return nil, nil, nil, false, fpErr
		}
		item.installedState = CollectionSwapInstalledState{
			Target:                 spec.Target,
			Backup:                 spec.Backup,
			native:                 false,
			db:                     m.backingDB(),
			replacementWasPrivate:  item.replCat.meta.PrivateStaging || spec.ReplacementLease != nil,
			origTargetRequiresRLS:  item.targetCat.meta.RequiresRLS || spec.origTargetHadRLSPolicy,
			legacyIncarnation:      replInc,
			legacyPrimaryRoot:      installedCat.rootID(installedCat.primaryRootName),
			legacyCatalogHash:      catHash,
			legacyCatalogHashValid: true,
		}
		if spec.Backup != "" {
			installedBakCat := &collectionCatalog{
				meta:            item.backupMeta,
				primaryRootName: collectionPrimaryRootName(item.backupMeta.Name),
				roots:           newBackupRoots,
				rootOverlays:    newBackupOverlays,
			}
			var bakInc uint64
			if item.hasTargetInc {
				bakInc, _ = nativeCatalogIdentityValue(item.targetIncarnation, false)
			}
			bakHash, bakFpErr := legacyCatalogFingerprint(installedBakCat)
			if bakFpErr != nil {
				return nil, nil, nil, false, bakFpErr
			}
			item.installedState.legacyBackupIncarnation = bakInc
			item.installedState.legacyBackupPrimaryRoot = installedBakCat.rootID(installedBakCat.primaryRootName)
			item.installedState.legacyBackupCatalogHash = bakHash
			item.installedState.legacyBackupCatalogHashValid = true
		}
	}
	installedStates := make([]CollectionSwapInstalledState, len(loaded))
	for i := range loaded {
		installedStates[i] = loaded[i].installedState
	}
	return entryMap, loaded, installedStates, false, nil
}

func finalizeLegacySwapBackupIncarnations(
	db *backenddb.DB,
	baseEntries map[string]systemTargetEntry,
	loaded []legacySwapLoaded,
	installed []CollectionSwapInstalledState,
) (map[string]systemTargetEntry, error) {
	needAlloc := false
	for i := range loaded {
		if loaded[i].allocateBackupInc {
			needAlloc = true
			break
		}
	}
	if !needAlloc {
		return baseEntries, nil
	}
	current := db.AcquireSnapshot()
	if current == nil {
		return nil, backenddb.ErrClosed
	}
	defer func() { _ = current.Close() }()
	return finalizeLegacySwapBackupIncarnationsWithSnapshot(current, baseEntries, loaded, installed)
}

func finalizeLegacySwapBackupIncarnationsWithSnapshot(
	current *backenddb.Snapshot,
	baseEntries map[string]systemTargetEntry,
	loaded []legacySwapLoaded,
	installed []CollectionSwapInstalledState,
) (map[string]systemTargetEntry, error) {
	needAlloc := false
	for i := range loaded {
		if loaded[i].allocateBackupInc {
			needAlloc = true
			break
		}
	}
	if !needAlloc {
		return baseEntries, nil
	}
	rawNext, found, err := getSystemValue(current, nativeCatalogNextIncarnationKey)
	if err != nil {
		return nil, err
	}
	nextLegacyInc := uint64(1)
	if found {
		v, err := nativeCatalogIdentityValue(rawNext, true)
		if err != nil {
			return nil, err
		}
		if v > 0 {
			nextLegacyInc = v
		}
	}
	out := make(map[string]systemTargetEntry, len(baseEntries)+len(loaded)+1)
	for k, v := range baseEntries {
		out[k] = v
	}
	for i := range loaded {
		if !loaded[i].allocateBackupInc {
			continue
		}
		inc := nextLegacyInc
		nextLegacyInc++
		rec, err := nativeCatalogIdentityRecord(inc, false)
		if err != nil {
			return nil, err
		}
		key := nativeCatalogIncarnationPrefix + loaded[i].spec.Backup
		out[key] = systemTargetEntry{
			key:   []byte(key),
			value: bytes.Clone(rec[:]),
			flags: node.FlagInline,
		}
		if i < len(installed) {
			installed[i].legacyBackupIncarnation = inc
		}
	}
	nextRec, err := nativeCatalogIdentityRecord(nextLegacyInc, true)
	if err != nil {
		return nil, err
	}
	out[nativeCatalogNextIncarnationKey] = systemTargetEntry{
		key:   []byte(nativeCatalogNextIncarnationKey),
		value: bytes.Clone(nextRec[:]),
		flags: node.FlagInline,
	}
	return out, nil
}

func (m *NativeJSONManager) swapCollectionsWithExpectations(
	owner *CollectionManager,
	swaps []CollectionSwapSpec,
	expectations []txnCollectionFreshnessExpectation,
	replExpectations []txnCollectionFreshnessExpectation,
	readExpectations []txnCollectionFreshnessExpectation,
) (SwapCollectionsResult, error) {
	if m == nil || m.db == nil {
		return SwapCollectionsResult{}, backenddb.ErrClosed
	}
	if err := validateCollectionSwapSpecs(swaps); err != nil {
		return SwapCollectionsResult{}, err
	}
	if len(swaps) == 0 {
		return SwapCollectionsResult{}, nil
	}
	if err := m.db.PrepareNativeProducer(); err != nil {
		return SwapCollectionsResult{}, err
	}
	if collectionDBSchemaCoordinatorForDB(m.db) == nil {
		return SwapCollectionsResult{}, backenddb.ErrClosed
	}

	const maxAttempts = 8
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := m.db.SyncNativeSemanticPrefix(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			return SwapCollectionsResult{}, err
		}
		retry, detachedWorkers, outcome, err := m.swapCollectionsOnce(owner, swaps, expectations, replExpectations, readExpectations)
		for _, w := range detachedWorkers {
			w.Stop()
		}
		if err == nil {
			return outcome, nil
		}
		if !retry {
			return outcome, err
		}
	}
	return SwapCollectionsResult{}, ErrConcurrentMutation
}

type nativeCatalogSwapInput struct {
	spec          CollectionSwapSpec
	target        *nativeCollectionState
	replacement   *nativeCollectionState
	newTargetMeta CollectionMeta
	newBackupMeta CollectionMeta
	hasBackup     bool
	encodedTarget []byte
	encodedBackup []byte
}

func (m *NativeJSONManager) swapCollectionsOnce(
	owner *CollectionManager,
	swaps []CollectionSwapSpec,
	expectations []txnCollectionFreshnessExpectation,
	replExpectations []txnCollectionFreshnessExpectation,
	readExpectations []txnCollectionFreshnessExpectation,
) (retry bool, detachedWorkers []*BackgroundColumnCompactionController, outcome SwapCollectionsResult, resultErr error) {
	coord := collectionDBSchemaCoordinatorForDB(m.db)
	if coord == nil {
		return false, nil, SwapCollectionsResult{}, backenddb.ErrClosed
	}

	var (
		inputs          []nativeCatalogSwapInput
		needDetachFence bool
	)
	func() {
		// Acquire changeStreamCommitMu BEFORE nativeCreateMu -> m.mu to match
		// DropCollection / RenameCollection lock ordering and prevent ABBA deadlocks.
		var csCaptured, csExclusive bool
		if owner != nil {
			csCaptured, csExclusive = owner.enterChangeStreamCommit()
			defer owner.exitChangeStreamCommit(csExclusive)
		}
		coord.nativeCreateMu.Lock()
		defer coord.nativeCreateMu.Unlock()
		m.mu.Lock()
		defer m.mu.Unlock()

		capture, err := m.db.CaptureNativeSemanticState()
		if err != nil {
			resultErr = err
			return
		}
		defer func() { resultErr = errors.Join(resultErr, capture.Close()) }()
		basis := capture.State()
		base, ok := basis.(*nativeEngineVersion)
		if basis != nil && !ok {
			resultErr = backenddb.ErrNativeSemanticUnsupported
			return
		}
		if base == nil || testForceNativeCatalogReimport.Load() {
			base, err = importNativeJSONCatalog(capture)
			if base != nil {
				defer func() {
					record := base.Release()
					base = nil
					resultErr = errors.Join(resultErr, finishPrivateNative(record))
				}()
			}
			if err != nil {
				resultErr = err
				return
			}
		}

		var (
			effects         []memtable.COWMutation
			installedStates []CollectionSwapInstalledState
			needRetry       bool
		)
		var valReader backenddb.NativePhysicalValueReader
		if vr, ok := capture.(backenddb.NativePhysicalValueReader); ok {
			valReader = vr
		}
		var rlsErr error
		swaps, rlsErr = prepareSwapSpecsForReplacementRLS(owner, swaps)
		if rlsErr != nil {
			resultErr = rlsErr
			return
		}
		capturedBackupPolicies := captureSwapBackupRLSPolicies(owner, swaps)
		inputs, effects, installedStates, needRetry, err = prepareNativeSwapInputsAndEffects(m.db, base, capture.Snapshot(), valReader, swaps, expectations, replExpectations, readExpectations, capturedBackupPolicies, true)
		if err != nil {
			retry = needRetry
			resultErr = err
			return
		}

		next, err := prepareNativeCatalogSwap(base, inputs, effects)
		if err != nil {
			if next != nil {
				err = errors.Join(err, finishPrivateNative(next.Release()))
			}
			resultErr = err
			return
		}

		native := &backenddb.NativePreparedPublication{
			State:         next,
			Basis:         basis,
			StartSequence: capture.LogicalSequence(),
			Effects:       swapCatalogHistoryEffects(swaps),
		}
		payload, err := commitlog.EncodeCatalogSwapCollectionsPayload(swapSpecsToCommandWALEntriesWithPolicies(swaps, capturedBackupPolicies))
		if err != nil {
			resultErr = errors.Join(err, cancelPrivateNativePublication(native))
			return
		}
		intent, err := m.db.NewTrustedCommandWALIntent(
			commitlog.CommandKindCatalogSwapCollections,
			commitlog.CommandScopeCatalog,
			commitlog.PayloadFormatCatalogSwapCollectionsV1,
			payload,
		)
		if err != nil {
			resultErr = errors.Join(err, cancelPrivateNativePublication(native))
			return
		}

		// Backup vacancy is now confirmed under nativeCreateMu + m.mu; bind
		// any backup RLS policies BEFORE publication and roll them back only
		// if publication fails without becoming visible.
		rollbackBackupRLS := bindSwapBackupRLSPoliciesWithCaptured(owner, swaps, installedStates, capturedBackupPolicies)

		var result backenddb.NativePublicationResult
		if hookRes, hookErr, fired := runTestNativeSwapWriteHook(swaps); fired {
			result = hookRes
			err = hookErr
		} else {
			result, err = m.db.WriteNativePublication(native, intent, false)
		}
		if !result.Consumed {
			err = errors.Join(err, cancelPrivateNativePublication(native))
		}
		outcome = classifyNativeSwapWriteOutcome(result, err)
		if err == nil {
			if hookRes, hookErr, fired := runTestSwapAfterPublishErrHook(true, swaps); fired && hookErr != nil {
				outcome = hookRes
				err = hookErr
			}
		}
		if owner != nil && (err == nil || outcome.Published || outcome.Ambiguous || backenddb.CommitPublicationAccepted(err)) {
			owner.attachSwapBackupPrivateStagingLeases(swaps, installedStates)
		}
		outcome.Installed = installedStates
		if err != nil && !outcome.Published && !outcome.Ambiguous {
			rollbackBackupRLS()
		}
		if err == nil || outcome.Published || backenddb.CommitPublicationAccepted(err) {
			for i, spec := range swaps {
				clearInc := spec.ClearReplacementRLSIncarnation
				if clearInc == 0 && i < len(installedStates) {
					clearInc = installedStates[i].installedIncarnation()
				}
				if clearInc != 0 {
					invalidateHistory := spec.ReplacementLease == nil
					if owner != nil {
						owner.restoreSwapBackupRLSPolicyByIncarnationWithHistory(spec.Replacement, clearInc, invalidateHistory)
					}
					restoreSwapBackupRLSPolicyForDBIncarnationWithHistory(m.db, spec.Replacement, clearInc, invalidateHistory)
				}
				if spec.ReplacementLease != nil {
					spec.ReplacementLease.consumeOnSwapPublication()
				}
			}
			if owner != nil && csCaptured {
				owner.emitSwapCollectionChangeEvents(swaps, installedStates)
			}
		}

		allNames := swapCollectionAllNames(swaps)
		if err == nil || outcome.Published || outcome.Ambiguous {
			m.invalidateNativeSwapCaches(inputs, allNames)
			needDetachFence = true
		}

		if err != nil {
			if outcome.Published || outcome.Ambiguous {
				resultErr = err
				return
			}
			if !result.Assigned && !result.LogicalInstalled && !result.Uncertain && errors.Is(err, backenddb.ErrRootPublicationBasisMismatch) {
				retry = true
				outcome = SwapCollectionsResult{}
				resultErr = err
				return
			}
			outcome = SwapCollectionsResult{}
			resultErr = err
			return
		}
	}()

	// Detach background compaction under schemaMu AFTER releasing m.mu,
	// nativeCreateMu, and changeStreamCommitMu to preserve global lock ordering.
	if needDetachFence {
		allNames := swapCollectionAllNames(swaps)
		detachedWorkers = detachSwapBackgroundCompactionWithSchemaFence(m.db, allNames)
	}
	return retry, detachedWorkers, outcome, resultErr
}

func (m *NativeJSONManager) invalidateNativeSwapCaches(inputs []nativeCatalogSwapInput, allNames []string) {
	for _, name := range allNames {
		if c := collectionSchemaCoordinatorForDBCollection(m.db, name); c != nil {
			c.liveDocCount.invalidate()
		}
		m.openCache.Delete(name)
	}
	for i := range inputs {
		in := &inputs[i]
		if c := collectionSchemaCoordinatorForDBCollection(m.db, in.spec.Target); c != nil {
			c.secondaryIndexCount.Store(int32(len(in.newTargetMeta.Indexes)))
		}
		if in.hasBackup {
			if c := collectionSchemaCoordinatorForDBCollection(m.db, in.spec.Backup); c != nil {
				c.secondaryIndexCount.Store(int32(len(in.newBackupMeta.Indexes)))
			}
		}
	}
}

func prepareNativeSwapInputsAndEffects(
	db *backenddb.DB,
	base *nativeEngineVersion,
	snap *backenddb.Snapshot,
	valReader backenddb.NativePhysicalValueReader,
	swaps []CollectionSwapSpec,
	expectations []txnCollectionFreshnessExpectation,
	replExpectations []txnCollectionFreshnessExpectation,
	readExpectations []txnCollectionFreshnessExpectation,
	capturedBackupPolicies []RLSPolicy,
	validateLeases bool,
) ([]nativeCatalogSwapInput, []memtable.COWMutation, []CollectionSwapInstalledState, bool, error) {
	for _, re := range readExpectations {
		if !re.active {
			continue
		}
		readCol, readFound := base.names.Get(re.name)
		if !readFound || readCol == nil {
			return nil, nil, nil, false, ErrTxnConflict
		}
		if readCol.pending.Len() > 0 {
			return nil, nil, nil, true, backenddb.ErrRootPublicationBasisMismatch
		}
		if err := re.checkNativeCollection(readCol); err != nil {
			return nil, nil, nil, false, err
		}
		if retryPointReads, err := re.checkNativePointReads(readCol, snap, valReader); err != nil {
			return nil, nil, nil, retryPointReads, err
		}
	}

	inputs := make([]nativeCatalogSwapInput, len(swaps))
	for i, spec := range swaps {
		target, targetFound := base.names.Get(spec.Target)
		if !targetFound || target == nil {
			if (i < len(expectations) && expectations[i].active) || (spec.ExpectedTargetFreshness != nil && spec.ExpectedTargetFreshness.active) {
				return nil, nil, nil, false, ErrTxnConflict
			}
			return nil, nil, nil, false, ErrCollectionNotFound
		}
		if spec.ExpectedTargetFreshness != nil && spec.ExpectedTargetFreshness.active {
			if err := spec.ExpectedTargetFreshness.checkNativeCollection(db, target); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if i < len(expectations) && expectations[i].active {
			if err := expectations[i].checkNativeCollection(target); err != nil {
				return nil, nil, nil, false, err
			}
			if retryPointReads, err := expectations[i].checkNativePointReads(target, snap, valReader); err != nil {
				return nil, nil, nil, retryPointReads, err
			}
		}
		if err := validateRenameCollectionMeta(spec.Target, *target.schema.meta); err != nil {
			return nil, nil, nil, false, err
		}

		repl, replFound := base.names.Get(spec.Replacement)
		if !replFound || repl == nil {
			if (i < len(replExpectations) && replExpectations[i].active) || spec.ExpectedReplacementIncarnation != 0 || (spec.ExpectedReplacementFreshness != nil && spec.ExpectedReplacementFreshness.active) {
				return nil, nil, nil, false, ErrTxnConflict
			}
			return nil, nil, nil, false, ErrCollectionNotFound
		}
		if spec.ExpectedReplacementIncarnation != 0 && repl.incarnation != spec.ExpectedReplacementIncarnation {
			return nil, nil, nil, false, ErrTxnConflict
		}
		if spec.ExpectedReplacementFreshness != nil && spec.ExpectedReplacementFreshness.active {
			if err := spec.ExpectedReplacementFreshness.checkNativeCollection(db, repl); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if i < len(replExpectations) && replExpectations[i].active {
			if err := replExpectations[i].checkNativeCollection(repl); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if err := validateRenameCollectionMeta(spec.Replacement, *repl.schema.meta); err != nil {
			return nil, nil, nil, false, err
		}
		if validateLeases {
			if target.schema.meta.PrivateStaging || isPrivateStagingCollectionOnDB(db, spec.Target) {
				return nil, nil, nil, false, ErrTxnConflict
			}
			if spec.Backup != "" && isPrivateStagingCollectionOnDB(db, spec.Backup) {
				return nil, nil, nil, false, ErrTxnConflict
			}
			if spec.ReplacementLease != nil && !spec.ReplacementLease.matchesDB(db, spec.Replacement, repl.incarnation) {
				return nil, nil, nil, false, ErrTxnConflict
			}
			if (repl.schema.meta.PrivateStaging || isPrivateStagingCollectionOnDB(db, spec.Replacement)) && spec.ReplacementLease == nil {
				return nil, nil, nil, false, ErrTxnConflict
			}
		}

		if spec.Backup != "" {
			if bak, bakFound := base.names.Get(spec.Backup); bakFound && bak != nil {
				return nil, nil, nil, false, ErrCollectionExists
			}
		}

		if target.pending.Len() > 0 || repl.pending.Len() > 0 {
			return nil, nil, nil, true, backenddb.ErrRootPublicationBasisMismatch
		}

		targetMetaCopy := *repl.schema.meta.copy()
		targetMetaCopy.Name = spec.Target
		targetMetaCopy.PrivateStaging = false
		if spec.overrideTargetRLS {
			targetMetaCopy.RequiresRLS = spec.targetRequiresRLS
		} else {
			targetMetaCopy.RequiresRLS = repl.schema.meta.RequiresRLS || target.schema.meta.RequiresRLS || spec.requireTargetRLS
		}
		newTargetMeta, err := normalizeCollectionMeta(targetMetaCopy)
		if err != nil {
			return nil, nil, nil, false, err
		}
		encodedTarget, err := encodeCollectionMeta(newTargetMeta)
		if err != nil {
			return nil, nil, nil, false, err
		}

		in := nativeCatalogSwapInput{
			spec:          spec,
			target:        target,
			replacement:   repl,
			newTargetMeta: newTargetMeta,
			encodedTarget: encodedTarget,
		}
		if spec.Backup != "" {
			backupMetaCopy := *target.schema.meta.copy()
			backupMetaCopy.Name = spec.Backup
			if spec.FenceBackupPrivateStaging {
				backupMetaCopy.PrivateStaging = true
			}
			if spec.requireBackupRLS || (i < len(capturedBackupPolicies) && capturedBackupPolicies[i].Enabled) {
				backupMetaCopy.RequiresRLS = true
			}
			newBackupMeta, err := normalizeCollectionMeta(backupMetaCopy)
			if err != nil {
				return nil, nil, nil, false, err
			}
			encodedBackup, err := encodeCollectionMeta(newBackupMeta)
			if err != nil {
				return nil, nil, nil, false, err
			}
			in.hasBackup = true
			in.newBackupMeta = newBackupMeta
			in.encodedBackup = encodedBackup
		}
		inputs[i] = in
	}

	counter, err := nativeCatalogIdentityRecord(base.nextIncarnation, true)
	if err != nil {
		return nil, nil, nil, false, err
	}

	effectMap := make(map[string]memtable.COWMutation, 24*len(inputs))
	setTombstone := func(key string) {
		effectMap[key] = memtable.COWMutation{
			Key:   []byte(key),
			Flags: node.FlagTombstone,
		}
	}
	setInline := func(key string, value []byte) {
		effectMap[key] = memtable.COWMutation{
			Key:   []byte(key),
			Value: value,
			Flags: node.FlagInline,
		}
	}

	setInline(nativeCatalogNextIncarnationKey, counter[:])
	for i := range inputs {
		in := &inputs[i]
		spec := in.spec

		// 1. Tombstone old Target catalog & root entries.
		setTombstone(systemCollectionMetaKey(spec.Target))
		setTombstone(nativeCatalogIncarnationPrefix + spec.Target)
		setTombstone(systemCollectionDocumentGenerationKey(spec.Target))
		for _, rootName := range collectionRootNames(*in.target.schema.meta) {
			setTombstone(systemCollectionRootKey(rootName))
			setTombstone(systemCollectionRootOverlayKey(rootName))
		}
		for _, vidx := range in.target.schema.meta.VectorIndexes {
			setTombstone(nativeVectorVersionKey(spec.Target, vidx.Name))
		}

		// 2. Tombstone Replacement catalog & root entries.
		setTombstone(systemCollectionMetaKey(spec.Replacement))
		setTombstone(nativeCatalogIncarnationPrefix + spec.Replacement)
		setTombstone(systemCollectionDocumentGenerationKey(spec.Replacement))
		for _, rootName := range collectionRootNames(*in.replacement.schema.meta) {
			setTombstone(systemCollectionRootKey(rootName))
			setTombstone(systemCollectionRootOverlayKey(rootName))
		}
		for _, vidx := range in.replacement.schema.meta.VectorIndexes {
			setTombstone(nativeVectorVersionKey(spec.Replacement, vidx.Name))
		}

		// 3. Populate Backup catalog & root entries from old Target.
		if in.hasBackup {
			targetIdentity, idErr := nativeCatalogIdentityRecord(in.target.incarnation, false)
			if idErr != nil {
				return nil, nil, nil, false, idErr
			}
			setInline(systemCollectionMetaKey(spec.Backup), in.encodedBackup)
			setInline(nativeCatalogIncarnationPrefix+spec.Backup, bytes.Clone(targetIdentity[:]))
			setInline(systemCollectionDocumentGenerationKey(spec.Backup), encodeRootID(in.target.documentGeneration))
			in.target.domains.Scan(func(domainName string, d *nativeDomainState) bool {
				if d == nil {
					return true
				}
				if d.baseRoot != 0 {
					setInline(systemCollectionRootKey(spec.Backup+"/"+domainName), encodeRootID(d.baseRoot))
				}
				if index, ok := strings.CutPrefix(domainName, "vector-index/"); ok {
					ver := nativeVectorVersionRecord(d.interpretation, d.sourceGeneration)
					setInline(nativeVectorVersionKey(spec.Backup, index), bytes.Clone(ver[:]))
				}
				return true
			})
		}

		// 4. Populate Target catalog & root entries from Replacement
		// (overwriting step 1 tombstones on Target).
		replIdentity, idErr := nativeCatalogIdentityRecord(in.replacement.incarnation, false)
		if idErr != nil {
			return nil, nil, nil, false, idErr
		}
		setInline(systemCollectionMetaKey(spec.Target), in.encodedTarget)
		setInline(nativeCatalogIncarnationPrefix+spec.Target, bytes.Clone(replIdentity[:]))
		setInline(systemCollectionDocumentGenerationKey(spec.Target), encodeRootID(in.replacement.documentGeneration))
		in.replacement.domains.Scan(func(domainName string, d *nativeDomainState) bool {
			if d == nil {
				return true
			}
			if d.baseRoot != 0 {
				setInline(systemCollectionRootKey(spec.Target+"/"+domainName), encodeRootID(d.baseRoot))
			}
			if index, ok := strings.CutPrefix(domainName, "vector-index/"); ok {
				ver := nativeVectorVersionRecord(d.interpretation, d.sourceGeneration)
				setInline(nativeVectorVersionKey(spec.Target, index), bytes.Clone(ver[:]))
			}
			return true
		})
	}

	effects := make([]memtable.COWMutation, 0, len(effectMap))
	for _, effect := range effectMap {
		effects = append(effects, effect)
	}
	sort.Slice(effects, func(i, j int) bool {
		return bytes.Compare(effects[i].Key, effects[j].Key) < 0
	})

	installedStates := make([]CollectionSwapInstalledState, len(inputs))
	for i := range inputs {
		in := &inputs[i]
		schemaHash, fpErr := collectionMetaSchemaFingerprint(in.newTargetMeta)
		if fpErr != nil {
			return nil, nil, nil, false, fpErr
		}
		installedStates[i] = CollectionSwapInstalledState{
			Target:                in.spec.Target,
			Backup:                in.spec.Backup,
			native:                true,
			db:                    db,
			replacementWasPrivate: in.replacement.schema.meta.PrivateStaging || in.spec.ReplacementLease != nil,
			origTargetRequiresRLS: in.target.schema.meta.RequiresRLS || in.spec.origTargetHadRLSPolicy,
			nativeIncarnation:     in.replacement.incarnation,
			nativeDocGen:          in.replacement.documentGeneration,
			nativeSchemaHash:      schemaHash,
			nativeSchemaHashValid: true,
		}
		if in.hasBackup {
			bakSchemaHash, bakFpErr := collectionMetaSchemaFingerprint(in.newBackupMeta)
			if bakFpErr != nil {
				return nil, nil, nil, false, bakFpErr
			}
			installedStates[i].nativeBackupIncarnation = in.target.incarnation
			installedStates[i].nativeBackupDocGen = in.target.documentGeneration
			installedStates[i].nativeBackupSchemaHash = bakSchemaHash
			installedStates[i].nativeBackupSchemaHashValid = true
		}
	}
	return inputs, effects, installedStates, false, nil
}

func prepareNativeCatalogSwap(base *nativeEngineVersion, inputs []nativeCatalogSwapInput, effects []memtable.COWMutation) (*nativeEngineVersion, error) {
	if base == nil || base.names == nil || base.collections == nil || base.pending == nil || len(inputs) == 0 || len(effects) == 0 {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	ownedCount := 0
	for i := range inputs {
		in := &inputs[i]
		byTarget, namedTarget := base.names.Get(in.target.schema.meta.Name)
		byTargetID, idTarget := base.collections.Get(in.target.incarnation)
		if !namedTarget || !idTarget || byTarget != in.target || byTargetID != in.target {
			return nil, backenddb.ErrRootPublicationBasisMismatch
		}
		byRepl, namedRepl := base.names.Get(in.replacement.schema.meta.Name)
		byReplID, idRepl := base.collections.Get(in.replacement.incarnation)
		if !namedRepl || !idRepl || byRepl != in.replacement || byReplID != in.replacement || in.target == in.replacement {
			return nil, backenddb.ErrRootPublicationBasisMismatch
		}
		if in.hasBackup {
			if _, exists := base.names.Get(in.spec.Backup); exists {
				return nil, backenddb.ErrRootPublicationBasisMismatch
			}
			ownedCount += 2
		} else {
			ownedCount++
		}
	}
	if !nativeCatalogSwapEffectsValid(inputs, base.nextIncarnation, effects) {
		return nil, errNativeCatalogIdentity
	}

	next, err := newNativeEnginePreparation(base, ownedCount, 0, base.allocator)
	if err != nil {
		return nil, err
	}
	p := next.preparation
	defer p.sealPrivateBuilders(next)
	next.nextIncarnation = base.nextIncarnation
	next.catalog, err = prepareNativeCatalogUpdate(base.catalog, effects, base.allocator)
	if err != nil {
		return next, err
	}

	admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return base.allocator.AdmitNativeBytes(n) }
	buildRenamed := func(src *nativeCollectionState, meta *CollectionMeta) (*nativeCollectionState, error) {
		p.schema, err = newNativeSchemaState(meta, admit)
		if err != nil {
			return nil, err
		}
		p.domainBuilder, err = cowbtree.NewOwnedMapBuilder(src.domains, 0, nativeDomainLifetime{}, admit)
		if err != nil {
			return nil, err
		}
		p.pendingDomainBuilder, err = cowbtree.NewOwnedMapBuilder(src.pending, 0, nativeDomainLifetime{}, admit)
		if err != nil {
			return nil, err
		}
		p.domains = p.domainBuilder.Seal()
		p.pendingDomains = p.pendingDomainBuilder.Seal()
		p.domainBuilder, p.pendingDomainBuilder = nil, nil
		c, err := newNativeCollectionState(src.incarnation, src.documentGeneration, p.schema, p.domains, p.pendingDomains, admit)
		if err != nil {
			return nil, err
		}
		p.schema, p.domains, p.pendingDomains = nil, nil, nil
		p.ownedCollections = append(p.ownedCollections, c)
		return c, nil
	}

	p.names, err = cowbtree.NewOwnedMapBuilder(base.names, 3*len(inputs), nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, err
	}
	p.collections, err = cowbtree.NewOwnedMapBuilder(base.collections, 2*len(inputs), nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, err
	}
	p.pending, err = cowbtree.NewOwnedMapBuilder(base.pending, 2*len(inputs), nativeCollectionLifetime{}, admit)
	if err != nil {
		return next, err
	}

	for i := range inputs {
		in := &inputs[i]
		newTarget, err := buildRenamed(in.replacement, &in.newTargetMeta)
		if err != nil {
			return next, err
		}
		var newBackup *nativeCollectionState
		if in.hasBackup {
			newBackup, err = buildRenamed(in.target, &in.newBackupMeta)
			if err != nil {
				return next, err
			}
		}

		if err = p.names.Delete(in.spec.Replacement); err != nil {
			return next, err
		}
		if err = p.names.Set(in.spec.Target, newTarget); err != nil {
			return next, err
		}
		if err = p.collections.Set(newTarget.incarnation, newTarget); err != nil {
			return next, err
		}
		if newTarget.pending.Len() == 0 {
			if err = p.pending.Delete(newTarget.incarnation); err != nil {
				return next, err
			}
		} else {
			if err = p.pending.Set(newTarget.incarnation, newTarget); err != nil {
				return next, err
			}
		}

		if in.hasBackup {
			if err = p.names.Set(in.spec.Backup, newBackup); err != nil {
				return next, err
			}
			if err = p.collections.Set(newBackup.incarnation, newBackup); err != nil {
				return next, err
			}
			if newBackup.pending.Len() == 0 {
				if err = p.pending.Delete(newBackup.incarnation); err != nil {
					return next, err
				}
			} else {
				if err = p.pending.Set(newBackup.incarnation, newBackup); err != nil {
					return next, err
				}
			}
		} else {
			if err = p.collections.Delete(in.target.incarnation); err != nil {
				return next, err
			}
			if err = p.pending.Delete(in.target.incarnation); err != nil {
				return next, err
			}
		}
	}

	return next, nil
}

func nativeCatalogSwapEffectsValid(inputs []nativeCatalogSwapInput, nextIncarnation uint64, effects []memtable.COWMutation) bool {
	type checkState struct {
		replMetaDeleted bool
		replIDDeleted   bool
		targetMetaSet   bool
		targetIDSet     bool
		backupMetaSet   bool
		backupIDSet     bool
	}
	states := make([]checkState, len(inputs))
	for i := range inputs {
		if !inputs[i].hasBackup {
			states[i].backupMetaSet = true
			states[i].backupIDSet = true
		}
	}
	counterOK := false
	for _, effect := range effects {
		if effect.Remove || effect.Flags&node.FlagPointer != 0 {
			return false
		}
		deleted := effect.Flags&node.FlagTombstone != 0
		if string(effect.Key) == nativeCatalogNextIncarnationKey {
			value, err := nativeCatalogIdentityValue(effect.Value, true)
			if deleted || err != nil || value != nextIncarnation {
				return false
			}
			counterOK = true
		}
		for i := range inputs {
			in := &inputs[i]
			if nativeCatalogNameKey(effect.Key, systemCollectionMetaPrefix, in.spec.Replacement) {
				states[i].replMetaDeleted = deleted
			}
			if nativeCatalogNameKey(effect.Key, nativeCatalogIncarnationPrefix, in.spec.Replacement) {
				states[i].replIDDeleted = deleted
			}
			if nativeCatalogNameKey(effect.Key, systemCollectionMetaPrefix, in.spec.Target) {
				states[i].targetMetaSet = !deleted && len(effect.Value) != 0
			}
			if nativeCatalogNameKey(effect.Key, nativeCatalogIncarnationPrefix, in.spec.Target) {
				value, err := nativeCatalogIdentityValue(effect.Value, false)
				states[i].targetIDSet = !deleted && err == nil && value == in.replacement.incarnation
			}
			if in.hasBackup {
				if nativeCatalogNameKey(effect.Key, systemCollectionMetaPrefix, in.spec.Backup) {
					states[i].backupMetaSet = !deleted && len(effect.Value) != 0
				}
				if nativeCatalogNameKey(effect.Key, nativeCatalogIncarnationPrefix, in.spec.Backup) {
					value, err := nativeCatalogIdentityValue(effect.Value, false)
					states[i].backupIDSet = !deleted && err == nil && value == in.target.incarnation
				}
			}
		}
	}
	if !counterOK {
		return false
	}
	for i := range states {
		st := states[i]
		if !st.replMetaDeleted || !st.replIDDeleted || !st.targetMetaSet || !st.targetIDSet || !st.backupMetaSet || !st.backupIDSet {
			return false
		}
	}
	return true
}

func detachSwapBackgroundCompactionWithSchemaFence(db *backenddb.DB, sortedNames []string) []*BackgroundColumnCompactionController {
	seenCoords := make(map[*collectionSchemaCoordinator]struct{}, len(sortedNames))
	locked := make([]*collectionSchemaCoordinator, 0, len(sortedNames))
	for _, name := range sortedNames {
		coord := collectionSchemaCoordinatorForDBCollection(db, name)
		if coord == nil {
			continue
		}
		if _, dup := seenCoords[coord]; dup {
			continue
		}
		seenCoords[coord] = struct{}{}
		coord.schemaMu.Lock()
		locked = append(locked, coord)
	}
	defer func() {
		for i := len(locked) - 1; i >= 0; i-- {
			locked[i].schemaMu.Unlock()
		}
	}()
	for _, coord := range locked {
		coord.namespaceEpoch.Add(1)
	}
	var workers []*BackgroundColumnCompactionController
	for _, name := range sortedNames {
		if w := detachBackgroundColumnCompactionForCollection(db, name); w != nil {
			workers = append(workers, w)
		}
	}
	return workers
}

func replayCatalogSwapCollectionsCommandWAL(db *backenddb.DB, env commitlog.CommandEnvelope) (replayErr error) {
	p, err := commitlog.DecodeCatalogSwapCollectionsPayload(env.Payload)
	if err != nil {
		return err
	}
	manager := newCommandWALReplayCollectionManager(db)
	defer func() { replayErr = errors.Join(replayErr, manager.Close()) }()
	intent, err := db.NewCommandWALReplayIntent(env)
	if err != nil {
		return err
	}
	specs := make([]CollectionSwapSpec, len(p.Swaps))
	for i, s := range p.Swaps {
		specs[i] = CollectionSwapSpec{
			Target:                    s.Target,
			Replacement:               s.Replacement,
			Backup:                    s.Backup,
			FenceBackupPrivateStaging: s.FenceBackupPrivateStaging,
			allocateBackupIncarnation: s.AllocateBackupIncarnation,
			requireBackupRLS:          s.RequireBackupRLS,
			requireTargetRLS:          s.RequireTargetRLS,
			overrideTargetRLS:         s.OverrideTargetRLS,
			targetRequiresRLS:         s.TargetRequiresRLS,
		}
	}
	if len(p.TxnBatches) == 0 {
		_, err = manager.swapCollectionsWithCommandWALIntent(specs, intent)
		return err
	}
	needsNative, err := replayCatalogSwapCollectionsNeedsNativePath(db, p.TxnBatches)
	if err != nil {
		return err
	}
	if needsNative {
		return replayCatalogSwapCollectionsNativeBatches(db, env, intent, manager, specs, p.TxnBatches)
	}
	tx, err := manager.BeginTransaction(TransactionOptions{})
	if err != nil {
		return err
	}
	tx.commandWALReplay = true
	defer func() { _ = tx.Abort() }()
	for _, b := range p.TxnBatches {
		for _, put := range b.Puts {
			if err := tx.putForReplay(b.Collection, put.ID, put.Document); err != nil {
				return err
			}
		}
		for _, delID := range b.Deletes {
			if _, err := tx.Delete(b.Collection, delID); err != nil {
				return err
			}
		}
	}
	_, err = tx.commitWithCollectionSwapsAndCommandWALIntent(context.Background(), specs, intent)
	return err
}

func replayCatalogSwapCollectionsNeedsNativePath(db *backenddb.DB, batches []commitlog.CollectionTxnBatch) (bool, error) {
	snap := db.AcquireSnapshot()
	if snap == nil {
		return false, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	token, ok := snap.StateToken()
	if !ok {
		return false, backenddb.ErrClosed
	}
	for _, b := range batches {
		encoded, err := snap.GetAtRoot(token.SystemRootPageID, []byte(systemCollectionMetaKey(b.Collection)))
		if errors.Is(err, tree.ErrKeyNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		meta, err := decodeCollectionMeta(encoded)
		if err != nil {
			return false, err
		}
		if normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 ||
			columnStoreWriteEnabled(meta) || meta.Options.ColumnSidecars != nil ||
			len(meta.TextIndexes) > 0 {
			return true, nil
		}
	}
	return false, nil
}

// replayCatalogSwapCollectionsNativeBatches replays an atomic catalog swap +
// co-committed collection batch frame using the native startup replay pipeline
// so template-v1, typed-storage, and text-indexed collections accepted by the
// native commit path recover without hitting legacy transaction restrictions.
func replayCatalogSwapCollectionsNativeBatches(
	db *backenddb.DB,
	env commitlog.CommandEnvelope,
	intent *backenddb.CommandWALIntent,
	manager *CollectionManager,
	specs []CollectionSwapSpec,
	batches []commitlog.CollectionTxnBatch,
) (resultErr error) {
	if err := db.ValidateCommandWALReplayOperationV1(intent); err != nil {
		return err
	}
	snapshot := db.AcquireSnapshot()
	if snapshot == nil {
		return backenddb.ErrClosed
	}
	defer func() { resultErr = joinErrors(resultErr, snapshot.Close()) }()
	token, ok := snapshot.StateToken()
	if !ok {
		return backenddb.ErrClosed
	}

	swapEntryMap, swapLoaded, _, swapNoop, err := loadAndBuildLegacySwapEntries(manager, snapshot, specs, nil, nil, nil, nil, true)
	if err != nil {
		return err
	}
	if swapNoop {
		return manager.withCommandWALPublishCoordinatorForIntent(intent, func() error {
			return db.PublishStagedCommandWALNoop(intent, false)
		})
	}
	swapEntryMap, err = finalizeLegacySwapBackupIncarnationsWithSnapshot(snapshot, swapEntryMap, swapLoaded, nil)
	if err != nil {
		return err
	}

	read := func(key string) ([]byte, error) { return snapshot.GetAtRoot(token.SystemRootPageID, []byte(key)) }
	rootFor := func(qualified string) (uint64, error) {
		if _, err := read(systemCollectionRootOverlayKey(qualified)); err == nil {
			return 0, backenddb.ErrNativeSemanticUnsupported
		} else if !errors.Is(err, tree.ErrKeyNotFound) {
			return 0, err
		}
		encoded, err := read(systemCollectionRootKey(qualified))
		if errors.Is(err, tree.ErrKeyNotFound) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		return decodeRootID(encoded)
	}

	type prepared struct {
		name   string
		root   uint64
		policy backenddb.OrderedRootStoragePolicy
		delta  *batch.Batch
	}
	var ordered []prepared
	defer func() {
		for i := range ordered {
			if ordered[i].delta != nil {
				ordered[i].delta.Close()
				ordered[i].delta = nil
			}
		}
		ordered = nil
	}()

	type collectionRows struct {
		name            string
		incarnation     uint64
		meta            CollectionMeta
		root            uint64
		rows            nativeJSONRows
		planner         insertBatchPlanner
		runtimes        []indexRuntime
		typed           []*nativeTypedDelta
		templateRecords []templateV1Record
	}
	var cols []*collectionRows
	noAdmission := func(uint64) error { return nil }

	for batchIdx, b := range batches {
		name := b.Collection
		if err := ValidateCollectionName(name); err != nil {
			return err
		}
		var target *collectionRows
		for _, existing := range cols {
			if existing.name == name {
				target = existing
				break
			}
		}
		if target == nil {
			encoded, err := read(systemCollectionMetaKey(name))
			if err != nil {
				return err
			}
			meta, err := decodeCollectionMeta(encoded)
			if err != nil {
				return err
			}
			meta, err = nativeJSONMeta(meta)
			if err != nil {
				return err
			}
			if meta.Name != name {
				return backenddb.ErrNativeSemanticUnsupported
			}
			var inc uint64
			if identity, err := read(nativeCatalogIncarnationPrefix + name); err == nil {
				inc, err = nativeCatalogIdentityValue(identity, false)
				if err != nil {
					return err
				}
			} else if !errors.Is(err, tree.ErrKeyNotFound) {
				return err
			}
			root, err := rootFor(collectionPrimaryRootName(name))
			if err != nil {
				return err
			}
			planner, err := nativeJSONInsertPlanner(meta)
			if err != nil {
				return err
			}
			runtimes, err := planner.indexRuntimes()
			if err != nil {
				return err
			}
			if normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
				templateRoot, err := rootFor(collectionTemplateRootName(name))
				if err != nil {
					return err
				}
				planner.options.templateResolver = &templateV1SnapshotResolver{snap: snapshot, rootID: templateRoot}
				planner.options.allowTemplateV1Stored = true
			}
			target = &collectionRows{
				name:        name,
				incarnation: inc,
				meta:        meta,
				root:        root,
				planner:     planner,
				runtimes:    runtimes,
			}
			cols = append(cols, target)
		}

		original := func(id []byte) ([]byte, error) {
			if target.root == 0 {
				return nil, tree.ErrKeyNotFound
			}
			return snapshot.GetAtRoot(target.root, id)
		}

		if nativeTypedMeta(target.meta) {
			var rows []columnDeclaredRow
			var residual [][]byte
			if len(b.Puts) > 0 {
				declared := make([]columnWriteDocument, len(b.Puts))
				for i, doc := range b.Puts {
					declared[i] = columnWriteDocument{ID: doc.ID, Document: doc.Document}
				}
				rows, residual, err = nativeTypedDocumentRows(target.meta, declared)
				if err != nil {
					return err
				}
			}
			op := ColumnPublishOperationInsert
			if len(b.Deletes) > 0 {
				op = ColumnPublishOperationUpdate
			} else {
				for _, row := range rows {
					if _, origErr := original(row.ID); origErr == nil {
						op = ColumnPublishOperationUpdate
						break
					} else if !errors.Is(origErr, tree.ErrKeyNotFound) {
						return origErr
					}
				}
			}
			sort.Sort(nativeTypedRowsOrder{rows: rows, retained: residual})
			for i := 1; i < len(rows); i++ {
				if bytes.Equal(rows[i-1].ID, rows[i].ID) {
					return ErrDuplicateDocumentID
				}
			}
			if len(rows) == 0 && len(b.Deletes) == 0 {
				continue
			}
			if err := nativeTypedValidateResidual(target.meta, rows, residual); err != nil {
				return err
			}
			if err := nativeTypedValidateIndexRows(target.meta, rows, noAdmission); err != nil {
				return err
			}
			amount, err := nativeTypedMutationBuildCapacity(target.meta, rows, residual, b.Deletes)
			if err != nil {
				return err
			}
			target.typed = append(target.typed, &nativeTypedDelta{
				rows:          rows,
				retained:      residual,
				deleted:       b.Deletes,
				operation:     op,
				appliedLSN:    env.LSN,
				memberOrdinal: uint32(batchIdx),
				buildCapacity: amount,
			})
			continue
		}

		var templateDocuments [][]byte
		if normalizedDocumentFormat(target.planner.options.documentFormat) == DocumentFormatTemplateV1 && len(b.Puts) > 0 {
			inputs := make([][]byte, len(b.Puts))
			for i := range b.Puts {
				inputs[i] = b.Puts[i].Document
			}
			preparedDocs, records, _, resolver, err := prepareInsertDocuments(inputs, target.planner.options)
			if err != nil {
				return err
			}
			templateDocuments = preparedDocs
			target.planner.options.templateResolver = resolver
			target.templateRecords = append(target.templateRecords, records...)
		}
		for docIdx, doc := range b.Puts {
			var normalized [][]byte
			if templateDocuments != nil {
				normalized = templateDocuments[docIdx : docIdx+1]
			} else {
				normalized, _, _, _, err = prepareInsertDocuments([][]byte{doc.Document}, target.planner.options)
				if err != nil {
					return err
				}
			}
			if _, err = orderedIndexStateForDocumentWithArena(normalized[0], target.runtimes, target.planner.options, nil); err != nil {
				return err
			}
			row, err := target.rows.touch(doc.ID, original, noAdmission)
			if err != nil {
				return err
			}
			row.current = bytes.Clone(normalized[0])
		}
		for _, id := range b.Deletes {
			row, err := target.rows.touch(id, original, noAdmission)
			if err != nil {
				return err
			}
			row.current = nil
		}
	}

	for _, target := range cols {
		typed := nativeTypedMeta(target.meta)
		if typed && len(target.meta.Indexes) == 0 {
			continue
		}
		var (
			plan     *directBufferedInsertPlan
			changed  []preparedBatchUpdate
			runtimes []indexRuntime
		)
		if typed {
			var head *nativeTypedDelta
			var mutations []memtable.COWMutation
			for _, delta := range target.typed {
				delta.previous = head
				head = delta
				for _, row := range delta.rows {
					mutations = append(mutations, memtable.COWMutation{Key: row.ID})
				}
				for _, id := range delta.deleted {
					mutations = append(mutations, memtable.COWMutation{Key: id})
				}
			}
			sort.Slice(mutations, func(i, j int) bool { return bytes.Compare(mutations[i].Key, mutations[j].Key) < 0 })
			n := 0
			for _, mutation := range mutations {
				if n != 0 && bytes.Equal(mutations[n-1].Key, mutation.Key) {
					continue
				}
				mutations[n] = mutation
				n++
			}
			clear(mutations[n:])
			mutations = mutations[:n]
			stateRoot, e := rootFor(collectionIndexStateRootName(target.name))
			if e != nil {
				return e
			}
			readOld := func(id []byte) ([]byte, error) {
				if stateRoot == 0 {
					return nil, nil
				}
				raw, e := snapshot.GetAtRoot(stateRoot, id)
				if errors.Is(e, tree.ErrKeyNotFound) {
					return nil, nil
				}
				return raw, e
			}
			plan, changed, runtimes, err = nativeTypedIndexFinalPlan(target.meta, mutations, head, readOld, noAdmission)
		} else {
			plan, changed, runtimes, err = nativeJSONFinalRowsResolved(target.name, target.meta, &target.rows, noAdmission, nil, updateBatchModeAny, target.planner.options.templateResolver)
		}
		if err != nil {
			return err
		}
		if !typed {
			if err = nativeTemplatePlanEntries(plan, target.name, target.templateRecords, target.planner.options, noAdmission); err != nil {
				return err
			}
		}
		replacements := batchUniqueReplacementOwners(runtimes, changed)
		for runtimeIdx, runtime := range runtimes {
			if !runtime.def.unique {
				continue
			}
			root, err := rootFor(collectionSecondaryRootName(target.name, runtime.def.name))
			if err != nil {
				return err
			}
			if root == 0 {
				continue
			}
			for _, item := range changed {
				if !preparedBatchUpdateIndexChanged(item, runtimeIdx) {
					continue
				}
				for _, encoded := range item.newState.valuesAt(runtimeIdx) {
					_, prefix, err := appendIndexValuePrefixSlice(make([]byte, 0, 2+len(encoded)), encoded)
					if err != nil {
						return err
					}
					it, err := snapshot.IteratorAtRoot(root, prefix, prefixEnd(prefix))
					if err != nil {
						return err
					}
					err = func() (iterErr error) {
						defer func() { iterErr = joinErrors(iterErr, it.Close()) }()
						for ; it.Valid(); it.Next() {
							if it.IsDeleted() {
								continue
							}
							owner, err := indexKeyDocumentID(runtime.def.valueType, it.UnsafeKey())
							if err != nil {
								return err
							}
							if batchUpdateUniqueOwnerConflicts(runtime.def.name, encoded, owner, item.documentID, replacements) {
								return fmt.Errorf("%w %q", ErrUniqueIndexConflict, runtime.def.name)
							}
						}
						return it.Error()
					}()
					if err != nil {
						return err
					}
				}
			}
		}
		primary := make([]memtable.COWMutation, len(plan.primaryEntries))
		additional, _, err := extractNativeInsertEffects(target.name, target.incarnation, plan, primary, noAdmission, target.meta)
		if err != nil {
			return err
		}
		if len(target.meta.TextIndexes) != 0 {
			catalog := &collectionCatalog{meta: target.meta, roots: make(map[string]uint64)}
			for _, rName := range collectionRootNames(target.meta) {
				root, e := rootFor(rName)
				if e != nil {
					return e
				}
				catalog.roots[rName] = root
			}
			text, e := nativeTextMutationDomains(snapshot, catalog, target.rows.rows, target.planner.options.templateResolver, noAdmission)
			if e != nil {
				return e
			}
			additional = append(additional, text...)
		}
		for i := 0; i <= len(additional); i++ {
			if typed && i == 0 {
				continue
			}
			qualified, entries := collectionPrimaryRootName(target.name), primary
			policy := nativeInsertRootPolicy(plan, qualified)
			if i > 0 {
				input := additional[i-1]
				qualified = target.name + "/" + input.name
				policy, entries = input.policy, input.entries
			}
			root, err := rootFor(qualified)
			if err != nil {
				return err
			}
			delta := batch.New(nil, int(^uint(0)>>1))
			ordered = append(ordered, prepared{name: qualified, root: root, policy: policy, delta: delta})
			for _, row := range entries {
				if row.Flags&node.FlagTombstone != 0 {
					err = delta.Delete(row.Key)
				} else {
					err = delta.Set(row.Key, row.Value)
				}
				if err != nil {
					return err
				}
			}
		}
	}

	physical := db.NewPhysicalBatch().(*backenddb.Batch)
	defer func() { resultErr = joinErrors(resultErr, physical.Close()) }()
	capture, err := db.AcquireStableResourceCaptureLease()
	if err != nil {
		return err
	}
	defer capture.Release()
	group, err := db.BeginRootPublicationBuildGroupBorrowingLease(snapshot, capture)
	if err != nil {
		return err
	}
	defer func() { resultErr = joinErrors(resultErr, group.Close()) }()
	system := batch.New(nil, int(^uint(0)>>1))
	defer system.Close()

	// Apply catalog swap system entries first, then overlay co-committed batch
	// root/meta updates in the same atomic system delta.
	swapKeys := make([]string, 0, len(swapEntryMap))
	for k := range swapEntryMap {
		swapKeys = append(swapKeys, k)
	}
	sort.Strings(swapKeys)
	for _, k := range swapKeys {
		entry := swapEntryMap[k]
		if entry.flags&node.FlagTombstone != 0 {
			if err = system.Delete(entry.key); err != nil {
				return err
			}
		} else {
			if err = system.Set(entry.key, entry.value); err != nil {
				return err
			}
		}
	}

	for _, input := range ordered {
		root, err := group.BuildNativeOrderedRoot(backenddb.OrderedRootDeltaBatchPublishInput{
			BaseRoot:      input.root,
			StoragePolicy: input.policy,
			Delta:         input.delta,
		})
		if err != nil {
			return err
		}
		var value [8]byte
		binary.BigEndian.PutUint64(value[:], root)
		if err = system.Set([]byte(systemCollectionRootKey(input.name)), value[:]); err != nil {
			return err
		}
	}

	var typedResources *rootpublication.StableResourceSetBuilder
	var typedClosure *rootpublication.StableResourceSet
	var typedRequirements rootpublication.StableLogicalObligationRequirements
	defer func() {
		if typedResources != nil {
			resultErr = joinErrors(resultErr, typedResources.AbandonWithError())
		}
		if typedClosure != nil {
			resultErr = joinErrors(resultErr, typedClosure.ReleaseWithError())
		}
	}()
	for _, target := range cols {
		if len(target.typed) == 0 {
			continue
		}
		manifest, err := rootFor(collectionColumnManifestRootName(target.name))
		if err != nil {
			return err
		}
		work, err := prepareNativeTypedReplayMaterialization(nativeTypedMaterializeInput{
			meta:             target.meta,
			baseManifestRoot: manifest,
			deltas:           target.typed,
			snapshot:         snapshot,
			capture:          capture,
			group:            group,
		})
		if work != nil {
			defer func() { done, e := work.release(); done.Complete(); resultErr = joinErrors(resultErr, e) }()
		}
		if err != nil {
			return err
		}
		if err = work.materialize(); err != nil {
			return err
		}
		if typedResources == nil {
			typedResources = rootpublication.NewStableResourceSetBuilder()
		}
		requirements, err := rootpublication.MergeStableLogicalObligationRequirements(typedRequirements, work.requirements)
		if err != nil {
			return err
		}
		if err = typedResources.Merge(work.resources); err != nil {
			return err
		}
		work.resources = nil
		typedRequirements = requirements
		for _, root := range work.roots {
			var value [8]byte
			binary.BigEndian.PutUint64(value[:], root.root)
			if err = system.Set([]byte(systemCollectionRootKey(target.name+"/"+root.name)), value[:]); err != nil {
				return err
			}
		}
		encoded, err := encodeCollectionMeta(work.meta)
		if err != nil {
			return err
		}
		if err = system.Set([]byte(systemCollectionMetaKey(target.name)), encoded); err != nil {
			return err
		}
	}
	if typedResources != nil {
		typedClosure, err = typedResources.Freeze()
		if err != nil {
			return err
		}
		typedResources = nil
		if err = group.SetNativeDurableResources(typedClosure, typedRequirements); err != nil {
			return err
		}
		typedClosure = nil
	}
	if err = group.BuildNativeSystemDelta(system); err != nil {
		return err
	}
	if err = physical.AttachCatalogSwapReplayGroup(intent, group); err != nil {
		return err
	}
	return physical.WriteSync()
}
