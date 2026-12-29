package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/cowbtree"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

// CollectionSwapSpec describes one atomic collection swap within
// SwapCollections or SwapCollectionsIfTxFresh: the existing Target collection
// is moved to Backup (or dropped when Backup is empty) and Replacement is
// installed under Target inside the same storage-level catalog publication.
type CollectionSwapSpec struct {
	Target               string
	Replacement          string
	Backup               string
	RequireSnapshotFresh bool
}

// CollectionSwapInstalledState captures the exact post-swap identity and
// committed state installed at both Target and Backup so
// RollbackSwappedCollections can conditionally reverse a published swap batch
// only if neither Target nor Backup has been mutated or rebound since the swap.
type CollectionSwapInstalledState struct {
	Target                       string
	Backup                       string
	native                       bool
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
}

// BackupIncarnation returns the persisted catalog incarnation of the backup
// collection created by this swap (or 0 if no backup was created).
func (s CollectionSwapInstalledState) BackupIncarnation() uint64 {
	if s.native {
		return s.nativeBackupIncarnation
	}
	return s.legacyBackupIncarnation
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
	entries := make([]commitlog.CatalogSwapCollectionEntry, len(swaps))
	for i, spec := range swaps {
		entries[i] = commitlog.CatalogSwapCollectionEntry{
			Target:      spec.Target,
			Replacement: spec.Replacement,
			Backup:      spec.Backup,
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
		exp, _, err := tx.captureFreshnessExpectationForManager(m, spec.Target, !spec.RequireSnapshotFresh)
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
		if st.Backup == "" {
			return SwapCollectionsResult{}, fmt.Errorf("%w: rollback state for %q has no backup name", ErrTxnConflict, st.Target)
		}
		_, err := m.OpenCollection(st.Backup)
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
			Target:      st.Target,
			Replacement: st.Backup,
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
				legacyCatalogHash:      st.legacyCatalogHash,
				legacyCatalogHashValid: st.legacyCatalogHashValid,
			}
			backupExpectations[i] = txnCollectionFreshnessExpectation{
				active:                 true,
				name:                   st.Backup,
				skipLegacyDomainCheck:  true,
				legacyIncarnation:      st.legacyBackupIncarnation,
				legacyPrimaryRoot:      st.legacyBackupPrimaryRoot,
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

func (m *CollectionManager) emitSwapCollectionChangeEvents(swaps []CollectionSwapSpec) {
	for _, spec := range swaps {
		if spec.Backup != "" {
			m.emitRenameCollectionChangeEvent(spec.Target, spec.Backup, false)
			m.emitRenameCollectionChangeEvent(spec.Replacement, spec.Target, false)
		} else {
			m.emitRenameCollectionChangeEvent(spec.Replacement, spec.Target, true)
		}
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
			if preTarget == nil && i < len(expectations) && expectations[i].active {
				return SwapCollectionsResult{}, ErrTxnConflict
			}
			if preRepl == nil && i < len(replExpectations) && replExpectations[i].active {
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

	snap = m.db.AcquireSnapshot()
	if snap == nil {
		return SwapCollectionsResult{}, fmt.Errorf("collections: database is closed")
	}
	entryMap, loaded, installedStates, isNoop, err := loadAndBuildLegacySwapEntries(m, snap, swaps, expectations, replExpectations, readExpectations, replay != nil)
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

	entries := make([]systemTargetEntry, 0, len(entryMap))
	for _, entry := range entryMap {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].key, entries[j].key) < 0
	})

	var intent *backenddb.CommandWALIntent
	if m.db.CommandWALEnabled() || replay != nil {
		intent = replay
		if intent == nil {
			payload, encErr := commitlog.EncodeCatalogSwapCollectionsPayload(swapSpecsToCommandWALEntries(swaps))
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
		publishErr error
		outcome    SwapCollectionsResult
	)
	func() {
		var csCaptured bool
		if replay == nil {
			var csExclusive bool
			csCaptured, csExclusive = m.enterChangeStreamCommit()
			defer m.exitChangeStreamCommit(csExclusive)
		}
		if intent != nil {
			publishErr = m.withCommandWALPublishCoordinatorForIntent(intent, func() error {
				_, _, err := m.db.PublishStagedOrderedRootDeltaGroupWithPreflightCommandWALContextAndSystemDeltaBuilder(nil, nil, intent, func(_ backenddb.CommandWALPublishContext, _ []uint64) (iterator.UnsafeIterator, error) {
					return &systemTargetIterator{entries: entries}, nil
				})
				return err
			})
		} else {
			_, _, publishErr = m.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
				return &systemTargetIterator{entries: entries}, nil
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
		outcome.Installed = installedStates
		if replay == nil && (publishErr == nil || outcome.Published) && csCaptured {
			m.emitSwapCollectionChangeEvents(swaps)
		}
	}()

	if publishErr != nil && !outcome.Published && !outcome.Ambiguous {
		return outcome, publishErr
	}

	// Publication succeeded or became visible/ambiguous. Invalidate counts,
	// retire cached domains, bump namespace epochs, and detach workers under
	// schemaMu so subsequent opens/reconciliations observe the new catalog.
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
			if targetCat == nil && i < len(expectations) && expectations[i].active {
				return nil, nil, nil, false, ErrTxnConflict
			}
			if replCat == nil && i < len(replExpectations) && replExpectations[i].active {
				return nil, nil, nil, false, ErrTxnConflict
			}
			return nil, nil, nil, false, ErrCollectionNotFound
		}
		if i < len(expectations) && expectations[i].active {
			if err := expectations[i].checkLegacyCatalog(m, spec.Target, snap, targetCat); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if i < len(replExpectations) && replExpectations[i].active {
			if err := replExpectations[i].checkLegacyCatalog(m, spec.Replacement, snap, replCat); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if err := validateRenameCollectionMeta(spec.Target, targetCat.meta); err != nil {
			return nil, nil, nil, false, err
		}
		if err := validateRenameCollectionMeta(spec.Replacement, replCat.meta); err != nil {
			return nil, nil, nil, false, err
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
	coord.nativeCreateMu.Lock()
	defer coord.nativeCreateMu.Unlock()
	m.mu.Lock()
	defer m.mu.Unlock()

	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return false, nil, SwapCollectionsResult{}, err
	}
	defer func() { resultErr = errors.Join(resultErr, capture.Close()) }()
	basis := capture.State()
	base, ok := basis.(*nativeEngineVersion)
	if basis != nil && !ok {
		return false, nil, SwapCollectionsResult{}, backenddb.ErrNativeSemanticUnsupported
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
			return false, nil, SwapCollectionsResult{}, err
		}
	}

	inputs, effects, installedStates, needRetry, err := prepareNativeSwapInputsAndEffects(base, swaps, expectations, replExpectations, readExpectations)
	if err != nil {
		return needRetry, nil, SwapCollectionsResult{}, err
	}

	next, err := prepareNativeCatalogSwap(base, inputs, effects)
	if err != nil {
		if next != nil {
			err = errors.Join(err, finishPrivateNative(next.Release()))
		}
		return false, nil, SwapCollectionsResult{}, err
	}

	native := &backenddb.NativePreparedPublication{
		State:         next,
		Basis:         basis,
		StartSequence: capture.LogicalSequence(),
	}
	payload, err := commitlog.EncodeCatalogSwapCollectionsPayload(swapSpecsToCommandWALEntries(swaps))
	if err != nil {
		return false, nil, SwapCollectionsResult{}, errors.Join(err, cancelPrivateNativePublication(native))
	}
	intent, err := m.db.NewTrustedCommandWALIntent(
		commitlog.CommandKindCatalogSwapCollections,
		commitlog.CommandScopeCatalog,
		commitlog.PayloadFormatCatalogSwapCollectionsV1,
		payload,
	)
	if err != nil {
		return false, nil, SwapCollectionsResult{}, errors.Join(err, cancelPrivateNativePublication(native))
	}

	var result backenddb.NativePublicationResult
	func() {
		var csCaptured, csExclusive bool
		if owner != nil {
			csCaptured, csExclusive = owner.enterChangeStreamCommit()
			defer owner.exitChangeStreamCommit(csExclusive)
		}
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
		outcome.Installed = installedStates
		// Emit catalog change events only after confirmed logical installation;
		// release changeStreamCommitMu before applyNativeSwapPostPublish takes schemaMu.
		if owner != nil && (err == nil || outcome.Published || backenddb.CommitPublicationAccepted(err)) && csCaptured {
			owner.emitSwapCollectionChangeEvents(swaps)
		}
	}()

	allNames := swapCollectionAllNames(swaps)
	if err == nil || outcome.Published || outcome.Ambiguous {
		detachedWorkers = m.applyNativeSwapPostPublish(inputs, allNames)
	}

	if err != nil {
		if outcome.Published || outcome.Ambiguous {
			return false, detachedWorkers, outcome, err
		}
		if !result.Assigned && !result.LogicalInstalled && !result.Uncertain && errors.Is(err, backenddb.ErrRootPublicationBasisMismatch) {
			return true, nil, SwapCollectionsResult{}, err
		}
		return false, nil, SwapCollectionsResult{}, err
	}
	return false, detachedWorkers, outcome, nil
}

func (m *NativeJSONManager) applyNativeSwapPostPublish(inputs []nativeCatalogSwapInput, allNames []string) []*BackgroundColumnCompactionController {
	for _, name := range allNames {
		if c := collectionSchemaCoordinatorForDBCollection(m.db, name); c != nil {
			c.liveDocCount.invalidate()
		}
		m.openCache.Delete(name)
	}
	detachedWorkers := detachSwapBackgroundCompactionWithSchemaFence(m.db, allNames)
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
	return detachedWorkers
}

func prepareNativeSwapInputsAndEffects(
	base *nativeEngineVersion,
	swaps []CollectionSwapSpec,
	expectations []txnCollectionFreshnessExpectation,
	replExpectations []txnCollectionFreshnessExpectation,
	readExpectations []txnCollectionFreshnessExpectation,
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
	}

	inputs := make([]nativeCatalogSwapInput, len(swaps))
	for i, spec := range swaps {
		target, targetFound := base.names.Get(spec.Target)
		if !targetFound || target == nil {
			if i < len(expectations) && expectations[i].active {
				return nil, nil, nil, false, ErrTxnConflict
			}
			return nil, nil, nil, false, ErrCollectionNotFound
		}
		if i < len(expectations) && expectations[i].active {
			if err := expectations[i].checkNativeCollection(target); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if err := validateRenameCollectionMeta(spec.Target, *target.schema.meta); err != nil {
			return nil, nil, nil, false, err
		}

		repl, replFound := base.names.Get(spec.Replacement)
		if !replFound || repl == nil {
			if i < len(replExpectations) && replExpectations[i].active {
				return nil, nil, nil, false, ErrTxnConflict
			}
			return nil, nil, nil, false, ErrCollectionNotFound
		}
		if i < len(replExpectations) && replExpectations[i].active {
			if err := replExpectations[i].checkNativeCollection(repl); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if err := validateRenameCollectionMeta(spec.Replacement, *repl.schema.meta); err != nil {
			return nil, nil, nil, false, err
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
			Target:      s.Target,
			Replacement: s.Replacement,
			Backup:      s.Backup,
		}
	}
	if len(p.TxnBatches) == 0 {
		_, err = manager.swapCollectionsWithCommandWALIntent(specs, intent)
		return err
	}
	tx, err := manager.BeginTransaction(TransactionOptions{})
	if err != nil {
		return err
	}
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
