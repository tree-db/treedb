package db

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

type compactStorageAuditKey struct {
	RefIncarnation             valueLogRefIncarnation
	CommitSeq                  uint64
	RootPageID                 uint64
	SystemRootPageID           uint64
	LeafGenerationStateVersion uint64
	ValueLogSetIdentity        *valuelog.Set
	ProtectedRootSetHash       [32]byte
	ProtectedPathSetHash       [32]byte
}

type compactStorageAuditCounters = CompactStorageAuditStats

// The original session retains only non-count audit evidence. Admitted count
// backing moves into the tracker at revalidation, never into a second cache.
type compactStorageAuditCachedRaw struct {
	valueLogReferencedSegments       map[uint32]struct{}
	valueLogReferencedSegmentsByRoot map[uint64]map[uint32]struct{}
	rootUsesAllOuterLeafRefs         map[uint64]bool
	valueLogLiveBytesBySegment       map[uint32]int64
	valueLogLiveCopyBytesBySegment   map[uint32]int64
	leafGenerationLive               leafGenerationLiveScanStats
	counters                         compactStorageAuditCounters
}
type compactStorageAuditRaw struct {
	countRecords valueLogRefCounts
	vlogSeed     *valueLogSegmentLedgerSeed
	compactStorageAuditCachedRaw
}

var errCompactStorageAuditProtectedBasisDrift = errors.New("compact storage protected basis drift")

type compactStorageProtectedBasis struct {
	paths               []string
	rootIDs             []uint64
	systemRootIDs       []uint64
	rootHash            [32]byte
	pathHash            [32]byte
	leafPageLogVersion  uint64
	rootProviderVersion uint64
}

func (b compactStorageProtectedBasis) equal(other compactStorageProtectedBasis) bool {
	return b.rootHash == other.rootHash && b.pathHash == other.pathHash
}

type compactStorageAuditInput struct {
	db                          *DB
	snap                        *Snapshot
	manifest                    *leafGenerationManifest
	protectedPaths              []string
	protectedRootIDs            []uint64
	protectedSystemRootIDs      []uint64
	extraProtectedResolved      bool
	extraProtectedRootIDs       []uint64
	extraProtectedSystemRootIDs []uint64
	protectedBasis              compactStorageProtectedBasis
	protectedBasisDrifted       bool
	key                         compactStorageAuditKey
}

func (in *compactStorageAuditInput) resolveExtraProtectedRoots() {
	if in == nil || in.extraProtectedResolved {
		return
	}
	in.extraProtectedRootIDs, in.extraProtectedSystemRootIDs = filterExtraProtectedRootsForSnapshot(in.snap, in.protectedRootIDs, in.protectedSystemRootIDs)
	in.extraProtectedResolved = true
}

func (in *compactStorageAuditInput) close() {
	if in == nil || in.snap == nil {
		return
	}
	_ = in.snap.Close()
	in.snap = nil
}

type compactStorageAuditSession struct {
	valid                   bool
	key                     compactStorageAuditKey
	raw                     compactStorageAuditCachedRaw
	selectionActiveIDs      map[uint32]struct{}
	selectionFileSizes      map[uint32]int64
	selectionActiveIDsValid bool
}

func (s *compactStorageAuditSession) close() {}

var compactStorageSharedAuditScanHook struct {
	mu sync.Mutex
	fn func(compactStorageAuditCounters)
}

func registerCompactStorageSharedAuditScanHook(hook func(compactStorageAuditCounters)) func() {
	compactStorageSharedAuditScanHook.mu.Lock()
	prev := compactStorageSharedAuditScanHook.fn
	compactStorageSharedAuditScanHook.fn = hook
	compactStorageSharedAuditScanHook.mu.Unlock()
	return func() {
		compactStorageSharedAuditScanHook.mu.Lock()
		compactStorageSharedAuditScanHook.fn = prev
		compactStorageSharedAuditScanHook.mu.Unlock()
	}
}

func runCompactStorageSharedAuditScanHook(counters compactStorageAuditCounters) {
	compactStorageSharedAuditScanHook.mu.Lock()
	hook := compactStorageSharedAuditScanHook.fn
	compactStorageSharedAuditScanHook.mu.Unlock()
	if hook != nil {
		hook(counters)
	}
}

func (db *DB) acquireCompactStorageAuditInput(opts CompactStorageOptions) (*compactStorageAuditInput, error) {
	return db.acquireCompactStorageAuditInputAttempt(opts, 0)
}

func (db *DB) acquireCompactStorageAuditInputAttempt(opts CompactStorageOptions, attempt int) (*compactStorageAuditInput, error) {
	return db.acquireCompactStorageAuditInputAttemptWithPolicy(opts, attempt, false)
}

func (db *DB) acquireCompactStorageAuditInputAttemptWithPolicy(opts CompactStorageOptions, attempt int, allowDriftedFallback bool) (*compactStorageAuditInput, error) {
	if db == nil {
		return nil, fmt.Errorf("missing db")
	}
	if err := db.prepareCompactStorageAuditTopology(); err != nil {
		return nil, err
	}
	protectedBefore := db.captureCompactStorageProtectedBasis(opts)
	db.runCompactStorageAuditProtectedBasisHook("acquire-after-first-protected-basis", attempt)

	drifted := false
	db.writeMu.RLock()
	if db.leafPageLogVersion != protectedBefore.leafPageLogVersion {
		if !allowDriftedFallback {
			db.writeMu.RUnlock()
			return nil, errCompactStorageAuditProtectedBasisDrift
		}
		drifted = true
	}
	db.mu.RLock()
	manifest := db.leafGenerationManifest.clone()
	db.mu.RUnlock()
	snap := db.AcquireSnapshot()
	db.writeMu.RUnlock()
	db.runCompactStorageAuditProtectedBasisHook("acquire-after-state", attempt)
	if snap == nil || snap.state == nil || snap.idx == nil {
		if snap != nil {
			_ = snap.Close()
		}
		return nil, ErrClosed
	}
	protectedAfter := db.captureCompactStorageProtectedBasis(opts)
	if !protectedBefore.equal(protectedAfter) {
		if !allowDriftedFallback {
			_ = snap.Close()
			return nil, errCompactStorageAuditProtectedBasisDrift
		}
		drifted = true
	}
	protectedPaths := protectedAfter.paths
	protectedRootIDs := protectedAfter.rootIDs
	protectedSystemRootIDs := protectedAfter.systemRootIDs
	if drifted {
		mergedPaths := make([]string, 0, len(protectedBefore.paths)+len(protectedAfter.paths))
		mergedPaths = append(mergedPaths, protectedBefore.paths...)
		mergedPaths = append(mergedPaths, protectedAfter.paths...)
		protectedPaths = canonicalCompactStorageProtectedPaths(mergedPaths)
		if db.idx.Load() == snap.idx {
			// Only retain protected roots that were present BOTH before and
			// after AcquireSnapshot in the same index generation. A root present
			// only in protectedAfter may reference a newly registered outer-leaf
			// file absent from snap's leaf-generation map; a root present only
			// in protectedBefore may have been retired before snap.
			protectedRootIDs = intersectSortedUint64s(protectedBefore.rootIDs, protectedAfter.rootIDs)
			protectedSystemRootIDs = intersectSortedUint64s(protectedBefore.systemRootIDs, protectedAfter.systemRootIDs)
		} else {
			// Avoid walking root page IDs captured from a newer index
			// generation against snap's pinned pager.
			protectedRootIDs = nil
			protectedSystemRootIDs = nil
		}
	}
	state := snap.state
	incarnation, captureErr := captureValueLogRefIncarnation(snap.idx)
	if captureErr != nil {
		return nil, errors.Join(captureErr, snap.Close())
	}
	return &compactStorageAuditInput{
		db:                     db,
		snap:                   snap,
		manifest:               manifest,
		protectedPaths:         protectedPaths,
		protectedRootIDs:       protectedRootIDs,
		protectedSystemRootIDs: protectedSystemRootIDs,
		protectedBasis:         protectedAfter,
		protectedBasisDrifted:  drifted,
		key: compactStorageAuditKey{
			RefIncarnation:             incarnation,
			CommitSeq:                  state.CommitSeq,
			RootPageID:                 state.RootPageID,
			SystemRootPageID:           state.SystemRootPageID,
			LeafGenerationStateVersion: state.LeafGenerationStateVersion,
			ValueLogSetIdentity:        state.ValueLogSet,
			ProtectedRootSetHash:       protectedAfter.rootHash,
			ProtectedPathSetHash:       protectedAfter.pathHash,
		},
	}, nil
}

func intersectSortedUint64s(a, b []uint64) []uint64 {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	var out []uint64
	for i, j := 0, 0; i < len(a) && j < len(b); {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

func (db *DB) captureCompactStorageProtectedBasis(opts CompactStorageOptions) compactStorageProtectedBasis {
	paths := canonicalCompactStorageProtectedPaths(compactStorageFencedValueLogProtectedPaths(opts))
	rootIDs, systemRootIDs := compactStorageOptionProtectedRootIDPair(opts)

	db.writeMu.RLock()
	leafPageLog := db.leafPageLog
	leafPageLogVersion := db.leafPageLogVersion
	db.writeMu.RUnlock()
	providerRootIDs, providerSystemRootIDs, providerVersion := protectedLeafGenerationRootIDPairSnapshot(leafPageLog)
	rootIDs = appendCompactStorageProtectedRootIDs(rootIDs, providerRootIDs)
	systemRootIDs = appendCompactStorageProtectedRootIDs(systemRootIDs, providerSystemRootIDs)
	rootIDs = canonicalCompactStorageRootIDs(rootIDs)
	systemRootIDs = canonicalCompactStorageRootIDs(systemRootIDs)

	return compactStorageProtectedBasis{
		paths:               paths,
		rootIDs:             rootIDs,
		systemRootIDs:       systemRootIDs,
		rootHash:            hashCompactStorageProtectedRoots(rootIDs, systemRootIDs, leafPageLogVersion, providerVersion),
		pathHash:            hashCompactStorageProtectedPaths(paths),
		leafPageLogVersion:  leafPageLogVersion,
		rootProviderVersion: providerVersion,
	}
}

func protectedLeafGenerationRootIDPairSnapshot(log LeafPageLog) ([]uint64, []uint64, uint64) {
	if log == nil {
		return nil, nil, 0
	}
	if provider, ok := log.(leafPageLogProtectedRootPairSnapshotProvider); ok {
		return provider.ProtectedLeafGenerationRootIDPairSnapshot()
	}
	if provider, ok := log.(leafPageLogProtectedRootPairProvider); ok {
		rootIDs, systemRootIDs := provider.ProtectedLeafGenerationRootIDPair()
		return rootIDs, systemRootIDs, 0
	}
	var rootIDs []uint64
	if provider, ok := log.(leafPageLogProtectedRootProvider); ok {
		rootIDs = provider.ProtectedLeafGenerationRootIDs()
	}
	var systemRootIDs []uint64
	if provider, ok := log.(leafPageLogProtectedSystemRootProvider); ok {
		systemRootIDs = provider.ProtectedLeafGenerationSystemRootIDs()
	}
	return rootIDs, systemRootIDs, 0
}

func (db *DB) runCompactStorageAuditProtectedBasisHook(stage string, attempt int) {
	if db != nil && db.compactStorageAuditProtectedBasisHook != nil {
		db.compactStorageAuditProtectedBasisHook(stage, attempt)
	}
}

func (db *DB) prepareCompactStorageAuditTopology() (retErr error) {
	if db == nil {
		return nil
	}
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if err := db.checkWriteAdmissionLocked(); err != nil {
		return err
	}
	if db.valueLogManager == nil {
		return nil
	}
	refreshed := false
	if db.indexOuterLeavesInValueLog {
		if err := db.valueLogManager.Refresh(); err != nil {
			return err
		}
		refreshed = true
		db.durablePublishMu.Lock()
		commitSeq := uint64(1)
		if state := db.state.Load(); state != nil && state.CommitSeq != 0 {
			commitSeq = state.CommitSeq
		}
		_, err := db.reconcileLeafGenerationManifestWithDirLocked(commitSeq)
		db.durablePublishMu.Unlock()
		if err != nil {
			return err
		}
	}
	managerSet := db.valueLogManager.CurrentSetNoRefresh()
	if managerSet == nil {
		return nil
	}
	if len(managerSet.Files) == 0 && !refreshed {
		_ = db.valueLogManager.Release(managerSet)
		if err := db.valueLogManager.Refresh(); err != nil {
			return err
		}
		managerSet = db.valueLogManager.CurrentSetNoRefresh()
		if managerSet == nil {
			return nil
		}
	}
	db.rootReuseMu.RLock()
	db.mu.RLock()
	state := db.state.Load()
	db.acquireStateValueLogSetLocked(state)
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	defer func() { retErr = errors.Join(retErr, db.releaseStateValueLogSet(state)) }()
	db.valueLogStateCaptured("audit-topology", state)
	currentSet := (*valuelog.Set)(nil)
	if state != nil {
		currentSet = state.ValueLogSet
	}
	same := compactStorageValueLogSetsMatch(currentSet, managerSet)
	if same {
		return db.valueLogManager.Release(managerSet)
	}
	if compactStorageValueLogSetAddsOnlyZeroByteFiles(currentSet, managerSet) {
		return db.valueLogManager.Release(managerSet)
	}
	return db.publishCompactStorageValueLogSet(managerSet)
}

func compactStorageValueLogSetAddsOnlyZeroByteFiles(current, candidate *valuelog.Set) bool {
	if candidate == nil {
		return false
	}
	if current != nil {
		for id, file := range current.Files {
			if candidate.Files[id] != file {
				return false
			}
		}
	}
	added := false
	for id, file := range candidate.Files {
		if current != nil && current.Files[id] == file {
			continue
		}
		if file == nil || file.File == nil {
			return false
		}
		info, err := file.File.Stat()
		if err != nil || info.Size() != 0 {
			return false
		}
		added = true
	}
	return added
}

// publishCompactStorageValueLogSet consumes a retained manager set and
// publishes that exact topology. In particular, an empty set that has already
// been refreshed must not enter publishValueLogSetNoRefresh's discovery
// fallback and resurrect topology that the manager has retired.
func (db *DB) publishCompactStorageValueLogSet(valueLogSet *valuelog.Set) error {
	if db == nil || db.valueLogManager == nil || valueLogSet == nil {
		return nil
	}
	db.rootReuseMu.Lock()
	defer db.rootReuseMu.Unlock()
	db.mu.Lock()
	oldState := db.state.Load()
	if oldState == nil || compactStorageValueLogSetsMatch(oldState.ValueLogSet, valueLogSet) {
		db.mu.Unlock()
		return db.valueLogManager.Release(valueLogSet)
	}
	newState := &DBState{
		primaryRoot:                oldState.primaryRoot,
		CommitSeq:                  oldState.CommitSeq,
		RootPageID:                 oldState.RootPageID,
		SystemRootPageID:           oldState.SystemRootPageID,
		AppliedCommandLSN:          oldState.AppliedCommandLSN,
		MaxEntryRevision:           oldState.MaxEntryRevision,
		ValueLogSet:                valueLogSet,
		LeafGenerations:            oldState.LeafGenerations,
		LeafGenerationStateVersion: oldState.LeafGenerationStateVersion,
	}
	db.state.Store(newState)
	db.publishSnapshotView(db.idx.Load(), newState, db.valueLogManager, nil)
	db.mu.Unlock()
	if oldState.ValueLogSet != nil {
		return db.valueLogManager.Release(oldState.ValueLogSet)
	}
	return nil
}

func compactStorageValueLogSetsMatch(a, b *valuelog.Set) bool {
	if a == nil || b == nil {
		return a == b || (a == nil && len(b.Files) == 0) || (b == nil && len(a.Files) == 0)
	}
	if len(a.Files) != len(b.Files) {
		return false
	}
	for id, file := range a.Files {
		if b.Files[id] != file {
			return false
		}
	}
	return true
}

func canonicalCompactStorageProtectedPaths(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, path := range paths {
		if path == "" {
			continue
		}
		if _, ok := seen[path]; ok {
			continue
		}
		seen[path] = struct{}{}
		out = append(out, path)
	}
	sort.Strings(out)
	return out
}

func canonicalCompactStorageRootIDs(rootIDs []uint64) []uint64 {
	if len(rootIDs) == 0 {
		return nil
	}
	seen := make(map[uint64]struct{}, len(rootIDs))
	out := make([]uint64, 0, len(rootIDs))
	for _, rootID := range rootIDs {
		if rootID == 0 {
			continue
		}
		if _, ok := seen[rootID]; ok {
			continue
		}
		seen[rootID] = struct{}{}
		out = append(out, rootID)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func hashCompactStorageProtectedRoots(rootIDs, systemRootIDs []uint64, leafPageLogVersion, providerVersion uint64) [32]byte {
	h := sha256.New()
	var buf [8]byte
	for _, version := range []uint64{leafPageLogVersion, providerVersion} {
		binary.LittleEndian.PutUint64(buf[:], version)
		_, _ = h.Write(buf[:])
	}
	for _, roots := range [][]uint64{rootIDs, systemRootIDs} {
		binary.LittleEndian.PutUint64(buf[:], uint64(len(roots)))
		_, _ = h.Write(buf[:])
		for _, rootID := range roots {
			binary.LittleEndian.PutUint64(buf[:], rootID)
			_, _ = h.Write(buf[:])
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func hashCompactStorageProtectedPaths(paths []string) [32]byte {
	h := sha256.New()
	var buf [8]byte
	for _, path := range paths {
		binary.LittleEndian.PutUint64(buf[:], uint64(len(path)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write([]byte(path))
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func compactStorageAuditKeyMissReason(previous, current compactStorageAuditKey) string {
	switch {
	case previous.CommitSeq != current.CommitSeq:
		return "commit_seq"
	case previous.RootPageID != current.RootPageID:
		return "root_page_id"
	case previous.SystemRootPageID != current.SystemRootPageID:
		return "system_root_page_id"
	case previous.LeafGenerationStateVersion != current.LeafGenerationStateVersion:
		return "leaf_generation_state_version"
	case previous.ValueLogSetIdentity != current.ValueLogSetIdentity:
		return "value_log_set_identity"
	case previous.ProtectedRootSetHash != current.ProtectedRootSetHash:
		return "protected_root_set"
	case previous.ProtectedPathSetHash != current.ProtectedPathSetHash:
		return "protected_path_set"
	default:
		return "cold"
	}
}

func (db *DB) scanCompactStorageAudit(ctx context.Context, in *compactStorageAuditInput) (compactStorageAuditRaw, error) {
	if in == nil {
		return compactStorageAuditRaw{}, fmt.Errorf("compact storage audit: missing input")
	}
	in.resolveExtraProtectedRoots()
	scanOpts := maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafGenerationTotals,
		ProtectedRootIDs:        in.extraProtectedRootIDs,
		ProtectedSystemRootIDs:  in.extraProtectedSystemRootIDs,
		DisableLeafSubtreeCache: db.indexOuterLeavesInValueLog,
	}
	var vlogSet *valuelog.Set
	if in.snap != nil && in.snap.state != nil {
		vlogSet = in.snap.state.ValueLogSet
	}
	if db.hasOrdinaryValueLogSegments(vlogSet) {
		scanOpts.CountMetadata = db.valueLogIdentityPins.MetadataOwner()
		scanOpts.Collectors |= maintenanceReachabilityValueLogRefCounts |
			maintenanceReachabilityValueLogLiveBytes
		if db.indexOuterLeavesInValueLog && len(in.extraProtectedRootIDs) == 0 && len(in.extraProtectedSystemRootIDs) == 0 {
			scanOpts.CollectGroupedFrameCounts = true
		}
	}
	result, err := db.maintenanceReachabilityScan(ctx, in.snap, scanOpts)
	counters := result.counters
	if result.outerLeafRecords > 0 {
		counters.OuterLeafReads = uint64(result.outerLeafRecords)
	}
	raw := compactStorageAuditRaw{
		countRecords: result.countRecords.take(),
		compactStorageAuditCachedRaw: compactStorageAuditCachedRaw{
			valueLogReferencedSegments:       result.valueLogReferencedSegments,
			valueLogReferencedSegmentsByRoot: result.valueLogReferencedSegmentsByRoot,
			rootUsesAllOuterLeafRefs:         result.rootUsesAllOuterLeafRefs,
			valueLogLiveBytesBySegment:       result.valueLogLiveBytesBySegment,
			valueLogLiveCopyBytesBySegment:   result.valueLogLiveCopyBytesBySegment,
			leafGenerationLive:               result.leafGenerationLive,
			counters:                         counters,
		},
	}
	if err == nil && db.indexOuterLeavesInValueLog && db.hasOrdinaryValueLogSegments(vlogSet) && len(in.extraProtectedRootIDs) == 0 && len(in.extraProtectedSystemRootIDs) == 0 {
		totals := make(map[uint32]valueLogSegmentTotals, len(result.valueLogReferencedSegments))
		var nonOrdinaryRefs map[uint32]uint64
		recordRef := func(fileID uint32, cnt uint64) {
			if fileID == 0 || cnt == 0 {
				return
			}
			if !isOrdinaryValueLogFileID(fileID) {
				if nonOrdinaryRefs == nil {
					nonOrdinaryRefs = make(map[uint32]uint64, 2)
				}
				nonOrdinaryRefs[fileID] = cnt
				return
			}
			totals[fileID] = valueLogSegmentTotals{
				liveRefs:         cnt,
				liveBytes:        result.valueLogLiveBytesBySegment[fileID],
				liveRecords:      result.valueLogLiveRecordsBySegment[fileID],
				maxGroupedOffset: result.valueLogMaxGroupedOffsetBySegment[fileID],
				hasGrouped:       result.valueLogHasGroupedBySegment[fileID],
			}
		}
		if scanOpts.CountMetadata != nil {
			for _, slot := range raw.countRecords.slots {
				recordRef(slot.fileID, slot.count)
			}
		} else {
			for fileID, cnt := range result.valueLogRefCounts {
				recordRef(fileID, cnt)
			}
		}
		raw.vlogSeed = &valueLogSegmentLedgerSeed{
			totals:                 totals,
			liveBytesValid:         true,
			groupedFrames:          result.valueLogGroupedFrames,
			groupedFramesValid:     result.valueLogGroupedFramesComplete,
			nonOrdinaryRefs:        nonOrdinaryRefs,
			nonOrdinaryRefsTracked: true,
		}
	}
	if err == nil {
		runCompactStorageSharedAuditScanHook(raw.counters)
	}
	return raw, err
}

func (db *DB) compactStorageAuditRevalidate(in *compactStorageAuditInput, opts CompactStorageOptions, raw *compactStorageAuditRaw, attempt int) (bool, error) {
	if in != nil && in.protectedBasisDrifted {
		return false, nil
	}
	if db.compactStorageAuditBeforeRevalidate != nil {
		db.compactStorageAuditBeforeRevalidate(attempt)
	}
	protectedBefore := db.captureCompactStorageProtectedBasis(opts)
	db.runCompactStorageAuditProtectedBasisHook("revalidate-after-first-protected-basis", attempt)
	if !protectedBefore.equal(in.protectedBasis) {
		return false, nil
	}

	db.writeMu.RLock()
	stateBefore := db.state.Load()
	stateBeforeValid := db.compactStorageAuditCurrentMatches(stateBefore, in.key) &&
		db.leafPageLogVersion == protectedBefore.leafPageLogVersion
	db.writeMu.RUnlock()
	if !stateBeforeValid {
		return false, nil
	}
	db.runCompactStorageAuditProtectedBasisHook("revalidate-after-state", attempt)
	protectedAfter := db.captureCompactStorageProtectedBasis(opts)
	if !protectedBefore.equal(protectedAfter) || !protectedAfter.equal(in.protectedBasis) {
		return false, nil
	}

	// The protected basis is stable on both sides of an exact backend-state
	// check. Versioned providers make same-ID ABA visible. For legacy callbacks,
	// equal canonical IDs are observationally the same basis: retiring or reusing
	// one of those pages necessarily changes the commit/root state checked here.
	db.writeMu.Lock()
	db.mu.Lock()
	state := db.state.Load()
	valid := db.compactStorageAuditCurrentMatches(state, in.key) &&
		db.leafPageLogVersion == protectedAfter.leafPageLogVersion
	if valid && db.valueLogRefTracker != nil {
		if raw.countRecords.metadata != nil {
			db.valueLogRefTracker.replaceOwned(&raw.countRecords, in.key.CommitSeq, in.key.RefIncarnation, true)
		}
	}
	db.mu.Unlock()
	db.writeMu.Unlock()
	return valid, nil
}

func compactStorageAuditStateMatches(state *DBState, key compactStorageAuditKey) bool {
	return state != nil &&
		state.CommitSeq == key.CommitSeq &&
		state.RootPageID == key.RootPageID &&
		state.SystemRootPageID == key.SystemRootPageID &&
		state.LeafGenerationStateVersion == key.LeafGenerationStateVersion &&
		state.ValueLogSet == key.ValueLogSetIdentity
}

func (db *DB) compactStorageSharedAudit(ctx context.Context, opts CompactStorageOptions, session *compactStorageAuditSession) (*compactStorageAuditInput, compactStorageAuditRaw, CompactStorageAuditStats, error) {
	in, raw, stats, _, err := db.compactStorageSharedAuditWithStalePolicy(ctx, opts, session, false)
	return in, raw, stats, err
}

func (db *DB) lookupCompactStorageAuditFromLedgers(in *compactStorageAuditInput, allowStale bool) (compactStorageAuditCachedRaw, bool) {
	if db == nil || !db.indexOuterLeavesInValueLog || in == nil || in.snap == nil || in.snap.state == nil || (in.protectedBasisDrifted && !allowStale) {
		return compactStorageAuditCachedRaw{}, false
	}
	in.resolveExtraProtectedRoots()
	if len(in.extraProtectedRootIDs) > 0 || len(in.extraProtectedSystemRootIDs) > 0 {
		return compactStorageAuditCachedRaw{}, false
	}
	leafLedger := db.leafGenerationLedger()
	if leafLedger == nil {
		return compactStorageAuditCachedRaw{}, false
	}
	leafBasis, haveLeafBasis := captureLeafGenerationLedgerBasis(in.snap, in.manifest)
	if !haveLeafBasis {
		return compactStorageAuditCachedRaw{}, false
	}
	leafLive, leafOK := leafLedger.lookupPlanTotals(db, leafBasis)
	if !leafOK {
		return compactStorageAuditCachedRaw{}, false
	}
	vlogSet := in.snap.state.ValueLogSet
	if !db.hasOrdinaryValueLogSegments(vlogSet) {
		return compactStorageAuditCachedRaw{
			leafGenerationLive: leafLive,
		}, true
	}
	vlogLedger := db.valueLogSegmentLedger()
	if vlogLedger == nil {
		return compactStorageAuditCachedRaw{}, false
	}
	vlogBasis := valueLogSegmentLedgerBasis{
		commitSeq:        in.snap.state.CommitSeq,
		userRootPageID:   in.snap.state.RootPageID,
		systemRootPageID: in.snap.state.SystemRootPageID,
		incarnation:      in.key.RefIncarnation,
	}
	refs, liveBytes, liveCopyBytes, vlogOK := vlogLedger.lookupPlanTotals(db, vlogBasis, vlogSet)
	if !vlogOK {
		return compactStorageAuditCachedRaw{}, false
	}
	var (
		segmentsByRoot           map[uint64]map[uint32]struct{}
		rootUsesAllOuterLeafRefs map[uint64]bool
	)
	if cacheKey, ok := rewritePlanLiveBytesKeyForState(in.snap.state); ok {
		if cachedSegs, cachedLeaf, ok := db.loadCachedValueLogRewriteRootHints(cacheKey); ok {
			segmentsByRoot = cachedSegs
			rootUsesAllOuterLeafRefs = cachedLeaf
		}
	}
	return compactStorageAuditCachedRaw{
		valueLogReferencedSegments:       refs,
		valueLogReferencedSegmentsByRoot: segmentsByRoot,
		rootUsesAllOuterLeafRefs:         rootUsesAllOuterLeafRefs,
		valueLogLiveBytesBySegment:       liveBytes,
		valueLogLiveCopyBytesBySegment:   liveCopyBytes,
		leafGenerationLive:               leafLive,
	}, true
}

func (db *DB) compactStorageSharedAuditWithStalePolicy(ctx context.Context, opts CompactStorageOptions, session *compactStorageAuditSession, allowStale bool) (*compactStorageAuditInput, compactStorageAuditRaw, CompactStorageAuditStats, bool, error) {
	var aggregate CompactStorageAuditStats
	maxAttempts := 2
	if allowStale {
		maxAttempts = 4
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		allowDriftedFallback := allowStale && attempt+1 == maxAttempts
		var (
			vlogSeedScan *valueLogSeedScanHandle
			leafSeedScan *leafGenerationSeedScanHandle
		)
		if db.indexOuterLeavesInValueLog {
			if vlogLedger := db.valueLogSegmentLedger(); vlogLedger != nil {
				vlogSeedScan = vlogLedger.beginSeedScanTracker()
			}
			if leafLedger := db.leafGenerationLedger(); leafLedger != nil {
				leafSeedScan = leafLedger.beginSeedScanTracker()
			}
		}
		releaseSeedScan := func() {
			if vlogSeedScan != nil {
				vlogSeedScan.release()
				vlogSeedScan = nil
			}
			if leafSeedScan != nil {
				leafSeedScan.release()
				leafSeedScan = nil
			}
		}
		in, err := db.acquireCompactStorageAuditInputAttemptWithPolicy(opts, attempt, allowDriftedFallback)
		if err != nil {
			releaseSeedScan()
			if errors.Is(err, errCompactStorageAuditProtectedBasisDrift) {
				if attempt+1 < maxAttempts {
					aggregate.RevalidationRetries++
					continue
				}
				return nil, compactStorageAuditRaw{}, aggregate, false, ErrCompactStorageAuditStale
			}
			return nil, compactStorageAuditRaw{}, aggregate, false, err
		}
		if vlogSeedScan != nil && in.snap != nil && in.snap.state != nil && in.snap.idx != nil {
			vlogSeedScan.pinBasis(in.snap.idx.id, in.snap.state.CommitSeq)
		}
		var (
			raw       compactStorageAuditRaw
			didScan   bool
			ledgerHit bool
		)
		if !in.protectedBasisDrifted && session != nil && session.valid && session.key == in.key {
			releaseSeedScan()
			raw.compactStorageAuditCachedRaw = session.raw
			aggregate.StructuralReuseHits++
		} else if cached, ok := db.lookupCompactStorageAuditFromLedgers(in, allowStale); ok {
			releaseSeedScan()
			raw.compactStorageAuditCachedRaw = cached
			ledgerHit = true
			aggregate.StructuralReuseHits++
		} else {
			in.resolveExtraProtectedRoots()
			raw, err = db.scanCompactStorageAudit(ctx, in)
			if err != nil {
				releaseSeedScan()
				raw.countRecords.close()
				in.close()
				return nil, compactStorageAuditRaw{}, aggregate, false, err
			}
			didScan = true
			addCompactStorageAuditStats(&aggregate, raw.counters)
			aggregate.StructuralReuseMisses++
			if session != nil && session.valid {
				aggregate.LastStructuralReuseMissReason = compactStorageAuditKeyMissReason(session.key, in.key)
			} else {
				aggregate.LastStructuralReuseMissReason = "cold"
			}
		}
		if len(in.snap.leafGenerationIDs) > 0 {
			in.snap.releaseLeafGenerationPins()
		}
		seedValueLogLedger := func() {
			if !didScan || ledgerHit || !db.indexOuterLeavesInValueLog ||
				len(in.extraProtectedRootIDs) > 0 || len(in.extraProtectedSystemRootIDs) > 0 ||
				in.snap == nil || in.snap.state == nil || raw.vlogSeed == nil {
				return
			}
			vlogLedger := db.valueLogSegmentLedger()
			if vlogLedger == nil {
				return
			}
			if db.lockDurablePublishContextDeferOnPrivateBuild(ctx) {
				seeded := false
				view := db.snapshotViewRO.Load()
				if view != nil && view.state != nil && view.idx != nil {
					seeded = vlogLedger.seedAndCatchUpWithDetails(
						valueLogSegmentLedgerBasis{
							commitSeq:        in.snap.state.CommitSeq,
							userRootPageID:   in.snap.state.RootPageID,
							systemRootPageID: in.snap.state.SystemRootPageID,
							incarnation:      in.key.RefIncarnation,
						},
						*raw.vlogSeed,
						0, nil,
						view.idx,
						view.state.CommitSeq,
						view.state.RootPageID,
						view.state.SystemRootPageID,
					)
				}
				db.durablePublishMu.Unlock()
				if seeded && (ctx == nil || ctx.Err() == nil) && !db.readOnly && !db.publicationPoisoned.Load() {
					db.persistValueLogSegmentLedger()
				}
			}
		}
		seedLeafLedger := func() {
			if !didScan || ledgerHit || !db.indexOuterLeavesInValueLog ||
				len(in.extraProtectedRootIDs) > 0 || len(in.extraProtectedSystemRootIDs) > 0 ||
				in.snap == nil || in.snap.state == nil || in.manifest == nil {
				return
			}
			if leafBasis, ok := captureLeafGenerationLedgerBasis(in.snap, in.manifest); ok {
				db.seedLeafGenerationLedgerAndCatchUp(ctx, in.snap, leafBasis, raw.leafGenerationLive.Generations)
			}
		}
		// Seed both ledgers from the exact snapshot scan + recorded commit
		// deltas BEFORE revalidating the audit basis so any ordinary
		// publication that lands while waiting for the FIFO durable gate is
		// observed by compactStorageAuditRevalidate (preventing a superseded
		// scan from being reported or cached as revalidated).
		seedLeafLedger()
		seedValueLogLedger()
		releaseSeedScan()
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				raw.countRecords.close()
				in.close()
				return nil, compactStorageAuditRaw{}, aggregate, false, err
			}
		}
		valid, err := db.compactStorageAuditRevalidate(in, opts, &raw, attempt)
		if err != nil {
			raw.countRecords.close()
			in.close()
			return nil, compactStorageAuditRaw{}, aggregate, false, err
		}
		if valid {
			raw.countRecords.close()
			if raw.valueLogLiveBytesBySegment != nil && in.snap != nil && in.snap.state != nil {
				if cacheKey, ok := rewritePlanLiveBytesKeyForState(in.snap.state); ok {
					db.storeCachedValueLogLiveAndCopyBytes(cacheKey, raw.valueLogLiveBytesBySegment, raw.valueLogLiveCopyBytesBySegment, raw.valueLogReferencedSegmentsByRoot, raw.rootUsesAllOuterLeafRefs)
				}
			}
			if session != nil {
				session.valid = true
				session.key = in.key
				session.raw = raw.compactStorageAuditCachedRaw
			}
			if db.indexOuterLeavesInValueLog && in.snap != nil && in.snap.state != nil && raw.leafGenerationLive.Generations != nil {
				in.resolveExtraProtectedRoots()
				if cacheKey, cacheable := leafGenerationLiveStatsKeyForState(in.snap.state); cacheable {
					if len(in.extraProtectedRootIDs) > 0 || len(in.extraProtectedSystemRootIDs) > 0 {
						cacheKey.protectedRoots = leafGenerationProtectedRootsHash(in.extraProtectedRootIDs, in.extraProtectedSystemRootIDs)
					}
					db.storeCachedLeafGenerationLiveStats(cacheKey, raw.leafGenerationLive)
				}
			}
			if didScan && !ledgerHit && db.indexOuterLeavesInValueLog && !in.protectedBasisDrifted && len(in.extraProtectedRootIDs) == 0 && len(in.extraProtectedSystemRootIDs) == 0 && in.snap != nil && in.snap.state != nil {
				if raw.leafGenerationLive.Generations != nil {
					if leafBasis, ok := captureLeafGenerationLedgerBasis(in.snap, in.manifest); ok {
						db.seedLeafGenerationLedgerIfCurrentIndex(in.snap, leafBasis, raw.leafGenerationLive.Generations)
					}
				}
			}
			return in, raw, aggregate, true, nil
		}
		if allowStale {
			// The scan already completed against a pinned MVCC snapshot (and did
			// not publish to valueLogRefTracker because valid is false). For
			// advisory debt audits under continuous writes, return this
			// snapshot-consistent result without retrying or caching in session.
			raw.countRecords.close()
			return in, raw, aggregate, false, nil
		}
		raw.countRecords.close()
		in.close()
		if attempt+1 < maxAttempts {
			aggregate.RevalidationRetries++
		}
	}
	return nil, compactStorageAuditRaw{}, aggregate, false, ErrCompactStorageAuditStale
}

func compactStorageRatioPPMUint64(num, denom uint64) uint64 {
	if denom == 0 || num == 0 {
		return 0
	}
	if num >= denom {
		return 1_000_000
	}
	hi, lo := bits.Mul64(num, 1_000_000)
	q, _ := bits.Div64(hi, lo, denom)
	return q
}

// compactStorageIndexVacuumMetadataReport computes an O(1) index-vacuum
// trigger report from in-memory durable-root / allocator freelist metadata
// without walking the B-tree index or touching leaf_vlog. Reclaimable page
// accounting matches IndexVacuumTriggerReportContext / allocator.Counters()
// (strictly FreeCount for COW freelists, excluding still-pinned RetiredCount)
// so planning never triggers an index vacuum that execution would skip.
func (db *DB) compactStorageIndexVacuumMetadataReport(snap *Snapshot) (IndexVacuumTriggerReport, bool) {
	if db == nil || snap == nil || snap.idx == nil || snap.state == nil {
		return IndexVacuumTriggerReport{}, false
	}
	db.durablePublishMu.Lock()
	record := db.durableRoot.record
	db.durablePublishMu.Unlock()

	report := IndexVacuumTriggerReport{
		CommitSeq: snap.state.CommitSeq,
	}
	if snap.idx.pager != nil {
		report.TotalPages = snap.idx.pager.PageCount()
	}
	if record.TotalPages > report.TotalPages {
		report.TotalPages = record.TotalPages
	}
	if replacementChunk := vacuumReplacementChunkSize(db.chunkSize, snap.idx); replacementChunk > 0 {
		report.ReplacementChunkPages = uint64(replacementChunk / page.PageSize)
	}

	var freelistReclaimable uint64
	if snap.idx.allocator != nil {
		fs := snap.idx.allocator.Counters()
		report.FreelistHead = fs.Head
		report.FreelistPages = fs.Pages
		report.FreelistFreeIDs = fs.FreeIDs
		report.FreelistRetiredIDs = fs.RetiredIDs
		freelistReclaimable = fs.ReclaimablePages()
		if gen := snap.idx.allocator.COWGenerationV1(); gen != nil {
			if hw := gen.HighWater(); hw > report.TotalPages {
				report.TotalPages = hw
			}
		}
	}
	if report.FreelistHead == 0 && record.Freelist.HeaderPageID != 0 {
		report.FreelistHead = record.Freelist.HeaderPageID
		report.FreelistFreeIDs = record.FreelistFreeCount
		report.FreelistRetiredIDs = record.FreelistRetiredCount
		freelistReclaimable = record.FreelistFreeCount
	} else if record.CommitSeq >= snap.state.CommitSeq && record.Freelist.HeaderPageID != 0 {
		if record.FreelistFreeCount > freelistReclaimable {
			freelistReclaimable = record.FreelistFreeCount
			report.FreelistFreeIDs = record.FreelistFreeCount
		}
		if record.FreelistRetiredCount > report.FreelistRetiredIDs {
			report.FreelistRetiredIDs = record.FreelistRetiredCount
		}
	}
	report.FreelistReclaimablePages = freelistReclaimable
	if (report.FreelistHead != 0 || freelistReclaimable > 0) && report.TotalPages > 0 {
		report.FreelistReclaimableRatioPPM = compactStorageRatioPPMUint64(freelistReclaimable, report.TotalPages)
		report.FreelistReclaimableValid = true
	}
	return report, true
}

const (
	// compactStorageAutoMetadataFastPathMinTotalBytes and
	// compactStorageAutoMetadataFastPathMinIndexReclaimBytes gate automatic
	// AllowStaleAuditSnapshot O(1) short-circuiting so small databases still run
	// the fast (<2ms) full reachability audit and report exact leaf_vlog /
	// value_vlog debt to byte-threshold callers (e.g. treedb-repo-mcp
	// CompactIfNeeded), while large bloated databases skip multi-GiB scans.
	// Explicit opts.MetadataOnly plans remain unconditional at any DB size.
	compactStorageAutoMetadataFastPathMinTotalBytes        uint64 = 64 << 20
	compactStorageAutoMetadataFastPathMinIndexReclaimBytes uint64 = 32 << 20
)

var compactStorageAutoMetadataFastPathThresholdFn atomic.Pointer[func() (minTotalBytes, minIndexReclaimBytes uint64)]

func compactStorageAutoMetadataFastPathThresholds() (uint64, uint64) {
	if fn := compactStorageAutoMetadataFastPathThresholdFn.Load(); fn != nil && *fn != nil {
		return (*fn)()
	}
	return compactStorageAutoMetadataFastPathMinTotalBytes, compactStorageAutoMetadataFastPathMinIndexReclaimBytes
}

func compactStorageIndexReclaimBytes(pages uint64) uint64 {
	const pageBytes = uint64(page.PageSize)
	if pages > ^uint64(0)/pageBytes {
		return ^uint64(0)
	}
	return pages * pageBytes
}

func compactStorageUsageTotalBytes(usage []CompactStorageUsage) uint64 {
	var total uint64
	for _, u := range usage {
		if u.Name == "total" {
			if u.Bytes > 0 {
				return uint64(u.Bytes)
			}
			return 0
		}
		if u.Bytes > 0 {
			total += uint64(u.Bytes)
		}
	}
	return total
}

// tryCompactStorageMetadataFastPlan evaluates metadata-first compaction debt
// for DryRun plans without walking index.db or reading/decrypting outer leaf
// pages in leaf_vlog (O(1) in database page and payload size; caller supplies
// O(segment_files) stat-based Before usage). It executes when opts.MetadataOnly
// is requested, or automatically when opts.AllowStaleAuditSnapshot is enabled
// and O(1) index metadata already proves actionable index vacuum debt on a
// large database (>= 64 MiB total or >= 32 MiB index reclaimable).
func (db *DB) tryCompactStorageMetadataFastPlan(ctx context.Context, opts CompactStorageOptions, before []CompactStorageUsage, owner *transactionowner.Owner) (CompactStorageStats, bool, error) {
	var stats CompactStorageStats
	if db == nil || !opts.DryRun || (!opts.MetadataOnly && !opts.AllowStaleAuditSnapshot) {
		return stats, false, nil
	}
	if err := ctx.Err(); err != nil {
		return stats, false, err
	}

	snap := db.AcquireSnapshot()
	if snap == nil || snap.state == nil || snap.idx == nil {
		if snap != nil {
			_ = snap.Close()
		}
		return stats, false, ErrClosed
	}
	defer func() { _ = snap.Close() }()

	report, reportOK := db.compactStorageIndexVacuumMetadataReport(snap)
	var indexDebt CompactStorageDebt
	if reportOK {
		indexDebt = db.compactStorageIndexVacuumDebtFromReport(opts, report, db.compactStorageExpectedVacuumSlotCopies())
	}
	planPhase := db.compactStorageIndexVacuumPlanPhase(indexDebt, owner)
	indexActionable := reportOK && indexDebt.IndexVacuumRequired && planPhase.Status == CompactStoragePhaseStatusPlanned
	if !opts.MetadataOnly {
		if !indexActionable {
			return stats, false, nil
		}
		minTotal, minReclaim := compactStorageAutoMetadataFastPathThresholds()
		if compactStorageUsageTotalBytes(before) < minTotal && compactStorageIndexReclaimBytes(indexDebt.IndexVacuumFreelistReclaimablePages) < minReclaim {
			return stats, false, nil
		}
	}

	stats.Mode = opts.Mode
	stats.DryRun = true
	stats.Before = before
	stats.After = before
	stats.Audit.MetadataFastPath = true

	debt := indexDebt

	// When AllowStaleAuditSnapshot auto-short-circuits because O(1) index
	// metadata already proved actionable index-vacuum debt, skip per-segment
	// warm-cache enrichment and zero-byte directory re-scans so the short-circuit
	// stays strictly O(1) in both pages and segments. Explicit MetadataOnly
	// plans still enrich from warm in-memory caches without reading disk pages.
	if opts.MetadataOnly {
		// Release snapshot leaf-generation pins before evaluating cached leaf GC
		// so this read-only metadata plan does not self-classify eligible
		// generations as retiring. No outer leaf pages are read on this path.
		if len(snap.leafGenerationIDs) > 0 {
			snap.releaseLeafGenerationPins()
		}

		basis := db.captureCompactStorageProtectedBasis(opts)
		extraProtectedRoots, extraProtectedSystemRoots := filterExtraProtectedRootsForSnapshot(snap, basis.rootIDs, basis.systemRootIDs)
		hasExtraProtectedRoots := len(extraProtectedRoots) > 0 || len(extraProtectedSystemRoots) > 0
		set := snap.state.ValueLogSet

		var (
			vlogRefs          map[uint32]struct{}
			haveVlogRefs      bool
			vlogLiveBytes     map[uint32]int64
			vlogLiveCopyBytes map[uint32]int64
			haveVlogLiveBytes bool
		)
		if set != nil && !hasExtraProtectedRoots {
			if vlogLedger := db.valueLogSegmentLedger(); vlogLedger != nil {
				if vlogBasis, ok := captureValueLogSegmentLedgerBasis(snap); ok {
					if refs, liveBytes, liveCopyBytes, planOK := vlogLedger.lookupPlanTotals(db, vlogBasis, set); planOK {
						vlogRefs = refs
						haveVlogRefs = true
						vlogLiveBytes = liveBytes
						vlogLiveCopyBytes = liveCopyBytes
						haveVlogLiveBytes = true
					} else if refs, refOK := vlogLedger.lookupReferencedSet(db, vlogBasis); refOK {
						vlogRefs = refs
						haveVlogRefs = true
					}
				}
			}
		}
		if !haveVlogRefs && set != nil && !hasExtraProtectedRoots && db.valueLogRefTracker != nil {
			if refs, ok := db.valueLogRefTracker.referencedSetGeneration(snap.state.CommitSeq, snap.idx.id); ok {
				vlogRefs = refs
				haveVlogRefs = true
			}
		}
		if set != nil && haveVlogLiveBytes {
			rewritePlanOpts := compactStorageRewritePlanOptions(opts, basis.paths)
			rewritePlanOpts.compressionTier = compresspolicy.TierColdCompact
			// Never probe value_vlog frames on disk for codec upgrades on the
			// metadata-only path.
			rewritePlanOpts.CodecUpgradeToZSTD = false
			rewritePlanOpts.promotionIntent = nil
			rewritePlanOpts.coalesceCopyBytesByID = vlogLiveCopyBytes
			rewritePlan, _, selectionFileSizes, _, err := db.compactStorageRewritePlanFromAuditWithActive(
				ctx,
				rewritePlanOpts,
				set,
				vlogLiveBytes,
			)
			if err != nil {
				return stats, false, err
			}
			stats.ValueLogRewritePlan = rewritePlan
			debt.ValueLogRewriteSegments = rewritePlan.SegmentsSelected
			debt.ValueLogRewriteBytes = rewritePlan.SelectedBytesStale
			if debt.ValueLogRewriteBytes == 0 {
				debt.ValueLogRewriteBytes = rewritePlan.SelectedBytesTotal
			}
			valueGC, err := db.compactStorageValueLogGCFromAuditWithSizes(ctx, set, vlogRefs, basis.paths, selectionFileSizes)
			if err != nil {
				return stats, false, err
			}
			stats.ValueLogGC = valueGC
			debt.ValueLogGCSegments = valueGC.SegmentsEligible
			debt.ValueLogGCBytes = valueGC.BytesEligible
			fencedValueLogIDs, fencedValueLogBytes := db.compactStorageFencedUnreferencedFromAudit(opts, set, vlogRefs, basis.paths)
			debt.ValueLogGCSegments += len(fencedValueLogIDs)
			debt.ValueLogGCBytes += fencedValueLogBytes
			debt.RemoteImmutableSkippedSegments += valueGC.RemoteImmutableSkippedSegments
			debt.RemoteImmutableSkippedBytes += valueGC.RemoteImmutableSkippedBytes
		} else if set != nil && haveVlogRefs {
			valueGC, err := db.compactStorageValueLogGCFromAudit(ctx, set, vlogRefs, basis.paths)
			if err != nil {
				return stats, false, err
			}
			stats.ValueLogGC = valueGC
			debt.ValueLogGCSegments = valueGC.SegmentsEligible
			debt.ValueLogGCBytes = valueGC.BytesEligible
			fencedValueLogIDs, fencedValueLogBytes := db.compactStorageFencedUnreferencedFromAudit(opts, set, vlogRefs, basis.paths)
			debt.ValueLogGCSegments += len(fencedValueLogIDs)
			debt.ValueLogGCBytes += fencedValueLogBytes
			debt.RemoteImmutableSkippedSegments += valueGC.RemoteImmutableSkippedSegments
			debt.RemoteImmutableSkippedBytes += valueGC.RemoteImmutableSkippedBytes
		}

		if db.indexOuterLeavesInValueLog && snap.state.LeafGenerations != nil && snap.state.LeafGenerations.sourceManifest != nil {
			for _, gen := range snap.state.LeafGenerations.sourceManifest.Generations {
				if gen.State == leafGenerationStateSealed {
					debt.LeafSealedGenerations++
				}
			}
			var (
				liveScan   leafGenerationLiveScanStats
				haveLeafOK bool
			)
			if !hasExtraProtectedRoots {
				if leafLedger := db.leafGenerationLedger(); leafLedger != nil {
					if leafBasis, ok := captureLeafGenerationLedgerBasis(snap, snap.state.LeafGenerations.sourceManifest); ok {
						liveScan, haveLeafOK = leafLedger.lookupPlanTotals(db, leafBasis)
					}
				}
			}
			if !haveLeafOK {
				if cacheKey, cacheable := leafGenerationLiveStatsKeyForState(snap.state); cacheable {
					if hasExtraProtectedRoots {
						cacheKey.protectedRoots = leafGenerationProtectedRootsHash(extraProtectedRoots, extraProtectedSystemRoots)
					}
					liveScan, haveLeafOK = db.loadCachedLeafGenerationLiveStats(cacheKey)
					if !haveLeafOK && (len(basis.rootIDs) > 0 || len(basis.systemRootIDs) > 0) {
						cacheKey.protectedRoots = leafGenerationProtectedRootsHash(basis.rootIDs, basis.systemRootIDs)
						liveScan, haveLeafOK = db.loadCachedLeafGenerationLiveStats(cacheKey)
					}
				}
			}
			if haveLeafOK {
				debt.LeafGenerationStatsKnown = true
				metaInput := &compactStorageAuditInput{
					db:                     db,
					snap:                   snap,
					manifest:               snap.state.LeafGenerations.sourceManifest,
					protectedPaths:         basis.paths,
					protectedRootIDs:       basis.rootIDs,
					protectedSystemRootIDs: basis.systemRootIDs,
					protectedBasis:         basis,
				}
				leafPackOpts := compactStorageLeafPackFromPlanOptions(opts, basis.rootIDs, basis.systemRootIDs)
				leafPlanOpts := leafGenerationPackFromPlanPlanOptions(leafPackOpts)
				// Never probe leaf_vlog frames for codec upgrades on the
				// metadata-only path.
				leafPlanOpts.repackCodecUpgradeToZSTD = false
				leafPlan, err := db.compactStorageLeafGenerationPlanFromAudit(ctx, leafPlanOpts, metaInput, liveScan)
				if err != nil {
					return stats, false, err
				}
				stats.LeafGenerationPlan = leafPlan
				leafPackGenerations, leafPackBytes, err := compactStorageLeafPackDebtFromPlan(leafPlan, leafPackOpts)
				if err != nil {
					return stats, false, err
				}
				debt.LeafPackGenerations = leafPackGenerations
				debt.LeafPackBytes = leafPackBytes

				leafGC, err := db.compactStorageLeafGenerationGCFromAudit(ctx, metaInput, liveScan)
				if err != nil {
					return stats, false, err
				}
				stats.LeafGenerationGC = leafGC
				debt.LeafGCGenerations = leafGC.GenerationsEligible
				debt.LeafGCBytes = leafGC.BytesEligible
				debt.RemoteImmutableSkippedSegments += leafGC.RemoteImmutableSkippedGenerations
				debt.RemoteImmutableSkippedBytes += leafGC.RemoteImmutableSkippedBytes
				compactStorageApplyLeafGenerationIndexDebt(&debt, leafGC)
			}
		}

		if !opts.DisableZeroByteValueLogCleanup {
			currentPaths, currentIDs, err := db.currentValueLogProtectedRefs()
			if err != nil {
				return stats, false, err
			}
			allProtectedPaths := mergeUniqueNonEmptyPaths(basis.paths, currentPaths)
			zeroBytes, err := zeroByteValueLogFilesFromUsage(before, allProtectedPaths, currentIDs)
			if err != nil {
				return stats, false, err
			}
			debt.ZeroByteValueLogFiles = zeroBytes
		}
	}

	planPhase = db.compactStorageIndexVacuumPlanPhase(debt, owner)
	stats.RemainingDebt = debt
	stats.Phases = append(stats.Phases, planPhase)
	// Metadata-only planning intentionally skips full B-tree span/collection
	// walks, value-log rewrite live-byte scans, and leaf-generation codec
	// probes (and may observe cold value-log/leaf caches). Keep completion
	// flags conservatively false rather than treating unmeasured categories as
	// proof that no debt remains.
	stats.FullyCompacted = false
	stats.PolicyFullyCompacted = false
	stats.ByteMinimized = false
	return stats, true, nil
}

func addCompactStorageAuditStats(dst *CompactStorageAuditStats, src CompactStorageAuditStats) {
	if dst == nil {
		return
	}
	dst.SharedScans += src.SharedScans
	dst.StructuralReuseHits += src.StructuralReuseHits
	dst.StructuralReuseMisses += src.StructuralReuseMisses
	dst.RevalidationRetries += src.RevalidationRetries
	dst.RootSets += src.RootSets
	dst.PagesVisited += src.PagesVisited
	dst.MemoHits += src.MemoHits
	dst.PointerProjections += src.PointerProjections
	dst.GroupedRecordDedupeHits += src.GroupedRecordDedupeHits
	dst.PhysicalBytesRead += src.PhysicalBytesRead
	dst.OuterLeafReads += src.OuterLeafReads
	if src.MetadataFastPath {
		dst.MetadataFastPath = true
	}
	if src.LastStructuralReuseMissReason != "" {
		dst.LastStructuralReuseMissReason = src.LastStructuralReuseMissReason
	}
}

func (db *DB) compactStorageRewritePlanFromAudit(ctx context.Context, opts ValueLogRewriteOnlineOptions, set *valuelog.Set, liveByID map[uint32]int64) (ValueLogRewritePlan, error) {
	plan, _, _, _, err := db.compactStorageRewritePlanFromAuditWithActive(ctx, opts, set, liveByID)
	return plan, err
}

func (db *DB) compactStorageRewritePlanFromAuditWithActive(ctx context.Context, opts ValueLogRewriteOnlineOptions, set *valuelog.Set, liveByID map[uint32]int64) (ValueLogRewritePlan, map[uint32]struct{}, map[uint32]int64, bool, error) {
	var plan ValueLogRewritePlan
	if set == nil {
		return plan, nil, nil, false, nil
	}
	files := db.valueOnlyValueLogFiles(set.Files)
	localFiles, remoteSegs, remoteBytes := splitLocalAndRemoteValueLogFiles(files)
	plan.RemoteImmutableSkippedSegments = remoteSegs
	plan.RemoteImmutableSkippedBytes = remoteBytes
	files = localFiles
	if len(files) == 0 {
		return plan, nil, nil, false, nil
	}
	plan.SegmentsTotal = len(files)
	selectionFileSizes := make(map[uint32]int64, len(files))
	for id, f := range files {
		sz := fileSize(f)
		selectionFileSizes[id] = sz
		plan.BytesTotal += sz
	}
	if !rewritePlanNeedsLiveEstimate(opts) {
		liveByID = nil
	}

	sourceIDs := map[uint32]struct{}(nil)
	var (
		selectionStats rewriteSourceSelectionStats
		active         map[uint32]struct{}
		activeValid    bool
	)
	if hasOnlyExplicitRewriteSources(opts) {
		sourceIDs = selectExplicitRewriteSourceIDs(opts.SourceFileIDs, files)
	} else if hasRewriteSourceSelection(opts) {
		active = currentValueLogIDs(&valuelog.Set{Files: files})
		activeValid = true
		if db.valueLogManager != nil {
			opts.reservedRewriteLanes = db.valueLogManager.ReservedRewriteLanes()
			opts.coalesceWritableFileIDs = db.currentWritableFileIDSet()
		}
		opts.coalesceTargetSegmentBytes = db.effectiveValueLogRewriteMaxSegmentBytes(opts)
		opts.coalesceSkipGroups, opts.coalesceSaturated = db.snapshotRewriteCoalesceSkipState()
		var err error
		sourceIDs, selectionStats, err = selectRewriteSourceSegmentsWithStatsForCodecWithSizes(ctx, opts, files, active, liveByID, db.valueLogRewriteTargetCodecIsZSTDForTier(opts.compressionTier), selectionFileSizes)
		if err != nil {
			return plan, nil, nil, false, err
		}
	}
	plan.AgeBlockedSegments = selectionStats.ageBlockedSegments
	plan.AgeBlockedBytesTotal = selectionStats.ageBlockedBytesTotal
	plan.AgeBlockedBytesLive = selectionStats.ageBlockedBytesLive
	plan.AgeBlockedBytesStale = selectionStats.ageBlockedBytesStale
	plan.AgeBlockedMinRemainingAge = selectionStats.ageBlockedMinRemainingAge
	plan.CodecUpgradeSkippedPareto = selectionStats.codecUpgradeSkippedPareto
	plan.CodecUpgradeSkippedIncompressible = selectionStats.codecUpgradeSkippedIncompressible

	if liveByID != nil {
		for id := range files {
			size := selectionFileSizes[id]
			if size <= 0 {
				continue
			}
			live := liveByID[id]
			if live < 0 {
				live = 0
			}
			if live > size {
				live = size
			}
			plan.BytesLive += live
			plan.BytesStale += size - live
		}
	}

	if len(sourceIDs) == 0 {
		return plan, active, selectionFileSizes, activeValid, nil
	}
	plan.skippedCoalesceForUnrelatedStale = selectionStats.skippedCoalesceForUnrelatedStale
	plan.SourceFileIDs = make([]uint32, 0, len(sourceIDs))
	for id := range sourceIDs {
		plan.SourceFileIDs = append(plan.SourceFileIDs, id)
	}
	sort.Slice(plan.SourceFileIDs, func(i, j int) bool { return plan.SourceFileIDs[i] < plan.SourceFileIDs[j] })
	plan.SegmentsSelected = len(plan.SourceFileIDs)
	if liveByID != nil {
		plan.SelectedSegments = make([]ValueLogRewritePlanSegment, 0, len(plan.SourceFileIDs))
	}
	for _, id := range plan.SourceFileIDs {
		f := files[id]
		if f == nil {
			continue
		}
		size := selectionFileSizes[id]
		if size <= 0 {
			continue
		}
		plan.SelectedBytesTotal += size
		_, codecUpgradeEligible := selectionStats.codecUpgradeIDs[id]
		if codecUpgradeEligible {
			plan.CodecUpgradeSegments++
			plan.CodecUpgradeBytes += size
		}
		if liveByID == nil {
			continue
		}
		live := liveByID[id]
		if live < 0 {
			live = 0
		}
		if live > size {
			live = size
		}
		plan.SelectedBytesLive += live
		stale := size - live
		plan.SelectedBytesStale += stale
		staleRatio := float64(0)
		if size > 0 && stale > 0 {
			staleRatio = float64(stale) / float64(size)
		}
		_, coalesceOnly := selectionStats.coalesceOnlyIDs[id]
		_, coalescePeer := selectionStats.coalescePeerIDs[id]
		plan.SelectedSegments = append(plan.SelectedSegments, ValueLogRewritePlanSegment{
			FileID:               id,
			BytesTotal:           size,
			BytesLive:            live,
			BytesStale:           stale,
			StaleRatio:           staleRatio,
			CodecUpgradeEligible: codecUpgradeEligible,
			CoalesceOnly:         coalesceOnly,
			CoalescePeer:         coalescePeer,
		})
	}
	return plan, active, selectionFileSizes, activeValid, nil
}

func (db *DB) compactStorageValueLogGCFromAudit(ctx context.Context, set *valuelog.Set, referenced map[uint32]struct{}, protected []string) (ValueLogGCStats, error) {
	return db.compactStorageValueLogGCFromAuditWithSizes(ctx, set, referenced, protected, nil)
}

func (db *DB) compactStorageValueLogGCFromAuditWithSizes(ctx context.Context, set *valuelog.Set, referenced map[uint32]struct{}, protected []string, knownSizes map[uint32]int64) (ValueLogGCStats, error) {
	var stats ValueLogGCStats
	if set == nil {
		return stats, nil
	}
	files := db.valueOnlyValueLogFiles(set.Files)
	localFiles, remoteSegs, remoteBytes := splitLocalAndRemoteValueLogFiles(files)
	stats.RemoteImmutableSkippedSegments = remoteSegs
	stats.RemoteImmutableSkippedBytes = remoteBytes
	files = localFiles
	valueSet := &valuelog.Set{Files: files}
	keptIDs := currentValueLogIDs(valueSet)
	if recent := recentValueLogIDsForProtectedPaths(valueSet, valueLogKeepRecentSegmentsPerLane, protected); len(recent) > 0 {
		keptIDs = recent
		for id := range currentValueLogIDs(valueSet) {
			lane, _ := valuelog.DecodeFileID(id)
			if lane == 0 {
				keptIDs[id] = struct{}{}
			}
		}
	}
	for id := range db.pendingValueLogAppendFileIDs() {
		keptIDs[id] = struct{}{}
	}
	protectedSet := make(map[string]struct{}, len(protected))
	for _, path := range protected {
		if path != "" {
			protectedSet[path] = struct{}{}
		}
	}
	for id, f := range files {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		var size int64
		if sz, ok := knownSizes[id]; ok {
			size = sz
		} else {
			size = fileSize(f)
		}
		stats.SegmentsTotal++
		stats.BytesTotal += size
		switch {
		case containsValueLogFileID(referenced, id):
			stats.SegmentsReferenced++
			stats.BytesReferenced += size
		case containsValueLogFileID(keptIDs, id):
			stats.SegmentsActive++
			stats.BytesActive += size
		case containsValueLogPath(protectedSet, f):
			stats.SegmentsProtected++
			stats.BytesProtected += size
			stats.SegmentsProtectedOther++
			stats.BytesProtectedOther += size
		default:
			stats.SegmentsEligible++
			stats.BytesEligible += size
			stats.SegmentsPending++
			stats.BytesPending += size
		}
	}
	return stats, nil
}

func containsValueLogFileID(set map[uint32]struct{}, id uint32) bool {
	_, ok := set[id]
	return ok
}

func containsValueLogPath(set map[string]struct{}, f *valuelog.File) bool {
	if f == nil {
		return false
	}
	_, ok := set[f.Path]
	return ok
}

func (db *DB) compactStorageFencedUnreferencedFromAudit(opts CompactStorageOptions, set *valuelog.Set, referenced map[uint32]struct{}, protectedPaths []string) ([]uint32, int64) {
	if !opts.UnsafeValueLogReclaimFencedUnreferenced || set == nil {
		return nil, 0
	}
	if db.compactStorageFencedValueLogRefHook != nil {
		db.compactStorageFencedValueLogRefHook(compactStorageFencedValueLogRefEvent{
			Source:             valueLogRefResolutionSourceValidationScan,
			ReferencedSegments: len(referenced),
		})
	}
	protected := compactStorageProtectedPathSet(protectedPaths)
	protectedFileIDs := compactStorageProtectedFileIDSet(protectedPaths, nil)
	pendingFileIDs := db.pendingValueLogAppendFileIDs()
	files := db.valueOnlyValueLogFiles(set.Files)
	ids := make([]uint32, 0, len(files))
	var bytes int64
	for id, f := range files {
		if _, ok := referenced[id]; ok || f == nil || f.IsRemote() {
			continue
		}
		if _, ok := protected[filepath.Clean(f.Path)]; ok {
			continue
		}
		if _, ok := protectedFileIDs[id]; ok {
			continue
		}
		if _, ok := pendingFileIDs[id]; ok {
			continue
		}
		size := fileSize(f)
		if size <= 0 {
			continue
		}
		ids = append(ids, id)
		bytes += size
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, bytes
}

func (db *DB) compactStorageLeafGenerationPlanFromAudit(ctx context.Context, opts LeafGenerationPlanOptions, in *compactStorageAuditInput, liveScan leafGenerationLiveScanStats) (LeafGenerationPlan, error) {
	var plan LeafGenerationPlan
	if !db.indexOuterLeavesInValueLog {
		plan.Admission = leafGenerationPlanAdmissionDisabled
		return plan, nil
	}
	if in == nil || in.manifest == nil || in.snap == nil || in.snap.state == nil {
		plan.Admission = leafGenerationPlanAdmissionNoCandidates
		return plan, nil
	}
	plan, err := db.leafGenerationPlanFromLiveStats(ctx, opts, in.snap.state, in.manifest, liveScan)
	if err != nil {
		return LeafGenerationPlan{}, err
	}
	if key, ok := leafGenerationPlanStateKey(in.snap.state, opts); ok {
		plan.stateKey = key
		plan.liveStats = cloneLeafGenerationLiveScanStats(liveScan)
	}
	return plan, nil
}

func (db *DB) compactStorageLeafGenerationGCFromAudit(ctx context.Context, in *compactStorageAuditInput, liveScan leafGenerationLiveScanStats) (LeafGenerationGCStats, error) {
	var stats LeafGenerationGCStats
	if !db.indexOuterLeavesInValueLog || in == nil || in.manifest == nil || in.snap == nil || in.snap.state == nil || in.snap.state.LeafGenerations == nil {
		return stats, nil
	}
	currentLeafLogRawFileIDs, err := db.currentLeafPageLogRawFileIDSet()
	if err != nil {
		return stats, err
	}
	filePaths := make(map[uint32]string)
	set := in.snap.state.ValueLogSet
	for _, gen := range in.manifest.Generations {
		for _, fileID := range gen.FileIDs {
			if set != nil {
				if f := set.Files[page.ValueLogFileID(fileID)]; f != nil && f.Path != "" {
					filePaths[fileID] = f.Path
					continue
				}
			}
			filePaths[fileID] = leafGenerationFallbackPath(db.dir, fileID)
		}
	}
	liveGenerations := make(map[uint64]struct{}, len(liveScan.Generations))
	for generationID, totals := range liveScan.Generations {
		if generationID != 0 && (totals.LiveBytes > 0 || totals.LivePages > 0) {
			liveGenerations[generationID] = struct{}{}
		}
	}
	for _, gen := range in.manifest.Generations {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		if db.leafGenerationHasRemoteSegment(set, gen) {
			stats.RemoteImmutableSkippedGenerations++
			stats.RemoteImmutableSkippedBytes += db.leafGenerationRemoteBytes(set, gen)
			continue
		}
		stats.GenerationsTotal++
		switch {
		case gen.State == leafGenerationStateDeleted:
			continue
		case gen.State == leafGenerationStateWritable:
			stats.GenerationsWritable++
			continue
		case leafGenerationRecordIntersectsFileIDSet(gen, currentLeafLogRawFileIDs):
			stats.GenerationsLive++
			continue
		}
		if _, ok := liveGenerations[gen.GenerationID]; ok {
			stats.GenerationsLive++
			continue
		}
		if db.leafGenerationPins.count(gen.GenerationID) > 0 {
			stats.GenerationsRetiring++
			continue
		}
		stats.GenerationsEligible++
		stats.BytesEligible += leafGenerationRecordBytesTotal(gen, filePaths, db.reportError)
	}
	return stats, nil
}

func (db *DB) compactStorageAuditCurrentMatches(state *DBState, key compactStorageAuditKey) bool {
	view := db.snapshotViewRO.Load()
	if view == nil || view.state != state || view.idx == nil || view.idx.id != key.RefIncarnation.indexID || !compactStorageAuditStateMatches(state, key) {
		return false
	}
	incarnation, err := captureValueLogRefIncarnation(view.idx)
	return err == nil && incarnation == key.RefIncarnation
}
