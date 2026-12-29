package db

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"treedb.dev/engine/page"
	"treedb.dev/internal/collectionwal"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/lockfile"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/stableio"
	"treedb.dev/internal/valuelog"
	"treedb.dev/internal/zipper"
)

// TornDurableWALDropWarning explains the inherent ambiguity of dropping a
// terminal torn durable WAL record: from the WAL alone, recovery cannot
// distinguish an unacknowledged in-flight write from a torn or damaged
// acknowledged commit at the tail.
const TornDurableWALDropWarning = "WARNING: dropping a terminal torn durable WAL record may discard an acknowledged commit if the tear occurred after acknowledgement; a backup copy of the removed bytes is preserved."

// ErrNoTerminalTornDurableWALTail is returned by
// InspectTerminalTornDurableWALRecord and DropTerminalTornDurableWALRecord when
// the WAL does not have a terminal torn durable record blocking recovery.
var ErrNoTerminalTornDurableWALTail = errors.New("treedb: no terminal torn durable WAL tail found")

// TornDurableWALDropPlan describes the single terminal torn durable WAL record
// identified by a read-only inspection.
type TornDurableWALDropPlan struct {
	Segment         string
	SegmentPath     string
	LSN             uint64
	DurableFrontier uint64
	AppliedLSN      uint64
	StartOffset     int64
	EndOffset       int64
	PhysicalStart   int64
	PhysicalEnd     int64
	RemovedBytes    int64
	IsFixedWAL      bool
	Warning         string
}

// TornDurableWALDropResult reports the exact terminal torn durable WAL record
// removed by DropTerminalTornDurableWALRecord and the backup file preserving
// the removed raw bytes.
type TornDurableWALDropResult struct {
	Segment         string
	SegmentPath     string
	LSN             uint64
	DurableFrontier uint64
	AppliedLSN      uint64
	StartOffset     int64
	EndOffset       int64
	PhysicalStart   int64
	PhysicalEnd     int64
	RemovedBytes    int64
	IsFixedWAL      bool
	BackupPath      string
	Warning         string
}

// InspectTerminalTornDurableWALRecord inspects the database WAL read-only and
// reports the single terminal torn durable record if and only if it is the sole
// recovery blocker strictly above the durable frontier with no higher LSN in
// any segment. It never mutates storage.
func InspectTerminalTornDurableWALRecord(opts Options) (*TornDurableWALDropPlan, error) {
	if opts.Dir == "" {
		return nil, errors.New("db dir required")
	}
	lockPath := filepath.Join(opts.Dir, "LOCK")
	var lock *lockfile.Lock
	if l, err := lockfile.AcquireShared(lockPath); err == nil {
		lock = l
		defer func() { _ = lock.Close() }()
	} else if !(errors.Is(err, os.ErrNotExist) || errors.Is(err, lockfile.ErrUnsupported)) {
		return nil, err
	}
	plan, err := inspectTerminalTornDurableWALRecordLocked(opts)
	if err != nil {
		return nil, err
	}
	return plan, nil
}

// DropTerminalTornDurableWALRecord is an explicit, never-automatic escape hatch
// for a single terminal torn durable WAL record strictly above DurableFrontier.
//
// It acquires the exclusive database lock, inspects the WAL read-only first,
// refuses without mutating anything if any segment contains a higher LSN, if
// damage is at or below DurableFrontier, if any other recovery blocker exists,
// or if there is no terminal torn durable tail. Before mutating the segment, it
// streams and fsyncs an exact backup copy of the removed raw bytes to
// backupPath, truncates/clears only the terminal torn durable record, and syncs
// both the segment and the WAL directory.
func DropTerminalTornDurableWALRecord(opts Options, backupPath string) (*TornDurableWALDropResult, error) {
	if opts.Dir == "" {
		return nil, errors.New("db dir required")
	}
	if err := validateTornTailBackupPath(opts.Dir, backupPath); err != nil {
		return nil, err
	}
	lock, err := lockfile.Acquire(filepath.Join(opts.Dir, "LOCK"))
	if err != nil {
		return nil, err
	}
	defer func() { _ = lock.Close() }()

	plan, err := inspectTerminalTornDurableWALRecordLocked(opts)
	if err != nil {
		return nil, err
	}

	if err := writeAndSyncTornTailBackupFromRange(plan.SegmentPath, plan.PhysicalStart, plan.PhysicalEnd, backupPath); err != nil {
		return nil, err
	}

	walDir := WALDirPath(opts.Dir)
	if err := truncateAndSyncCommandWALV2(walDir, plan.SegmentPath, plan.StartOffset, commandWALV2TruncatePlan{
		pathMode:      commandWALV2TruncateRetained,
		retainedFloor: plan.StartOffset,
	}); err != nil {
		return nil, err
	}
	if err := syncDeletionNamespaceDirectory(walDir, durabilitycut.ResourceCommandWAL); err != nil {
		return nil, err
	}

	return &TornDurableWALDropResult{
		Segment:         plan.Segment,
		SegmentPath:     plan.SegmentPath,
		LSN:             plan.LSN,
		DurableFrontier: plan.DurableFrontier,
		AppliedLSN:      plan.AppliedLSN,
		StartOffset:     plan.StartOffset,
		EndOffset:       plan.EndOffset,
		PhysicalStart:   plan.PhysicalStart,
		PhysicalEnd:     plan.PhysicalEnd,
		RemovedBytes:    plan.RemovedBytes,
		IsFixedWAL:      plan.IsFixedWAL,
		BackupPath:      backupPath,
		Warning:         TornDurableWALDropWarning,
	}, nil
}

func inspectTerminalTornDurableWALRecordLocked(opts Options) (*TornDurableWALDropPlan, error) {
	appliedLSN, storeID, frameCipher, vm, dictLookup, cleanup, err := openRecoveredReadOnlyState(opts)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	if err := ValidateStoreIDGate(opts.Dir, storeID); err != nil {
		return nil, err
	}
	expectedStoreID, err := effectiveStoreIDForWALValidation(opts.Dir, storeID)
	if err != nil {
		return nil, err
	}
	segments, err := listRecoverySegmentsWithOptions(opts.Dir, true)
	if err != nil {
		return nil, err
	}
	if err := validateCommandWALSegmentsStoreID(segments, expectedStoreID, opts.WALMaxSegmentBytes, frameCipher); err != nil {
		return nil, err
	}
	for _, seg := range segments {
		if seg.valueLog || !isCommandWALLaneSegment(seg) {
			continue
		}
		if err := commitlog.ValidateNoCurrentIdentityWitnessBeyondLogicalEnd(seg.path); err != nil {
			return nil, err
		}
	}
	physicalFrames, coveredTailRepairs, err := readCommandWALV2PhysicalFramesWithRepair(segments, appliedLSN, opts.WALMaxSegmentBytes, frameCipher, false)
	if err != nil {
		return nil, err
	}
	if len(coveredTailRepairs) > 0 {
		return nil, fmt.Errorf("%w: WAL has %d covered non-active tail repair(s) besides terminal torn durable tail", ErrRecoveryRequired, len(coveredTailRepairs))
	}
	var ridMap map[uint64]page.ValuePtr
	needsRIDMap := false
	for i := range physicalFrames {
		if len(physicalFrames[i].RequiredRIDs) != 0 {
			needsRIDMap = true
			break
		}
	}
	if needsRIDMap {
		ridMap, err = scanValueLogSegmentsWithCipher(segments, dictLookup, frameCipher)
		if err != nil {
			return nil, err
		}
	}
	hasRID := func(rid uint64) bool {
		_, ok := ridMap[rid]
		return ok
	}

	_, err = classifyCommandWALV2Frames(physicalFrames, appliedLSN, hasRID)
	if err == nil {
		return nil, ErrNoTerminalTornDurableWALTail
	}
	var tornErr *CommandWALTornDurableTailError
	if !errors.As(err, &tornErr) {
		return nil, err
	}
	if tornErr.LSN <= tornErr.DurableFrontier || tornErr.LSN <= appliedLSN {
		return nil, fmt.Errorf("%w: torn durable record lsn=%d is not strictly above durable_frontier=%d applied=%d", commitlog.ErrCorrupt, tornErr.LSN, tornErr.DurableFrontier, appliedLSN)
	}
	if tornErr.SegmentPath == "" {
		return nil, fmt.Errorf("%w: torn durable record missing segment path", commitlog.ErrCorrupt)
	}

	// Verify no segment contains a higher LSN and isolate the exact single
	// terminal torn durable frame.
	matchIdx := -1
	for i := range physicalFrames {
		f := &physicalFrames[i]
		if f.Envelope.LSN > tornErr.LSN {
			return nil, fmt.Errorf("%w: higher lsn=%d exists after torn durable lsn=%d", commitlog.ErrCorrupt, f.Envelope.LSN, tornErr.LSN)
		}
		if f.Incomplete &&
			f.Envelope.DurabilityClass == commitlog.CommandDurabilityDurable &&
			f.Envelope.LSN == tornErr.LSN &&
			f.Coordinate.SourceSegment == tornErr.SegmentPath &&
			f.Coordinate.StartOffset == tornErr.StartOffset {
			if matchIdx >= 0 {
				return nil, fmt.Errorf("%w: duplicate torn durable frame at lsn=%d", commitlog.ErrCorrupt, tornErr.LSN)
			}
			matchIdx = i
		}
	}
	if matchIdx < 0 {
		return nil, fmt.Errorf("%w: torn durable frame lsn=%d not located in physical scan", commitlog.ErrCorrupt, tornErr.LSN)
	}

	// Confirm dropping ONLY this single terminal torn durable record leaves a
	// completely clean WAL with zero remaining blockers or discard suffix.
	remaining := make([]commandWALV2PhysicalFrame, 0, len(physicalFrames)-1)
	remaining = append(remaining, physicalFrames[:matchIdx]...)
	remaining = append(remaining, physicalFrames[matchIdx+1:]...)
	afterClass, afterErr := classifyCommandWALV2Frames(remaining, appliedLSN, hasRID)
	if afterErr != nil {
		return nil, fmt.Errorf("treedb: WAL has additional recovery blockers besides terminal torn durable tail lsn=%d: %w", tornErr.LSN, afterErr)
	}
	if len(afterClass.DiscardSuffix) != 0 {
		return nil, fmt.Errorf("%w: WAL has additional unapplied suffix (first_lsn=%d) besides terminal torn durable tail lsn=%d", ErrRecoveryRequired, afterClass.Diagnostic.FirstDiscardedLSN, tornErr.LSN)
	}
	if err := validateRetainedMaterializedRIDsReadOnly(afterClass.CompletePrefix, segments, ridMap, vm, dictLookup, frameCipher); err != nil {
		return nil, err
	}

	physStart, physEnd, isFixed, err := commitlog.InspectLogicalTailPhysicalRange(tornErr.SegmentPath, tornErr.StartOffset)
	if err != nil {
		return nil, err
	}
	if !isFixed {
		if err := commitlog.ValidateStreamTerminalTornTail(tornErr.SegmentPath, tornErr.StartOffset, opts.WALMaxSegmentBytes); err != nil {
			return nil, err
		}
	}

	return &TornDurableWALDropPlan{
		Segment:         filepath.Base(tornErr.SegmentPath),
		SegmentPath:     tornErr.SegmentPath,
		LSN:             tornErr.LSN,
		DurableFrontier: tornErr.DurableFrontier,
		AppliedLSN:      appliedLSN,
		StartOffset:     tornErr.StartOffset,
		EndOffset:       tornErr.EndOffset,
		PhysicalStart:   physStart,
		PhysicalEnd:     physEnd,
		RemovedBytes:    physEnd - physStart,
		IsFixedWAL:      isFixed,
		Warning:         TornDurableWALDropWarning,
	}, nil
}

func validateTornTailBackupPath(dbDir, backupPath string) error {
	if backupPath == "" {
		return fmt.Errorf("%w: backupPath required", os.ErrInvalid)
	}
	absDB, err := filepath.Abs(dbDir)
	if err != nil {
		return err
	}
	absBackup, err := filepath.Abs(backupPath)
	if err != nil {
		return err
	}
	if evalDB, err := filepath.EvalSymlinks(absDB); err == nil {
		absDB = evalDB
	}
	if evalBackupDir, err := filepath.EvalSymlinks(filepath.Dir(absBackup)); err == nil {
		absBackup = filepath.Join(evalBackupDir, filepath.Base(absBackup))
	}
	rel, err := filepath.Rel(absDB, absBackup)
	if err == nil && (rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))) {
		return fmt.Errorf("%w: backupPath %q must be outside database directory %q", os.ErrInvalid, backupPath, dbDir)
	}
	return nil
}

func validateRetainedMaterializedRIDsReadOnly(
	frames []commandWALV2PhysicalFrame,
	segments []logSegment,
	ridMap map[uint64]page.ValuePtr,
	vm *valuelog.Manager,
	dictLookup valuelog.DictLookup,
	frameCipher *crypto.FrameCipher,
) error {
	var materializedValues map[uint64][]byte
	ridMapLoaded := ridMap != nil
	for i := range frames {
		env := frames[i].Envelope
		if env.Kind != commitlog.CommandKindRawKVBatch {
			continue
		}
		entries, err := commitlog.DecodeRawKVBatchPayload(env.Payload)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if entry.Op != commitlog.RawKVOpSetMaterializedRID {
				continue
			}
			if !ridMapLoaded {
				ridMap, err = scanValueLogSegmentsWithCipher(segments, dictLookup, frameCipher)
				if err != nil {
					return err
				}
				ridMapLoaded = true
			}
			if ptr, ok := ridMap[entry.RID]; ok {
				if vm == nil {
					return fmt.Errorf("%w: missing value-log manager for materialized rid=%d", commitlog.ErrCorrupt, entry.RID)
				}
				got, err := vm.Read(ptr)
				if err != nil {
					return err
				}
				if !bytes.Equal(got, entry.Value) {
					return errors.Join(
						commitlog.ErrCorrupt,
						fmt.Errorf("%w: rid=%d", ErrCommandWALConflictingValueLogRID, entry.RID),
					)
				}
				continue
			}
			if prev, seen := materializedValues[entry.RID]; seen {
				if !bytes.Equal(prev, entry.Value) {
					return errors.Join(
						commitlog.ErrCorrupt,
						fmt.Errorf("%w: rid=%d", ErrCommandWALConflictingValueLogRID, entry.RID),
					)
				}
				continue
			}
			if materializedValues == nil {
				materializedValues = make(map[uint64][]byte)
			}
			materializedValues[entry.RID] = entry.Value
		}
	}
	return nil
}

func openRecoveredReadOnlyState(opts Options) (uint64, uint64, *crypto.FrameCipher, *valuelog.Manager, valuelog.DictLookup, func(), error) {
	if _, err := validateFreelistTopologyGateV2(opts.Dir); err != nil {
		return 0, 0, nil, nil, nil, nil, err
	}
	if err := applyReadOnlyDefaults(&opts); err != nil {
		return 0, 0, nil, nil, nil, nil, err
	}
	if err := ensureNoLegacyMixedWALValueSegments(opts.Dir); err != nil {
		return 0, 0, nil, nil, nil, nil, err
	}
	if err := collectionwal.RequireCleanForReadOnlyOpen(opts.Dir); err != nil {
		return 0, 0, nil, nil, nil, nil, err
	}
	requiresDependencyDirectory, err := requiredFormatFeatureEnabled(opts.Dir, RequiredFeatureDependencyDirectoryV2)
	if err != nil {
		return 0, 0, nil, nil, nil, nil, err
	}
	var frameCipher *crypto.FrameCipher
	if opts.EncryptionKeyRing != nil {
		var fcErr error
		frameCipher, fcErr = crypto.NewFrameCipher(opts.EncryptionKeyRing)
		if fcErr != nil {
			return 0, 0, nil, nil, nil, nil, fcErr
		}
	}
	valueLogIdentityPins := rootpublication.NewIdentityPinRegistry()
	if handled, err := recoverPrimaryJointSwapWithRegistryV6(opts.Dir, true, valueLogIdentityPins, nil); handled || err != nil {
		valueLogIdentityPins.Close()
		return 0, 0, nil, nil, nil, nil, errors.Join(err, ErrRecoveryRequired)
	}
	idxPath := filepath.Join(opts.Dir, indexFileName)
	if _, err := os.Stat(idxPath); err != nil {
		valueLogIdentityPins.Close()
		return 0, 0, nil, nil, nil, nil, err
	}
	if err := resolveIndexChunkSize(&opts); err != nil {
		valueLogIdentityPins.Close()
		return 0, 0, nil, nil, nil, nil, err
	}
	p, err := pager.OpenReadOnlyWithOptions(idxPath, opts.ChunkSize, pager.OpenOptions{
		MmapPopulate:   opts.PagerMmapPopulate,
		PrefetchOnRead: opts.PagerPrefetchOnRead,
	})
	if err != nil {
		valueLogIdentityPins.Close()
		return 0, 0, nil, nil, nil, nil, err
	}
	p.SetVerifyOnRead(opts.VerifyOnRead)

	layout := resolveStorageLayout(opts.Dir)
	vm, err := valuelog.NewReadOnlyManagerForBoundedRecoveryWithStableResourcePinRegistry(layout.valueVLogDir, valueLogIdentityPins)
	if err != nil {
		valueLogIdentityPins.Close()
		_ = p.Close()
		return 0, 0, nil, nil, nil, nil, wrapReadOnlyValueLogRecoveryError(err)
	}
	if frameCipher != nil {
		vm.SetCipher(frameCipher)
	}
	if err := vm.AddScanDirForBoundedRecovery(layout.leafVLogDir); err != nil {
		_ = vm.Close()
		valueLogIdentityPins.Close()
		_ = p.Close()
		return 0, 0, nil, nil, nil, nil, wrapReadOnlyValueLogRecoveryError(err)
	}
	if err := registerRemoteValueLogSegments(vm, opts.Dir, opts.ValueLog.RemoteSegments); err != nil {
		_ = vm.Close()
		valueLogIdentityPins.Close()
		_ = p.Close()
		return 0, 0, nil, nil, nil, nil, err
	}
	remoteColAssets, remoteColUnregs, err := registerRemoteColumnAssets(opts.Dir, opts.RemoteColumnAssets)
	if err != nil {
		_ = vm.Close()
		valueLogIdentityPins.Close()
		_ = p.Close()
		return 0, 0, nil, nil, nil, nil, err
	}

	alloc := freelist.New(p, 0)
	z := zipper.New(p, alloc)
	gen := &indexGen{id: 1, pager: p, allocator: alloc, zipper: z}
	db := &DB{
		dependencyDirectoryRequiredFeature: requiresDependencyDirectory,
		dir:                                opts.Dir,
		columnAssetRootDir:                 layout.columnAssetDir,
		deferColumnAssetOpenChecksumVerify: opts.DeferColumnAssetOpenChecksumVerify,
		remoteColumnAssets:                 remoteColAssets,
		remoteColumnUnregisters:            remoteColUnregs,
		readOnly:                           true,
		frameCipher:                        frameCipher,
		valueLogManager:                    vm,
		valueLogIdentityPins:               valueLogIdentityPins,
		idxAll:                             map[uint64]*indexGen{gen.id: gen},
		idxNext:                            gen.id + 1,
	}
	cleanup := func() {
		for i := range db.durableRoot.slotResources {
			if db.durableRoot.slotResources[i] != nil {
				db.durableRoot.slotResources[i].Release()
				db.durableRoot.slotResources[i] = nil
			}
		}
		if gen.primary != nil {
			if db.durableRoot.primary != nil {
				_ = db.releaseOriginalPrimaryRuntimeV5(gen.primary, db.durableRoot.primary)
				db.durableRoot.primary = nil
			}
			_ = gen.primary.Close()
		}
		for _, unreg := range remoteColUnregs {
			if unreg != nil {
				_ = unreg()
			}
		}
		_ = vm.Close()
		valueLogIdentityPins.Close()
		_ = p.Close()
	}
	if err := db.attachPrimaryArenaV5(gen, opts); err != nil {
		cleanup()
		return 0, 0, nil, nil, nil, nil, err
	}
	if err := db.recoverIndexGen(gen); err != nil {
		cleanup()
		return 0, 0, nil, nil, nil, nil, err
	}
	dictLookup := opts.ValueLog.DictLookup
	if dictLookup == nil {
		sysRoot := db.meta.SystemRootPageID
		dictLookup = func(dictID uint64) ([]byte, error) {
			return loadSystemDictBytesFromRoot(p, vm, sysRoot, dictID)
		}
	}
	vm.SetDictLookup(dictLookup)
	return db.meta.AppliedCommandLSN, db.storeID, frameCipher, vm, dictLookup, cleanup, nil
}

func writeAndSyncTornTailBackupFromRange(segPath string, physStart, physEnd int64, backupPath string) error {
	if physStart < 0 || physEnd < physStart {
		return fmt.Errorf("%w: invalid backup physical range %d..%d", commitlog.ErrCorrupt, physStart, physEnd)
	}
	src, err := os.Open(segPath)
	if err != nil {
		return fmt.Errorf("treedb: open WAL segment %s for backup: %w", segPath, err)
	}
	defer func() { _ = src.Close() }()

	parentDir := filepath.Dir(backupPath)
	childName := filepath.Base(backupPath)
	parent, err := rootpublication.OpenStableParent(parentDir)
	if err != nil {
		return fmt.Errorf("treedb: open backup directory %s: %w", parentDir, err)
	}
	defer func() { _ = parent.Close() }()

	dst, err := rootpublication.OpenStableChildFile(parent, childName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("treedb: create torn WAL tail backup %s: %w", backupPath, err)
	}

	length := physEnd - physStart
	var writeErr error
	if length > 0 {
		buf := make([]byte, 32<<10)
		copied, err := io.CopyBuffer(dst, io.NewSectionReader(src, physStart, length), buf)
		if err != nil {
			writeErr = err
		} else if copied != length {
			writeErr = fmt.Errorf("short copy (%d/%d)", copied, length)
		}
	}
	if writeErr == nil {
		writeErr = stableio.SyncFile(dst)
	}
	if writeErr == nil {
		_, writeErr = rootpublication.NewStableNamespaceCreationProof(parent, dst, childName)
	}
	closeErr := dst.Close()
	if writeErr != nil {
		_ = rootpublication.RemoveStableChildFile(parent, childName)
		return fmt.Errorf("treedb: write/sync torn WAL tail backup %s: %w", backupPath, writeErr)
	}
	if closeErr != nil {
		_ = rootpublication.RemoveStableChildFile(parent, childName)
		return fmt.Errorf("treedb: close torn WAL tail backup %s: %w", backupPath, closeErr)
	}
	return nil
}
