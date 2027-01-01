package commitlog

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/rootpublication"
)

const (
	fixedWALAheadPrefix         = ".wal-ahead-"
	fixedWALRecyclePrefix       = ".wal-recycle-"
	maxRecycledFixedWALSegments = 2
	fixedWALAheadWaitTimeout    = 3 * time.Second
)

type recycledFixedWALEntry struct {
	name     string
	capacity int64
}

type stagedRecycledFixedWAL struct {
	id        uint64
	name      string
	capacity  int64
	discarded bool
}

type fixedWALRecycleDir struct {
	mu          sync.Mutex
	pruned      bool
	nextStageID uint64
	entries     []recycledFixedWALEntry
	staged      []stagedRecycledFixedWAL
}

var (
	fixedWALRecyclePoolMu   sync.Mutex
	fixedWALRecyclePoolDirs = map[string]*fixedWALRecycleDir{}
)

func isFixedWALRecycleName(name string) bool {
	if !strings.HasPrefix(name, fixedWALRecyclePrefix) || len(name) != len(fixedWALRecyclePrefix)+32 {
		return false
	}
	_, err := hex.DecodeString(name[len(fixedWALRecyclePrefix):])
	return err == nil && strings.ToLower(name) == name
}

func lockFixedWALRecycleDir(walDir string, create bool) *fixedWALRecycleDir {
	key := filepath.Clean(walDir)
	for {
		fixedWALRecyclePoolMu.Lock()
		dir := fixedWALRecyclePoolDirs[key]
		if dir == nil {
			if !create {
				fixedWALRecyclePoolMu.Unlock()
				return nil
			}
			dir = &fixedWALRecycleDir{}
			fixedWALRecyclePoolDirs[key] = dir
		}
		fixedWALRecyclePoolMu.Unlock()
		dir.mu.Lock()
		if !dir.pruned {
			return dir
		}
		dir.mu.Unlock()
	}
}

func pruneFixedWALRecycleDirIfEmpty(walDir string, dir *fixedWALRecycleDir) {
	if dir == nil {
		return
	}
	key := filepath.Clean(walDir)
	fixedWALRecyclePoolMu.Lock()
	dir.mu.Lock()
	if fixedWALRecyclePoolDirs[key] == dir && len(dir.entries) == 0 && len(dir.staged) == 0 {
		dir.pruned = true
		delete(fixedWALRecyclePoolDirs, key)
	}
	dir.mu.Unlock()
	fixedWALRecyclePoolMu.Unlock()
}

func removeRecycledFixedWALFiles(walDir string, names []string) {
	if len(names) == 0 || !FixedWALCreationSupported() {
		return
	}
	parent, err := rootpublication.OpenStableParent(walDir)
	if err != nil {
		return
	}
	defer parent.Close()
	for _, name := range names {
		if !isFixedWALRecycleName(name) {
			continue
		}
		// Evicted/discarded .wal-recycle-* files are private non-canonical
		// files ignored by WAL replay and swept durably by DrainFixedWALRecyclePool
		// on open/compaction, so unlinking them does not need a foreground
		// SyncStableNamespace (F_FULLFSYNC) barrier during Checkpoint cleanup.
		_ = rootpublication.RemoveStableChildFile(parent, name)
	}
}

func removeDiskFixedWALRecycleFiles(walDir string, skip map[string]struct{}) error {
	parent, err := rootpublication.OpenStableParent(walDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer parent.Close()
	entries, err := parent.ReadDir(-1)
	if err != nil {
		return err
	}
	removedAny := false
	for _, entry := range entries {
		name := entry.Name()
		if !isFixedWALRecycleName(name) {
			continue
		}
		if _, inFlight := skip[name]; inFlight {
			continue
		}
		child, openErr := rootpublication.OpenStableChildFile(parent, name, os.O_RDONLY, 0)
		if errors.Is(openErr, os.ErrNotExist) {
			continue
		}
		if openErr != nil {
			return openErr
		}
		info, statErr := child.Stat()
		if statErr != nil {
			_ = child.Close()
			return statErr
		}
		if !info.Mode().IsRegular() {
			_ = child.Close()
			return fmt.Errorf("%w: invalid private WAL recycle entry", rootpublication.ErrResourceConflict)
		}
		linkErr := rootpublication.ValidateStableChildLink(parent, child, name)
		closeErr := child.Close()
		if err := errors.Join(linkErr, closeErr); err != nil {
			return err
		}
		if rmErr := rootpublication.RemoveStableChildFile(parent, name); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return rmErr
		}
		removedAny = true
	}
	if removedAny {
		return rootpublication.SyncStableNamespace(parent)
	}
	return nil
}

// RecycledFixedWALStage holds a retired fixed-WAL segment that has already been
// atomically renamed from its canonical segment name to a private
// .wal-recycle-<hex> file and parent-synced, awaiting IdentityDeleteLease
// completion before being published to adopters.
type RecycledFixedWALStage struct {
	walDir   string
	name     string
	capacity int64
	dir      *fixedWALRecycleDir
	stageID  uint64
	done     atomic.Bool
}

// StageRecycledFixedWALSegment attempts to retire a covered, unpinned fixed-WAL
// segment into walDir's bounded recycle pool (wal/.wal-recycle-<hex>, cap
// maxRecycledFixedWALSegments). When staged=true, path has already been
// atomically renamed to a private recycle file and its parent directory has
// been synced; callers MUST call Publish() only after IdentityDeleteLease
// completion (or Discard() if recycling must be aborted).
func StageRecycledFixedWALSegment(path string, expectedIdentity rootpublication.StableIdentity, size int64) (*RecycledFixedWALStage, bool, error) {
	if !FixedWALCreationSupported() || durabilitycut.Enabled() || path == "" {
		return nil, false, nil
	}
	if size < fixedWALDefaultCapacity || size > fixedWALDefaultPhysicalBudget {
		return nil, false, nil
	}
	if _, err := fixedWALCapacity(size); err != nil {
		return nil, false, nil
	}
	walDir := filepath.Clean(filepath.Dir(path))
	name := filepath.Base(path)
	dir := lockFixedWALRecycleDir(walDir, true)
	activeStaged := 0
	smallest := int64(0)
	for _, e := range dir.entries {
		if smallest == 0 || e.capacity < smallest {
			smallest = e.capacity
		}
	}
	for _, s := range dir.staged {
		if s.discarded {
			continue
		}
		activeStaged++
		if smallest == 0 || s.capacity < smallest {
			smallest = s.capacity
		}
	}
	if len(dir.entries)+activeStaged >= maxRecycledFixedWALSegments && smallest >= size {
		dir.mu.Unlock()
		pruneFixedWALRecycleDirIfEmpty(walDir, dir)
		return nil, false, nil
	}
	dir.nextStageID++
	stageID := dir.nextStageID
	dir.staged = append(dir.staged, stagedRecycledFixedWAL{id: stageID, capacity: size})
	dir.mu.Unlock()

	cancelStage := func() {
		dir.mu.Lock()
		for i := range dir.staged {
			if dir.staged[i].id == stageID {
				dir.staged = append(dir.staged[:i], dir.staged[i+1:]...)
				break
			}
		}
		dir.mu.Unlock()
		pruneFixedWALRecycleDirIfEmpty(walDir, dir)
	}

	parent, err := rootpublication.OpenStableParent(walDir)
	if err != nil {
		cancelStage()
		return nil, false, nil
	}
	defer parent.Close()

	child, err := rootpublication.OpenStableChildFile(parent, name, os.O_RDONLY, 0)
	if err != nil {
		cancelStage()
		return nil, false, nil
	}
	childIdentity, idErr := rootpublication.StableIdentityFromFile(child)
	info, statErr := child.Stat()
	isFixed, magicErr := HasFixedWALMagic(child)
	linkErr := rootpublication.ValidateStableChildLink(parent, child, name)
	closeErr := child.Close()
	if idErr != nil || statErr != nil || magicErr != nil || linkErr != nil || closeErr != nil ||
		!info.Mode().IsRegular() || info.Size() != size || !isFixed {
		cancelStage()
		return nil, false, nil
	}
	if !rootpublication.SamePhysicalIdentity(expectedIdentity, childIdentity) {
		cancelStage()
		return nil, false, rootpublication.ErrResourceConflict
	}

	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		cancelStage()
		return nil, false, nil
	}
	recycleName := fmt.Sprintf("%s%x", fixedWALRecyclePrefix, nonce)

	dir.mu.Lock()
	stagedIdx := -1
	for i := range dir.staged {
		if dir.staged[i].id == stageID {
			stagedIdx = i
			break
		}
	}
	if stagedIdx < 0 || dir.staged[stagedIdx].discarded {
		if stagedIdx >= 0 {
			dir.staged = append(dir.staged[:stagedIdx], dir.staged[stagedIdx+1:]...)
		}
		dir.mu.Unlock()
		pruneFixedWALRecycleDirIfEmpty(walDir, dir)
		return nil, false, nil
	}
	dir.staged[stagedIdx].name = recycleName
	dir.mu.Unlock()

	if err := rootpublication.RenameStableChildFile(parent, name, recycleName); err != nil {
		cancelStage()
		return nil, false, nil
	}
	if err := rootpublication.SyncStableNamespace(parent); err != nil {
		_ = rootpublication.RemoveStableChildFile(parent, recycleName)
		cancelStage()
		return nil, false, err
	}
	return &RecycledFixedWALStage{
		walDir:   walDir,
		name:     recycleName,
		capacity: size,
		dir:      dir,
		stageID:  stageID,
	}, true, nil
}

// Publish exposes a staged recycled fixed-WAL file to future ahead/synchronous
// rotations after its IdentityDeleteLease has been committed cleanly.
func (s *RecycledFixedWALStage) Publish() {
	if s == nil || !s.done.CompareAndSwap(false, true) {
		return
	}
	var evicted []string
	var discarded bool
	s.dir.mu.Lock()
	for i := range s.dir.staged {
		if s.dir.staged[i].id == s.stageID {
			discarded = s.dir.staged[i].discarded
			s.dir.staged = append(s.dir.staged[:i], s.dir.staged[i+1:]...)
			break
		}
	}
	if discarded {
		s.dir.mu.Unlock()
		removeRecycledFixedWALFiles(s.walDir, []string{s.name})
		pruneFixedWALRecycleDirIfEmpty(s.walDir, s.dir)
		return
	}
	s.dir.entries = append(s.dir.entries, recycledFixedWALEntry{name: s.name, capacity: s.capacity})
	for len(s.dir.entries) > maxRecycledFixedWALSegments {
		minIdx := 0
		for i := 1; i < len(s.dir.entries); i++ {
			if s.dir.entries[i].capacity < s.dir.entries[minIdx].capacity {
				minIdx = i
			}
		}
		evicted = append(evicted, s.dir.entries[minIdx].name)
		s.dir.entries = append(s.dir.entries[:minIdx], s.dir.entries[minIdx+1:]...)
	}
	s.dir.mu.Unlock()
	if len(evicted) > 0 {
		removeRecycledFixedWALFiles(s.walDir, evicted)
	}
}

// Discard unlinks a staged recycled fixed-WAL file without exposing it to
// adopters.
func (s *RecycledFixedWALStage) Discard() {
	if s == nil || !s.done.CompareAndSwap(false, true) {
		return
	}
	s.dir.mu.Lock()
	for i := range s.dir.staged {
		if s.dir.staged[i].id == s.stageID {
			s.dir.staged = append(s.dir.staged[:i], s.dir.staged[i+1:]...)
			break
		}
	}
	s.dir.mu.Unlock()
	removeRecycledFixedWALFiles(s.walDir, []string{s.name})
	pruneFixedWALRecycleDirIfEmpty(s.walDir, s.dir)
}

// DrainFixedWALRecyclePool unlinks all unused .wal-recycle-* files in walDir
// and clears the in-process recycle pool so closed, compacted, or reopened DBs
// retain zero disk bloat.
func DrainFixedWALRecyclePool(walDir string) error {
	if !FixedWALCreationSupported() || walDir == "" {
		return nil
	}
	walDir = filepath.Clean(walDir)
	dir := lockFixedWALRecycleDir(walDir, true)
	dir.entries = nil
	var skip map[string]struct{}
	for i := range dir.staged {
		dir.staged[i].discarded = true
		if dir.staged[i].name != "" {
			if skip == nil {
				skip = make(map[string]struct{}, len(dir.staged))
			}
			skip[dir.staged[i].name] = struct{}{}
		}
	}
	err := removeDiskFixedWALRecycleFiles(walDir, skip)
	dir.mu.Unlock()
	pruneFixedWALRecycleDirIfEmpty(walDir, dir)
	return err
}

// adoptRecycledFixedWAL pops the best-fit recycled segment with capacity >=
// minCapacity from parent's recycle pool and atomically renames it to dstName.
func adoptRecycledFixedWAL(parent *os.File, minCapacity int64, dstName string) (*os.File, int64, bool, error) {
	if !FixedWALCreationSupported() || durabilitycut.Enabled() || parent == nil || minCapacity <= 0 || minCapacity > fixedWALDefaultPhysicalBudget {
		return nil, 0, false, nil
	}
	walDir := filepath.Clean(strings.TrimSuffix(parent.Name(), "#stable-pin"))
	dir := lockFixedWALRecycleDir(walDir, false)
	if dir == nil {
		return nil, 0, false, nil
	}
	for {
		bestIdx := -1
		for i, e := range dir.entries {
			if e.capacity >= minCapacity && e.capacity <= fixedWALDefaultPhysicalBudget {
				if bestIdx < 0 || e.capacity < dir.entries[bestIdx].capacity {
					bestIdx = i
				}
			}
		}
		if bestIdx < 0 {
			dir.mu.Unlock()
			pruneFixedWALRecycleDirIfEmpty(walDir, dir)
			return nil, 0, false, nil
		}
		entry := dir.entries[bestIdx]
		dir.entries = append(dir.entries[:bestIdx], dir.entries[bestIdx+1:]...)
		renameErr := rootpublication.RenameStableChildFile(parent, entry.name, dstName)
		if errors.Is(renameErr, os.ErrNotExist) {
			continue
		}
		if renameErr != nil {
			dir.mu.Unlock()
			pruneFixedWALRecycleDirIfEmpty(walDir, dir)
			return nil, 0, false, nil
		}
		dir.mu.Unlock()
		pruneFixedWALRecycleDirIfEmpty(walDir, dir)

		file, openErr := rootpublication.OpenStableChildFile(parent, dstName, os.O_RDWR, 0)
		if openErr != nil {
			removePrivateFixedWAL(parent, dstName)
			return nil, 0, false, nil
		}
		info, statErr := file.Stat()
		if statErr != nil || !info.Mode().IsRegular() || info.Size() < minCapacity || info.Size() > fixedWALDefaultPhysicalBudget {
			_ = file.Close()
			removePrivateFixedWAL(parent, dstName)
			return nil, 0, false, nil
		}
		if _, capErr := fixedWALCapacity(info.Size()); capErr != nil {
			_ = file.Close()
			removePrivateFixedWAL(parent, dstName)
			return nil, 0, false, nil
		}
		if linkErr := rootpublication.ValidateStableChildLink(parent, file, dstName); linkErr != nil {
			_ = file.Close()
			removePrivateFixedWAL(parent, dstName)
			return nil, 0, false, nil
		}
		return file, info.Size(), true, nil
	}
}

// One slot is owned by one journal, never by a Writer or resource token. All
// mutable fields below are protected by that journal's mu. Until initDone is
// closed, only the worker touches reserve and initErr. After claimed, only the
// append owner touches reserve. Unclaimed slots remain occupied until the
// worker has joined.
type fixedWALAheadSlot struct {
	generation, sequence, namespace, parentGeneration                         uint64
	reason                                                                    fixedWALRotationReason
	currentInfo                                                               os.FileInfo
	identity                                                                  [16]byte
	capacity, plannedCapacity, budget, target                                 int64
	reserve                                                                   *fixedWALAheadReserve
	signal                                                                    chan struct{}
	initDone                                                                  chan struct{}
	initErr                                                                   error
	cancelledAtomic                                                           atomic.Bool
	prefaultStop                                                              atomic.Bool
	fromBulkStream, relaxed, freshFallocated, ready, cancelled, claimed, done bool
}

type fixedWALAheadReserve struct {
	parent, file    *os.File
	name            string
	state           *fixedWAL
	freshFallocated bool

	// prefaultMu synchronizes ownership of an optional background-prefaulted
	// MAP_SHARED writable mapping between runFixedWALAhead and the writer or
	// dispose path. Once prefaultClosed is true, no new mapping may be stored
	// here and the worker unmaps its local VMA immediately.
	prefaultMu     sync.Mutex
	prefaultMapped []byte
	prefaultClosed bool
}

func (r *fixedWALAheadReserve) publishPrefaultedMmap(mapped []byte) {
	if len(mapped) == 0 {
		return
	}
	if r == nil {
		unmapFixedWAL(mapped)
		return
	}
	r.prefaultMu.Lock()
	if r.prefaultClosed || len(r.prefaultMapped) > 0 {
		r.prefaultMu.Unlock()
		unmapFixedWAL(mapped)
		return
	}
	r.prefaultMapped = mapped
	r.prefaultMu.Unlock()
}

func (r *fixedWALAheadReserve) takePrefaultedMmap() []byte {
	if r == nil {
		return nil
	}
	r.prefaultMu.Lock()
	r.prefaultClosed = true
	mapped := r.prefaultMapped
	r.prefaultMapped = nil
	r.prefaultMu.Unlock()
	return mapped
}

func (r *fixedWALAheadReserve) discardPrefaultedMmap() {
	if mapped := r.takePrefaultedMmap(); len(mapped) > 0 {
		unmapFixedWAL(mapped)
	}
}

// dispose never reopens the file by its diagnostic path. Missing private name
// after adoption is expected; a substituted link must not be unlinked.
func (r *fixedWALAheadReserve) dispose() error {
	if r == nil {
		return nil
	}
	r.discardPrefaultedMmap()
	var errs []error
	if r.file != nil {
		err := removeExactFixedWALAhead(r.parent, r.file, r.name)
		errs = append(errs, err)
		errs = append(errs, r.file.Close())
		r.file = nil
	}
	if r.parent != nil {
		errs = append(errs, r.parent.Close())
		r.parent = nil
	}
	return errors.Join(errs...)
}

// Open directly here because ValidateStableChildLink intentionally translates
// ENOENT into a conflict. Rename success legitimately removes this private link.
func removeExactFixedWALAhead(parent, file *os.File, name string) error {
	linked, err := rootpublication.OpenStableChildFile(parent, name, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	info, err := file.Stat()
	linkedInfo, linkedErr := linked.Stat()
	closeErr := linked.Close()
	if err != nil || linkedErr != nil || closeErr != nil {
		return errors.Join(err, linkedErr, closeErr)
	}
	if !os.SameFile(info, linkedInfo) {
		return rootpublication.ErrResourceConflict
	}
	if err = rootpublication.RemoveStableChildFile(parent, name); err != nil {
		return err
	}
	return rootpublication.SyncStableNamespace(parent)
}

func isFixedWALAheadName(name string) bool {
	if !strings.HasPrefix(name, fixedWALAheadPrefix) || len(name) != len(fixedWALAheadPrefix)+32 {
		return false
	}
	_, err := hex.DecodeString(name[len(fixedWALAheadPrefix):])
	return err == nil && strings.ToLower(name) == name
}

// Called only under the exclusive directory JournalOwner, before a new slot
// can be created. Exact grammar excludes both canonical and low-level Writer
// private files. Refuse multiplicity rather than grow/sweep an orphan backlog.
func cleanupFixedWALAheadOrphan(walDir string) error {
	return cleanupFixedWALAheadOrphans(walDir, 1)
}

func cleanupFixedWALAheadOrphans(walDir string, maxReserves int) error {
	if !FixedWALCreationSupported() {
		return nil
	}
	if err := DrainFixedWALRecyclePool(walDir); err != nil {
		return err
	}
	if maxReserves < 1 {
		maxReserves = 1
	}
	parent, err := rootpublication.OpenStableParent(walDir)
	if err != nil {
		return err
	}
	defer parent.Close()
	entries, err := parent.ReadDir(-1)
	if err != nil {
		return err
	}
	var names []string
	for _, entry := range entries {
		if !isFixedWALAheadName(entry.Name()) {
			continue
		}
		if len(names) >= maxReserves {
			return fmt.Errorf("%w: multiple private WAL ahead reserves", rootpublication.ErrResourceOwnership)
		}
		names = append(names, entry.Name())
	}
	if len(names) == 0 {
		return nil
	}
	for _, name := range names {
		file, err := rootpublication.OpenStableChildFile(parent, name, os.O_RDWR, 0)
		if err != nil {
			return err
		}
		info, statErr := file.Stat()
		if statErr != nil {
			_ = file.Close()
			return statErr
		}
		if !info.Mode().IsRegular() || info.Size() > fixedWALDefaultPhysicalBudget {
			_ = file.Close()
			return fmt.Errorf("%w: invalid private WAL ahead reserve", rootpublication.ErrResourceConflict)
		}
		if err := rootpublication.ValidateStableChildLink(parent, file, name); err != nil {
			_ = file.Close()
			return err
		}
		if err := file.Close(); err != nil {
			return err
		}
		if err := rootpublication.RemoveStableChildFile(parent, name); err != nil {
			return err
		}
	}
	return rootpublication.SyncStableNamespace(parent)
}

func (j *CommandJournal) cancelFixedWALAheadLocked() {
	if slot := j.fixedAhead; slot != nil && !slot.claimed && !slot.cancelled {
		slot.cancelledAtomic.Store(true)
		slot.prefaultStop.Store(true)
		slot.cancelled = true
		close(slot.signal)
	}
}

func (j *CommandJournal) fixedWALAheadErrorLocked() error {
	if j.fixedAhead != nil && j.fixedAhead.done {
		j.fixedAhead = nil
	}
	if j.fixedAheadErr != nil && j.writer != nil {
		return j.writer.poisonCommandBuffer(j.fixedAheadErr)
	}
	return j.fixedAheadErr
}

func waitFixedWALAheadInit(done <-chan struct{}, timeout time.Duration) bool {
	if done == nil {
		return false
	}
	select {
	case <-done:
		return true
	default:
	}
	if timeout <= 0 {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func fixedWALAheadOccupancyThreshold(capacity int64) int64 {
	usable := capacity - fixedWALHeaderSize
	if usable <= 0 {
		return 0
	}
	if capacity >= 8<<20 {
		return (usable * 3) / 4
	}
	return (usable + 1) / 2
}

// fixedWALAheadRelaxedOccupancyThreshold returns an earlier occupancy trigger
// (6.25%) for relaxed-durability streams, which have no foreground fsync
// convoys to contend with and fill segments much faster than durable streams.
func fixedWALAheadRelaxedOccupancyThreshold(capacity int64) int64 {
	usable := capacity - fixedWALHeaderSize
	if usable <= 0 {
		return 0
	}
	return (usable + 15) / 16
}

// This is reached before an append that still fits, after a rotation's first
// append drains pending stable rotations, or after a capture flush. Start
// preparing the successor once occupancy (flushed physical bytes plus any
// buffered unflushed group-commit bytes) reaches the occupancy threshold (50%
// on <8 MiB containers and 75% on >=8 MiB containers for durable streams;
// 6.25% for relaxed streams), or when fewer
// than 3 additional frames of the incoming size will fit after this append.
// The worker sees only immutable scalars and a duplicated retained parent.
func (j *CommandJournal) maybeStartFixedWALAheadLocked(incoming int64, relaxed bool) error {
	if j.fixedAhead != nil && j.fixedAhead.done {
		if err := j.fixedWALAheadErrorLocked(); err != nil {
			return err
		}
	}
	w := j.writer
	if j.fixedAhead != nil || j.closing || w == nil || w.containerSelection.ext4Stream || w.containerSelection.apfsStream || j.stableParent == nil || !FixedWALCreationSupported() ||
		j.pendingStableSuccessor != nil || len(j.pendingStableRotations) != 0 || j.segmentSeq == ^uint64(0) || j.fixedAheadGeneration == ^uint64(0) {
		return nil
	}
	if w.fixed == nil {
		if !w.containerSelection.bulkStream || w.fixedBudget <= 0 ||
			j.bulkStreamSmallPointStreak < bulkStreamSmallPointAheadStartThreshold ||
			w.ActiveBytes() == 0 || j.fixedAheadWorkers > 0 {
			return nil
		}
		plan, err := fixedSuccessorSizePlan(nil, w.fixedBudget, fixedWALForcedRotation, incoming)
		if err != nil {
			return err
		}
		if plan.capacity <= 0 || plan.capacity > fixedWALDefaultPhysicalBudget {
			return nil
		}
		return j.startFixedWALAheadSlotLocked(fixedWALForcedRotation, plan.capacity, relaxed)
	}
	current := w.fixed
	if w.productionMediumPolicy && !w.preferExt4Stream && fixedWALBulkStreamSuccessor(current, fixedWALPressureRotation, incoming, relaxed) {
		return nil
	}
	occupiedPhysical := current.physical
	if buffered := w.ActiveBytes() - current.logical; buffered > 0 {
		delta := buffered
		if current.pendingLogical == int64(len(current.pending)) && current.pendingPhysical > delta {
			delta = current.pendingPhysical
		}
		if occupiedPhysical <= current.capacity-delta {
			occupiedPhysical += delta
		} else {
			occupiedPhysical = current.capacity
		}
	}
	durableBulk := !relaxed && w.productionMediumPolicy && (incoming >= fixedWALBulkStreamMinIncoming || current.maxIncoming >= fixedWALBulkStreamMinIncoming)
	threshold := fixedWALAheadOccupancyThreshold(current.capacity)
	if relaxed {
		threshold = fixedWALAheadRelaxedOccupancyThreshold(current.capacity)
	} else if durableBulk {
		if current.capacity <= fixedWALDefaultCapacity {
			// On the initial 4 MiB fixed container, a single durable bulk
			// group-commit wave can consume >50% of capacity; start the async
			// successor immediately so it finishes off-hot-path before rotation.
			threshold = 0
		} else if current.capacity < 32<<20 {
			threshold = fixedWALAheadRelaxedOccupancyThreshold(current.capacity)
		}
		// For >=32 MiB durable bulk containers, retain the default 75%
		// occupancy threshold (fixedWALAheadOccupancyThreshold): 25% remaining
		// (>=8-16 MiB) leaves ample runway for background successor
		// initialization without wasting a 64 MiB pre-fill at 12.5% occupancy.
	}
	halfReached := occupiedPhysical-fixedWALHeaderSize >= threshold
	nextFrameOverflows := false
	if !halfReached && incoming > 0 {
		if projected, err := fixedWALExtentEnd(occupiedPhysical, incoming); err == nil {
			extent := projected - occupiedPhysical
			// Start ahead-reserve when fewer than 3 additional frames of the
			// same size will fit after this append (4 frames for 16 MiB
			// containers preparing 32 MiB reserves).
			lookahead := int64(3)
			if current.capacity >= 16<<20 {
				lookahead = 4
			}
			remaining := current.capacity - projected
			if remaining < 0 {
				remaining = 0
			}
			if extent > 0 && remaining/extent < lookahead {
				nextFrameOverflows = true
			}
		}
	}
	if !halfReached && !nextFrameOverflows {
		return nil
	}
	plan, err := fixedSuccessorSizePlanWithMode(current, w.fixedBudget, fixedWALPressureRotation, incoming, relaxed)
	if err != nil {
		return err
	}
	if plan.capacity <= 0 || plan.capacity > fixedWALDefaultPhysicalBudget {
		return nil
	}
	return j.startFixedWALAheadSlotLocked(fixedWALPressureRotation, plan.capacity, relaxed)
}

func (j *CommandJournal) startFixedWALAheadSlotLocked(reason fixedWALRotationReason, plannedCapacity int64, relaxed bool) error {
	w := j.writer
	current := w.fixed
	var (
		identity       [16]byte
		capacity       int64
		fromBulkStream = current == nil
	)
	if current != nil {
		identity = current.identity
		capacity = current.capacity
	}
	info, err := w.f.Stat()
	if err != nil {
		return err
	}
	parentGeneration, err := rootpublication.StableNamespaceParentGeneration(j.stableParent)
	if err != nil {
		return err
	}
	parent, err := rootpublication.DuplicateStableFile(j.stableParent)
	if err != nil {
		return err
	}
	j.fixedAheadGeneration++
	slot := &fixedWALAheadSlot{
		generation: j.fixedAheadGeneration, sequence: j.segmentSeq, namespace: j.namespaceGeneration, parentGeneration: parentGeneration,
		reason:      reason,
		currentInfo: info, identity: identity, capacity: capacity, plannedCapacity: plannedCapacity, budget: w.fixedBudget, target: j.segmentTargetBytes,
		reserve: &fixedWALAheadReserve{parent: parent, state: &fixedWAL{capacity: plannedCapacity, storeID: w.storeID}},
		signal:  make(chan struct{}), initDone: make(chan struct{}),
		fromBulkStream: fromBulkStream, relaxed: relaxed,
	}
	j.fixedAhead = slot
	j.fixedAheadWorkers++
	w.fixedRotation.observeAheadStart(plannedCapacity)
	go j.runFixedWALAhead(slot)
	return nil
}

// PrepareFixedWALCheckpointReserve asynchronously pre-initializes the default
// forced-rotation fixed WAL successor so an explicit checkpoint can overlap the
// 4 MiB reserve zero-fill + fsync with B-tree flush and root publication I/O.
func (j *CommandJournal) PrepareFixedWALCheckpointReserve() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.fixedAhead != nil && j.fixedAhead.done {
		if err := j.fixedWALAheadErrorLocked(); err != nil {
			return err
		}
	}
	w := j.writer
	if j.closing || w == nil || (w.fixed == nil && (!w.containerSelection.bulkStream || w.fixedBudget <= 0)) || w.containerSelection.ext4Stream || w.containerSelection.apfsStream || j.stableParent == nil || !FixedWALCreationSupported() ||
		j.pendingStableSuccessor != nil || len(j.pendingStableRotations) != 0 || j.segmentSeq == ^uint64(0) || j.fixedAheadGeneration == ^uint64(0) ||
		w.ActiveBytes() == 0 {
		return nil
	}
	plan, err := fixedSuccessorSizePlan(w.fixed, w.fixedBudget, fixedWALForcedRotation, 0)
	if err != nil || plan.capacity <= 0 || plan.capacity > fixedWALDefaultPhysicalBudget {
		return err
	}
	if slot := j.fixedAhead; slot != nil {
		sameOrigin := (w.fixed == nil && slot.fromBulkStream) || (w.fixed != nil && !slot.fromBulkStream && slot.identity == w.fixed.identity)
		// slot.ready is written under j.mu strictly after runFixedWALAhead sets
		// slot.freshFallocated and r.state; guard those reads with slot.ready.
		readyDurableReuse := slot.ready && !slot.freshFallocated && !slot.relaxed &&
			slot.reserve != nil && slot.reserve.state != nil && slot.reserve.state.v4
		reuseCapOK := readyDurableReuse &&
			slot.plannedCapacity >= plan.capacity && slot.plannedCapacity <= fixedWALDefaultPhysicalBudget &&
			slot.reserve.state.capacity >= plan.capacity && slot.reserve.state.capacity <= fixedWALDefaultPhysicalBudget
		reasonOK := slot.reason == fixedWALForcedRotation ||
			(reuseCapOK && slot.reason == fixedWALPressureRotation)
		capOK := slot.plannedCapacity == plan.capacity || reuseCapOK
		if !slot.cancelled && !slot.claimed && !slot.done && reasonOK &&
			slot.sequence == j.segmentSeq && slot.namespace == j.namespaceGeneration &&
			sameOrigin && capOK {
			return nil
		}
		j.cancelFixedWALAheadLocked()
		j.pendingCheckpointReserveSeq = j.segmentSeq
		return nil
	}
	if j.fixedAheadWorkers > 0 {
		j.pendingCheckpointReserveSeq = j.segmentSeq
		return nil
	}
	return j.startFixedWALAheadSlotLocked(fixedWALForcedRotation, plan.capacity, false)
}

func (j *CommandJournal) runFixedWALAhead(slot *fixedWALAheadSlot) {
	j.mu.Lock()
	initGate := j.testFixedWALAheadInitGate
	j.mu.Unlock()
	if initGate != nil {
		initGate(slot)
	}
	r := slot.reserve
	var (
		nonce           [16]byte
		prefaultMapped  []byte
		freshFallocated bool
	)
	_, err := rand.Read(nonce[:])
	if err == nil {
		r.name = fmt.Sprintf("%s%x", fixedWALAheadPrefix, nonce)
		var (
			adoptedCap int64
			adopted    bool
		)
		r.file, adoptedCap, adopted, err = adoptRecycledFixedWAL(r.parent, r.state.capacity, r.name)
		if err == nil && adopted {
			r.state, err = writeRecycledFixedWALCancelableWithStoreID(r.file, adoptedCap, r.state.storeID, slot.cancelledAtomic.Load)
		} else if err == nil {
			r.file, err = rootpublication.OpenStableChildFile(r.parent, r.name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
			if err == nil {
				err = durabilitycut.EmitStableNamespace(durabilitycut.NamespaceCreate, durabilitycut.ResourceCommandWAL, r.parent.Name(), "", r.file.Name(), r.parent, r.file, "", r.name)
			}
			if err == nil {
				if slot.relaxed {
					r.state, err = writeFallocatedFixedWALCancelableWithStoreID(r.file, r.state.capacity, r.state.storeID, slot.cancelledAtomic.Load)
					if err == nil && r.state != nil && r.state.v4 {
						freshFallocated = true
						// Map before signaling initDone so optional warmup
						// never touches r.file concurrently with claim/dispose.
						if !slot.cancelledAtomic.Load() && !slot.prefaultStop.Load() && fixedWALPrefaultSupported() {
							if mapped, mapErr := mapFixedWALWritable(r.file, r.state.capacity); mapErr == nil && int64(len(mapped)) >= r.state.capacity {
								prefaultMapped = mapped
							} else if len(mapped) > 0 {
								unmapFixedWAL(mapped)
							}
						}
					}
				} else {
					r.state, err = writeInitializedFixedWALCancelableWithStoreID(r.file, r.state.capacity, r.state.storeID, slot.cancelledAtomic.Load)
				}
			}
		}
	}
	if errors.Is(err, errFixedWALAheadCancelled) {
		err = nil
	}
	slot.freshFallocated = freshFallocated
	r.freshFallocated = freshFallocated
	slot.initErr = err
	close(slot.initDone)

	j.mu.Lock()
	shouldWait := err == nil && !slot.cancelled && !slot.claimed && !j.closing
	if shouldWait {
		slot.ready = true
	}
	j.mu.Unlock()

	if shouldWait {
		if len(prefaultMapped) > 0 {
			prefaultMappedFixedWALCancelable(prefaultMapped, func() bool {
				return slot.cancelledAtomic.Load() || slot.prefaultStop.Load()
			})
			if slot.cancelledAtomic.Load() {
				unmapFixedWAL(prefaultMapped)
			} else {
				r.publishPrefaultedMmap(prefaultMapped)
			}
			prefaultMapped = nil
		}
		<-slot.signal
	} else if len(prefaultMapped) > 0 {
		unmapFixedWAL(prefaultMapped)
		prefaultMapped = nil
	}

	j.mu.Lock()
	claimed := slot.claimed
	if !claimed {
		j.mu.Unlock()
		err = errors.Join(err, r.dispose())
		j.mu.Lock()
	}
	if err != nil {
		j.fixedAheadErr = errors.Join(j.fixedAheadErr, err)
	}
	slot.done = true
	j.fixedAheadWorkers--
	if j.fixedAheadWorkers == 0 && !j.closing && j.fixedAheadErr == nil &&
		(j.fixedAhead == nil || j.fixedAhead == slot) &&
		j.pendingCheckpointReserveSeq != 0 && j.pendingCheckpointReserveSeq == j.segmentSeq {
		j.fixedAhead = nil
		j.pendingCheckpointReserveSeq = 0
		if w := j.writer; w != nil && (w.fixed != nil || (w.containerSelection.bulkStream && w.fixedBudget > 0)) && !w.containerSelection.ext4Stream && !w.containerSelection.apfsStream && j.stableParent != nil &&
			j.pendingStableSuccessor == nil && len(j.pendingStableRotations) == 0 &&
			j.segmentSeq != ^uint64(0) && j.fixedAheadGeneration != ^uint64(0) && w.ActiveBytes() > 0 {
			if plan, planErr := fixedSuccessorSizePlan(w.fixed, w.fixedBudget, fixedWALForcedRotation, 0); planErr == nil && plan.capacity > 0 && plan.capacity <= fixedWALDefaultPhysicalBudget {
				if startErr := j.startFixedWALAheadSlotLocked(fixedWALForcedRotation, plan.capacity, false); startErr != nil {
					j.fixedAheadErr = errors.Join(j.fixedAheadErr, startErr)
				}
			}
		}
	}
	if j.syncCond != nil {
		j.syncCond.Broadcast()
	}
	j.mu.Unlock()
}

// Claim a matching exact plan, waiting briefly when an identical ahead reserve
// is already finishing initialization so rotation does not cancel it mid-flight
// and duplicate the full zero-fill + fsync synchronously.
// Non-matching rotations or a stalled private sync cancel and fall back
// synchronously without blocking indefinitely. Caller owns dispose after claim,
// even if canonical creation/publication fails.
func (j *CommandJournal) takeFixedWALAheadLocked(plan fixedWALSizePlan) (*fixedWALAheadReserve, error) {
	slot := j.fixedAhead
	if slot == nil {
		return nil, nil
	}
	if plan.bulkStream || plan.capacity <= 0 {
		j.cancelFixedWALAheadLocked()
		return nil, nil
	}
	durableRotation := !j.writer.fixedRelaxedRotation
	effectivePlannedCap := slot.plannedCapacity
	recycledReadyFits := slot.ready && !slot.freshFallocated && slot.reserve != nil && slot.reserve.state != nil &&
		slot.reserve.state.v4 && slot.reserve.state.capacity >= plan.capacity && slot.reserve.state.capacity <= fixedWALDefaultPhysicalBudget
	if recycledReadyFits {
		effectivePlannedCap = slot.reserve.state.capacity
	}
	reasonCompat := slot.reason == j.writer.fixedRotationReason ||
		(durableRotation && recycledReadyFits && !slot.relaxed &&
			slot.reason == fixedWALPressureRotation && j.writer.fixedRotationReason == fixedWALForcedRotation)
	var currentMismatch bool
	if slot.fromBulkStream {
		currentMismatch = j.writer.fixed != nil || !j.writer.containerSelection.bulkStream
	} else {
		currentMismatch = j.writer.fixed == nil || slot.identity != j.writer.fixed.identity || slot.capacity != j.writer.fixed.capacity
	}
	if slot.cancelled || slot.claimed || slot.done || !reasonCompat ||
		slot.generation != j.fixedAheadGeneration || slot.sequence != j.segmentSeq || slot.namespace != j.namespaceGeneration ||
		slot.budget != j.writer.fixedBudget || slot.target != j.segmentTargetBytes || currentMismatch ||
		(slot.ready && slot.freshFallocated && durableRotation) ||
		(slot.plannedCapacity != plan.capacity && !recycledReadyFits) ||
		!fixedWALCapacityFitsEmptyFrame(effectivePlannedCap, plan.incoming) {
		if j.writer != nil {
			j.writer.fixedRotation.aheadMismatches.Add(1)
		}
		j.cancelFixedWALAheadLocked()
		return nil, nil
	}
	if !slot.ready {
		waitStart := time.Now()
		initialized := waitFixedWALAheadInit(slot.initDone, fixedWALAheadWaitTimeout)
		j.writer.fixedRotation.observeAheadWait(time.Since(waitStart), !initialized)
		if !initialized {
			j.cancelFixedWALAheadLocked()
			return nil, nil
		}
		if slot.initErr != nil {
			j.cancelFixedWALAheadLocked()
			return nil, slot.initErr
		}
		if slot.freshFallocated && durableRotation {
			if j.writer != nil {
				j.writer.fixedRotation.aheadMismatches.Add(1)
			}
			j.cancelFixedWALAheadLocked()
			return nil, nil
		}
		reserveCapOK := slot.reserve != nil && slot.reserve.state != nil &&
			(slot.reserve.state.capacity == plan.capacity || (!slot.freshFallocated && slot.reserve.state.v4 && slot.reserve.state.capacity >= plan.capacity && slot.reserve.state.capacity <= fixedWALDefaultPhysicalBudget))
		if !reserveCapOK || !slot.reserve.state.fitsEmptyFrame(plan.incoming) {
			j.cancelFixedWALAheadLocked()
			return nil, nil
		}
		slot.ready = true
	}
	info, err := j.writer.f.Stat()
	if err == nil && !os.SameFile(info, slot.currentInfo) {
		err = rootpublication.ErrResourceConflict
	}
	var generation uint64
	if err == nil {
		generation, err = rootpublication.StableNamespaceParentGeneration(j.stableParent)
	}
	if err == nil && generation != slot.parentGeneration {
		err = rootpublication.ErrResourceConflict
	}
	if err == nil {
		err = rootpublication.ValidateStableChildLink(slot.reserve.parent, j.writer.f, filepath.Base(j.path))
	}
	if err != nil {
		j.cancelFixedWALAheadLocked()
		return nil, err
	}
	slot.prefaultStop.Store(true)
	slot.claimed = true
	j.fixedAhead = nil
	close(slot.signal)
	j.writer.fixedRotation.aheadClaims.Add(1)
	return slot.reserve, nil
}

// Called with j.mu held after a claim. Cleanup errors are not optional just
// because a synchronous operation or publication happened to succeed.
func (j *CommandJournal) disposeFixedWALAheadLocked(r *fixedWALAheadReserve) error {
	if r == nil {
		return nil
	}
	err := r.dispose()
	if err != nil {
		j.fixedAheadErr = errors.Join(j.fixedAheadErr, err)
		if j.writer != nil {
			return j.writer.poisonCommandBuffer(err)
		}
	}
	return err
}
