package db

import (
	"cmp"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"weak"

	"treedb.dev/internal/atomicfile"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/valuelog"
)

const (
	valueLogSegmentLedgerFileName = "vlog_seg_ledger.meta"
	valueLogSegmentLedgerVersion  = uint32(1)

	valueLogSegmentLedgerHeaderSize = 8 + // magic
		4 + // version
		4 + // flags
		8 + // commitSeq
		8 + // minTrackedHistoryCommitSeq
		8 + // userRootPageID
		8 + // systemRootPageID
		valueLogRefIncarnationDiskSize + // physical index incarnation
		4 + // totalsCount
		4 // stagedCount
	valueLogSegmentLedgerEntrySize   = 32 // fileID u32 | flags u32 | liveRefs u64 | liveBytes i64 | liveRecords i64
	valueLogSegmentLedgerStagedSize  = 32 // lastReachableCommitSeq u64 | fileID u32 | pad u32 | refs u64 | bytes i64
	valueLogSegmentLedgerTrailerSize = 4  // crc32c u32

	// Persistence budget target: 1,000 segments fits strictly under 64 KiB
	// (~31.4 KiB with zero staged entries, ~62.7 KiB even with 1,000 collapsed
	// staged entries).
	valueLogSegmentLedgerMaxDiskBytes = 64 << 10

	// Per-process memory bounds: strictly O(active_segments) for totals/staged,
	// plus hard caps on tracked live grouped frames (and retained Go map
	// high-water capacity), per-lock capture work, and cached chunk summaries.
	valueLogSegmentLedgerMaxStagedTotal           = 2048
	valueLogSegmentLedgerMaxGroupedFrames         = 1_000_000
	valueLogSegmentLedgerMaxGroupedRetainedCap    = 2 * valueLogSegmentLedgerMaxGroupedFrames
	valueLogSegmentLedgerGroupedShrinkMinPeak     = 64
	valueLogSegmentLedgerMaxGroupedLockCapture    = 8192
	valueLogSegmentLedgerMaxChunkCacheFiles       = 4096
	valueLogSegmentLedgerMaxChunkCacheBytes       = 4 << 20
	valueLogSegmentLedgerMaxChunkCacheEntryBytes  = 256 << 10
	valueLogSegmentLedgerMaxChunkCacheEntryChunks = valueLogSegmentLedgerMaxChunkCacheEntryBytes / 8

	valueLogSegmentLedgerFlagClean           = uint32(1 << 0)
	valueLogSegmentLedgerFlagLiveBytesValid  = uint32(1 << 1)
	valueLogSegmentLedgerFlagNonOrdinaryZero = uint32(1 << 2)

	valueLogSegmentEntryFlagHasGrouped = uint32(1 << 0)
)

var (
	valueLogSegmentLedgerMagic = [8]byte{'T', 'V', 'L', 'S', 'L', 'D', 'G', '1'}
	errValueLogSegmentLedger   = errors.New("treedb: invalid or corrupt value-log segment ledger")
)

type valueLogSegmentLedgerBasis struct {
	commitSeq        uint64
	userRootPageID   uint64
	systemRootPageID uint64
	incarnation      valueLogRefIncarnation
}

func (b valueLogSegmentLedgerBasis) matchesLive(other valueLogSegmentLedgerBasis) bool {
	return b.commitSeq == other.commitSeq &&
		b.userRootPageID == other.userRootPageID &&
		b.systemRootPageID == other.systemRootPageID &&
		b.incarnation.samePhysical(other.incarnation)
}

func (b valueLogSegmentLedgerBasis) matchesPersisted(other valueLogSegmentLedgerBasis) bool {
	return b.commitSeq == other.commitSeq &&
		b.userRootPageID == other.userRootPageID &&
		b.systemRootPageID == other.systemRootPageID &&
		b.incarnation.samePhysical(other.incarnation)
}

type valueLogSegmentTotals struct {
	liveRefs         uint64
	liveBytes        int64
	liveRecords      int64
	maxGroupedOffset uint64
	segmentVersion   uint64
	hasGrouped       bool
}

const (
	valueLogSegmentLedgerMaxCatchupSteps   = 512
	valueLogSegmentLedgerMaxCatchupEntries = 4096
)

type valueLogLedgerCoalescedEntry struct {
	net        int64
	minPrefix  int64 // <= 0; minimum running prefix sum across coalesced commits
	anyRetired bool  // true if any coalesced commit decremented this fileID
}

type valueLogLedgerCoalescedDelta struct {
	entries        map[uint32]valueLogLedgerCoalescedEntry
	overflow       bool
	anyNonOrdinary bool
}

type valueLogLedgerCatchupStep struct {
	indexID        uint64
	startCommitSeq uint64
	commitSeq      uint64
	oldUserRootID  uint64
	oldSysRootID   uint64
	newUserRootID  uint64
	newSysRootID   uint64
	delta          *valueLogRefDelta
	coalesced      *valueLogLedgerCoalescedDelta
	entries        int
}

func absNegInt64(v int64) uint64 {
	return uint64(-(v + 1)) + 1
}

func newValueLogLedgerCoalescedDeltaFromRefDelta(delta *valueLogRefDelta) *valueLogLedgerCoalescedDelta {
	cd := &valueLogLedgerCoalescedDelta{
		entries: make(map[uint32]valueLogLedgerCoalescedEntry, 4),
	}
	if delta == nil {
		return cd
	}
	_ = delta.forEachChange(func(fileID uint32, change int64) error {
		if fileID == 0 || change == 0 {
			return nil
		}
		if !isOrdinaryValueLogFileID(fileID) {
			cd.anyNonOrdinary = true
			return nil
		}
		entry := valueLogLedgerCoalescedEntry{net: change}
		if change < 0 {
			entry.minPrefix = change
			entry.anyRetired = true
		}
		cd.entries[fileID] = entry
		return nil
	})
	return cd
}

// preflightCoalesceValueLogLedgerCatchupSteps checks continuity and computes
// the resulting entry count in O(len(src)) without copying dst's accumulated
// coalesced map, allowing accepted pairs to merge in place.
func preflightCoalesceValueLogLedgerCatchupSteps(dst, src valueLogLedgerCatchupStep) (int, bool) {
	if dst.indexID == 0 ||
		dst.indexID != src.indexID ||
		src.startCommitSeq != dst.commitSeq+1 ||
		src.oldUserRootID != dst.newUserRootID ||
		src.oldSysRootID != dst.newSysRootID ||
		(dst.delta == nil && dst.coalesced == nil) ||
		(src.delta == nil && src.coalesced == nil) {
		return 0, false
	}
	if dst.coalesced != nil {
		count := len(dst.coalesced.entries)
		if src.coalesced != nil {
			for fileID := range src.coalesced.entries {
				if fileID == 0 || !isOrdinaryValueLogFileID(fileID) {
					continue
				}
				if _, exists := dst.coalesced.entries[fileID]; !exists {
					count++
				}
			}
			return count, true
		}
		_ = src.delta.forEachChange(func(fileID uint32, change int64) error {
			if fileID == 0 || !isOrdinaryValueLogFileID(fileID) || change == 0 {
				return nil
			}
			if _, exists := dst.coalesced.entries[fileID]; !exists {
				count++
			}
			return nil
		})
		return count, true
	}
	// dst is an uncoalesced single-commit delta; compute exact merged count
	// against src without modifying either step.
	seen := make(map[uint32]struct{}, dst.delta.estimatedLedgerCatchupRefEntries()+4)
	_ = dst.delta.forEachChange(func(fileID uint32, change int64) error {
		if fileID != 0 && isOrdinaryValueLogFileID(fileID) && change != 0 {
			seen[fileID] = struct{}{}
		}
		return nil
	})
	if src.coalesced != nil {
		for fileID := range src.coalesced.entries {
			if fileID != 0 && isOrdinaryValueLogFileID(fileID) {
				seen[fileID] = struct{}{}
			}
		}
	} else {
		_ = src.delta.forEachChange(func(fileID uint32, change int64) error {
			if fileID != 0 && isOrdinaryValueLogFileID(fileID) && change != 0 {
				seen[fileID] = struct{}{}
			}
			return nil
		})
	}
	return len(seen), true
}

func coalesceValueLogLedgerCatchupSteps(dst *valueLogLedgerCatchupStep, src valueLogLedgerCatchupStep) bool {
	if dst == nil ||
		dst.indexID == 0 ||
		dst.indexID != src.indexID ||
		src.startCommitSeq != dst.commitSeq+1 ||
		src.oldUserRootID != dst.newUserRootID ||
		src.oldSysRootID != dst.newSysRootID ||
		(dst.delta == nil && dst.coalesced == nil) ||
		(src.delta == nil && src.coalesced == nil) {
		return false
	}
	if dst.coalesced == nil {
		dst.coalesced = newValueLogLedgerCoalescedDeltaFromRefDelta(dst.delta)
		dst.delta = nil
	}
	if src.coalesced != nil {
		if src.coalesced.overflow {
			dst.coalesced.overflow = true
		}
		if src.coalesced.anyNonOrdinary {
			dst.coalesced.anyNonOrdinary = true
		}
		for fileID, se := range src.coalesced.entries {
			cur := dst.coalesced.entries[fileID]
			candMin, ok1 := addInt64Checked(cur.net, se.minPrefix)
			nextNet, ok2 := addInt64Checked(cur.net, se.net)
			if !ok1 || !ok2 {
				dst.coalesced.overflow = true
			} else {
				if candMin < cur.minPrefix {
					cur.minPrefix = candMin
				}
				cur.net = nextNet
			}
			cur.anyRetired = cur.anyRetired || se.anyRetired
			dst.coalesced.entries[fileID] = cur
		}
	} else {
		_ = src.delta.forEachChange(func(fileID uint32, change int64) error {
			if fileID == 0 || change == 0 {
				return nil
			}
			if !isOrdinaryValueLogFileID(fileID) {
				dst.coalesced.anyNonOrdinary = true
				return nil
			}
			cur := dst.coalesced.entries[fileID]
			nextNet, ok := addInt64Checked(cur.net, change)
			if !ok {
				dst.coalesced.overflow = true
			} else {
				if change < 0 {
					cur.anyRetired = true
					if nextNet < cur.minPrefix {
						cur.minPrefix = nextNet
					}
				}
				cur.net = nextNet
			}
			if change < 0 {
				cur.anyRetired = true
			}
			dst.coalesced.entries[fileID] = cur
			return nil
		})
	}
	dst.commitSeq = src.commitSeq
	dst.newUserRootID = src.newUserRootID
	dst.newSysRootID = src.newSysRootID
	dst.entries = len(dst.coalesced.entries)
	return true
}

type valueLogSegmentLedgerStagedRetirement struct {
	lastReachableCommitSeq uint64
	fileID                 uint32
	refs                   uint64
	bytes                  int64
}

type valueLogSegmentLedgerSeed struct {
	totals                 map[uint32]valueLogSegmentTotals
	liveBytesValid         bool
	groupedFrames          map[uint32]map[uint64]valueLogGroupedFrameLive
	groupedFramesValid     bool
	nonOrdinaryRefs        map[uint32]uint64
	nonOrdinaryRefsTracked bool
}

// valueLogSegmentLedger maintains compact O(active_segments) live-reference,
// live-byte, and live-record totals for ordinary value_vlog segments on
// outer-leaf DBs (strictly excluding rewriteLeafLogLaneID via
// isOrdinaryValueLogFileID) with recoverable-horizon retirement staging.
//
// Soundness invariants (mirroring leafGenerationLedger from L6a):
//   - Positive additions (+refs, +bytes, +records) apply immediately on commit
//     activation under durablePublishMu (zero disk I/O).
//   - Negative retirements (-refs, -bytes, -records) decrement visible totals
//     immediately and stage against lastReachableCommitSeq (= prior CommitSeq)
//     so a value_vlog segment never reads 0 live refs/bytes for GC while still
//     reachable from an unretired durable meta-page slot.
//   - minTrackedHistoryCommitSeq records the earliest CommitSeq whose
//     transitions have been witnessed continuously without gaps; GC may only
//     trust staged retirements when minRecoverableCommitSeq >= minTrackedHistoryCommitSeq.
//   - Unenumerated transitions (whole-root drop, cold root replacement, missing
//     or mismatched delta, underflow/overflow) fail closed by setting
//     valid = false so the next maintenance pass re-seeds from one L4 scan.
//   - Grouped value_vlog segments deduplicate physical frame bytes across
//     sibling pointers during reachability scans. Their liveRefs remain exact
//     across every mutation; if a grouped pointer delta arrives while liveRefs
//     stays non-zero, liveBytesValid flips to false (fail closed for
//     CompactStoragePlan live-byte planning while ValueLogGC stays O(segments)).
//   - Persists strictly as a standalone binary metadata file
//     (vlog_seg_ledger.meta) adding 0 leaf_vlog records and 0 value_vlog pointers.
type valueLogSeedScanEntry struct {
	id                  uint64
	indexID             uint64
	baseCommitSeq       uint64
	minPossibleStartSeq uint64
	pinned              bool
	protectCapture      bool
}

type valueLogSeedScanHandle struct {
	ledger *valueLogSegmentLedger
	id     uint64
	once   sync.Once
}

func (h *valueLogSeedScanHandle) pinBasis(indexID, baseCommitSeq uint64) {
	if h == nil || h.ledger == nil || h.id == 0 {
		return
	}
	l := h.ledger
	l.mu.Lock()
	for i := range l.seedScans {
		if l.seedScans[i].id == h.id {
			l.seedScans[i].indexID = indexID
			l.seedScans[i].baseCommitSeq = baseCommitSeq
			l.seedScans[i].pinned = true
			l.seedScans[i].protectCapture = false
			break
		}
	}
	l.mu.Unlock()
}

func (h *valueLogSeedScanHandle) release() {
	if h == nil || h.ledger == nil {
		return
	}
	h.once.Do(func() {
		l := h.ledger
		l.mu.Lock()
		for i := range l.seedScans {
			if l.seedScans[i].id == h.id {
				last := len(l.seedScans) - 1
				l.seedScans[i] = l.seedScans[last]
				l.seedScans[last] = valueLogSeedScanEntry{}
				l.seedScans = l.seedScans[:last]
				break
			}
		}
		if l.seedScanActive.Add(-1) == 0 && l.seedScanActive.Load() == 0 {
			l.catchup.clear()
			l.catchupEntries = 0
			l.catchupRefsOnly = false
			l.seedScans = l.seedScans[:0]
		}
		l.mu.Unlock()
	})
}

// valueLogLedgerCatchupDeque is a bounded circular ring buffer of catch-up
// steps so common head merges and evictions execute in O(1) without shifting
// the remaining suffix under durablePublishMu.
type valueLogLedgerCatchupDeque struct {
	buf  []valueLogLedgerCatchupStep
	head int
	size int
}

func (q *valueLogLedgerCatchupDeque) len() int {
	return q.size
}

func (q *valueLogLedgerCatchupDeque) clear() {
	if q.size > 0 && len(q.buf) > 0 {
		capLen := len(q.buf)
		for i := 0; i < q.size; i++ {
			q.buf[(q.head+i)%capLen] = valueLogLedgerCatchupStep{}
		}
	}
	q.buf = nil
	q.head = 0
	q.size = 0
}

func (q *valueLogLedgerCatchupDeque) at(i int) *valueLogLedgerCatchupStep {
	return &q.buf[(q.head+i)%len(q.buf)]
}

func (q *valueLogLedgerCatchupDeque) pushBack(st valueLogLedgerCatchupStep) {
	if len(q.buf) == 0 {
		q.buf = make([]valueLogLedgerCatchupStep, valueLogSegmentLedgerMaxCatchupSteps)
		q.head = 0
		q.size = 0
	}
	q.buf[(q.head+q.size)%len(q.buf)] = st
	q.size++
}

func (q *valueLogLedgerCatchupDeque) popFront() valueLogLedgerCatchupStep {
	st := q.buf[q.head]
	q.buf[q.head] = valueLogLedgerCatchupStep{}
	q.head = (q.head + 1) % len(q.buf)
	q.size--
	if q.size == 0 {
		q.head = 0
	}
	return st
}

// removeAfterMerge removes index idx+1 after merging at(idx) and at(idx+1)
// into merged. For the common head merge (idx == 0), this writes merged into
// at(1) and advances head in O(1) with zero suffix shifts.
func (q *valueLogLedgerCatchupDeque) replaceMergedPair(idx int, merged valueLogLedgerCatchupStep) {
	if idx == 0 {
		*q.at(1) = merged
		q.popFront()
		return
	}
	if idx <= q.size/2 {
		// Shift the shorter prefix [0..idx-1] right by 1 into [1..idx] and popFront.
		*q.at(idx + 1) = merged
		for k := idx; k > 0; k-- {
			*q.at(k) = *q.at(k - 1)
		}
		q.popFront()
		return
	}
	// Shift the shorter suffix [idx+2..size-1] left by 1 and popBack.
	*q.at(idx) = merged
	for k := idx + 1; k < q.size-1; k++ {
		*q.at(k) = *q.at(k + 1)
	}
	tail := (q.head + q.size - 1) % len(q.buf)
	q.buf[tail] = valueLogLedgerCatchupStep{}
	q.size--
}

type valueLogChunkCacheEntry struct {
	seedEpoch      uint64
	segmentVersion uint64
	fileSize       int64
	chunkBytes     int64
	filePtr        *valuelog.File
	chunks         []int64
}

type valueLogSegmentLedger struct {
	disabled                   atomic.Bool
	seedScanActive             atomic.Int32
	persistMu                  sync.Mutex // lock order: persistMu -> mu
	mu                         sync.RWMutex
	valid                      bool
	liveBytesValid             bool
	dirty                      bool
	version                    uint64
	seedEpoch                  uint64
	nextSegmentVersion         uint64
	loadAttempted              bool
	basis                      valueLogSegmentLedgerBasis
	minTrackedHistoryCommitSeq uint64
	totals                     map[uint32]valueLogSegmentTotals
	groupedFramesValid         bool
	groupedFrames              map[uint32]map[uint64]valueLogGroupedFrameLive
	groupedFramesPeak          map[uint32]int
	groupedFramesTotal         int
	groupedFramesRetainedCap   int
	chunkCache                 map[uint32]valueLogChunkCacheEntry
	chunkCacheBytes            int64
	nonOrdinaryRefsTracked     bool
	nonOrdinaryRefs            map[uint32]uint64
	staged                     []valueLogSegmentLedgerStagedRetirement
	catchup                    valueLogLedgerCatchupDeque
	catchupEntries             int
	catchupRefsOnly            bool
	nextSeedScanID             uint64
	seedScans                  []valueLogSeedScanEntry
}

func (l *valueLogSegmentLedger) bumpSegmentVersionLocked() uint64 {
	l.nextSegmentVersion++
	return l.nextSegmentVersion
}

func (l *valueLogSegmentLedger) assignFreshSegmentVersionsLocked(totals map[uint32]valueLogSegmentTotals) {
	for fileID, t := range totals {
		t.segmentVersion = l.bumpSegmentVersionLocked()
		totals[fileID] = t
	}
}

func (l *valueLogSegmentLedger) clearChunkCacheLocked() {
	l.chunkCache = nil
	l.chunkCacheBytes = 0
}

func (l *valueLogSegmentLedger) deleteChunkCacheEntryLocked(fileID uint32) {
	if len(l.chunkCache) == 0 {
		return
	}
	if ce, ok := l.chunkCache[fileID]; ok {
		l.chunkCacheBytes -= int64(len(ce.chunks)) * 8
		if l.chunkCacheBytes < 0 {
			l.chunkCacheBytes = 0
		}
		delete(l.chunkCache, fileID)
	}
}

func (l *valueLogSegmentLedger) clearGroupedFramesLocked() {
	l.groupedFramesValid = false
	l.groupedFrames = nil
	l.groupedFramesPeak = nil
	l.groupedFramesTotal = 0
	l.groupedFramesRetainedCap = 0
}

func (l *valueLogSegmentLedger) deleteGroupedFramesLocked(fileID uint32) {
	if len(l.groupedFrames) == 0 {
		return
	}
	if seg, ok := l.groupedFrames[fileID]; ok {
		l.groupedFramesTotal -= len(seg)
		if l.groupedFramesTotal < 0 {
			l.groupedFramesTotal = 0
		}
		delete(l.groupedFrames, fileID)
	}
	if peak, ok := l.groupedFramesPeak[fileID]; ok {
		l.groupedFramesRetainedCap -= peak
		if l.groupedFramesRetainedCap < 0 {
			l.groupedFramesRetainedCap = 0
		}
		delete(l.groupedFramesPeak, fileID)
	}
}

func (l *valueLogSegmentLedger) setGroupedFramesFromSeedLocked(valid bool, frames map[uint32]map[uint64]valueLogGroupedFrameLive, total int) {
	if !valid {
		l.clearGroupedFramesLocked()
		return
	}
	l.groupedFramesValid = true
	l.groupedFrames = frames
	l.groupedFramesTotal = total
	if len(frames) == 0 {
		l.groupedFramesPeak = nil
		l.groupedFramesRetainedCap = 0
		return
	}
	peaks := make(map[uint32]int, len(frames))
	retained := 0
	for fid, seg := range frames {
		peaks[fid] = len(seg)
		retained += len(seg)
	}
	l.groupedFramesPeak = peaks
	l.groupedFramesRetainedCap = retained
}

func (l *valueLogSegmentLedger) maybeShrinkGroupedFrameMapLocked(fileID uint32, seg map[uint64]valueLogGroupedFrameLive) {
	if len(seg) == 0 {
		l.deleteGroupedFramesLocked(fileID)
		return
	}
	peak := l.groupedFramesPeak[fileID]
	if peak < valueLogSegmentLedgerGroupedShrinkMinPeak || len(seg)*4 > peak {
		return
	}
	rebuilt := make(map[uint64]valueLogGroupedFrameLive, len(seg))
	for off, fr := range seg {
		rebuilt[off] = fr
	}
	l.groupedFrames[fileID] = rebuilt
	l.groupedFramesRetainedCap -= peak - len(rebuilt)
	if l.groupedFramesRetainedCap < len(rebuilt) {
		l.groupedFramesRetainedCap = len(rebuilt)
	}
	l.groupedFramesPeak[fileID] = len(rebuilt)
}

func (l *valueLogSegmentLedger) invalidateGroupedAndLiveBytesLocked() {
	l.liveBytesValid = false
	l.clearGroupedFramesLocked()
	l.clearChunkCacheLocked()
}

func (l *valueLogSegmentLedger) beginSeedScanTracker() *valueLogSeedScanHandle {
	return l.beginSeedScanInternal(true)
}

func (l *valueLogSegmentLedger) beginSeedScanInternal(protectCapture bool) *valueLogSeedScanHandle {
	if l == nil || l.disabled.Load() {
		return nil
	}
	l.mu.Lock()
	l.nextSeedScanID++
	id := l.nextSeedScanID
	var minStart uint64
	if n := l.catchup.len(); n > 0 {
		minStart = l.catchup.at(n-1).commitSeq + 1
	}
	l.seedScans = append(l.seedScans, valueLogSeedScanEntry{
		id:                  id,
		minPossibleStartSeq: minStart,
		protectCapture:      protectCapture,
	})
	l.seedScanActive.Add(1)
	l.mu.Unlock()
	return &valueLogSeedScanHandle{ledger: l, id: id}
}

func (l *valueLogSegmentLedger) beginSeedScan() func() {
	h := l.beginSeedScanInternal(false)
	if h == nil {
		return func() {}
	}
	return h.release
}

func (l *valueLogSegmentLedger) isCatchupBoundaryProtectedLocked(step valueLogLedgerCatchupStep, includeTentative bool) bool {
	for _, s := range l.seedScans {
		if s.pinned {
			if step.indexID == s.indexID && step.startCommitSeq == s.baseCommitSeq+1 {
				return true
			}
		} else if includeTentative && s.protectCapture {
			if s.minPossibleStartSeq == 0 || step.startCommitSeq >= s.minPossibleStartSeq {
				return true
			}
		}
	}
	return false
}

func (l *valueLogSegmentLedger) noteCatchupGap() {
	if l == nil || l.seedScanActive.Load() == 0 {
		return
	}
	l.mu.Lock()
	if l.seedScanActive.Load() > 0 {
		// Clear the stale prefix before the gap, but keep recording commits
		// after the gap so newer concurrent seed scans can still catch up.
		l.catchup.clear()
		l.catchupEntries = 0
		l.catchupRefsOnly = false
	}
	l.mu.Unlock()
}

var valueLogSegmentLedgers sync.Map // map[weak.Pointer[DB]]*valueLogSegmentLedger

func newValueLogSegmentLedger() *valueLogSegmentLedger {
	return &valueLogSegmentLedger{}
}

func (db *DB) valueLogSegmentLedger() *valueLogSegmentLedger {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return nil
	}
	key := weak.Make(db)
	if v, ok := valueLogSegmentLedgers.Load(key); ok {
		return v.(*valueLogSegmentLedger)
	}
	l := newValueLogSegmentLedger()
	v, existed := valueLogSegmentLedgers.LoadOrStore(key, l)
	if !existed {
		runtime.AddCleanup(db, func(k weak.Pointer[DB]) {
			valueLogSegmentLedgers.Delete(k)
		}, key)
	}
	return v.(*valueLogSegmentLedger)
}

func (db *DB) existingValueLogSegmentLedger() *valueLogSegmentLedger {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return nil
	}
	v, ok := valueLogSegmentLedgers.Load(weak.Make(db))
	if !ok {
		return nil
	}
	return v.(*valueLogSegmentLedger)
}

func (db *DB) detachValueLogSegmentLedger() {
	if db == nil {
		return
	}
	valueLogSegmentLedgers.Delete(weak.Make(db))
}

func (db *DB) valueLogSegmentLedgerPath() string {
	if db == nil || db.dir == "" {
		return ""
	}
	return filepath.Join(db.dir, valueLogSegmentLedgerFileName)
}

func captureValueLogSegmentLedgerBasis(snap *Snapshot) (valueLogSegmentLedgerBasis, bool) {
	if snap == nil || snap.state == nil || snap.idx == nil {
		return valueLogSegmentLedgerBasis{}, false
	}
	inc, err := captureValueLogRefIncarnation(snap.idx)
	if err != nil {
		return valueLogSegmentLedgerBasis{}, false
	}
	return valueLogSegmentLedgerBasis{
		commitSeq:        snap.state.CommitSeq,
		userRootPageID:   snap.state.RootPageID,
		systemRootPageID: snap.state.SystemRootPageID,
		incarnation:      inc,
	}, true
}

func captureValueLogSegmentLedgerBasisForIdx(idx *indexGen, commitSeq, userRoot, systemRoot uint64) (valueLogSegmentLedgerBasis, bool) {
	if idx == nil {
		return valueLogSegmentLedgerBasis{}, false
	}
	inc, err := captureValueLogRefIncarnation(idx)
	if err != nil {
		return valueLogSegmentLedgerBasis{}, false
	}
	return valueLogSegmentLedgerBasis{
		commitSeq:        commitSeq,
		userRootPageID:   userRoot,
		systemRootPageID: systemRoot,
		incarnation:      inc,
	}, true
}

func cloneValueLogSegmentTotalsMap(src map[uint32]valueLogSegmentTotals) map[uint32]valueLogSegmentTotals {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[uint32]valueLogSegmentTotals, len(src))
	for id, t := range src {
		dst[id] = t
	}
	return dst
}

func (l *valueLogSegmentLedger) ensureLoaded(db *DB, expected valueLogSegmentLedgerBasis) {
	if l == nil || db == nil {
		return
	}
	l.mu.RLock()
	attempted := l.loadAttempted
	l.mu.RUnlock()
	if attempted {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.loadAttempted {
		return
	}
	l.loadAttempted = true
	if l.valid {
		return
	}
	path := db.valueLogSegmentLedgerPath()
	if path == "" {
		return
	}
	f, err := os.Open(path)
	if err != nil {
		return
	}
	data, err := io.ReadAll(io.LimitReader(f, valueLogSegmentLedgerMaxDiskBytes+1))
	_ = f.Close()
	if err != nil || len(data) == 0 || len(data) > valueLogSegmentLedgerMaxDiskBytes {
		return
	}
	basis, minTracked, liveBytesValid, nonOrdinaryZero, totals, staged, err := decodeValueLogSegmentLedgerWithFlags(data)
	if err != nil {
		return
	}
	if !basis.matchesPersisted(expected) {
		return
	}
	// Restore the current process's live indexID now that commit/roots and
	// physical file identities matched.
	basis.incarnation = expected.incarnation
	// Initialize grouped-frame high-water offsets conservatively from the
	// physical file sizes on disk so append-only grouped inserts after reopen
	// (which always land at ptr.Offset > pre-open fileSize) keep exact liveBytes.
	if len(totals) > 0 {
		var vlogSet *valuelog.Set
		if db.valueLogManager != nil {
			vlogSet = db.valueLogManager.CurrentSetNoRefresh()
		}
		for fileID, t := range totals {
			t.maxGroupedOffset = math.MaxUint64
			if vlogSet != nil {
				if f := vlogSet.Files[fileID]; f != nil {
					if sz := fileSize(f); sz > 0 {
						t.maxGroupedOffset = uint64(sz)
					}
				}
			}
			totals[fileID] = t
		}
		if vlogSet != nil && db.valueLogManager != nil {
			_ = db.valueLogManager.Release(vlogSet)
		}
	}
	l.basis = basis
	l.minTrackedHistoryCommitSeq = minTracked
	l.liveBytesValid = liveBytesValid
	l.assignFreshSegmentVersionsLocked(totals)
	l.totals = totals
	l.clearGroupedFramesLocked()
	l.clearChunkCacheLocked()
	l.nonOrdinaryRefsTracked = nonOrdinaryZero
	l.nonOrdinaryRefs = nil
	l.staged = staged
	l.valid = true
	l.dirty = false
	l.seedEpoch++
	l.version++
}

// reconcileValueLogSegmentLedgerOnOpen validates any persisted sidecar against
// the recovered durable frontier before WAL replay or new commits can run.
// Stale or corrupt sidecars are removed immediately so a new commit history
// reusing an abandoned commitSeq/root pair cannot resurrect an old ledger.
func (db *DB) reconcileValueLogSegmentLedgerOnOpen(gen *indexGen) {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog || gen == nil {
		return
	}
	l := db.valueLogSegmentLedger()
	if l == nil {
		return
	}
	basis, ok := captureValueLogSegmentLedgerBasisForIdx(gen, db.meta.CommitSeq, db.meta.UserRootPageID, db.meta.SystemRootPageID)
	if !ok {
		if path := db.valueLogSegmentLedgerPath(); path != "" {
			_ = os.Remove(path)
		}
		l.mu.Lock()
		l.loadAttempted = true
		l.mu.Unlock()
		return
	}
	l.ensureLoaded(db, basis)
	l.mu.RLock()
	valid := l.valid
	l.mu.RUnlock()
	if !valid {
		if path := db.valueLogSegmentLedgerPath(); path != "" {
			_ = os.Remove(path)
		}
	}
}

func (l *valueLogSegmentLedger) resetInvalidLocked() {
	l.valid = false
	l.liveBytesValid = false
	l.dirty = false
	l.basis = valueLogSegmentLedgerBasis{}
	l.minTrackedHistoryCommitSeq = 0
	clear(l.totals)
	l.clearGroupedFramesLocked()
	l.clearChunkCacheLocked()
	l.nonOrdinaryRefsTracked = false
	l.nonOrdinaryRefs = nil
	l.staged = l.staged[:0]
	l.seedEpoch++
	l.version++
}

func (l *valueLogSegmentLedger) invalidate() {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.resetInvalidLocked()
	l.mu.Unlock()
}

func (l *valueLogSegmentLedger) isValidFor(basis valueLogSegmentLedgerBasis) bool {
	if l == nil {
		return false
	}
	l.mu.RLock()
	ok := l.valid && l.basis.matchesLive(basis)
	l.mu.RUnlock()
	return ok
}

func cleanValueLogSegmentTotalsForSeed(totals map[uint32]valueLogSegmentTotals, liveBytesValid bool) (map[uint32]valueLogSegmentTotals, bool) {
	clean := make(map[uint32]valueLogSegmentTotals, len(totals))
	for fileID, t := range totals {
		if fileID == 0 || !isOrdinaryValueLogFileID(fileID) {
			continue
		}
		if t.liveRefs == 0 {
			continue
		}
		if liveBytesValid && (t.liveBytes < 0 || t.liveRecords < 0) {
			liveBytesValid = false
		}
		if !liveBytesValid {
			t.liveBytes = 0
			t.liveRecords = 0
		}
		if t.maxGroupedOffset == 0 {
			// Unknown high-water offset on a pre-existing live segment: fail
			// closed on subsequent grouped additions unless a scan or disk
			// file-size probe established the exact high-water mark.
			t.maxGroupedOffset = math.MaxUint64
		}
		clean[fileID] = t
	}
	return clean, liveBytesValid
}

func (l *valueLogSegmentLedger) seed(basis valueLogSegmentLedgerBasis, totals map[uint32]valueLogSegmentTotals, liveBytesValid bool) {
	if l == nil || l.disabled.Load() {
		return
	}
	clean, liveBytesValid := cleanValueLogSegmentTotalsForSeed(totals, liveBytesValid)
	l.mu.Lock()
	l.seedLocked(basis, clean, liveBytesValid)
	l.mu.Unlock()
}

func cleanGroupedFramesForSeed(src map[uint32]map[uint64]valueLogGroupedFrameLive, valid bool, cleanTotals map[uint32]valueLogSegmentTotals) (map[uint32]map[uint64]valueLogGroupedFrameLive, int, bool) {
	if !valid {
		return nil, 0, false
	}
	if len(src) == 0 {
		return nil, 0, true
	}
	out := make(map[uint32]map[uint64]valueLogGroupedFrameLive, len(src))
	total := 0
	for fileID, seg := range src {
		if fileID == 0 || !isOrdinaryValueLogFileID(fileID) || len(seg) == 0 {
			continue
		}
		if _, exists := cleanTotals[fileID]; !exists {
			continue
		}
		segCopy := make(map[uint64]valueLogGroupedFrameLive, len(seg))
		for off, fr := range seg {
			if off < 4 || fr.liveRefs == 0 || fr.recordLen == 0 {
				return nil, 0, false
			}
			total++
			if total > valueLogSegmentLedgerMaxGroupedFrames {
				return nil, 0, false
			}
			segCopy[off] = fr
		}
		if len(segCopy) > 0 {
			out[fileID] = segCopy
		}
	}
	return out, total, true
}

func cleanNonOrdinaryRefsForSeed(src map[uint32]uint64, tracked bool) (map[uint32]uint64, bool) {
	if !tracked {
		return nil, false
	}
	if len(src) == 0 {
		return nil, true
	}
	out := make(map[uint32]uint64, len(src))
	for fileID, cnt := range src {
		if fileID == 0 || cnt == 0 || isOrdinaryValueLogFileID(fileID) {
			continue
		}
		out[fileID] = cnt
	}
	if len(out) == 0 {
		return nil, true
	}
	return out, true
}

func (l *valueLogSegmentLedger) seedLocked(basis valueLogSegmentLedgerBasis, clean map[uint32]valueLogSegmentTotals, liveBytesValid bool) {
	// Never overwrite a valid ledger that has already advanced past this scan's
	// basis on the same physical index incarnation; also preserve staged
	// retirement history when a refs-only seed arrives for the exact same basis
	// (or don't downgrade a liveBytesValid ledger with a refs-only seed).
	if l.valid && l.basis.incarnation.samePhysical(basis.incarnation) {
		if l.basis.commitSeq > basis.commitSeq {
			return
		}
		if l.basis.commitSeq == basis.commitSeq &&
			l.basis.userRootPageID == basis.userRootPageID &&
			l.basis.systemRootPageID == basis.systemRootPageID {
			if l.liveBytesValid && !liveBytesValid {
				return
			}
			// Same basis upgrade (e.g. refs-only -> liveBytesValid) preserves
			// minTrackedHistoryCommitSeq and staged retirements.
			l.loadAttempted = true
			l.liveBytesValid = liveBytesValid
			l.assignFreshSegmentVersionsLocked(clean)
			l.totals = clean
			l.clearGroupedFramesLocked()
			l.clearChunkCacheLocked()
			l.nonOrdinaryRefsTracked = false
			l.nonOrdinaryRefs = nil
			l.dirty = true
			l.seedEpoch++
			l.version++
			return
		}
	}
	l.loadAttempted = true
	l.valid = true
	l.liveBytesValid = liveBytesValid
	l.dirty = true
	l.basis = basis
	l.minTrackedHistoryCommitSeq = basis.commitSeq
	l.assignFreshSegmentVersionsLocked(clean)
	l.totals = clean
	l.clearGroupedFramesLocked()
	l.clearChunkCacheLocked()
	l.nonOrdinaryRefsTracked = false
	l.nonOrdinaryRefs = nil
	l.staged = l.staged[:0]
	l.seedEpoch++
	l.version++
}

func (l *valueLogSegmentLedger) seedAndCatchUp(
	seedBasis valueLogSegmentLedgerBasis,
	totals map[uint32]valueLogSegmentTotals,
	liveBytesValid bool,
	viewIdx *indexGen,
	viewCommitSeq, viewUserRootID, viewSysRootID uint64,
) bool {
	return l.seedAndCatchUpWithRecoverable(
		seedBasis, totals, liveBytesValid,
		0, nil,
		viewIdx, viewCommitSeq, viewUserRootID, viewSysRootID,
	)
}

// seedAndCatchUpWithRecoverable seeds the ledger at seedBasis, optionally
// recording recoverable-only segments scanned across an older durable slot
// (minRecoverableCommitSeq < seedBasis.commitSeq), and when concurrent commits
// advanced the live root while the scan ran, replays the contiguous in-memory
// catch-up deltas captured during beginSeedScan so the ledger converges cleanly
// to the current live view under continuous write traffic.
//
// Caller must hold db.durablePublishMu.
func (l *valueLogSegmentLedger) seedAndCatchUpWithRecoverable(
	seedBasis valueLogSegmentLedgerBasis,
	totals map[uint32]valueLogSegmentTotals,
	liveBytesValid bool,
	minRecoverableCommitSeq uint64,
	recoverableOnlyFileIDs []uint32,
	viewIdx *indexGen,
	viewCommitSeq, viewUserRootID, viewSysRootID uint64,
) bool {
	return l.seedAndCatchUpWithDetails(
		seedBasis,
		valueLogSegmentLedgerSeed{
			totals:         totals,
			liveBytesValid: liveBytesValid,
		},
		minRecoverableCommitSeq,
		recoverableOnlyFileIDs,
		viewIdx,
		viewCommitSeq,
		viewUserRootID,
		viewSysRootID,
	)
}

func (l *valueLogSegmentLedger) seedAndCatchUpWithDetails(
	seedBasis valueLogSegmentLedgerBasis,
	seed valueLogSegmentLedgerSeed,
	minRecoverableCommitSeq uint64,
	recoverableOnlyFileIDs []uint32,
	viewIdx *indexGen,
	viewCommitSeq, viewUserRootID, viewSysRootID uint64,
) bool {
	if l == nil || l.disabled.Load() || viewIdx == nil {
		return false
	}
	if viewIdx.id != seedBasis.incarnation.indexID {
		return false
	}
	if viewCommitSeq < seedBasis.commitSeq {
		return false
	}
	if viewCommitSeq == seedBasis.commitSeq &&
		(viewUserRootID != seedBasis.userRootPageID || viewSysRootID != seedBasis.systemRootPageID) {
		return false
	}
	clean, liveBytesValid := cleanValueLogSegmentTotalsForSeed(seed.totals, seed.liveBytesValid)
	cleanGrouped, cleanGroupedTotal, cleanGroupedValid := cleanGroupedFramesForSeed(seed.groupedFrames, seed.groupedFramesValid && liveBytesValid, clean)
	cleanNonOrd, cleanNonOrdTracked := cleanNonOrdinaryRefsForSeed(seed.nonOrdinaryRefs, seed.nonOrdinaryRefsTracked)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.valid && l.basis.incarnation.samePhysical(seedBasis.incarnation) && l.basis.commitSeq >= viewCommitSeq {
		wantUpgrade := (!l.liveBytesValid && liveBytesValid) ||
			(l.basis.commitSeq == viewCommitSeq &&
				l.basis.userRootPageID == viewUserRootID &&
				l.basis.systemRootPageID == viewSysRootID &&
				((!l.groupedFramesValid && cleanGroupedValid) || (!l.nonOrdinaryRefsTracked && cleanNonOrdTracked)))
		if !wantUpgrade {
			// If a GC scan also discovered full recoverable coverage back to an
			// older durable slot (minRecoverableCommitSeq < l.minTrackedHistoryCommitSeq),
			// allow extending history downward once the chain to viewCommitSeq is validated.
			canExtendHistory := minRecoverableCommitSeq > 0 &&
				minRecoverableCommitSeq < seedBasis.commitSeq &&
				(l.minTrackedHistoryCommitSeq == 0 || minRecoverableCommitSeq < l.minTrackedHistoryCommitSeq) &&
				l.basis.commitSeq == viewCommitSeq &&
				l.basis.userRootPageID == viewUserRootID &&
				l.basis.systemRootPageID == viewSysRootID
			if !canExtendHistory {
				return false
			}
		}
	}

	var startIdx, endIdx int
	if viewCommitSeq > seedBasis.commitSeq {
		if l.catchup.len() == 0 {
			return false
		}
		// Verify a gap-free contiguous chain from seedBasis.commitSeq -> viewCommitSeq.
		startIdx = -1
		for i := 0; i < l.catchup.len(); i++ {
			if l.catchup.at(i).startCommitSeq == seedBasis.commitSeq+1 {
				startIdx = i
				break
			}
		}
		if startIdx < 0 {
			return false
		}
		expectSeq := seedBasis.commitSeq + 1
		expectUser := seedBasis.userRootPageID
		expectSys := seedBasis.systemRootPageID
		endIdx = startIdx
		for i := startIdx; i < l.catchup.len(); i++ {
			st := *l.catchup.at(i)
			if st.startCommitSeq > viewCommitSeq {
				break
			}
			if st.indexID != seedBasis.incarnation.indexID ||
				st.startCommitSeq != expectSeq ||
				st.commitSeq < st.startCommitSeq ||
				st.commitSeq > viewCommitSeq ||
				st.oldUserRootID != expectUser ||
				st.oldSysRootID != expectSys ||
				(st.delta == nil && st.coalesced == nil) {
				return false
			}
			expectSeq = st.commitSeq + 1
			expectUser = st.newUserRootID
			expectSys = st.newSysRootID
			endIdx = i + 1
			if st.commitSeq == viewCommitSeq {
				break
			}
		}
		if expectSeq != viewCommitSeq+1 || expectUser != viewUserRootID || expectSys != viewSysRootID {
			return false
		}
	}

	// Save prior valid state in case a replayed delta unexpectedly fails closed.
	prevValid := l.valid
	prevLiveBytesValid := l.liveBytesValid
	prevDirty := l.dirty
	prevBasis := l.basis
	prevMinTracked := l.minTrackedHistoryCommitSeq
	prevTotals := l.totals
	prevGroupedFramesValid := l.groupedFramesValid
	prevGroupedFrames := l.groupedFrames
	prevGroupedFramesPeak := l.groupedFramesPeak
	prevGroupedFramesTotal := l.groupedFramesTotal
	prevGroupedFramesRetainedCap := l.groupedFramesRetainedCap
	prevChunkCache := l.chunkCache
	prevChunkCacheBytes := l.chunkCacheBytes
	prevNonOrdinaryTracked := l.nonOrdinaryRefsTracked
	prevNonOrdinaryRefs := l.nonOrdinaryRefs
	prevStaged := l.staged
	prevSeedEpoch := l.seedEpoch
	restorePrev := func() {
		if !prevValid {
			return
		}
		l.valid = prevValid
		l.liveBytesValid = prevLiveBytesValid
		l.dirty = prevDirty
		l.basis = prevBasis
		l.minTrackedHistoryCommitSeq = prevMinTracked
		l.totals = prevTotals
		l.groupedFramesValid = prevGroupedFramesValid
		l.groupedFrames = prevGroupedFrames
		l.groupedFramesPeak = prevGroupedFramesPeak
		l.groupedFramesTotal = prevGroupedFramesTotal
		l.groupedFramesRetainedCap = prevGroupedFramesRetainedCap
		l.chunkCache = prevChunkCache
		l.chunkCacheBytes = prevChunkCacheBytes
		l.nonOrdinaryRefsTracked = prevNonOrdinaryTracked
		l.nonOrdinaryRefs = prevNonOrdinaryRefs
		l.staged = prevStaged
		l.seedEpoch = prevSeedEpoch
	}

	// Preserve existing pre-seedBasis retirement history when upgrading an
	// already-valid ledger on the same physical incarnation.
	nextMinTracked := seedBasis.commitSeq
	var nextStaged []valueLogSegmentLedgerStagedRetirement
	if prevValid && prevBasis.incarnation.samePhysical(seedBasis.incarnation) &&
		prevMinTracked > 0 && prevMinTracked < seedBasis.commitSeq &&
		prevBasis.commitSeq >= seedBasis.commitSeq {
		nextMinTracked = prevMinTracked
		for _, s := range prevStaged {
			if s.lastReachableCommitSeq < seedBasis.commitSeq {
				nextStaged = append(nextStaged, s)
			}
		}
	}

	// If a recoverable-root scan also proved exact reachability back to
	// minRecoverableCommitSeq < seedBasis.commitSeq, record any
	// recoverable-only segments behind seedBasis.commitSeq-1 so ValueLogGC can
	// immediately use the O(segments) ledger fast path even before the older
	// durable slot advances.
	if minRecoverableCommitSeq > 0 && minRecoverableCommitSeq < seedBasis.commitSeq && minRecoverableCommitSeq < nextMinTracked {
		candidateStaged := append([]valueLogSegmentLedgerStagedRetirement(nil), nextStaged...)
		lastRec := seedBasis.commitSeq - 1
		for _, fid := range recoverableOnlyFileIDs {
			if fid == 0 || !isOrdinaryValueLogFileID(fid) {
				continue
			}
			if _, liveNow := clean[fid]; liveNow {
				continue
			}
			candidateStaged = append(candidateStaged, valueLogSegmentLedgerStagedRetirement{
				lastReachableCommitSeq: lastRec,
				fileID:                 fid,
				refs:                   1,
			})
		}
		if len(candidateStaged) > valueLogSegmentLedgerMaxStagedTotal {
			candidateStaged = collapseValueLogSegmentLedgerStaged(candidateStaged)
		}
		if len(candidateStaged) <= valueLogSegmentLedgerMaxStagedTotal {
			nextMinTracked = minRecoverableCommitSeq
			nextStaged = candidateStaged
		}
	}

	// When a refs-only GC scan matches an already-valid ledger at the exact
	// verified live basis (even if concurrent writes advanced the ledger during
	// the scan), replay the validated deltas against the scan totals in
	// temporary state so segments live at seedBasis and retired before a newer
	// seed are properly staged before lowering minTrackedHistoryCommitSeq,
	// without replacing current live totals or liveBytesValid.
	if !liveBytesValid && prevValid && prevBasis.incarnation.samePhysical(seedBasis.incarnation) &&
		prevBasis.commitSeq == viewCommitSeq &&
		prevBasis.userRootPageID == viewUserRootID &&
		prevBasis.systemRootPageID == viewSysRootID {
		if nextMinTracked >= prevMinTracked {
			return false
		}
		tmp := &valueLogSegmentLedger{
			valid:                      true,
			liveBytesValid:             false,
			basis:                      seedBasis,
			minTrackedHistoryCommitSeq: nextMinTracked,
			totals:                     clean,
			staged:                     append([]valueLogSegmentLedgerStagedRetirement(nil), nextStaged...),
		}
		for i := startIdx; i < endIdx; i++ {
			tmp.replayCatchupStepLocked(*l.catchup.at(i))
			if !tmp.valid {
				return false
			}
		}
		if tmp.basis.commitSeq != viewCommitSeq ||
			tmp.basis.userRootPageID != viewUserRootID ||
			tmp.basis.systemRootPageID != viewSysRootID {
			return false
		}
		mergedStaged := append([]valueLogSegmentLedgerStagedRetirement(nil), tmp.staged...)
		for _, s := range prevStaged {
			if s.lastReachableCommitSeq >= seedBasis.commitSeq {
				mergedStaged = append(mergedStaged, s)
			}
		}
		if len(mergedStaged) > valueLogSegmentLedgerMaxStagedTotal {
			mergedStaged = collapseValueLogSegmentLedgerStaged(mergedStaged)
		}
		if len(mergedStaged) <= valueLogSegmentLedgerMaxStagedTotal {
			l.minTrackedHistoryCommitSeq = nextMinTracked
			l.staged = mergedStaged
			l.dirty = true
			l.version++
			return true
		}
		return false
	}

	l.loadAttempted = true
	l.valid = true
	l.liveBytesValid = liveBytesValid
	l.dirty = true
	l.basis = seedBasis
	l.minTrackedHistoryCommitSeq = nextMinTracked
	l.assignFreshSegmentVersionsLocked(clean)
	l.totals = clean
	l.setGroupedFramesFromSeedLocked(cleanGroupedValid, cleanGrouped, cleanGroupedTotal)
	l.clearChunkCacheLocked()
	l.nonOrdinaryRefsTracked = cleanNonOrdTracked
	l.nonOrdinaryRefs = cleanNonOrd
	l.staged = nextStaged
	l.seedEpoch++
	l.version++

	for i := startIdx; i < endIdx; i++ {
		l.replayCatchupStepLocked(*l.catchup.at(i))
		if !l.valid {
			restorePrev()
			return false
		}
	}
	if !l.valid ||
		l.basis.commitSeq != viewCommitSeq ||
		l.basis.userRootPageID != viewUserRootID ||
		l.basis.systemRootPageID != viewSysRootID {
		restorePrev()
		return false
	}
	// If we attempted an in-place upgrade at the exact same commitSeq purely
	// to add groupedFrames or nonOrdinaryRefs and replay downgraded
	// liveBytesValid (e.g. due to coalesced catch-up steps), keep the existing
	// stronger liveBytesValid state.
	if prevValid && prevLiveBytesValid && !l.liveBytesValid &&
		prevBasis.incarnation.samePhysical(l.basis.incarnation) &&
		prevBasis.commitSeq == l.basis.commitSeq &&
		prevBasis.userRootPageID == l.basis.userRootPageID &&
		prevBasis.systemRootPageID == l.basis.systemRootPageID {
		restorePrev()
		return false
	}
	if prevValid && prevBasis.incarnation.samePhysical(seedBasis.incarnation) &&
		prevMinTracked > 0 && prevMinTracked < seedBasis.commitSeq &&
		prevBasis.commitSeq > seedBasis.commitSeq &&
		l.minTrackedHistoryCommitSeq <= prevMinTracked {
		// Conservatively merge any prior staged retirements at >= seedBasis.commitSeq
		// (e.g., recoverable-only segments staged at G-1 by a concurrent GC seed at G > S)
		// that were absent from both the stale audit snapshot at S and the replayed deltas.
		var extraStaged []valueLogSegmentLedgerStagedRetirement
		for _, s := range prevStaged {
			if s.lastReachableCommitSeq >= seedBasis.commitSeq {
				extraStaged = append(extraStaged, s)
			}
		}
		if len(extraStaged) > 0 {
			merged := append(append([]valueLogSegmentLedgerStagedRetirement(nil), l.staged...), extraStaged...)
			if len(merged) > valueLogSegmentLedgerMaxStagedTotal {
				merged = collapseValueLogSegmentLedgerStaged(merged)
			}
			if len(merged) > valueLogSegmentLedgerMaxStagedTotal {
				restorePrev()
				return false
			}
			l.staged = merged
		}
	}
	return true
}

func (l *valueLogSegmentLedger) isValid() bool {
	if l == nil || l.disabled.Load() {
		return false
	}
	l.mu.RLock()
	valid := l.valid
	l.mu.RUnlock()
	return valid
}

func (l *valueLogSegmentLedger) ensureLoadedForDB(db *DB) {
	if l == nil || l.disabled.Load() || db == nil {
		return
	}
	l.mu.RLock()
	loaded := l.loadAttempted
	l.mu.RUnlock()
	if loaded {
		return
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		return
	}
	basis, ok := captureValueLogSegmentLedgerBasis(snap)
	_ = snap.Close()
	if ok {
		l.ensureLoaded(db, basis)
	}
}

func (l *valueLogSegmentLedger) lookupReferencedSet(db *DB, basis valueLogSegmentLedgerBasis) (map[uint32]struct{}, bool) {
	if l == nil || l.disabled.Load() {
		return nil, false
	}
	l.ensureLoaded(db, basis)
	l.mu.RLock()
	defer l.mu.RUnlock()
	if !l.valid || !l.basis.matchesLive(basis) {
		return nil, false
	}
	refs := make(map[uint32]struct{}, len(l.totals))
	for fileID, t := range l.totals {
		if t.liveRefs > 0 && isOrdinaryValueLogFileID(fileID) {
			refs[fileID] = struct{}{}
		}
	}
	return refs, true
}

// lookupAllValuePtrReferencedSet returns the exact set of ALL ValuePtr-referenced
// value-log file IDs (both ordinary lanes and any reserved/non-ordinary lane)
// when nonOrdinaryRefsTracked is true. Callers can use this to prove an absent
// ResourceOuterLeafLog or ResourceOuterLeafPack has zero surviving ValuePtrs.
func (l *valueLogSegmentLedger) lookupAllValuePtrReferencedSet(db *DB, basis valueLogSegmentLedgerBasis) (map[uint32]struct{}, bool) {
	if l == nil || l.disabled.Load() {
		return nil, false
	}
	l.ensureLoaded(db, basis)
	l.mu.RLock()
	defer l.mu.RUnlock()
	if !l.valid || !l.nonOrdinaryRefsTracked || !l.basis.matchesLive(basis) {
		return nil, false
	}
	refs := make(map[uint32]struct{}, len(l.totals)+len(l.nonOrdinaryRefs))
	for fileID, t := range l.totals {
		if t.liveRefs > 0 && isOrdinaryValueLogFileID(fileID) {
			refs[fileID] = struct{}{}
		}
	}
	for fileID, cnt := range l.nonOrdinaryRefs {
		if cnt > 0 {
			refs[fileID] = struct{}{}
		}
	}
	return refs, true
}

func (l *valueLogSegmentLedger) lookupPlanTotals(db *DB, basis valueLogSegmentLedgerBasis, vlogSet *valuelog.Set) (
	refs map[uint32]struct{},
	liveBytes map[uint32]int64,
	liveCopyBytes map[uint32]int64,
	ok bool,
) {
	refs, liveBytes, liveCopyBytes, _, _, ok = l.lookupChunkPlanTotals(db, basis, vlogSet)
	return refs, liveBytes, liveCopyBytes, ok
}

func (l *valueLogSegmentLedger) lookupChunkPlanTotals(db *DB, basis valueLogSegmentLedgerBasis, vlogSet *valuelog.Set) (
	refs map[uint32]struct{},
	liveBytes map[uint32]int64,
	liveCopyBytes map[uint32]int64,
	segmentVersions map[uint32]uint64,
	seedEpoch uint64,
	ok bool,
) {
	if l == nil || l.disabled.Load() {
		return nil, nil, nil, nil, 0, false
	}
	l.ensureLoaded(db, basis)
	l.mu.RLock()
	defer l.mu.RUnlock()
	if !l.valid || !l.liveBytesValid || !l.basis.matchesLive(basis) {
		return nil, nil, nil, nil, 0, false
	}
	refs = make(map[uint32]struct{}, len(l.totals))
	liveBytes = make(map[uint32]int64, len(l.totals))
	liveCopyBytes = make(map[uint32]int64, len(l.totals))
	segmentVersions = make(map[uint32]uint64, len(l.totals))
	for fileID, t := range l.totals {
		if t.liveRefs == 0 || !isOrdinaryValueLogFileID(fileID) {
			continue
		}
		if vlogSet != nil {
			f := vlogSet.Files[fileID]
			if f == nil || (f.File == nil && !f.IsRemote()) || f.IsZombie.Load() {
				return nil, nil, nil, nil, 0, false
			}
		}
		refs[fileID] = struct{}{}
		liveBytes[fileID] = t.liveBytes
		copyBytes := t.liveBytes - 4*t.liveRecords
		if copyBytes < 0 {
			copyBytes = 0
		}
		liveCopyBytes[fileID] = copyBytes
		segmentVersions[fileID] = t.segmentVersion
	}
	return refs, liveBytes, liveCopyBytes, segmentVersions, l.seedEpoch, true
}

// resolveMultiChunkLiveBytes resolves exact per-chunk live bytes for as many
// target multi-chunk files as possible without reading leaf_vlog while keeping
// ledger read-lock hold times strictly bounded so foreground commits are never
// blocked:
//  1. Unchanged sealed segments already in l.chunkCache are captured as
//     immutable slice references in O(len(targets)) under RLock and aggregated
//     into out after releasing the lock.
//  2. Uncached pure-grouped segments with <= valueLogSegmentLedgerMaxGroupedLockCapture
//     frames are copied one segment at a time under brief per-segment RLocks,
//     aggregated into out off the lock, and stored in l.chunkCache so subsequent
//     plans resolve them via Path 1 in O(1).
//  3. Any segment whose version changed, is ungrouped/uncached, or exceeds the
//     per-lock capture cap is returned in remaining for the existing snapshot
//     scan (which then populates l.chunkCache for subsequent O(1) hits).
func (l *valueLogSegmentLedger) resolveMultiChunkLiveBytes(
	seedEpoch uint64,
	expectedSegmentVersions map[uint32]uint64,
	targets map[uint32]struct{},
	files map[uint32]*valuelog.File,
	chunkBytes int64,
	out map[valueLogChunkKey]int64,
) (remaining map[uint32]struct{}, ok bool) {
	if l == nil || l.disabled.Load() || len(targets) == 0 {
		return nil, true
	}
	chunkBytes = normalizeValueLogRewriteChunkBytes(chunkBytes)

	type cachedSummary struct {
		fileID uint32
		chunks []int64
	}
	var cachedHits []cachedSummary
	var groupedCandidates []uint32
	addRemaining := func(fileID uint32) {
		if remaining == nil {
			remaining = make(map[uint32]struct{}, len(targets))
		}
		remaining[fileID] = struct{}{}
	}

	// Phase A: O(len(targets)) metadata & immutable chunkCache capture under RLock.
	l.mu.RLock()
	if !l.valid || !l.liveBytesValid || l.seedEpoch != seedEpoch {
		l.mu.RUnlock()
		return nil, false
	}
	for fileID := range targets {
		f := files[fileID]
		size := fileSize(f)
		if f == nil || size <= 0 {
			continue
		}
		wantVer, hasVer := expectedSegmentVersions[fileID]
		t, exists := l.totals[fileID]
		if !hasVer || !exists || t.liveRefs == 0 || t.segmentVersion != wantVer {
			addRemaining(fileID)
			continue
		}
		// Path 1: Immutable chunkCache summary hit (covers both previously
		// scanned ungrouped segments AND previously resolved grouped segments).
		if ce, cached := l.chunkCache[fileID]; cached &&
			ce.seedEpoch == seedEpoch &&
			ce.segmentVersion == wantVer &&
			ce.fileSize == size &&
			ce.chunkBytes == chunkBytes &&
			ce.filePtr == f {
			cachedHits = append(cachedHits, cachedSummary{fileID: fileID, chunks: ce.chunks})
			continue
		}
		// Path 2 candidate: pure-grouped segment with bounded frame map.
		if l.groupedFramesValid {
			segFrames := l.groupedFrames[fileID]
			if t.liveRecords == int64(len(segFrames)) && len(segFrames) <= valueLogSegmentLedgerMaxGroupedLockCapture {
				groupedCandidates = append(groupedCandidates, fileID)
				continue
			}
		}
		addRemaining(fileID)
	}
	l.mu.RUnlock()

	// Phase B: Aggregate immutable cached summaries off the ledger lock.
	for _, hit := range cachedHits {
		for idx, live := range hit.chunks {
			if live != 0 {
				out[valueLogChunkKey{fileID: hit.fileID, chunkOffset: int64(idx) * chunkBytes}] = live
			}
		}
	}

	// Phase C: Capture bounded pure-grouped segments one per brief RLock,
	// aggregate off the lock, and cache compact chunk summaries for future O(1) hits.
	if len(groupedCandidates) > 0 {
		slices.Sort(groupedCandidates)
		type capturedFrame struct {
			off       uint64
			recordLen uint32
		}
		var scratch []capturedFrame
		var cacheableTargets map[uint32]struct{}
		for _, fileID := range groupedCandidates {
			wantVer := expectedSegmentVersions[fileID]
			scratch = scratch[:0]
			captured := false
			validOffsets := true
			l.mu.RLock()
			if !l.valid || !l.liveBytesValid || l.seedEpoch != seedEpoch {
				l.mu.RUnlock()
				return nil, false
			}
			if l.groupedFramesValid {
				t, exists := l.totals[fileID]
				segFrames := l.groupedFrames[fileID]
				if exists && t.liveRefs > 0 && t.segmentVersion == wantVer &&
					t.liveRecords == int64(len(segFrames)) &&
					len(segFrames) <= valueLogSegmentLedgerMaxGroupedLockCapture {
					if cap(scratch) < len(segFrames) {
						scratch = make([]capturedFrame, 0, len(segFrames))
					}
					for off, fr := range segFrames {
						if off < 4 || off-4 > math.MaxInt64 {
							validOffsets = false
							break
						}
						scratch = append(scratch, capturedFrame{off: off, recordLen: fr.recordLen})
					}
					captured = validOffsets
				}
			}
			l.mu.RUnlock()
			if !captured {
				addRemaining(fileID)
				continue
			}
			for _, fr := range scratch {
				chunkOffset := (int64(fr.off-4) / chunkBytes) * chunkBytes
				out[valueLogChunkKey{fileID: fileID, chunkOffset: chunkOffset}] += int64(fr.recordLen) + 4
			}
			if cacheableTargets == nil {
				cacheableTargets = make(map[uint32]struct{}, len(groupedCandidates))
			}
			cacheableTargets[fileID] = struct{}{}
		}
		if len(cacheableTargets) > 0 {
			l.storeMultiChunkCacheEntries(seedEpoch, cacheableTargets, expectedSegmentVersions, files, chunkBytes, out)
		}
	}
	return remaining, true
}

func (l *valueLogSegmentLedger) storeMultiChunkCacheEntries(
	seedEpoch uint64,
	scannedTargets map[uint32]struct{},
	expectedSegmentVersions map[uint32]uint64,
	files map[uint32]*valuelog.File,
	chunkBytes int64,
	liveByChunk map[valueLogChunkKey]int64,
) {
	if l == nil || l.disabled.Load() || len(scannedTargets) == 0 {
		return
	}
	chunkBytes = normalizeValueLogRewriteChunkBytes(chunkBytes)
	if chunkBytes <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.valid || !l.liveBytesValid || l.seedEpoch != seedEpoch {
		return
	}
	if l.chunkCache == nil {
		l.chunkCache = make(map[uint32]valueLogChunkCacheEntry, len(scannedTargets))
	}
	for fileID := range scannedTargets {
		f := files[fileID]
		size := fileSize(f)
		if f == nil || size <= 0 {
			continue
		}
		wantVer, hasVer := expectedSegmentVersions[fileID]
		t, exists := l.totals[fileID]
		if !hasVer || !exists || t.liveRefs == 0 || t.segmentVersion != wantVer {
			continue
		}
		nChunks64 := (size-1)/chunkBytes + 1
		if nChunks64 <= 0 || nChunks64 > valueLogSegmentLedgerMaxChunkCacheEntryChunks {
			// Refuse to allocate an unbounded dense slice for tiny chunk widths
			// or extreme chunk counts; remove any stale cache entry for fileID.
			l.deleteChunkCacheEntryLocked(fileID)
			continue
		}
		entryBytes := nChunks64 * 8
		if entryBytes > valueLogSegmentLedgerMaxChunkCacheBytes {
			l.deleteChunkCacheEntryLocked(fileID)
			continue
		}
		l.deleteChunkCacheEntryLocked(fileID)
		for len(l.chunkCache) >= valueLogSegmentLedgerMaxChunkCacheFiles ||
			(len(l.chunkCache) > 0 && l.chunkCacheBytes+entryBytes > valueLogSegmentLedgerMaxChunkCacheBytes) {
			for evictID := range l.chunkCache {
				l.deleteChunkCacheEntryLocked(evictID)
				break
			}
		}
		chunks := make([]int64, int(nChunks64))
		for idx := 0; idx < len(chunks); idx++ {
			chunks[idx] = liveByChunk[valueLogChunkKey{fileID: fileID, chunkOffset: int64(idx) * chunkBytes}]
		}
		l.chunkCache[fileID] = valueLogChunkCacheEntry{
			seedEpoch:      seedEpoch,
			segmentVersion: t.segmentVersion,
			fileSize:       size,
			chunkBytes:     chunkBytes,
			filePtr:        f,
			chunks:         chunks,
		}
		l.chunkCacheBytes += entryBytes
	}
}

func (l *valueLogSegmentLedger) lookupGCLiveAndRecoverable(
	db *DB,
	basis valueLogSegmentLedgerBasis,
	vlogSet *valuelog.Set,
	minRecoverableCommitSeq uint64,
	allMatchVisible bool,
	dryRun bool,
) (live map[uint32]struct{}, recoverable map[uint32]struct{}, ok bool) {
	if l == nil || l.disabled.Load() {
		return nil, nil, false
	}
	l.ensureLoaded(db, basis)
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.valid || !l.basis.matchesLive(basis) {
		return nil, nil, false
	}
	live = make(map[uint32]struct{}, len(l.totals))
	for fileID, t := range l.totals {
		if t.liveRefs == 0 || !isOrdinaryValueLogFileID(fileID) {
			continue
		}
		if vlogSet != nil {
			if f := vlogSet.Files[fileID]; f == nil || (f.File == nil && !f.IsRemote()) || f.IsZombie.Load() {
				return nil, nil, false
			}
		}
		live[fileID] = struct{}{}
	}
	if allMatchVisible {
		if !dryRun && basis.commitSeq > 0 {
			l.drainStagedBeforeLocked(basis.commitSeq)
		}
		recoverable = make(map[uint32]struct{}, len(live))
		for fileID := range live {
			recoverable[fileID] = struct{}{}
		}
		return live, recoverable, true
	}
	if minRecoverableCommitSeq == 0 || minRecoverableCommitSeq < l.minTrackedHistoryCommitSeq {
		// Uncovered older durable slot exists prior to when ledger history began.
		return nil, nil, false
	}
	recoverable = make(map[uint32]struct{}, len(live)+len(l.staged))
	for fileID := range live {
		recoverable[fileID] = struct{}{}
	}
	for _, s := range l.staged {
		if s.fileID == 0 || !isOrdinaryValueLogFileID(s.fileID) || (s.refs == 0 && s.bytes <= 0) {
			continue
		}
		if s.lastReachableCommitSeq >= minRecoverableCommitSeq {
			recoverable[s.fileID] = struct{}{}
		}
	}
	if !dryRun {
		l.drainStagedBeforeLocked(minRecoverableCommitSeq)
	}
	return live, recoverable, true
}

func (l *valueLogSegmentLedger) drainStagedBeforeLocked(oldestRecoverable uint64) {
	if oldestRecoverable == 0 {
		return
	}
	kept := l.staged[:0]
	changed := false
	for _, s := range l.staged {
		if s.lastReachableCommitSeq < oldestRecoverable {
			changed = true
			continue
		}
		kept = append(kept, s)
	}
	l.staged = kept
	if oldestRecoverable > l.minTrackedHistoryCommitSeq {
		l.minTrackedHistoryCommitSeq = oldestRecoverable
		changed = true
	}
	if changed {
		l.dirty = true
		l.version++
	}
}

func (l *valueLogSegmentLedger) stageRetirementLocked(lastReachableCommitSeq uint64, fileID uint32, refs uint64, bytes int64) bool {
	if fileID == 0 || !isOrdinaryValueLogFileID(fileID) || (refs == 0 && bytes <= 0) {
		return true
	}
	for i := range l.staged {
		if l.staged[i].fileID == fileID && l.staged[i].lastReachableCommitSeq == lastReachableCommitSeq {
			if refs <= math.MaxUint64-l.staged[i].refs {
				l.staged[i].refs += refs
			} else {
				l.staged[i].refs = math.MaxUint64
			}
			if bytes > 0 && bytes <= math.MaxInt64-l.staged[i].bytes {
				l.staged[i].bytes += bytes
			}
			return true
		}
	}
	l.staged = append(l.staged, valueLogSegmentLedgerStagedRetirement{
		lastReachableCommitSeq: lastReachableCommitSeq,
		fileID:                 fileID,
		refs:                   refs,
		bytes:                  bytes,
	})
	if len(l.staged) > valueLogSegmentLedgerMaxStagedTotal {
		l.staged = collapseValueLogSegmentLedgerStaged(l.staged)
		if len(l.staged) > valueLogSegmentLedgerMaxStagedTotal {
			l.resetInvalidLocked()
			return false
		}
	}
	return true
}

func collapseValueLogSegmentLedgerStaged(staged []valueLogSegmentLedgerStagedRetirement) []valueLogSegmentLedgerStagedRetirement {
	if len(staged) == 0 {
		return nil
	}
	byFile := make(map[uint32]valueLogSegmentLedgerStagedRetirement, len(staged))
	for _, s := range staged {
		if s.fileID == 0 || !isOrdinaryValueLogFileID(s.fileID) || (s.refs == 0 && s.bytes <= 0) {
			continue
		}
		cur, exists := byFile[s.fileID]
		if !exists {
			byFile[s.fileID] = s
			continue
		}
		// Sound conservative compaction: take max(lastReachableCommitSeq) so
		// retention is never shortened.
		if s.lastReachableCommitSeq > cur.lastReachableCommitSeq {
			cur.lastReachableCommitSeq = s.lastReachableCommitSeq
		}
		if s.refs <= math.MaxUint64-cur.refs {
			cur.refs += s.refs
		} else {
			cur.refs = math.MaxUint64
		}
		if s.bytes > 0 && s.bytes <= math.MaxInt64-cur.bytes {
			cur.bytes += s.bytes
		}
		byFile[s.fileID] = cur
	}
	out := make([]valueLogSegmentLedgerStagedRetirement, 0, len(byFile))
	for _, s := range byFile {
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b valueLogSegmentLedgerStagedRetirement) int {
		if c := cmp.Compare(a.lastReachableCommitSeq, b.lastReachableCommitSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.fileID, b.fileID)
	})
	return out
}

// advanceIncarnation re-anchors a valid ledger across a physical index.db swap
// (such as online vacuum) that preserves every logical value-log reference,
// byte count, and staged retirement without changing logical KV state.
func (l *valueLogSegmentLedger) advanceIncarnation(
	oldIndexID uint64,
	oldCommitSeq, oldUserRootID, oldSysRootID uint64,
	newBasis valueLogSegmentLedgerBasis,
) bool {
	if l == nil || l.disabled.Load() {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// Any concurrent seed scan against the previous physical index incarnation
	// cannot replay deltas across an index swap.
	if l.catchup.len() > 0 || l.catchupEntries > 0 || l.catchupRefsOnly {
		l.catchup.clear()
		l.catchupEntries = 0
		l.catchupRefsOnly = false
	}
	if !l.valid {
		return false
	}
	if oldIndexID == 0 || !newBasis.incarnation.valid() ||
		l.basis.incarnation.indexID != oldIndexID ||
		l.basis.commitSeq != oldCommitSeq ||
		l.basis.userRootPageID != oldUserRootID ||
		l.basis.systemRootPageID != oldSysRootID ||
		(newBasis.commitSeq != oldCommitSeq && newBasis.commitSeq != oldCommitSeq+1) {
		l.resetInvalidLocked()
		return false
	}
	l.basis = newBasis
	l.dirty = true
	l.version++
	return true
}

func (db *DB) advanceValueLogSegmentLedgerAfterVacuumLocked(
	oldIndexID uint64,
	oldState, newState *DBState,
	nextIncarnation valueLogRefIncarnation,
) bool {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return false
	}
	l := db.existingValueLogSegmentLedger()
	if l == nil {
		return false
	}
	if oldState == nil || newState == nil {
		l.invalidate()
		return false
	}
	return l.advanceIncarnation(
		oldIndexID,
		oldState.CommitSeq,
		oldState.RootPageID,
		oldState.SystemRootPageID,
		valueLogSegmentLedgerBasis{
			commitSeq:        newState.CommitSeq,
			userRootPageID:   newState.RootPageID,
			systemRootPageID: newState.SystemRootPageID,
			incarnation:      nextIncarnation,
		},
	)
}

// advanceValueLogSegmentLedgerLocked advances the outer-leaf value_vlog segment
// ledger in commit order under durablePublishMu (zero disk I/O).
func (db *DB) advanceValueLogSegmentLedgerLocked(
	idx *indexGen,
	oldUserRootID, oldSysRootID uint64,
	newUserRootID, newSysRootID uint64,
	commitSeq uint64,
	delta *valueLogRefDelta,
) {
	l := db.existingValueLogSegmentLedger()
	if l == nil {
		return
	}
	recording := l.seedScanActive.Load() > 0
	if !recording {
		l.mu.RLock()
		valid := l.valid
		sameIndex := idx != nil && l.basis.incarnation.indexID == idx.id
		l.mu.RUnlock()
		if !valid {
			return
		}
		if !sameIndex || delta == nil {
			l.invalidate()
			return
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seedScanActive.Load() > 0 {
		if idx == nil || delta == nil {
			// Gap in the delta stream: drop the discontinuous prefix but keep
			// recording subsequent commits so newer seed scans can still catch up.
			l.catchup.clear()
			l.catchupEntries = 0
			l.catchupRefsOnly = false
		} else {
			estExact := delta.estimatedLedgerCatchupEntries()
			estRefs := delta.estimatedLedgerCatchupRefEntries()
			includeBytes := estExact <= valueLogSegmentLedgerMaxCatchupEntries
			estEntries := estExact
			if !includeBytes {
				estEntries = estRefs
			}
			// Under entry-budget pressure, strip byte detail incrementally from
			// oldest buffered steps forward so recent steps retain exact byte
			// detail for concurrent compaction-audit seeds.
			if l.catchupEntries+estEntries > valueLogSegmentLedgerMaxCatchupEntries {
				for i := 0; i < l.catchup.len() && l.catchupEntries+estEntries > valueLogSegmentLedgerMaxCatchupEntries; i++ {
					st := l.catchup.at(i)
					if st.delta != nil && st.delta.bytesExact {
						prev := st.entries
						st.delta.stripByteDetailsForLedgerCatchup()
						re := st.delta.estimatedLedgerCatchupRefEntries()
						st.entries = re
						l.catchupEntries = l.catchupEntries - prev + re
					}
				}
				if includeBytes && l.catchupEntries+estEntries > valueLogSegmentLedgerMaxCatchupEntries {
					includeBytes = false
					estEntries = estRefs
				}
			}
			// Coalesce oldest contiguous unprotected steps before evicting so
			// cold GC scans survive arbitrarily many concurrent commits while
			// preserving exact byte detail in the recent suffix and keeping
			// memory strictly O(active_segments).
			if estEntries > valueLogSegmentLedgerMaxCatchupEntries {
				l.catchup.clear()
				l.catchupEntries = 0
			} else {
				newStep := valueLogLedgerCatchupStep{
					indexID:        idx.id,
					startCommitSeq: commitSeq,
					commitSeq:      commitSeq,
					oldUserRootID:  oldUserRootID,
					oldSysRootID:   oldSysRootID,
					newUserRootID:  newUserRootID,
					newSysRootID:   newSysRootID,
					delta:          delta.cloneForLedgerCatchup(includeBytes),
					entries:        estEntries,
				}
				coalesceUnderCaps := func(includeTentative bool) {
					for l.catchup.len() >= 2 && (l.catchup.len() >= valueLogSegmentLedgerMaxCatchupSteps || l.catchupEntries+estEntries > valueLogSegmentLedgerMaxCatchupEntries) {
						mergeIdx := -1
						for i := 0; i < l.catchup.len()-1; i++ {
							if l.isCatchupBoundaryProtectedLocked(*l.catchup.at(i + 1), includeTentative) {
								continue
							}
							mergeIdx = i
							break
						}
						if mergeIdx < 0 {
							break
						}
						firstPtr := l.catchup.at(mergeIdx)
						second := *l.catchup.at(mergeIdx + 1)
						prevEntries := firstPtr.entries + second.entries
						mergedEntries, canMerge := preflightCoalesceValueLogLedgerCatchupSteps(*firstPtr, second)
						if !canMerge {
							break
						}
						nextTotal := l.catchupEntries - prevEntries + mergedEntries
						if mergedEntries > valueLogSegmentLedgerMaxCatchupEntries || (nextTotal > l.catchupEntries && nextTotal > valueLogSegmentLedgerMaxCatchupEntries) {
							break
						}
						if !coalesceValueLogLedgerCatchupSteps(firstPtr, second) {
							break
						}
						merged := *firstPtr
						l.catchup.replaceMergedPair(mergeIdx, merged)
						l.catchupEntries = l.catchupEntries - prevEntries + merged.entries
					}
					// Before evicting, try merging the incoming step into the tail
					// in place when its boundary is unprotected and preflight proves
					// continuity + cap compliance; leave tail untouched if rejected.
					if newStep.indexID != 0 && l.catchup.len() >= 1 && (l.catchup.len() >= valueLogSegmentLedgerMaxCatchupSteps || l.catchupEntries+estEntries > valueLogSegmentLedgerMaxCatchupEntries) && !l.isCatchupBoundaryProtectedLocked(newStep, includeTentative) {
						tailPtr := l.catchup.at(l.catchup.len() - 1)
						prevTail := tailPtr.entries
						if mergedEntries, canMerge := preflightCoalesceValueLogLedgerCatchupSteps(*tailPtr, newStep); canMerge {
							nextTotal := l.catchupEntries - prevTail + mergedEntries
							if mergedEntries <= valueLogSegmentLedgerMaxCatchupEntries && nextTotal <= valueLogSegmentLedgerMaxCatchupEntries {
								if coalesceValueLogLedgerCatchupSteps(tailPtr, newStep) {
									l.catchupEntries = l.catchupEntries - prevTail + tailPtr.entries
									newStep.indexID = 0 // consumed into tail
								}
							}
						}
					}
				}
				coalesceUnderCaps(true)
				// If tentative (unpinned) capture protections blocked coalescing
				// and we would otherwise evict a pinned scan's boundary, relax
				// tentative protections first so pinned scans never lose replay.
				if newStep.indexID != 0 && (l.catchup.len() >= valueLogSegmentLedgerMaxCatchupSteps || l.catchupEntries+estEntries > valueLogSegmentLedgerMaxCatchupEntries) {
					coalesceUnderCaps(false)
				}
				if newStep.indexID != 0 {
					for l.catchup.len() > 0 && (l.catchup.len() >= valueLogSegmentLedgerMaxCatchupSteps || l.catchupEntries+estEntries > valueLogSegmentLedgerMaxCatchupEntries) {
						evicted := l.catchup.popFront()
						l.catchupEntries -= evicted.entries
					}
					if l.catchupEntries < 0 {
						l.catchupEntries = 0
					}
					l.catchupEntries += estEntries
					l.catchup.pushBack(newStep)
				} else if l.catchupEntries > valueLogSegmentLedgerMaxCatchupEntries {
					l.catchup.clear()
					l.catchupEntries = 0
				}
			}
		}
	}
	if !l.valid {
		return
	}
	if idx == nil || delta == nil {
		l.resetInvalidLocked()
		return
	}
	l.applyDeltaLocked(idx.id, oldUserRootID, oldSysRootID, newUserRootID, newSysRootID, commitSeq, delta)
}

func (l *valueLogSegmentLedger) replayCatchupStepLocked(st valueLogLedgerCatchupStep) {
	if st.coalesced != nil {
		l.applyCoalescedCatchupStepLocked(st)
		return
	}
	l.applyDeltaLocked(
		st.indexID,
		st.oldUserRootID, st.oldSysRootID,
		st.newUserRootID, st.newSysRootID,
		st.commitSeq, st.delta,
	)
}

func (l *valueLogSegmentLedger) applyCoalescedCatchupStepLocked(st valueLogLedgerCatchupStep) {
	if !l.valid {
		return
	}
	if st.indexID == 0 ||
		l.basis.incarnation.indexID != st.indexID ||
		st.coalesced == nil ||
		st.coalesced.overflow ||
		st.startCommitSeq != l.basis.commitSeq+1 ||
		st.commitSeq < st.startCommitSeq ||
		st.oldUserRootID != l.basis.userRootPageID ||
		st.oldSysRootID != l.basis.systemRootPageID {
		l.resetInvalidLocked()
		return
	}
	// Validate every coalesced segment transition for underflow/overflow before
	// mutating l.totals.
	for fileID, entry := range st.coalesced.entries {
		if fileID == 0 || !isOrdinaryValueLogFileID(fileID) {
			continue
		}
		cur := l.totals[fileID].liveRefs
		if entry.minPrefix < 0 && cur < absNegInt64(entry.minPrefix) {
			l.resetInvalidLocked()
			return
		}
		if entry.net > 0 {
			if uint64(entry.net) > math.MaxUint64-cur {
				l.resetInvalidLocked()
				return
			}
		} else if entry.net < 0 {
			if absNegInt64(entry.net) > cur {
				l.resetInvalidLocked()
				return
			}
		}
	}
	if l.totals == nil && len(st.coalesced.entries) > 0 {
		l.totals = make(map[uint32]valueLogSegmentTotals, len(st.coalesced.entries))
	}
	lastReachable := st.commitSeq - 1
	for fileID, entry := range st.coalesced.entries {
		if fileID == 0 || !isOrdinaryValueLogFileID(fileID) {
			continue
		}
		cur := l.totals[fileID]
		if entry.net > 0 {
			cur.liveRefs += uint64(entry.net)
		} else if entry.net < 0 {
			cur.liveRefs -= absNegInt64(entry.net)
		}
		cur.liveBytes = 0
		cur.liveRecords = 0
		cur.segmentVersion = l.bumpSegmentVersionLocked()
		l.deleteChunkCacheEntryLocked(fileID)
		if cur.liveRefs == 0 {
			delete(l.totals, fileID)
			l.deleteGroupedFramesLocked(fileID)
		} else {
			l.totals[fileID] = cur
		}
		if entry.anyRetired {
			// Sound conservative bound: every commit c in [startCommitSeq..commitSeq]
			// has lastReachableCommitSeq = c - 1 <= commitSeq - 1.
			if !l.stageRetirementLocked(lastReachable, fileID, 1, 0) {
				return
			}
		}
	}
	l.invalidateGroupedAndLiveBytesLocked()
	if st.coalesced.anyNonOrdinary {
		l.nonOrdinaryRefsTracked = false
		l.nonOrdinaryRefs = nil
	}
	l.basis.commitSeq = st.commitSeq
	l.basis.userRootPageID = st.newUserRootID
	l.basis.systemRootPageID = st.newSysRootID
	l.dirty = true
	l.version++
}

func (l *valueLogSegmentLedger) applyDeltaLocked(
	indexID uint64,
	oldUserRootID, oldSysRootID uint64,
	newUserRootID, newSysRootID uint64,
	commitSeq uint64,
	delta *valueLogRefDelta,
) {
	if !l.valid {
		return
	}
	if indexID == 0 || l.basis.incarnation.indexID != indexID {
		l.resetInvalidLocked()
		return
	}
	if commitSeq == l.basis.commitSeq {
		if newUserRootID == l.basis.userRootPageID && newSysRootID == l.basis.systemRootPageID {
			return
		}
		l.resetInvalidLocked()
		return
	}
	if commitSeq != l.basis.commitSeq+1 ||
		oldUserRootID != l.basis.userRootPageID ||
		oldSysRootID != l.basis.systemRootPageID {
		l.resetInvalidLocked()
		return
	}
	// No-op root transition: preserve totals and advance basis.
	if newUserRootID == oldUserRootID && newSysRootID == oldSysRootID {
		l.basis.commitSeq = commitSeq
		l.dirty = true
		l.version++
		return
	}

	// Collect ordinary value_vlog ref deltas (+ then -) and optional
	// non-ordinary ref deltas (when nonOrdinaryRefsTracked is active).
	var addRefs, retRefs map[uint32]uint64
	var nonOrdAdd, nonOrdRet map[uint32]uint64
	overflow := false
	nonOrdOverflow := false
	_ = delta.forEachChange(func(fileID uint32, change int64) error {
		if fileID == 0 || change == 0 {
			return nil
		}
		if !isOrdinaryValueLogFileID(fileID) {
			if !l.nonOrdinaryRefsTracked {
				return nil
			}
			if change > 0 {
				if nonOrdAdd == nil {
					nonOrdAdd = make(map[uint32]uint64, 2)
				}
				u := uint64(change)
				if u > math.MaxUint64-nonOrdAdd[fileID] {
					nonOrdOverflow = true
					return nil
				}
				nonOrdAdd[fileID] += u
			} else {
				if nonOrdRet == nil {
					nonOrdRet = make(map[uint32]uint64, 2)
				}
				u := absNegInt64(change)
				if u > math.MaxUint64-nonOrdRet[fileID] {
					nonOrdOverflow = true
					return nil
				}
				nonOrdRet[fileID] += u
			}
			return nil
		}
		if change > 0 {
			if addRefs == nil {
				addRefs = make(map[uint32]uint64, 4)
			}
			u := uint64(change)
			if u > math.MaxUint64-addRefs[fileID] {
				overflow = true
				return nil
			}
			addRefs[fileID] += u
		} else {
			if retRefs == nil {
				retRefs = make(map[uint32]uint64, 4)
			}
			u := absNegInt64(change)
			if u > math.MaxUint64-retRefs[fileID] {
				overflow = true
				return nil
			}
			retRefs[fileID] += u
		}
		return nil
	})
	if overflow {
		l.resetInvalidLocked()
		return
	}

	// Collect ordinary value_vlog byte/record deltas and grouped frame deltas
	// if exact.
	var byteDeltas map[uint32]valueLogByteDelta
	type groupedFrameDeltaItem struct {
		offset uint64
		val    valueLogGroupedFrameDeltaVal
	}
	var groupedDeltas map[uint32][]groupedFrameDeltaItem
	bytesExact := delta.bytesExact && l.liveBytesValid
	if bytesExact {
		_ = delta.forEachByteDelta(func(fileID uint32, d valueLogByteDelta) error {
			if fileID == 0 || !isOrdinaryValueLogFileID(fileID) {
				return nil
			}
			if byteDeltas == nil {
				byteDeltas = make(map[uint32]valueLogByteDelta, 4)
			}
			cur := byteDeltas[fileID]
			if d.hasGrouped {
				cur.hasGrouped = true
			}
			if d.hasGroupedRetire {
				cur.hasGroupedRetire = true
			}
			if d.unknownLen {
				cur.unknownLen = true
			}
			if !cur.unknownLen {
				nextBytes, ok := addInt64Checked(cur.bytes, d.bytes)
				nextRecs, ok2 := addInt64Checked(cur.records, d.records)
				if !ok || !ok2 {
					cur.unknownLen = true
				} else {
					cur.bytes = nextBytes
					cur.records = nextRecs
				}
			}
			byteDeltas[fileID] = cur
			return nil
		})
		_ = delta.forEachGroupedFrameDelta(func(fileID uint32, offset uint64, val valueLogGroupedFrameDeltaVal) error {
			if fileID == 0 || !isOrdinaryValueLogFileID(fileID) {
				return nil
			}
			if groupedDeltas == nil {
				groupedDeltas = make(map[uint32][]groupedFrameDeltaItem, 4)
			}
			groupedDeltas[fileID] = append(groupedDeltas[fileID], groupedFrameDeltaItem{
				offset: offset,
				val:    val,
			})
			return nil
		})
	}

	// Validate negative ref underflows before mutating totals.
	for fileID, dec := range retRefs {
		available := l.totals[fileID].liveRefs + addRefs[fileID]
		if dec > available {
			l.resetInvalidLocked()
			return
		}
	}

	// Apply positive additions first.
	if l.totals == nil && len(addRefs) > 0 {
		l.totals = make(map[uint32]valueLogSegmentTotals, len(addRefs))
	}
	var touchedOrdinary map[uint32]struct{}
	markTouched := func(fileID uint32) {
		if touchedOrdinary == nil {
			touchedOrdinary = make(map[uint32]struct{}, len(addRefs)+len(retRefs)+2)
		}
		touchedOrdinary[fileID] = struct{}{}
	}
	for fileID, inc := range addRefs {
		cur := l.totals[fileID]
		if inc > math.MaxUint64-cur.liveRefs {
			l.resetInvalidLocked()
			return
		}
		cur.liveRefs += inc
		l.totals[fileID] = cur
		markTouched(fileID)
	}

	// Apply negative retirements and stage behind lastReachableCommitSeq.
	lastReachable := l.basis.commitSeq
	for fileID, dec := range retRefs {
		cur := l.totals[fileID]
		cur.liveRefs -= dec
		markTouched(fileID)
		var stagedBytes int64
		if bd, ok := byteDeltas[fileID]; ok && !bd.hasGrouped && !bd.unknownLen && bd.bytes < 0 {
			stagedBytes = -bd.bytes
		}
		if !l.stageRetirementLocked(lastReachable, fileID, dec, stagedBytes) {
			return
		}
		if cur.liveRefs == 0 {
			delete(l.totals, fileID)
			l.deleteGroupedFramesLocked(fileID)
		} else {
			l.totals[fileID] = cur
		}
	}

	// Also mark segments touched by positive pointer additions that netted to
	// zero (e.g. replacing a pointer in one chunk with a same-sized pointer in
	// another chunk of the same sealed segment) so stale chunk summaries are
	// evicted and their monotonic segmentVersion advances.
	_ = delta.forEachPositive(func(fileID uint32, count int64) error {
		if fileID != 0 && count > 0 && isOrdinaryValueLogFileID(fileID) {
			markTouched(fileID)
		}
		return nil
	})
	for fileID := range touchedOrdinary {
		l.deleteChunkCacheEntryLocked(fileID)
		if cur, exists := l.totals[fileID]; exists {
			cur.segmentVersion = l.bumpSegmentVersionLocked()
			l.totals[fileID] = cur
		}
	}

	// Apply non-ordinary ValuePtr ref deltas (fail closed on underflow/overflow
	// without invalidating ordinary totals).
	if l.nonOrdinaryRefsTracked {
		nonOrdOK := !nonOrdOverflow
		if nonOrdOK {
			for fileID, inc := range nonOrdAdd {
				if inc > math.MaxUint64-l.nonOrdinaryRefs[fileID] {
					nonOrdOK = false
					break
				}
			}
		}
		if nonOrdOK {
			for fileID, dec := range nonOrdRet {
				avail := l.nonOrdinaryRefs[fileID] + nonOrdAdd[fileID]
				if dec > avail {
					nonOrdOK = false
					break
				}
			}
		}
		if !nonOrdOK {
			l.nonOrdinaryRefsTracked = false
			l.nonOrdinaryRefs = nil
		} else {
			for fileID, inc := range nonOrdAdd {
				if l.nonOrdinaryRefs == nil {
					l.nonOrdinaryRefs = make(map[uint32]uint64, len(nonOrdAdd))
				}
				l.nonOrdinaryRefs[fileID] += inc
			}
			for fileID, dec := range nonOrdRet {
				next := l.nonOrdinaryRefs[fileID] - dec
				if next == 0 {
					delete(l.nonOrdinaryRefs, fileID)
				} else {
					l.nonOrdinaryRefs[fileID] = next
				}
			}
		}
	}

	// Apply byte/record deltas.
	//  - When l.groupedFramesValid is true, per-frame liveRefs & recordLen
	//    keep exact liveBytes/liveRecords across both grouped adds AND grouped
	//    retirements (bounded by valueLogSegmentLedgerMaxGroupedFrames).
	//  - Otherwise (e.g. cold reopen before first audit seed), append-only
	//    grouped frame additions strictly above cur.maxGroupedOffset preserve
	//    exact liveBytesValid, while grouped retirements fail closed on
	//    liveBytesValid until one audit scan seeds groupedFrames.
	if !delta.bytesExact {
		l.invalidateGroupedAndLiveBytesLocked()
	} else if bytesExact && l.groupedFramesValid {
		failedGrouped := false
		for fileID, bd := range byteDeltas {
			cur, exists := l.totals[fileID]
			if !exists {
				continue
			}
			if bd.unknownLen {
				failedGrouped = true
				break
			}
			nextBytes, ok1 := addInt64Checked(cur.liveBytes, bd.bytes)
			nextRecs, ok2 := addInt64Checked(cur.liveRecords, bd.records)
			if !ok1 || !ok2 {
				failedGrouped = true
				break
			}
			frames := groupedDeltas[fileID]
			if bd.hasGrouped && len(frames) == 0 {
				failedGrouped = true
				break
			}
			for _, item := range frames {
				gd := item.val
				if gd.unknownLen {
					failedGrouped = true
					break
				}
				if gd.refDelta == 0 && !gd.hasAdd {
					continue
				}
				segFrames := l.groupedFrames[fileID]
				curFr, frExists := segFrames[item.offset]
				nextFrRefs, okRef := addInt64Checked(int64(curFr.liveRefs), gd.refDelta)
				if !okRef || nextFrRefs < 0 || nextFrRefs > math.MaxUint32 {
					failedGrouped = true
					break
				}
				if !frExists {
					if nextFrRefs == 0 {
						// Added and retired the exact same new frame within one
						// commit: net 0 live refs, 0 live bytes, 0 records.
						if !gd.hasAdd || gd.recordLen == 0 {
							failedGrouped = true
							break
						}
						continue
					}
					if !gd.hasAdd || gd.recordLen == 0 || l.groupedFramesTotal >= valueLogSegmentLedgerMaxGroupedFrames {
						failedGrouped = true
						break
					}
					if l.groupedFrames == nil {
						l.groupedFrames = make(map[uint32]map[uint64]valueLogGroupedFrameLive, 4)
					}
					if l.groupedFramesPeak == nil {
						l.groupedFramesPeak = make(map[uint32]int, 4)
					}
					if segFrames == nil {
						segFrames = make(map[uint64]valueLogGroupedFrameLive, 16)
						l.groupedFrames[fileID] = segFrames
					}
					segFrames[item.offset] = valueLogGroupedFrameLive{
						liveRefs:  uint32(nextFrRefs),
						recordLen: gd.recordLen,
					}
					l.groupedFramesTotal++
					if len(segFrames) > l.groupedFramesPeak[fileID] {
						growth := len(segFrames) - l.groupedFramesPeak[fileID]
						if l.groupedFramesRetainedCap+growth > valueLogSegmentLedgerMaxGroupedRetainedCap {
							failedGrouped = true
							break
						}
						l.groupedFramesPeak[fileID] = len(segFrames)
						l.groupedFramesRetainedCap += growth
					}
					var okB, okR bool
					nextBytes, okB = addInt64Checked(nextBytes, int64(gd.recordLen)+4)
					nextRecs, okR = addInt64Checked(nextRecs, 1)
					if !okB || !okR {
						failedGrouped = true
						break
					}
					cur.hasGrouped = true
					if item.offset > cur.maxGroupedOffset {
						cur.maxGroupedOffset = item.offset
					}
				} else {
					if gd.hasAdd && gd.recordLen != 0 && gd.recordLen != curFr.recordLen {
						failedGrouped = true
						break
					}
					if nextFrRefs == 0 {
						var okB, okR bool
						nextBytes, okB = addInt64Checked(nextBytes, -(int64(curFr.recordLen) + 4))
						nextRecs, okR = addInt64Checked(nextRecs, -1)
						if !okB || !okR {
							failedGrouped = true
							break
						}
						delete(segFrames, item.offset)
						l.groupedFramesTotal--
						if l.groupedFramesTotal < 0 {
							l.groupedFramesTotal = 0
						}
						if len(segFrames) == 0 {
							l.deleteGroupedFramesLocked(fileID)
						}
					} else {
						curFr.liveRefs = uint32(nextFrRefs)
						segFrames[item.offset] = curFr
					}
				}
			}
			if !failedGrouped {
				if segFrames, ok := l.groupedFrames[fileID]; ok {
					l.maybeShrinkGroupedFrameMapLocked(fileID, segFrames)
				}
			}
			if failedGrouped || nextBytes < 0 || nextRecs < 0 {
				failedGrouped = true
				break
			}
			cur.liveBytes = nextBytes
			cur.liveRecords = nextRecs
			l.totals[fileID] = cur
		}
		if failedGrouped {
			l.invalidateGroupedAndLiveBytesLocked()
		}
	} else if bytesExact {
		for fileID, bd := range byteDeltas {
			cur, exists := l.totals[fileID]
			if !exists {
				// liveRefs reached 0; removing the segment is exact even if grouped.
				continue
			}
			if bd.hasGroupedRetire || bd.unknownLen {
				cur.hasGrouped = cur.hasGrouped || bd.hasGrouped
				cur.liveBytes = 0
				cur.liveRecords = 0
				l.totals[fileID] = cur
				l.liveBytesValid = false
				continue
			}
			addBytes := bd.bytes
			addRecs := bd.records
			newMaxGroupedOffset := cur.maxGroupedOffset
			if frames := groupedDeltas[fileID]; len(frames) > 0 {
				prevMax := cur.maxGroupedOffset
				validGroupedAdds := true
				for _, item := range frames {
					gd := item.val
					if gd.unknownLen || !gd.hasAdd || gd.recordLen == 0 || item.offset <= prevMax {
						// Frame offset is not strictly above the segment's
						// high-water mark, so it may alias an already-counted
						// physical frame. Fail closed for liveBytesValid.
						validGroupedAdds = false
						break
					}
					var ok1, ok2 bool
					addBytes, ok1 = addInt64Checked(addBytes, int64(gd.recordLen)+4)
					addRecs, ok2 = addInt64Checked(addRecs, 1)
					if !ok1 || !ok2 {
						validGroupedAdds = false
						break
					}
					if item.offset > newMaxGroupedOffset {
						newMaxGroupedOffset = item.offset
					}
				}
				if !validGroupedAdds {
					cur.hasGrouped = true
					cur.liveBytes = 0
					cur.liveRecords = 0
					l.totals[fileID] = cur
					l.liveBytesValid = false
					continue
				}
				cur.hasGrouped = true
			} else if bd.hasGrouped {
				// Grouped mutation without recorded append-only frames.
				cur.hasGrouped = true
				cur.liveBytes = 0
				cur.liveRecords = 0
				l.totals[fileID] = cur
				l.liveBytesValid = false
				continue
			}
			nextBytes, ok1 := addInt64Checked(cur.liveBytes, addBytes)
			nextRecs, ok2 := addInt64Checked(cur.liveRecords, addRecs)
			if !ok1 || !ok2 || nextBytes < 0 || nextRecs < 0 {
				l.liveBytesValid = false
				continue
			}
			cur.liveBytes = nextBytes
			cur.liveRecords = nextRecs
			cur.maxGroupedOffset = newMaxGroupedOffset
			l.totals[fileID] = cur
		}
	}

	l.basis.commitSeq = commitSeq
	l.basis.userRootPageID = newUserRootID
	l.basis.systemRootPageID = newSysRootID
	l.dirty = true
	l.version++
}

func addInt64Checked(a, b int64) (int64, bool) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, false
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, false
	}
	return a + b, true
}

func (db *DB) persistValueLogSegmentLedger() {
	if db == nil || db.readOnly || db.dir == "" || !db.indexOuterLeavesInValueLog {
		return
	}
	l := db.existingValueLogSegmentLedger()
	if l == nil {
		return
	}
	path := db.valueLogSegmentLedgerPath()
	// Lock order: persistMu -> mu. Serialize snapshot, atomic write, and
	// version-guarded dirty-clear so concurrent callers can never overwrite a
	// newer persisted file or drop pending dirty state.
	l.persistMu.Lock()
	defer l.persistMu.Unlock()
	l.mu.Lock()
	if !l.valid {
		l.mu.Unlock()
		_ = os.Remove(path)
		return
	}
	if !l.dirty {
		l.mu.Unlock()
		return
	}
	basis := l.basis
	snapVersion := l.version
	minTracked := l.minTrackedHistoryCommitSeq
	liveBytesValid := l.liveBytesValid
	nonOrdinaryZero := l.nonOrdinaryRefsTracked && len(l.nonOrdinaryRefs) == 0
	totals := cloneValueLogSegmentTotalsMap(l.totals)
	staged := append([]valueLogSegmentLedgerStagedRetirement(nil), l.staged...)
	l.mu.Unlock()

	blob, ok := encodeValueLogSegmentLedgerWithFlags(basis, minTracked, liveBytesValid, nonOrdinaryZero, totals, staged)
	if !ok {
		return
	}
	if err := atomicfile.WriteNoSync(path, blob, 0o600); err != nil {
		db.reportError(err)
		return
	}
	l.mu.Lock()
	if l.valid && l.version == snapVersion && l.basis.matchesPersisted(basis) {
		l.dirty = false
	}
	l.mu.Unlock()
}

func encodeValueLogSegmentLedger(
	basis valueLogSegmentLedgerBasis,
	minTracked uint64,
	liveBytesValid bool,
	totals map[uint32]valueLogSegmentTotals,
	staged []valueLogSegmentLedgerStagedRetirement,
) ([]byte, bool) {
	return encodeValueLogSegmentLedgerWithFlags(basis, minTracked, liveBytesValid, false, totals, staged)
}

func encodeValueLogSegmentLedgerWithFlags(
	basis valueLogSegmentLedgerBasis,
	minTracked uint64,
	liveBytesValid bool,
	nonOrdinaryZero bool,
	totals map[uint32]valueLogSegmentTotals,
	staged []valueLogSegmentLedgerStagedRetirement,
) ([]byte, bool) {
	if !basis.incarnation.valid() {
		return nil, false
	}
	type segEntry struct {
		fileID uint32
		totals valueLogSegmentTotals
	}
	entries := make([]segEntry, 0, len(totals))
	for fileID, t := range totals {
		if fileID == 0 || !isOrdinaryValueLogFileID(fileID) || t.liveRefs == 0 {
			continue
		}
		if liveBytesValid && (t.liveBytes < 0 || t.liveRecords < 0) {
			return nil, false
		}
		entries = append(entries, segEntry{fileID: fileID, totals: t})
	}
	slices.SortFunc(entries, func(a, b segEntry) int {
		return cmp.Compare(a.fileID, b.fileID)
	})

	activeStaged := make([]valueLogSegmentLedgerStagedRetirement, 0, len(staged))
	for _, s := range staged {
		if s.fileID == 0 || !isOrdinaryValueLogFileID(s.fileID) || (s.refs == 0 && s.bytes <= 0) {
			continue
		}
		activeStaged = append(activeStaged, s)
	}
	calcSize := func(nEntries, nStaged int) int {
		return valueLogSegmentLedgerHeaderSize + nEntries*valueLogSegmentLedgerEntrySize + nStaged*valueLogSegmentLedgerStagedSize + valueLogSegmentLedgerTrailerSize
	}
	if calcSize(len(entries), len(activeStaged)) > valueLogSegmentLedgerMaxDiskBytes {
		activeStaged = collapseValueLogSegmentLedgerStaged(activeStaged)
	}
	if calcSize(len(entries), len(activeStaged)) > valueLogSegmentLedgerMaxDiskBytes {
		return nil, false
	}
	slices.SortFunc(activeStaged, func(a, b valueLogSegmentLedgerStagedRetirement) int {
		if c := cmp.Compare(a.lastReachableCommitSeq, b.lastReachableCommitSeq); c != 0 {
			return c
		}
		return cmp.Compare(a.fileID, b.fileID)
	})

	flags := valueLogSegmentLedgerFlagClean
	if liveBytesValid {
		flags |= valueLogSegmentLedgerFlagLiveBytesValid
	}
	if nonOrdinaryZero {
		flags |= valueLogSegmentLedgerFlagNonOrdinaryZero
	}
	totalSize := calcSize(len(entries), len(activeStaged))
	buf := make([]byte, 0, totalSize)
	buf = append(buf, valueLogSegmentLedgerMagic[:]...)
	var hdr [40]byte
	binary.LittleEndian.PutUint32(hdr[0:4], valueLogSegmentLedgerVersion)
	binary.LittleEndian.PutUint32(hdr[4:8], flags)
	binary.LittleEndian.PutUint64(hdr[8:16], basis.commitSeq)
	binary.LittleEndian.PutUint64(hdr[16:24], minTracked)
	binary.LittleEndian.PutUint64(hdr[24:32], basis.userRootPageID)
	binary.LittleEndian.PutUint64(hdr[32:40], basis.systemRootPageID)
	buf = append(buf, hdr[:]...)
	buf = appendValueLogRefIncarnation(buf, basis.incarnation)
	var counts [8]byte
	binary.LittleEndian.PutUint32(counts[0:4], uint32(len(entries)))
	binary.LittleEndian.PutUint32(counts[4:8], uint32(len(activeStaged)))
	buf = append(buf, counts[:]...)

	for _, e := range entries {
		var rec [valueLogSegmentLedgerEntrySize]byte
		var eFlags uint32
		if e.totals.hasGrouped {
			eFlags |= valueLogSegmentEntryFlagHasGrouped
		}
		var lb, lr int64
		if liveBytesValid {
			lb = e.totals.liveBytes
			lr = e.totals.liveRecords
		}
		binary.LittleEndian.PutUint32(rec[0:4], e.fileID)
		binary.LittleEndian.PutUint32(rec[4:8], eFlags)
		binary.LittleEndian.PutUint64(rec[8:16], e.totals.liveRefs)
		binary.LittleEndian.PutUint64(rec[16:24], uint64(lb))
		binary.LittleEndian.PutUint64(rec[24:32], uint64(lr))
		buf = append(buf, rec[:]...)
	}
	for _, s := range activeStaged {
		var rec [valueLogSegmentLedgerStagedSize]byte
		binary.LittleEndian.PutUint64(rec[0:8], s.lastReachableCommitSeq)
		binary.LittleEndian.PutUint32(rec[8:12], s.fileID)
		binary.LittleEndian.PutUint32(rec[12:16], 0)
		binary.LittleEndian.PutUint64(rec[16:24], s.refs)
		binary.LittleEndian.PutUint64(rec[24:32], uint64(s.bytes))
		buf = append(buf, rec[:]...)
	}
	sum := crc.Checksum(buf)
	var trailer [4]byte
	binary.LittleEndian.PutUint32(trailer[:], sum)
	buf = append(buf, trailer[:]...)
	return buf, true
}

func decodeValueLogSegmentLedger(data []byte) (
	basis valueLogSegmentLedgerBasis,
	minTracked uint64,
	liveBytesValid bool,
	totals map[uint32]valueLogSegmentTotals,
	staged []valueLogSegmentLedgerStagedRetirement,
	err error,
) {
	basis, minTracked, liveBytesValid, _, totals, staged, err = decodeValueLogSegmentLedgerWithFlags(data)
	return basis, minTracked, liveBytesValid, totals, staged, err
}

func decodeValueLogSegmentLedgerWithFlags(data []byte) (
	basis valueLogSegmentLedgerBasis,
	minTracked uint64,
	liveBytesValid bool,
	nonOrdinaryZero bool,
	totals map[uint32]valueLogSegmentTotals,
	staged []valueLogSegmentLedgerStagedRetirement,
	err error,
) {
	if len(data) < valueLogSegmentLedgerHeaderSize+valueLogSegmentLedgerTrailerSize {
		return basis, 0, false, false, nil, nil, errValueLogSegmentLedger
	}
	payload := data[:len(data)-valueLogSegmentLedgerTrailerSize]
	wantCRC := binary.LittleEndian.Uint32(data[len(data)-valueLogSegmentLedgerTrailerSize:])
	if crc.Checksum(payload) != wantCRC {
		return basis, 0, false, false, nil, nil, errValueLogSegmentLedger
	}
	if string(payload[:8]) != string(valueLogSegmentLedgerMagic[:]) {
		return basis, 0, false, false, nil, nil, errValueLogSegmentLedger
	}
	version := binary.LittleEndian.Uint32(payload[8:12])
	flags := binary.LittleEndian.Uint32(payload[12:16])
	if version != valueLogSegmentLedgerVersion || flags&valueLogSegmentLedgerFlagClean == 0 {
		return basis, 0, false, false, nil, nil, errValueLogSegmentLedger
	}
	liveBytesValid = flags&valueLogSegmentLedgerFlagLiveBytesValid != 0
	nonOrdinaryZero = flags&valueLogSegmentLedgerFlagNonOrdinaryZero != 0
	basis.commitSeq = binary.LittleEndian.Uint64(payload[16:24])
	minTracked = binary.LittleEndian.Uint64(payload[24:32])
	basis.userRootPageID = binary.LittleEndian.Uint64(payload[32:40])
	basis.systemRootPageID = binary.LittleEndian.Uint64(payload[40:48])
	incOff := 48
	incEnd := incOff + valueLogRefIncarnationDiskSize
	inc, incErr := decodeValueLogRefIncarnation(payload[incOff:incEnd])
	if incErr != nil {
		return basis, 0, false, false, nil, nil, errValueLogSegmentLedger
	}
	basis.incarnation = inc
	totalsCount := binary.LittleEndian.Uint32(payload[incEnd : incEnd+4])
	stagedCount := binary.LittleEndian.Uint32(payload[incEnd+4 : incEnd+8])
	expectedLen := uint64(valueLogSegmentLedgerHeaderSize) +
		uint64(totalsCount)*uint64(valueLogSegmentLedgerEntrySize) +
		uint64(stagedCount)*uint64(valueLogSegmentLedgerStagedSize)
	if expectedLen != uint64(len(payload)) {
		return basis, 0, false, false, nil, nil, errValueLogSegmentLedger
	}
	off := valueLogSegmentLedgerHeaderSize
	totals = make(map[uint32]valueLogSegmentTotals, totalsCount)
	var prevFileID uint32
	for i := uint32(0); i < totalsCount; i++ {
		fileID := binary.LittleEndian.Uint32(payload[off : off+4])
		eFlags := binary.LittleEndian.Uint32(payload[off+4 : off+8])
		liveRefs := binary.LittleEndian.Uint64(payload[off+8 : off+16])
		liveBytes := int64(binary.LittleEndian.Uint64(payload[off+16 : off+24]))
		liveRecords := int64(binary.LittleEndian.Uint64(payload[off+24 : off+32]))
		off += valueLogSegmentLedgerEntrySize
		if fileID == 0 || !isOrdinaryValueLogFileID(fileID) || (i > 0 && fileID <= prevFileID) || liveRefs == 0 || liveBytes < 0 || liveRecords < 0 {
			return basis, 0, false, false, nil, nil, errValueLogSegmentLedger
		}
		prevFileID = fileID
		totals[fileID] = valueLogSegmentTotals{
			liveRefs:    liveRefs,
			liveBytes:   liveBytes,
			liveRecords: liveRecords,
			hasGrouped:  eFlags&valueLogSegmentEntryFlagHasGrouped != 0,
		}
	}
	if stagedCount > 0 {
		staged = make([]valueLogSegmentLedgerStagedRetirement, 0, stagedCount)
		for i := uint32(0); i < stagedCount; i++ {
			lastReachable := binary.LittleEndian.Uint64(payload[off : off+8])
			fileID := binary.LittleEndian.Uint32(payload[off+8 : off+12])
			refs := binary.LittleEndian.Uint64(payload[off+16 : off+24])
			bytesVal := int64(binary.LittleEndian.Uint64(payload[off+24 : off+32]))
			off += valueLogSegmentLedgerStagedSize
			if fileID == 0 || !isOrdinaryValueLogFileID(fileID) || bytesVal < 0 {
				return basis, 0, false, false, nil, nil, errValueLogSegmentLedger
			}
			if refs == 0 && bytesVal == 0 {
				continue
			}
			staged = append(staged, valueLogSegmentLedgerStagedRetirement{
				lastReachableCommitSeq: lastReachable,
				fileID:                 fileID,
				refs:                   refs,
				bytes:                  bytesVal,
			})
		}
	}
	return basis, minTracked, liveBytesValid, nonOrdinaryZero, totals, staged, nil
}
