package valuelog

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// MaxSegmentSeq is the maximum valid 23-bit segment sequence number per lane.
const MaxSegmentSeq uint32 = maxSegmentSeq

// DefaultSeqRecycleThreshold is the monotonic cursor threshold at or above
// which per-lane deleted-seq gap recycling activates. Normal databases stay
// strictly monotonic below this threshold with zero directory-scan overhead.
const DefaultSeqRecycleThreshold uint32 = maxSegmentSeq - 4096

// SeqOccupancySource appends additional occupied/forbidden segment sequences
// for lane into dst. Callers must fail closed if a source returns an error.
type SeqOccupancySource func(lane uint32, dst map[uint32]struct{}) error

// SeqRecyclerOptions configures a SeqRecycler.
type SeqRecyclerOptions struct {
	// Dirs lists segment directories to scan for existing segment files
	// (for example, value_vlog/ and leaf_vlog/).
	Dirs []string
	// RootDir is the optional DB root directory containing vlog_rid_watermark.json.
	// When non-empty, all segment IDs listed in vlog_rid_watermark.json on the
	// target lane are treated as occupied so stale advisory cache entries cannot
	// collide with recycled IDs.
	RootDir string
	// Managers lists value-log Managers whose registered files (including
	// zombies/pending-delete/retired and remote segments) and hiddenUnpublished
	// sets must be treated as occupied.
	Managers []*Manager
	// Sources supplies additional occupied/forbidden sequences (e.g., durable
	// leaf_generation_manifest entries, pending registrations, active writer
	// lanes, and in-flight pins).
	Sources []SeqOccupancySource
	// MaxSeq overrides MaxSegmentSeq for tests when > 0.
	MaxSeq uint32
	// Threshold overrides DefaultSeqRecycleThreshold for tests when > 0.
	Threshold uint32
}

// SeqRecycler allocates crash-safe segment sequence numbers per lane.
//
// Below Threshold (and before a lane has wrapped), callers keep normal
// monotonic allocation with zero filesystem scans or lock contention. Once a
// lane reaches Threshold or wraps, NextSeq scans all configured occupancy
// sources and returns an unused hole in [1, MaxSeq], skipping:
//   - any segment present on disk in Dirs (including legacy value-<seq>.log on lane 0),
//   - any segment registered in Managers (live, writable, remote, or zombie/retired),
//   - any segment marked in hiddenUnpublished (shared across ShareReadHandles),
//   - any segment listed in vlog_rid_watermark.json under RootDir,
//   - any segment reported by Sources, and
//   - any segment currently held in-flight by another reservation on this recycler.
//
// It returns ErrSegmentIDRange only when every ID in [1, MaxSeq] is occupied.
type SeqRecycler struct {
	dirs      []string
	rootDir   string
	managers  []*Manager
	sources   []SeqOccupancySource
	maxSeq    atomic.Uint32
	threshold atomic.Uint32

	wrappedBits [4]atomic.Uint64 // 256-lane lock-free wrapped flags (lanes 0..255)

	mu       sync.Mutex
	cursors  map[uint32]uint32
	inFlight map[uint32]map[uint32]struct{}
}

// NewSeqRecycler constructs a SeqRecycler with the provided options.
func NewSeqRecycler(opts SeqRecyclerOptions) *SeqRecycler {
	dirs := make([]string, 0, len(opts.Dirs))
	seenDir := make(map[string]struct{}, len(opts.Dirs))
	for _, d := range opts.Dirs {
		if d == "" {
			continue
		}
		clean := filepath.Clean(d)
		if _, dup := seenDir[clean]; dup {
			continue
		}
		seenDir[clean] = struct{}{}
		dirs = append(dirs, clean)
	}
	managers := make([]*Manager, 0, len(opts.Managers))
	seenMgr := make(map[*Manager]struct{}, len(opts.Managers))
	for _, m := range opts.Managers {
		if m == nil {
			continue
		}
		if _, dup := seenMgr[m]; dup {
			continue
		}
		seenMgr[m] = struct{}{}
		managers = append(managers, m)
	}
	sources := make([]SeqOccupancySource, 0, len(opts.Sources))
	for _, src := range opts.Sources {
		if src != nil {
			sources = append(sources, src)
		}
	}
	r := &SeqRecycler{
		dirs:     dirs,
		rootDir:  opts.RootDir,
		managers: managers,
		sources:  sources,
	}
	r.SetBounds(opts.Threshold, opts.MaxSeq)
	return r
}

// SetBounds updates the recycling activation threshold and ceiling.
// Zero values restore DefaultSeqRecycleThreshold and MaxSegmentSeq.
// Intended for initialization and deterministic unit tests.
func (r *SeqRecycler) SetBounds(threshold, maxSeq uint32) {
	if r == nil {
		return
	}
	if maxSeq == 0 || maxSeq > MaxSegmentSeq {
		maxSeq = MaxSegmentSeq
	}
	if threshold == 0 {
		if maxSeq == MaxSegmentSeq {
			threshold = DefaultSeqRecycleThreshold
		} else if maxSeq > 1 {
			threshold = maxSeq - 1
		} else {
			threshold = 1
		}
	}
	if threshold > maxSeq {
		threshold = maxSeq
	}
	r.maxSeq.Store(maxSeq)
	r.threshold.Store(threshold)
}

// MaxSeq returns the configured per-lane sequence ceiling.
func (r *SeqRecycler) MaxSeq() uint32 {
	if r == nil {
		return MaxSegmentSeq
	}
	if v := r.maxSeq.Load(); v > 0 {
		return v
	}
	return MaxSegmentSeq
}

// Threshold returns the configured recycling activation threshold.
func (r *SeqRecycler) Threshold() uint32 {
	if r == nil {
		return DefaultSeqRecycleThreshold
	}
	if v := r.threshold.Load(); v > 0 {
		return v
	}
	return DefaultSeqRecycleThreshold
}

// IsWrapped reports whether lane has entered wrap/recycle allocation mode.
func (r *SeqRecycler) IsWrapped(lane uint32) bool {
	if r == nil || lane >= 256 {
		return false
	}
	word := r.wrappedBits[lane/64].Load()
	return (word & (1 << (lane % 64))) != 0
}

// MarkWrapped transitions lane into wrap/recycle allocation mode so callers
// continue routing subsequent allocations through Reserve rather than blind
// monotonic cur+1.
func (r *SeqRecycler) MarkWrapped(lane uint32) {
	if r == nil {
		return
	}
	r.markWrapped(lane)
}

func (r *SeqRecycler) markWrapped(lane uint32) {
	if lane >= 256 {
		return
	}
	mask := uint64(1) << (lane % 64)
	for {
		old := r.wrappedBits[lane/64].Load()
		if (old & mask) != 0 {
			return
		}
		if r.wrappedBits[lane/64].CompareAndSwap(old, old|mask) {
			return
		}
	}
}

// defaultSeqFastTrackGuard is the number of sequence numbers immediately below
// Threshold where concurrent lock-free allocators begin registering their
// reservations in inFlight via Claim so wrap-around Reserve cannot race with
// an uncreated fast-path reservation.
const defaultSeqFastTrackGuard uint32 = 65536

// FastTrackThreshold returns the sequence number at or above which concurrent
// monotonic allocators must Claim their reservation in inFlight before returning.
// Below this boundary normal databases stay 100% lock-free.
func (r *SeqRecycler) FastTrackThreshold() uint32 {
	if r == nil {
		return MaxSegmentSeq
	}
	th := r.Threshold()
	if th <= defaultSeqFastTrackGuard {
		return 1
	}
	return th - defaultSeqFastTrackGuard
}

// InFastTrackGuard reports whether a monotonic candidate seq on lane must be
// claimed in inFlight so a concurrent wrap-around Reserve cannot reissue it.
func (r *SeqRecycler) InFastTrackGuard(lane, next uint32) bool {
	if r == nil {
		return false
	}
	return r.IsWrapped(lane) || next >= r.FastTrackThreshold()
}

// ClaimAndAdvance atomically verifies !IsWrapped(lane) and cursor == expected,
// ensures next is not already in-flight on lane, advances cursor to next, and
// records next in inFlight[lane] under r.mu.
//
// When claimed is true, the caller owns next and must Release(lane, next) once
// the segment file is created/registered or abandoned. When routeToReserve is
// true, the lane has wrapped or next is already reserved in-flight, so the
// caller should route through Reserve rather than returning exhaustion.
func (r *SeqRecycler) ClaimAndAdvance(lane uint32, cursor *atomic.Uint32, expected, next uint32) (claimed bool, routeToReserve bool) {
	if r == nil || cursor == nil || next == 0 || lane > maxLaneID {
		return false, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.IsWrapped(lane) {
		return false, true
	}
	if cursor.Load() != expected {
		return false, false
	}
	if r.inFlight == nil {
		r.inFlight = make(map[uint32]map[uint32]struct{})
	}
	if r.inFlight[lane] == nil {
		r.inFlight[lane] = make(map[uint32]struct{})
	}
	if _, busy := r.inFlight[lane][next]; busy {
		return false, true
	}
	if !cursor.CompareAndSwap(expected, next) {
		return false, false
	}
	r.inFlight[lane][next] = struct{}{}
	return true, false
}

// ShouldRecycle reports whether allocations on lane with monotonic cursor cur
// must route through Reserve instead of monotonic cur+1.
func (r *SeqRecycler) ShouldRecycle(lane, cur uint32) bool {
	if r == nil {
		return false
	}
	return r.IsWrapped(lane) || cur >= r.Threshold()
}

// AddOccupancySource appends an additional occupancy source.
// Call during DB initialization before concurrent recycling begins.
func (r *SeqRecycler) AddOccupancySource(src SeqOccupancySource) {
	if r == nil || src == nil {
		return
	}
	r.mu.Lock()
	r.sources = append(r.sources, src)
	r.mu.Unlock()
}

// AddManager registers an additional Manager whose files and hiddenUnpublished
// entries must be skipped during recycling.
func (r *SeqRecycler) AddManager(m *Manager) {
	if r == nil || m == nil {
		return
	}
	r.mu.Lock()
	for _, existing := range r.managers {
		if existing == m {
			r.mu.Unlock()
			return
		}
	}
	r.managers = append(r.managers, m)
	r.mu.Unlock()
}

// AddDir registers an additional directory to scan for on-disk segment files.
func (r *SeqRecycler) AddDir(dir string) {
	if r == nil || dir == "" {
		return
	}
	clean := filepath.Clean(dir)
	r.mu.Lock()
	for _, existing := range r.dirs {
		if existing == clean {
			r.mu.Unlock()
			return
		}
	}
	r.dirs = append(r.dirs, clean)
	r.mu.Unlock()
}

// Reserve finds and reserves the next guaranteed-unused sequence number in
// [1, MaxSeq] on lane. The returned wrapped boolean is true when seq <= cur.
//
// Callers that create or rotate a segment file should call Release(lane, seq)
// once the file is either created/registered on disk (and therefore protected
// by disk/manager occupancy) or creation fails without creating a file.
// Callers must NOT call Release while another goroutine might still open the
// same path for exclusive creation.
func (r *SeqRecycler) Reserve(lane, cur uint32) (seq uint32, wrapped bool, err error) {
	if r == nil {
		return 0, false, ErrSegmentIDRange
	}
	if lane > maxLaneID {
		return 0, false, ErrSegmentIDRange
	}
	maxSeq := r.MaxSeq()

	r.mu.Lock()
	defer r.mu.Unlock()

	occupied, err := r.collectOccupiedLocked(lane)
	if err != nil {
		return 0, false, err
	}
	if cur > 0 {
		occupied[cur] = struct{}{}
	}
	if inFlight := r.inFlight[lane]; len(inFlight) > 0 {
		for s := range inFlight {
			occupied[s] = struct{}{}
		}
	}

	start := uint32(1)
	if cursor := r.cursors[lane]; cursor > 0 && cursor < maxSeq {
		start = cursor + 1
	}

	scanRange := func(lo, hi uint32) (uint32, bool, error) {
		for cand := lo; cand <= hi; cand++ {
			if _, busy := occupied[cand]; busy {
				continue
			}
			// Re-verify live manager state (including hiddenUnpublished) and
			// on-disk existence immediately before handing out cand.
			if r.isOccupiedInManagersLocked(lane, cand) {
				occupied[cand] = struct{}{}
				continue
			}
			exists, statErr := r.existsOnDiskLocked(lane, cand)
			if statErr != nil {
				return 0, false, statErr
			}
			if exists {
				occupied[cand] = struct{}{}
				continue
			}
			if _, encodeErr := EncodeFileID(lane, cand); encodeErr != nil {
				return 0, false, encodeErr
			}
			return cand, true, nil
		}
		return 0, false, nil
	}

	cand, ok, err := scanRange(start, maxSeq)
	if err != nil {
		return 0, false, err
	}
	if !ok && start > 1 {
		cand, ok, err = scanRange(1, start-1)
		if err != nil {
			return 0, false, err
		}
	}
	if !ok {
		return 0, false, ErrSegmentIDRange
	}

	if r.cursors == nil {
		r.cursors = make(map[uint32]uint32)
	}
	r.cursors[lane] = cand
	if r.inFlight == nil {
		r.inFlight = make(map[uint32]map[uint32]struct{})
	}
	if r.inFlight[lane] == nil {
		r.inFlight[lane] = make(map[uint32]struct{})
	}
	r.inFlight[lane][cand] = struct{}{}
	wrapped = cand <= cur
	if wrapped || cur >= maxSeq {
		r.markWrapped(lane)
	}
	return cand, wrapped, nil
}

// Release releases an in-flight reservation previously returned by Reserve.
// Safe to call with seq == 0 or on a nil receiver.
func (r *SeqRecycler) Release(lane, seq uint32) {
	if r == nil || seq == 0 {
		return
	}
	r.mu.Lock()
	if set := r.inFlight[lane]; set != nil {
		delete(set, seq)
		if len(set) == 0 {
			delete(r.inFlight, lane)
		}
	}
	r.mu.Unlock()
}

func (r *SeqRecycler) collectOccupiedLocked(lane uint32) (map[uint32]struct{}, error) {
	occupied := make(map[uint32]struct{})
	for _, dir := range r.dirs {
		if err := collectOccupiedSeqsInDir(dir, lane, occupied); err != nil {
			return nil, err
		}
	}
	for _, m := range r.managers {
		m.collectOccupiedSeqsForLane(lane, occupied)
	}
	if r.rootDir != "" {
		if wf, ok := LoadRIDWatermark(r.rootDir); ok && wf != nil {
			for fileID := range wf.Segments {
				l, s := DecodeFileID(fileID)
				if l == lane && s > 0 {
					occupied[s] = struct{}{}
				}
			}
		}
	}
	for _, src := range r.sources {
		if err := src(lane, occupied); err != nil {
			return nil, err
		}
	}
	return occupied, nil
}

func (r *SeqRecycler) isOccupiedInManagersLocked(lane, seq uint32) bool {
	fileID, err := EncodeFileID(lane, seq)
	if err != nil {
		return true
	}
	for _, m := range r.managers {
		if m.isFileIDOccupiedOrHidden(fileID) {
			return true
		}
	}
	return false
}

func (r *SeqRecycler) existsOnDiskLocked(lane, seq uint32) (bool, error) {
	name := fmt.Sprintf("value-l%d-%06d.log", lane, seq)
	for _, dir := range r.dirs {
		path := filepath.Join(dir, name)
		_, err := os.Lstat(path)
		if err == nil {
			return true, nil
		}
		if !os.IsNotExist(err) {
			return false, err
		}
		if lane == 0 {
			legacy := filepath.Join(dir, fmt.Sprintf("value-%06d.log", seq))
			_, legacyErr := os.Lstat(legacy)
			if legacyErr == nil {
				return true, nil
			}
			if !os.IsNotExist(legacyErr) {
				return false, legacyErr
			}
		}
	}
	return false, nil
}

func collectOccupiedSeqsInDir(dir string, wantLane uint32, dst map[uint32]struct{}) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	const prefix = "value-"
	const suffix = ".log"
	for _, entry := range entries {
		name := entry.Name()
		if len(name) <= len(prefix)+len(suffix) || !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
			continue
		}
		core := name[len(prefix) : len(name)-len(suffix)]
		if len(core) == 0 {
			continue
		}
		var (
			lane uint64
			seq  uint64
		)
		if core[0] == 'l' {
			laneSeq := core[1:]
			dash := strings.IndexByte(laneSeq, '-')
			if dash <= 0 || dash >= len(laneSeq)-1 {
				continue
			}
			var parseErr error
			lane, parseErr = strconv.ParseUint(laneSeq[:dash], 10, 32)
			if parseErr != nil {
				continue
			}
			seq, parseErr = strconv.ParseUint(laneSeq[dash+1:], 10, 32)
			if parseErr != nil || seq == 0 {
				continue
			}
		} else {
			if wantLane != 0 {
				continue
			}
			var parseErr error
			seq, parseErr = strconv.ParseUint(core, 10, 32)
			if parseErr != nil || seq == 0 || seq > maxSegmentSeq {
				continue
			}
			lane = 0
		}
		if uint32(lane) == wantLane && seq <= uint64(maxSegmentSeq) {
			dst[uint32(seq)] = struct{}{}
		}
	}
	return nil
}

// collectOccupiedSeqsForLane marks all segment sequences tracked on m for lane
// — including live, current-writable, remote, zombie/pending-delete/retired,
// and hiddenUnpublished segments (shared across ShareReadHandles).
//
// Lock order: Manager.mu -> unpublishedSegmentSet.mu.
func (m *Manager) collectOccupiedSeqsForLane(lane uint32, dst map[uint32]struct{}) {
	if m == nil {
		return
	}
	m.mu.RLock()
	for id := range m.files {
		l, s := DecodeFileID(id)
		if l == lane && s > 0 {
			dst[s] = struct{}{}
		}
	}
	if hidden := m.hiddenUnpublished; hidden != nil {
		hidden.mu.RLock()
		for id, count := range hidden.counts {
			if count <= 0 {
				continue
			}
			l, s := DecodeFileID(id)
			if l == lane && s > 0 {
				dst[s] = struct{}{}
			}
		}
		hidden.mu.RUnlock()
	}
	m.mu.RUnlock()
}

// isFileIDOccupiedOrHidden reports whether fileID is currently present in
// m.files (live, writable, remote, or zombie) or marked hiddenUnpublished.
//
// Lock order: Manager.mu -> unpublishedSegmentSet.mu.
func (m *Manager) isFileIDOccupiedOrHidden(fileID uint32) bool {
	if m == nil || fileID == 0 {
		return false
	}
	m.mu.RLock()
	_, inFiles := m.files[fileID]
	hidden := false
	if !inFiles && m.hiddenUnpublished != nil {
		h := m.hiddenUnpublished
		h.mu.RLock()
		hidden = h.counts[fileID] > 0
		h.mu.RUnlock()
	}
	m.mu.RUnlock()
	return inFiles || hidden
}
