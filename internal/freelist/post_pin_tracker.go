package freelist

import (
	"fmt"
	"math"
	"sort"
)

const (
	// MaxIntervalPointPins caps the sorted unique point-pin set evaluated by
	// IntervalCapability before falling back safely to a single watermark.
	MaxIntervalPointPins = 256

	// DefaultPostPinLagThreshold is the default commit lag before the lazy
	// ephemeral postPinTracker activates.
	DefaultPostPinLagThreshold = 64

	// DefaultPostPinRetiredRingCap bounds the in-memory ring of post-pin
	// retired page entries tracked for interval reuse.
	DefaultPostPinRetiredRingCap = 65536

	// DefaultPostPinMaxScanPerPrune caps ring entries inspected per prune call
	// under the allocator lock so blocked prefixes cannot stall commits.
	DefaultPostPinMaxScanPerPrune = 4096

	// DefaultPostPinMaxPromotePerPrune caps post-pin promotions per prune call.
	DefaultPostPinMaxPromotePerPrune = 1024
)

// IntervalCapability generalizes ReuseCapability with a bounded sorted unique
// set of point pins (readerPin, pageRetentionPin, slotCommit[0..1],
// dataFloor[0..3]) plus conservative ray bounds (historyFloor and in-flight
// acquire floors).
//
// A retired page with birth commit b and last-reachable commit r is invisible
// to a point pin p iff r < p || p < b (strict). Pages with unknown birth b == 0
// (pre-existing or post-crash/reopen) and overflowed pin sets fall back safely
// to single-watermark semantics.
type IntervalCapability struct {
	oldestRecoverableCommitSeq uint64
	rayFloorCommitSeq          uint64
	pointPins                  []uint64 // sorted, strictly unique, all > 0
	minPointPin                uint64   // 0 if no point pins
	fallbackWatermark          bool
	blockAll                   bool
}

// NewIntervalCapability constructs an IntervalCapability.
//
// oldestRecoverable must be non-zero and provides the single-watermark fallback
// bound for b == 0 pages and complete (>MaxIntervalPointPins) pin sets.
// pointPins should include all active exact-commit pins (readerPin,
// pageRetentionPin, slotCommit[0..1], and dataFloor[0..3]); a zero entry in
// pointPins conservatively sets blockAll=true. rayFloor holds the minimum active
// ray bound (historyFloor, in-flight acquire floors), where 0 means unset
// unless blockAll is true.
//
// When overflow is true (for example because AppendPinnedSeqs stopped early
// before scanning every active pin), the supplied pointPins slice may omit a
// lower active pin; NewIntervalCapability therefore fails closed with
// blockAll=true. Callers with a complete minimum scan should construct a
// single-watermark ReuseCapability directly instead of passing overflow=true.
func NewIntervalCapability(oldestRecoverable uint64, pointPins []uint64, rayFloor uint64, overflow, blockAll bool) (IntervalCapability, error) {
	if oldestRecoverable == 0 {
		return IntervalCapability{}, fmt.Errorf("%w: missing recoverable root horizon", ErrGenerationFormat)
	}
	if blockAll || overflow {
		return IntervalCapability{
			oldestRecoverableCommitSeq: oldestRecoverable,
			blockAll:                   true,
		}, nil
	}

	var unique []uint64
	if len(pointPins) > 0 {
		unique = make([]uint64, len(pointPins))
		copy(unique, pointPins)
		sort.Slice(unique, func(i, j int) bool { return unique[i] < unique[j] })
		if unique[0] == 0 {
			return IntervalCapability{
				oldestRecoverableCommitSeq: oldestRecoverable,
				blockAll:                   true,
			}, nil
		}
		write := 1
		for i := 1; i < len(unique); i++ {
			if unique[i] != unique[write-1] {
				unique[write] = unique[i]
				write++
			}
		}
		unique = unique[:write]
	}

	cap := IntervalCapability{
		oldestRecoverableCommitSeq: oldestRecoverable,
		rayFloorCommitSeq:          rayFloor,
	}
	if len(unique) > 0 {
		cap.minPointPin = unique[0]
	}
	if len(unique) > MaxIntervalPointPins {
		cap.fallbackWatermark = true
		return cap, nil
	}
	cap.pointPins = unique
	return cap, nil
}

// PermitsInterval reports whether a retired page allocated at bornSeq and last
// reachable at lastReachableCommitSeq is provably invisible to every active
// point pin and ray bound in c.
func (c IntervalCapability) PermitsInterval(bornSeq, lastReachableCommitSeq uint64) bool {
	if c.blockAll || c.oldestRecoverableCommitSeq == 0 || lastReachableCommitSeq == 0 {
		return false
	}
	if c.rayFloorCommitSeq != 0 && lastReachableCommitSeq >= c.rayFloorCommitSeq {
		return false
	}
	if c.fallbackWatermark || bornSeq == 0 {
		if lastReachableCommitSeq >= c.oldestRecoverableCommitSeq {
			return false
		}
		return c.minPointPin == 0 || lastReachableCommitSeq < c.minPointPin
	}
	if bornSeq > lastReachableCommitSeq {
		return false
	}
	// Strict condition: for every p in pointPins, last < p || p < bornSeq.
	// Equivalently, there is no p in [bornSeq, lastReachableCommitSeq].
	i := sort.Search(len(c.pointPins), func(i int) bool { return c.pointPins[i] >= bornSeq })
	if i < len(c.pointPins) && c.pointPins[i] <= lastReachableCommitSeq {
		return false
	}
	return true
}

// ToReuseCapability returns the conservative single-watermark ReuseCapability
// equivalent for trie pruning and pages with unknown birth (b == 0).
func (c IntervalCapability) ToReuseCapability() ReuseCapability {
	if c.blockAll {
		return ReuseCapability{
			oldestRecoverableCommitSeq: c.oldestRecoverableCommitSeq,
			blockAll:                   true,
		}
	}
	return ReuseCapability{
		oldestRecoverableCommitSeq: c.oldestRecoverableCommitSeq,
		minPinnedSnapshotCommitSeq: c.minPointPin,
		historyFloorCommitSeq:      c.rayFloorCommitSeq,
	}
}

// PostPinTrackerOptions configures the lazy ephemeral Option C tracker.
// Enabled defaults to false (zero allocations and zero hot-path overhead).
type PostPinTrackerOptions struct {
	Enabled        bool
	LagThreshold   uint64
	RetiredRingCap int
	MaxScan        int
	MaxPromote     int
}

// PostPinTrackerStats summarizes ephemeral Option C tracker activity.
type PostPinTrackerStats struct {
	Enabled       bool
	Active        bool
	BornChunks    uint64
	RingLen       int
	RingCap       int
	RingDropped   uint64
	Promoted      uint64
	StaleDropped  uint64
	Activations   uint64
	Deactivations uint64
}

type postPinRetiredEntry struct {
	pageID                 uint64
	bornSeq                uint64
	lastReachableCommitSeq uint64
}

type postPinSnapshot struct {
	active     bool
	bornChunks map[uint64]*[freelistChunkSize]uint64
	ring       []postPinRetiredEntry
	ringCursor int
	dropped    uint64
}

// PostPinTracker is an ephemeral, zero-disk-format-change tracker for pages
// allocated and retired strictly after lagging point pins. It activates lazily
// when currentCommitSeq - minPinned >= lagThreshold, tracks chunked birth
// commits reset on re-allocation, and maintains a bounded ring of post-pin
// retired pages. Discarding it on crash/reopen safely degrades all pre-existing
// pages to bornSeq == 0 (standard single-watermark reuse).
type PostPinTracker struct {
	opts          PostPinTrackerOptions
	active        bool
	bornChunks    map[uint64]*[freelistChunkSize]uint64
	ring          []postPinRetiredEntry
	ringCursor    int
	ringDropped   uint64
	promoted      uint64
	staleDropped  uint64
	activations   uint64
	deactivations uint64
}

// NewPostPinTracker constructs a PostPinTracker with safe defaults.
func NewPostPinTracker(opts PostPinTrackerOptions) *PostPinTracker {
	if opts.LagThreshold == 0 {
		opts.LagThreshold = DefaultPostPinLagThreshold
	}
	if opts.RetiredRingCap <= 0 {
		opts.RetiredRingCap = DefaultPostPinRetiredRingCap
	}
	if opts.MaxScan <= 0 {
		opts.MaxScan = DefaultPostPinMaxScanPerPrune
	}
	if opts.MaxPromote <= 0 {
		opts.MaxPromote = DefaultPostPinMaxPromotePerPrune
	}
	return &PostPinTracker{opts: opts}
}

func (p *PostPinTracker) Enabled() bool { return p != nil && p.opts.Enabled }
func (p *PostPinTracker) Active() bool  { return p != nil && p.active }

func (p *PostPinTracker) Stats() PostPinTrackerStats {
	if p == nil {
		return PostPinTrackerStats{}
	}
	return PostPinTrackerStats{
		Enabled:       p.opts.Enabled,
		Active:        p.active,
		BornChunks:    uint64(len(p.bornChunks)),
		RingLen:       len(p.ring),
		RingCap:       p.opts.RetiredRingCap,
		RingDropped:   p.ringDropped,
		Promoted:      p.promoted,
		StaleDropped:  p.staleDropped,
		Activations:   p.activations,
		Deactivations: p.deactivations,
	}
}

// Reset discards all ephemeral birth and retired-ring state, matching the
// crash/reopen fallback where every page defaults to bornSeq == 0.
func (p *PostPinTracker) Reset() {
	if p == nil {
		return
	}
	if p.active {
		p.deactivations++
	}
	p.active = false
	p.bornChunks = nil
	p.ring = nil
	p.ringCursor = 0
}

// UpdateActivation lazily activates the tracker once commit lag meets or
// exceeds LagThreshold and deactivates it (reclaiming memory) once lag clears.
func (p *PostPinTracker) UpdateActivation(currentCommitSeq, minPinnedCommitSeq uint64) bool {
	if p == nil || !p.opts.Enabled {
		return false
	}
	lagging := minPinnedCommitSeq != 0 &&
		minPinnedCommitSeq != math.MaxUint64 &&
		currentCommitSeq > minPinnedCommitSeq &&
		currentCommitSeq-minPinnedCommitSeq >= p.opts.LagThreshold
	if lagging {
		if !p.active {
			p.active = true
			p.activations++
			if p.bornChunks == nil {
				p.bornChunks = make(map[uint64]*[freelistChunkSize]uint64)
			}
		}
		return true
	}
	if p.active {
		p.Reset()
	}
	return false
}

// RecordAlloc records (or resets) the birth commit sequence of pageID.
// Calling RecordAlloc when re-allocating a recycled page overwrites any prior
// bornSeq so the recycled page never inherits a stale birth commit.
func (p *PostPinTracker) RecordAlloc(pageID, allocCommitSeq uint64) {
	if p == nil || !p.active || pageID < 2 {
		return
	}
	chunkNo := pageID >> freelistChunkShift
	offset := pageID & (freelistChunkSize - 1)
	if allocCommitSeq == 0 {
		if chunk := p.bornChunks[chunkNo]; chunk != nil {
			chunk[offset] = 0
		}
		return
	}
	if p.bornChunks == nil {
		p.bornChunks = make(map[uint64]*[freelistChunkSize]uint64)
	}
	chunk := p.bornChunks[chunkNo]
	if chunk == nil {
		chunk = new([freelistChunkSize]uint64)
		p.bornChunks[chunkNo] = chunk
	}
	chunk[offset] = allocCommitSeq
}

// ResetBorn clears the tracked birth commit for pageID.
func (p *PostPinTracker) ResetBorn(pageID uint64) {
	if p == nil || !p.active || p.bornChunks == nil {
		return
	}
	if chunk := p.bornChunks[pageID>>freelistChunkShift]; chunk != nil {
		chunk[pageID&(freelistChunkSize-1)] = 0
	}
}

// BornSeq returns the ephemeral birth commit of pageID, or 0 if unknown.
func (p *PostPinTracker) BornSeq(pageID uint64) uint64 {
	if p == nil || !p.active || p.bornChunks == nil {
		return 0
	}
	if chunk := p.bornChunks[pageID>>freelistChunkShift]; chunk != nil {
		return chunk[pageID&(freelistChunkSize-1)]
	}
	return 0
}

// RecordRetire appends a retired page to the bounded postPinRetired ring when
// its birth commit is known and valid (0 < bornSeq <= lastReachableCommitSeq).
// When the ring is full, the entry is dropped conservatively; the persistent
// freelist trie still retains the page for normal single-watermark pruning.
func (p *PostPinTracker) RecordRetire(pageID, lastReachableCommitSeq uint64) {
	if p == nil || !p.active || pageID < 2 || lastReachableCommitSeq == 0 {
		return
	}
	born := p.BornSeq(pageID)
	if born == 0 || born > lastReachableCommitSeq {
		return
	}
	if len(p.ring) >= p.opts.RetiredRingCap {
		p.ringDropped++
		return
	}
	p.ring = append(p.ring, postPinRetiredEntry{
		pageID:                 pageID,
		bornSeq:                born,
		lastReachableCommitSeq: lastReachableCommitSeq,
	})
}

// Snapshot captures the ephemeral tracker state for candidate rollback
// (e.g. AbortCOWCandidateV1). When inactive it returns nil with zero allocations.
func (p *PostPinTracker) Snapshot() *postPinSnapshot {
	if p == nil || !p.active {
		return nil
	}
	chunks := make(map[uint64]*[freelistChunkSize]uint64, len(p.bornChunks))
	for k, v := range p.bornChunks {
		if v == nil {
			continue
		}
		cp := *v
		chunks[k] = &cp
	}
	var ring []postPinRetiredEntry
	if len(p.ring) > 0 {
		ring = make([]postPinRetiredEntry, len(p.ring))
		copy(ring, p.ring)
	}
	return &postPinSnapshot{
		active:     true,
		bornChunks: chunks,
		ring:       ring,
		ringCursor: p.ringCursor,
		dropped:    p.ringDropped,
	}
}

// ExceedsSnapshotBudget reports whether deep-copying p under the allocator lock
// would exceed the bounded chunk/ring rollback limits.
func (p *PostPinTracker) ExceedsSnapshotBudget(maxChunks, maxRing int) bool {
	if p == nil || !p.active {
		return false
	}
	return (maxChunks >= 0 && len(p.bornChunks) > maxChunks) || (maxRing >= 0 && len(p.ring) > maxRing)
}

func (p *PostPinTracker) ringCheckpoint() (length int, dropped uint64) {
	if p == nil {
		return 0, 0
	}
	return len(p.ring), p.ringDropped
}

// truncateRing restores the ring length/dropped counter in O(1) without
// deep-copying birth chunks (used by single-watermark prepares that only
// append retirements).
func (p *PostPinTracker) truncateRing(length int, dropped uint64) {
	if p == nil {
		return
	}
	if length >= 0 && length < len(p.ring) {
		clear(p.ring[length:])
		p.ring = p.ring[:length]
	}
	p.ringDropped = dropped
}

// Restore rolls the ephemeral tracker back to a prior Snapshot.
func (p *PostPinTracker) Restore(snap *postPinSnapshot) {
	if p == nil {
		return
	}
	if snap == nil || !snap.active {
		p.active = false
		p.bornChunks = nil
		p.ring = nil
		p.ringCursor = 0
		return
	}
	p.active = true
	p.bornChunks = snap.bornChunks
	p.ring = snap.ring
	p.ringCursor = snap.ringCursor
	p.ringDropped = snap.dropped
}

// PruneTxnWithIntervalCapability runs standard watermark pruning for b == 0 and
// r < minPinned pages, then promotes any tracked post-pin retired pages that
// satisfy cap.PermitsInterval(b, r) without violating the active pin set or
// ray bounds. Returns the number of pages promoted via the post-pin ring.
func (p *PostPinTracker) PruneTxnWithIntervalCapability(txn *FreelistTxn, cap IntervalCapability) uint64 {
	if txn == nil || txn.consumed || cap.oldestRecoverableCommitSeq == 0 {
		return 0
	}
	txn.PruneWithCapability(cap.ToReuseCapability())
	if p == nil || !p.active || len(p.ring) == 0 || cap.blockAll || cap.fallbackWatermark || len(cap.pointPins) == 0 {
		return 0
	}

	maxScan := p.opts.MaxScan
	if maxScan <= 0 {
		maxScan = DefaultPostPinMaxScanPerPrune
	}
	maxPromote := p.opts.MaxPromote
	if maxPromote <= 0 {
		maxPromote = DefaultPostPinMaxPromotePerPrune
	}

	var promote []retiredPage
	idx := p.ringCursor
	if idx >= len(p.ring) {
		idx = 0
	}
	scanLimit := len(p.ring)
	if scanLimit > maxScan {
		scanLimit = maxScan
	}
	for scanned := 0; scanned < scanLimit && len(promote) < maxPromote && len(p.ring) > 0; {
		if idx >= len(p.ring) {
			idx = 0
		}
		entry := p.ring[idx]
		scanned++
		remove := false
		chunk := lookupChunk(txn.root, entry.pageID>>freelistChunkShift)
		offset := entry.pageID & (freelistChunkSize - 1)
		if chunk == nil {
			p.staleDropped++
			remove = true
		} else if curSeq := chunk.retired[offset]; curSeq == 0 {
			p.staleDropped++
			if chunk.isFree(offset) {
				p.ResetBorn(entry.pageID)
			}
			remove = true
		} else if curSeq != entry.lastReachableCommitSeq {
			p.staleDropped++
			remove = true
		} else if curBorn := p.BornSeq(entry.pageID); curBorn == 0 || curBorn != entry.bornSeq {
			p.staleDropped++
			remove = true
		} else if cap.PermitsInterval(entry.bornSeq, entry.lastReachableCommitSeq) {
			promote = append(promote, retiredPage{id: entry.pageID, lastReachableCommitSeq: curSeq})
			p.ResetBorn(entry.pageID)
			remove = true
		}
		if remove {
			last := len(p.ring) - 1
			p.ring[idx] = p.ring[last]
			p.ring[last] = postPinRetiredEntry{}
			p.ring = p.ring[:last]
			continue
		}
		idx++
	}
	if len(p.ring) == 0 {
		p.ringCursor = 0
	} else {
		p.ringCursor = idx % len(p.ring)
	}

	if len(promote) == 0 {
		return 0
	}
	if len(promote) == 1 {
		item := promote[0]
		offset := item.id & (freelistChunkSize - 1)
		txn.mutate(item.id>>freelistChunkShift, func(c *stateChunk) {
			c.retired[offset] = 0
			c.setFree(offset, true)
		})
	} else {
		sort.SliceStable(promote, func(i, j int) bool {
			return promote[i].id>>freelistChunkShift < promote[j].id>>freelistChunkShift
		})
		for start := 0; start < len(promote); {
			chunkNo := promote[start].id >> freelistChunkShift
			end := start + 1
			for end < len(promote) && promote[end].id>>freelistChunkShift == chunkNo {
				end++
			}
			items := promote[start:end]
			txn.mutateMany(chunkNo, uint64(len(items)), func(c *stateChunk) {
				for _, item := range items {
					offset := item.id & (freelistChunkSize - 1)
					c.retired[offset] = 0
					c.setFree(offset, true)
				}
			})
			start = end
		}
	}
	txn.removeAllocatedMany(promote)
	p.promoted += uint64(len(promote))
	return uint64(len(promote))
}
