package collections

import (
	"bytes"
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/cespare/xxhash/v2"
	"github.com/tree-db/compress/zstd"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/remotecolumn"
)

// ============================================================================
// Wave B3: Coalesced Deep-Queue MADV_WILLNEED & Sliding-Window Multi-Part Lookahead
// ============================================================================

const (
	// Coalesce adjacent/nearby unverified ranges within <= 8 KiB (2 pages)
	// gaps into sequential madvise(MADV_WILLNEED) runs up to 2 MiB per syscall
	// so block storage sees large sequential reads at high queue depth without
	// bridging across 10-64 KiB of unrequested neighboring columns/sections.
	columnAssetMadviseCoalesceGapBytes    int64 = 8 << 10
	columnAssetMadviseCoalesceMaxRunBytes int64 = 2 << 20

	// Stage 1 zero-fault metadata prefix size.
	// Modern v3/v4 parts place Manifest + Descriptor in the leading ~100-128 KiB
	// and colocate LayoutContract near the front (not at EOF); exact-range
	// MADV_WILLNEED for LayoutContract/ColumnStats/Descriptor is issued right
	// after manifest header parsing without wasting an EOF seek per part.
	columnLookaheadMetaPrefixBytes int64 = 128 << 10
	// Deprecated: kept for compilation compatibility with legacy test assertions
	// until Stage-1 prefix-only test updates land.
	columnLookaheadMetaTailBytes int64 = 32 << 10

	// When a selective query prunes down to <= 16 candidate parts, seed Stage-1
	// metadata hints across all surviving parts in parallel up front so small
	// part counts saturate block-storage queue depth immediately.
	columnLookaheadSelectiveAllPartsMax = 16
	columnLookaheadSeedParallelMax      = 8

	columnLookaheadMinInFlightBytes int64 = 4 << 20
	columnLookaheadMaxInFlightBytes int64 = 64 << 20
	columnLookaheadSmallRAMCutoff   int64 = 2 << 30
	columnLookaheadMediumRAMCutoff  int64 = 4 << 30
	columnLookaheadLargeRAMCutoff   int64 = 16 << 30
	columnLookaheadMaxPerPartBytes  int64 = 16 << 20
	columnLookaheadMinPerPartBytes  int64 = 512 << 10
)

// columnLookaheadHostMemOverride optionally overrides detected host/cgroup RAM
// in tests so small-RAM capping can be verified deterministically.
var columnLookaheadHostMemOverride atomic.Int64

type columnAssetByteRange struct {
	off    int64
	length int64
}

// madviseColumnAssetWillNeedMinWithHook invokes the test hook (when installed)
// and advises the kernel to prefetch [off, off+length) when length >= minBytes.
func madviseColumnAssetWillNeedMinWithHook(mapped []byte, off, length, minBytes int64) {
	if minBytes < 1 {
		minBytes = 1
	}
	if length < minBytes || off < 0 || off >= int64(len(mapped)) {
		return
	}
	if fn := columnAssetMadviseWillNeedHook.Load(); fn != nil {
		(*fn)(mapped, off, length)
	}
	madviseColumnAssetWillNeedMin(mapped, off, length, minBytes)
}

// coalesceColumnAssetMadviseRanges sorts valid positive byte ranges by offset,
// merges overlapping/nearby ranges separated by <= maxGap bytes, splits runs
// larger than maxRun bytes, and caps cumulative emitted bytes at totalBudget
// (when totalBudget > 0). Input slice may be reordered in place.
func coalesceColumnAssetMadviseRanges(
	ranges []columnAssetByteRange,
	maxGap int64,
	maxRun int64,
	totalBudget int64,
	dst []columnAssetByteRange,
) []columnAssetByteRange {
	out := dst[:0]
	n := 0
	for _, r := range ranges {
		if r.off < 0 || r.length <= 0 {
			continue
		}
		if r.off > math.MaxInt64-r.length {
			r.length = math.MaxInt64 - r.off
			if r.length <= 0 {
				continue
			}
		}
		ranges[n] = r
		n++
	}
	if n == 0 {
		return out
	}
	valid := ranges[:n]
	if n <= 32 {
		for i := 1; i < n; i++ {
			cur := valid[i]
			j := i - 1
			for j >= 0 && (valid[j].off > cur.off || (valid[j].off == cur.off && valid[j].length > cur.length)) {
				valid[j+1] = valid[j]
				j--
			}
			valid[j+1] = cur
		}
	} else {
		sort.Slice(valid, func(i, j int) bool {
			if valid[i].off != valid[j].off {
				return valid[i].off < valid[j].off
			}
			return valid[i].length < valid[j].length
		})
	}
	if maxGap < 0 {
		maxGap = 0
	}
	if maxRun <= 0 {
		maxRun = columnAssetMadviseCoalesceMaxRunBytes
	}

	var emittedBytes int64
	emitRun := func(start, end int64) bool {
		for start < end {
			chunk := end - start
			if chunk > maxRun {
				chunk = maxRun
			}
			if totalBudget > 0 {
				remaining := totalBudget - emittedBytes
				if remaining <= 0 {
					return false
				}
				if chunk > remaining {
					chunk = remaining
				}
			}
			out = append(out, columnAssetByteRange{off: start, length: chunk})
			emittedBytes += chunk
			start += chunk
			if totalBudget > 0 && emittedBytes >= totalBudget {
				return false
			}
		}
		return true
	}

	curStart := valid[0].off
	curEnd := valid[0].off + valid[0].length
	for i := 1; i < n; i++ {
		nextStart := valid[i].off
		nextEnd := valid[i].off + valid[i].length
		if nextStart <= curEnd || nextStart-curEnd <= maxGap {
			if nextEnd > curEnd {
				curEnd = nextEnd
			}
			continue
		}
		if !emitRun(curStart, curEnd) {
			return out
		}
		curStart = nextStart
		curEnd = nextEnd
	}
	_ = emitRun(curStart, curEnd)
	return out
}

// madviseCoalescedColumnAssetRanges coalesces rawRanges under the standard
// gap/run/budget policy and issues MADV_WILLNEED for each resulting run,
// returning the total bytes advised. Input rawRanges may be reordered in place.
func madviseCoalescedColumnAssetRanges(mapped []byte, rawRanges []columnAssetByteRange, budgetBytes int64) int64 {
	if len(mapped) == 0 || len(rawRanges) == 0 {
		return 0
	}
	var coalescedStack [32]columnAssetByteRange
	coalesced := coalesceColumnAssetMadviseRanges(
		rawRanges,
		columnAssetMadviseCoalesceGapBytes,
		columnAssetMadviseCoalesceMaxRunBytes,
		budgetBytes,
		coalescedStack[:0],
	)
	var advised int64
	for _, r := range coalesced {
		madviseColumnAssetWillNeedMinWithHook(mapped, r.off, r.length, columnAssetMadvisePrefetchMinBytes)
		advised += r.length
	}
	return advised
}

type columnLookaheadPrefetchBudget struct {
	windowParts      int
	maxInFlightBytes int64
	perPartCapBytes  int64
}

// resolveColumnLookaheadPrefetchBudget scales sliding-window lookahead depth
// and bytes-in-flight caps strictly with host/cgroup memory and block-cache
// budget so small-RAM hosts (e.g. 2 GiB / 4 GiB VMs) never thrash page cache
// while high-memory multi-core hosts saturate deep storage queues.
func resolveColumnLookaheadPrefetchBudget(hostMemBytes, blockCacheMaxBytes int64, workers, numParts int) columnLookaheadPrefetchBudget {
	if numParts <= 0 {
		return columnLookaheadPrefetchBudget{}
	}
	if workers < 1 {
		workers = 1
	}
	var (
		maxWin      int
		maxInFlight int64
	)
	switch {
	case hostMemBytes <= 0:
		// Unknown platform memory (e.g. wasm/fallback): stay conservative.
		maxWin = 4
		maxInFlight = 16 << 20
	case hostMemBytes <= columnLookaheadSmallRAMCutoff:
		maxWin = 2
		maxInFlight = 8 << 20
	case hostMemBytes <= columnLookaheadMediumRAMCutoff:
		maxWin = 4
		maxInFlight = 16 << 20
	case hostMemBytes <= columnLookaheadLargeRAMCutoff:
		maxWin = 6
		maxInFlight = 32 << 20
	default:
		maxWin = 8
		maxInFlight = columnLookaheadMaxInFlightBytes
	}
	if blockCacheMaxBytes > 0 {
		bcCap := blockCacheMaxBytes / 2
		if bcCap < columnLookaheadMinInFlightBytes {
			bcCap = columnLookaheadMinInFlightBytes
		}
		if maxInFlight > bcCap {
			maxInFlight = bcCap
		}
	}
	win := workers * 2
	if win < 2 {
		win = 2
	}
	if win > maxWin {
		win = maxWin
	}
	if win > numParts {
		win = numParts
	}
	perPart := maxInFlight / 2
	if numParts <= 4 {
		// When only 1..4 candidate parts survive pruning, divide the total
		// in-flight budget fairly across the surviving parts so wide 20-32 MiB
		// parts on large-RAM hosts aren't truncated at 16 MiB while small-RAM
		// hosts remain strictly bounded by maxInFlightBytes.
		if fairShare := maxInFlight / int64(numParts); fairShare > perPart {
			perPart = fairShare
		}
	} else if perPart > columnLookaheadMaxPerPartBytes {
		perPart = columnLookaheadMaxPerPartBytes
	}
	if perPart < columnLookaheadMinPerPartBytes {
		perPart = columnLookaheadMinPerPartBytes
	}
	if perPart > maxInFlight {
		perPart = maxInFlight
	}
	return columnLookaheadPrefetchBudget{
		windowParts:      win,
		maxInFlightBytes: maxInFlight,
		perPartCapBytes:  perPart,
	}
}

func currentColumnLookaheadPrefetchBudget(workers, numParts int) columnLookaheadPrefetchBudget {
	hostMem := columnLookaheadHostMemOverride.Load()
	if hostMem <= 0 {
		hostMem = detectEffectiveHostMemoryBytes()
	}
	var bcMax int64
	if bc := activeColumnBlockCache(); bc != nil && bc.enabled() {
		bcMax = bc.maxBytes
	}
	return resolveColumnLookaheadPrefetchBudget(hostMem, bcMax, workers, numParts)
}

type columnPartLookaheadPrefetcher struct {
	partRefs         []ColumnAssetRef
	partSlotByTask   []int
	budget           columnLookaheadPrefetchBudget
	projectedCols    []string
	includeDict      bool
	lightDictCols    map[string]struct{}
	enableStage2     bool
	cleanRootDir     string
	allowHeaderCache bool

	stage1Claimed  []atomic.Bool
	stage1Ready    []atomic.Bool
	stage2Done     []atomic.Bool
	budgetMu       sync.Mutex
	partAdvised    []int64
	partReleased   []bool
	inFlightBytes  int64
	stage1Frontier atomic.Int64
	stage2Frontier atomic.Int64
}

func newColumnPartLookaheadPrefetcher(
	taskRefs []ColumnAssetRef,
	workers int,
	projectedCols []string,
	includeDict bool,
	enableStage2 bool,
	cleanRootDir string,
	allowHeaderCache bool,
) *columnPartLookaheadPrefetcher {
	if len(taskRefs) == 0 {
		return nil
	}
	// Deduplicate consecutive or repeated refs (e.g. intra-part granule splits)
	// into unique part slots while preserving first-seen dispatch order.
	partSlotByTask := make([]int, len(taskRefs))
	slotByRef := make(map[ColumnAssetRef]int, len(taskRefs))
	uniqueRefs := make([]ColumnAssetRef, 0, len(taskRefs))
	for i, ref := range taskRefs {
		if slot, ok := slotByRef[ref]; ok {
			partSlotByTask[i] = slot
			continue
		}
		slot := len(uniqueRefs)
		slotByRef[ref] = slot
		uniqueRefs = append(uniqueRefs, ref)
		partSlotByTask[i] = slot
	}
	if len(uniqueRefs) == 0 {
		return nil
	}
	budget := currentColumnLookaheadPrefetchBudget(workers, len(uniqueRefs))
	if budget.windowParts <= 0 || budget.maxInFlightBytes <= 0 {
		return nil
	}
	return &columnPartLookaheadPrefetcher{
		partRefs:         uniqueRefs,
		partSlotByTask:   partSlotByTask,
		budget:           budget,
		projectedCols:    projectedCols,
		includeDict:      includeDict,
		enableStage2:     enableStage2 && len(projectedCols) > 0,
		cleanRootDir:     cleanRootDir,
		allowHeaderCache: allowHeaderCache,
		stage1Claimed:    make([]atomic.Bool, len(uniqueRefs)),
		stage1Ready:      make([]atomic.Bool, len(uniqueRefs)),
		stage2Done:       make([]atomic.Bool, len(uniqueRefs)),
		partAdvised:      make([]int64, len(uniqueRefs)),
		partReleased:     make([]bool, len(uniqueRefs)),
	}
}

func (p *columnPartLookaheadPrefetcher) isBudgetFull() bool {
	p.budgetMu.Lock()
	full := p.inFlightBytes >= p.budget.maxInFlightBytes
	p.budgetMu.Unlock()
	return full
}

func (p *columnPartLookaheadPrefetcher) isPartReleased(partSlot int) bool {
	if p == nil || partSlot < 0 || partSlot >= len(p.partReleased) {
		return true
	}
	p.budgetMu.Lock()
	rel := p.partReleased[partSlot]
	p.budgetMu.Unlock()
	return rel
}

func (p *columnPartLookaheadPrefetcher) currentInFlightBytes() int64 {
	if p == nil {
		return 0
	}
	p.budgetMu.Lock()
	n := p.inFlightBytes
	p.budgetMu.Unlock()
	return n
}

func (p *columnPartLookaheadPrefetcher) reserveBytes(partSlot int, want int64) int64 {
	if p == nil || want <= 0 || partSlot < 0 || partSlot >= len(p.partReleased) {
		return 0
	}
	p.budgetMu.Lock()
	defer p.budgetMu.Unlock()
	if p.partReleased[partSlot] {
		return 0
	}
	rem := p.budget.maxInFlightBytes - p.inFlightBytes
	if rem <= 0 {
		return 0
	}
	grant := want
	if grant > rem {
		grant = rem
	}
	p.inFlightBytes += grant
	p.partAdvised[partSlot] += grant
	return grant
}

func (p *columnPartLookaheadPrefetcher) unreserveUnused(partSlot int, unused int64) {
	if p == nil || unused <= 0 || partSlot < 0 || partSlot >= len(p.partReleased) {
		return
	}
	p.budgetMu.Lock()
	defer p.budgetMu.Unlock()
	if p.partReleased[partSlot] {
		return
	}
	if unused > p.partAdvised[partSlot] {
		unused = p.partAdvised[partSlot]
	}
	p.partAdvised[partSlot] -= unused
	p.inFlightBytes -= unused
}

func (p *columnPartLookaheadPrefetcher) releasePart(partSlot int) {
	if p == nil || partSlot < 0 || partSlot >= len(p.partReleased) {
		return
	}
	p.budgetMu.Lock()
	if !p.partReleased[partSlot] {
		p.partReleased[partSlot] = true
		if n := p.partAdvised[partSlot]; n > 0 {
			p.partAdvised[partSlot] = 0
			p.inFlightBytes -= n
		}
	}
	p.budgetMu.Unlock()
}

func (p *columnPartLookaheadPrefetcher) onTaskDone(taskIdx int) {
	if p == nil || taskIdx < 0 || taskIdx >= len(p.partSlotByTask) {
		return
	}
	// Release once the task's part slot finishes; for intra-part sub-tasks the
	// part is already hot in page cache when the first sub-task completes.
	p.releasePart(p.partSlotByTask[taskIdx])
}

// seedInitial issues zero-fault async Stage-1 metadata MADV_WILLNEED across the
// initial sliding window of parts (or all surviving parts in parallel when a
// selective scan prunes down to <= 16 parts) before workers begin faulting on
// part 0.
func (p *columnPartLookaheadPrefetcher) seedInitial(rc *columnPhysicalAssetReadCache) {
	if p == nil || rc == nil {
		return
	}
	limit := p.budget.windowParts
	if len(p.partRefs) <= columnLookaheadSelectiveAllPartsMax &&
		p.budget.maxInFlightBytes >= int64(len(p.partRefs))*columnLookaheadMetaPrefixBytes*2 {
		limit = len(p.partRefs)
	}
	if limit > len(p.partRefs) {
		limit = len(p.partRefs)
	}
	if limit <= 1 {
		if limit == 1 && !p.isBudgetFull() {
			p.advisePartStage1(0, rc)
		}
		p.advanceFrontierMonotonic(&p.stage1Frontier, int64(limit))
		return
	}
	fanout := limit
	if fanout > columnLookaheadSeedParallelMax {
		fanout = columnLookaheadSeedParallelMax
	}
	var nextSlot atomic.Int64
	var wg sync.WaitGroup
	wg.Add(fanout)
	for g := 0; g < fanout; g++ {
		go func() {
			defer wg.Done()
			for {
				if p.isBudgetFull() {
					return
				}
				slot := int(nextSlot.Add(1) - 1)
				if slot >= limit {
					return
				}
				p.advisePartStage1(slot, rc)
			}
		}()
	}
	wg.Wait()
	p.advanceFrontierMonotonic(&p.stage1Frontier, int64(limit))
}

// onTaskStart advances Stage 1 (zero-fault metadata prefix + tail) and Stage 2
// (coalesced projected column sections) ahead of the worker's current task.
func (p *columnPartLookaheadPrefetcher) onTaskStart(taskIdx int, rc *columnPhysicalAssetReadCache) {
	if p == nil || rc == nil || taskIdx < 0 || taskIdx >= len(p.partSlotByTask) {
		return
	}
	curSlot := p.partSlotByTask[taskIdx]

	// Stage 1: advance up to 2 parts ahead within curSlot + windowParts.
	stage1Target := curSlot + p.budget.windowParts
	if stage1Target >= len(p.partRefs) {
		stage1Target = len(p.partRefs) - 1
	}
	for steps := 0; steps < 2; steps++ {
		if p.isBudgetFull() {
			break
		}
		slot, ok := p.claimFrontier(&p.stage1Frontier, curSlot+1, stage1Target)
		if !ok {
			break
		}
		p.advisePartStage1(slot, rc)
	}

	// Stage 2: for a part whose Stage 1 metadata hints have already been
	// published (or confirmed in the verification cache), parse its manifest
	// header and advise coalesced projected column sections ahead of the worker.
	// Unready slots are left eligible for retry rather than skipped permanently.
	if p.enableStage2 && !p.isBudgetFull() {
		lead := p.budget.windowParts / 2
		if lead < 1 {
			lead = 1
		}
		stage2Target := curSlot + lead
		if stage2Target >= len(p.partRefs) {
			stage2Target = len(p.partRefs) - 1
		}
		if slot, cachedSnap, ok := p.claimReadyCachedStage2Slot(curSlot+1, stage2Target); ok {
			p.advisePartStage2ClaimedWithHeader(slot, rc, cachedSnap)
		}
	}
}

func (p *columnPartLookaheadPrefetcher) claimReadyCachedStage2Slot(minSlot, maxSlot int) (int, *columnPartHeaderCacheSnapshot, bool) {
	if minSlot > maxSlot || !p.allowHeaderCache || p.cleanRootDir == "" {
		return 0, nil, false
	}
	start := int(p.stage2Frontier.Load())
	if start < minSlot {
		start = minSlot
	}
	seenGap := false
	for s := start; s <= maxSlot; s++ {
		if p.isPartReleased(s) || p.stage2Done[s].Load() {
			if !seenGap {
				p.advanceFrontierMonotonic(&p.stage2Frontier, int64(s+1))
			}
			continue
		}
		if !p.stage1Ready[s].Load() {
			seenGap = true
			continue
		}
		ref := p.partRefs[s]
		if ref.Length <= 0 {
			seenGap = true
			continue
		}
		hk, ok := columnPartHeaderCacheKeyForCleanRoot(p.cleanRootDir, ref)
		if !ok {
			seenGap = true
			continue
		}
		snap, hit := globalColumnPartHeaderCache.get(hk)
		if !hit {
			// Header is still cold: skip without consuming stage2Done or
			// advancing stage2Frontier so a later warm candidate can be advised
			// and this slot stays eligible once its header is cached.
			seenGap = true
			continue
		}
		if p.stage2Done[s].CompareAndSwap(false, true) {
			if !seenGap && s == start {
				p.advanceFrontierMonotonic(&p.stage2Frontier, int64(s+1))
			}
			return s, &snap, true
		}
		seenGap = true
	}
	return 0, nil, false
}

func (p *columnPartLookaheadPrefetcher) claimReadyStage2Slot(minSlot, maxSlot int) (int, bool) {
	if minSlot > maxSlot {
		return 0, false
	}
	start := int(p.stage2Frontier.Load())
	if start < minSlot {
		start = minSlot
	}
	for s := start; s <= maxSlot; s++ {
		if p.isPartReleased(s) || p.stage2Done[s].Load() {
			p.advanceFrontierMonotonic(&p.stage2Frontier, int64(s+1))
			continue
		}
		if !p.stage1Ready[s].Load() {
			// Stage 1 is still in progress (or did not run yet): leave s eligible
			// for retry on a future onTaskStart without advancing stage2Frontier past it.
			continue
		}
		if p.stage2Done[s].CompareAndSwap(false, true) {
			if s == start {
				p.advanceFrontierMonotonic(&p.stage2Frontier, int64(s+1))
			}
			return s, true
		}
	}
	return 0, false
}

func (p *columnPartLookaheadPrefetcher) advanceFrontierMonotonic(frontier *atomic.Int64, target int64) {
	for {
		cur := frontier.Load()
		if cur >= target {
			return
		}
		if frontier.CompareAndSwap(cur, target) {
			return
		}
	}
}

func (p *columnPartLookaheadPrefetcher) claimFrontier(frontier *atomic.Int64, minSlot, maxSlot int) (int, bool) {
	if minSlot > maxSlot {
		return 0, false
	}
	for {
		cur := int(frontier.Load())
		next := cur
		if next < minSlot {
			next = minSlot
		}
		if next > maxSlot {
			return 0, false
		}
		if frontier.CompareAndSwap(int64(cur), int64(next+1)) {
			return next, true
		}
	}
}

// borrowSpeculativeMappedView borrows a short-lived mapped view using an
// ephemeral read cache so speculative lookahead advice never pins segment
// handles/mmap leases in the advising worker's demand-read cache for the rest
// of the scan.
func borrowSpeculativeMappedView(
	templateRC *columnPhysicalAssetReadCache,
	ref ColumnAssetRef,
	checkEncryptedMagic bool,
) (columnPhysicalAssetProjectedView, *columnPhysicalAssetReadCache, func(), bool) {
	if templateRC == nil || templateRC.rootDir == "" || templateRC.namespace == "" {
		return columnPhysicalAssetProjectedView{}, nil, nil, false
	}
	specRC, err := newColumnPhysicalAssetReadCacheWithIntegrity(templateRC.rootDir, templateRC.namespace, templateRC.readIntegrity)
	if err != nil {
		return columnPhysicalAssetProjectedView{}, nil, nil, false
	}
	specRC.returnViews = true
	specRC.forceReadAtFallback = templateRC.forceReadAtFallback
	specRC.mmapPool = templateRC.mmapPool
	specRC.resourceManager = templateRC.resourceManager
	specRC.resourceScope = templateRC.resourceScope
	specRC.resourceReason = templateRC.resourceReason
	var (
		pview    columnPhysicalAssetProjectedView
		usedLazy bool
	)
	if checkEncryptedMagic {
		pview, usedLazy, err = specRC.acquireProjectedMappedView(ref)
	} else {
		pview, usedLazy, err = specRC.acquireProjectedMappedViewNoTouch(ref)
	}
	if err != nil || !usedLazy || pview.reader == nil || len(pview.reader.mmap) == 0 {
		_ = specRC.close()
		return columnPhysicalAssetProjectedView{}, nil, nil, false
	}
	return pview, &specRC, func() { _ = specRC.close() }, true
}

func (p *columnPartLookaheadPrefetcher) advisePartStage1(slot int, rc *columnPhysicalAssetReadCache) {
	if slot < 0 || slot >= len(p.partRefs) || p.isPartReleased(slot) {
		return
	}
	if !p.stage1Claimed[slot].CompareAndSwap(false, true) {
		return
	}
	ref := p.partRefs[slot]
	if ref.Length <= 0 {
		return
	}
	pview, specRC, releaseView, ok := borrowSpeculativeMappedView(rc, ref, false)
	if !ok {
		return
	}
	defer releaseView()
	if columnAssetVerifiedChecksumCacheContains(specRC.rootDir, ref, pview.fileIdentity) ||
		columnAssetVerifiedSectionCacheContains(specRC.rootDir, ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0) {
		p.stage1Ready[slot].Store(true)
		return
	}

	prefixLen := columnLookaheadMetaPrefixBytes
	if ref.Length < prefixLen {
		prefixLen = ref.Length
	}
	rawRanges := [1]columnAssetByteRange{{off: ref.Offset, length: prefixLen}}
	want := prefixLen
	if want > p.budget.perPartCapBytes {
		want = p.budget.perPartCapBytes
	}
	granted := p.reserveBytes(slot, want)
	if granted <= 0 {
		// Allow Stage 1 retry once budget frees up; do not publish stage1Ready.
		p.stage1Claimed[slot].Store(false)
		return
	}
	var coalescedBuf [4]columnAssetByteRange
	coalesced := coalesceColumnAssetMadviseRanges(
		rawRanges[:],
		columnAssetMadviseCoalesceGapBytes,
		columnAssetMadviseCoalesceMaxRunBytes,
		granted,
		coalescedBuf[:0],
	)
	var advised int64
	for _, r := range coalesced {
		madviseColumnAssetWillNeedMinWithHook(pview.reader.mmap, r.off, r.length, columnAssetMadvisePrefetchMinBytes)
		advised += r.length
	}
	if advised < granted {
		p.unreserveUnused(slot, granted-advised)
	}
	p.stage1Ready[slot].Store(true)
}

func (p *columnPartLookaheadPrefetcher) advisePartStage2(slot int, rc *columnPhysicalAssetReadCache) {
	if slot < 0 || slot >= len(p.partRefs) || p.isPartReleased(slot) {
		return
	}
	if !p.stage1Ready[slot].Load() {
		return
	}
	if !p.stage2Done[slot].CompareAndSwap(false, true) {
		return
	}
	p.advisePartStage2Claimed(slot, rc)
}

func (p *columnPartLookaheadPrefetcher) advisePartStage2Claimed(slot int, rc *columnPhysicalAssetReadCache) {
	if slot < 0 || slot >= len(p.partRefs) || p.isPartReleased(slot) {
		return
	}
	ref := p.partRefs[slot]
	if ref.Length <= 0 {
		return
	}
	// Keep speculative Stage 2 off uncached header parsing on scan workers:
	// only proceed when the parsed header is already cached.
	if !p.allowHeaderCache || p.cleanRootDir == "" {
		return
	}
	hk, ok := columnPartHeaderCacheKeyForCleanRoot(p.cleanRootDir, ref)
	if !ok {
		return
	}
	cachedSnap, hit := globalColumnPartHeaderCache.get(hk)
	if !hit {
		return
	}
	p.advisePartStage2ClaimedWithHeader(slot, rc, &cachedSnap)
}

func (p *columnPartLookaheadPrefetcher) advisePartStage2ClaimedWithHeader(slot int, rc *columnPhysicalAssetReadCache, cachedSnap *columnPartHeaderCacheSnapshot) {
	if slot < 0 || slot >= len(p.partRefs) || p.isPartReleased(slot) || cachedSnap == nil {
		return
	}
	ref := p.partRefs[slot]
	if ref.Length <= 0 {
		return
	}
	pview, specRC, releaseView, ok := borrowSpeculativeMappedView(rc, ref, true)
	if !ok || !pview.sectionScoped {
		if releaseView != nil {
			releaseView()
		}
		return
	}
	defer releaseView()
	if columnAssetVerifiedChecksumCacheContains(specRC.rootDir, ref, pview.fileIdentity) {
		return
	}

	var rangesBuf [24]columnAssetByteRange
	ranges := collectColumnPartStage2PrefetchRangesWithCachedHeader(
		specRC,
		ref,
		pview,
		p.projectedCols,
		p.includeDict,
		p.budget.perPartCapBytes,
		p.cleanRootDir,
		p.allowHeaderCache,
		cachedSnap,
		true,
		p.lightDictCols,
		rangesBuf[:0],
	)
	if len(ranges) == 0 {
		return
	}

	var want int64
	for _, r := range ranges {
		want += r.length
	}
	if want > p.budget.perPartCapBytes {
		want = p.budget.perPartCapBytes
	}
	granted := p.reserveBytes(slot, want)
	if granted <= 0 {
		return
	}
	var coalescedBuf [24]columnAssetByteRange
	coalesced := coalesceColumnAssetMadviseRanges(
		ranges,
		columnAssetMadviseCoalesceGapBytes,
		columnAssetMadviseCoalesceMaxRunBytes,
		granted,
		coalescedBuf[:0],
	)
	var advised int64
	for _, r := range coalesced {
		madviseColumnAssetWillNeedMinWithHook(pview.reader.mmap, r.off, r.length, columnAssetMadvisePrefetchMinBytes)
		advised += r.length
	}
	if advised < granted {
		p.unreserveUnused(slot, granted-advised)
	}
}

// ============================================================================
// Wave B1b: Compact Generation-Level Zone & Stats Summary Sidecar (TCGS v1/v2)
// ============================================================================

const (
	columnGenerationSummaryFileName        = "gen_summary_v1.tcs"
	columnGenerationSummaryMagic           = uint32(0x53474354) // "TCGS" little-endian
	columnGenerationSummaryVersionV1       = uint16(1)
	columnGenerationSummaryVersion         = uint16(2)
	columnGenerationSummaryHeaderBytes     = 64
	columnGenerationSummaryFlagZSTD        = uint16(1 << 0)
	columnGenerationSummaryMaxParts        = 1 << 20
	columnGenerationSummaryMaxColumns      = 65536
	columnGenerationSummaryMaxStringBytes  = 64
	columnGenerationSummaryMaxRawBytes     = 32 << 20
	columnGenerationSummaryMaxStoredBytes  = 16 << 20
	columnGenerationSummaryMaxDecodedBytes = 64 << 20
	columnGenerationSummaryCacheMaxEntries = 64
	columnGenerationSummaryCacheMaxBytes   = 32 << 20

	// Minimum encoded wire bytes for pre-allocation bounds validation:
	//   - column name: 1-byte uvarint length
	//   - part record (v1): 7 uvarints (gen, partID, fileID, off, len, rows, granules) + uint32 crc + flags byte + intColCount uvarint = 13 bytes
	//   - part record (v2): v1 + strColCount uvarint = 14 bytes
	//   - int64 stat:  colIdx uvarint + flags byte + valCount uvarint = 3 bytes
	//   - string stat: colIdx uvarint + flags byte = 2 bytes
	columnGenerationSummaryMinColNameBytes = 1
	columnGenerationSummaryMinPartBytesV1  = 13
	columnGenerationSummaryMinPartBytes    = 14
	columnGenerationSummaryMinStatBytes    = 3
	columnGenerationSummaryMinStrStatBytes = 2

	columnGenerationSummaryEncryptedHeaderLen = 5
	columnGenerationSummaryEncryptedVersion   = byte(1)
	// Hard upper bound on sidecar file bytes (header + max stored payload +
	// optional AEAD envelope overhead) enforced BEFORE reading the file into RAM.
	columnGenerationSummaryMaxFileBytes = int64(columnGenerationSummaryHeaderBytes + columnGenerationSummaryMaxStoredBytes + columnGenerationSummaryEncryptedHeaderLen + crypto.FrameOverhead)

	colGenPartFlagHasIntStats      uint8 = 1 << 0
	colGenPartFlagHasSortKeyBounds uint8 = 1 << 1
	colGenPartFlagHasStrStats      uint8 = 1 << 2

	colGenColFlagHasMinMax        uint8 = 1 << 0
	colGenColFlagSumValid         uint8 = 1 << 1
	colGenColFlagHasSum128        uint8 = 1 << 2
	colGenColFlagHasZeroCount     uint8 = 1 << 3
	colGenColFlagHasNullOrDefault uint8 = 1 << 4

	colGenStrFlagHasMinMax uint8 = 1 << 0
	colGenStrFlagAllNull   uint8 = 1 << 1
	colGenStrFlagHasNull   uint8 = 1 << 2
)

// ColumnGenerationStringColumnStats holds compact per-part dictionary string
// column stats sufficient for exact metadata MIN/MAX, part-level string zone
// pruning, and string ORDER BY / Top-K part ordering. Columns whose Min or Max
// exceeds columnGenerationSummaryMaxStringBytes are omitted from the sidecar so
// wide string columns (e.g. URLs/params) never bloat the summary.
type ColumnGenerationStringColumnStats struct {
	HasMinMax bool
	AllNull   bool
	HasNull   bool
	Min       string
	Max       string
}

// ColumnGenerationInt64ColumnStats holds compact per-part integer column stats
// sufficient for exact metadata aggregates and part-level integer zone pruning.
type ColumnGenerationInt64ColumnStats struct {
	Count        int
	NullCount    int
	DefaultCount int
	ValueCount   int
	HasMinMax    bool
	Min          int64
	Max          int64
	SumValid     bool
	Sum          int64
	HasSum128    bool
	Sum128Lo     uint64
	Sum128Hi     int64
	HasZeroCount bool
	ZeroCount    uint64
}

type columnGenerationPartRefKey struct {
	Generation uint64
	PartID     uint64
	FileID     uint32
	Offset     int64
	Length     int64
	Checksum   uint32
}

func columnGenerationPartRefKeyFromRef(ref ColumnAssetRef) columnGenerationPartRefKey {
	return columnGenerationPartRefKey{
		Generation: ref.Generation,
		PartID:     ref.PartID,
		FileID:     ref.FileID,
		Offset:     ref.Offset,
		Length:     ref.Length,
		Checksum:   ref.Checksum,
	}
}

// ColumnGenerationPartSummary holds compact per-part row, granule, sort-key,
// integer, and bounded dictionary-string column statistics for one immutable
// typed_column_part.
type ColumnGenerationPartSummary struct {
	Ref              ColumnAssetRef
	Rows             int
	Granules         int
	HasIntStats      bool
	HasStrStats      bool
	HasSortKeyBounds bool
	SortKeyMin       int64
	SortKeyMax       int64
	// Sorted by colIdx ascending for zero-allocation O(log K) lookup.
	intColIndices []uint32
	intColStats   []ColumnGenerationInt64ColumnStats
	strColIndices []uint32
	strColStats   []ColumnGenerationStringColumnStats
}

// ColumnGenerationSummary is the verified generation-level zone & stats
// summary for an insert-only typed column generation.
type ColumnGenerationSummary struct {
	Version                uint16
	ManifestGeneration     uint64
	ActiveManifestChecksum uint64
	SchemaHash             uint64
	PartsDigest            uint64
	ColNames               []string
	colIndex               map[string]int
	Parts                  []ColumnGenerationPartSummary
	partIndex              map[columnGenerationPartRefKey]int
}

func (s *ColumnGenerationSummary) buildIndexes() {
	if s == nil {
		return
	}
	s.colIndex = make(map[string]int, len(s.ColNames))
	for i, name := range s.ColNames {
		s.colIndex[name] = i
	}
	s.partIndex = make(map[columnGenerationPartRefKey]int, len(s.Parts))
	for i := range s.Parts {
		s.partIndex[columnGenerationPartRefKeyFromRef(s.Parts[i].Ref)] = i
	}
}

func (s *ColumnGenerationSummary) columnIdx(colName string) (uint32, bool) {
	if s == nil || len(s.colIndex) == 0 {
		return 0, false
	}
	idx, ok := s.colIndex[colName]
	if !ok {
		return 0, false
	}
	return uint32(idx), true
}

func (s *ColumnGenerationSummary) partByRef(ref ColumnAssetRef) (*ColumnGenerationPartSummary, bool) {
	if s == nil || len(s.partIndex) == 0 {
		return nil, false
	}
	idx, ok := s.partIndex[columnGenerationPartRefKeyFromRef(ref)]
	if !ok || idx < 0 || idx >= len(s.Parts) {
		return nil, false
	}
	return &s.Parts[idx], true
}

func (p *ColumnGenerationPartSummary) int64ColumnByIdx(colIdx uint32) (ColumnGenerationInt64ColumnStats, bool) {
	if p == nil || len(p.intColIndices) == 0 {
		return ColumnGenerationInt64ColumnStats{}, false
	}
	lo, hi := 0, len(p.intColIndices)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if p.intColIndices[mid] < colIdx {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(p.intColIndices) && p.intColIndices[lo] == colIdx {
		return p.intColStats[lo], true
	}
	return ColumnGenerationInt64ColumnStats{}, false
}

func (s *ColumnGenerationSummary) int64Column(part *ColumnGenerationPartSummary, colName string) (ColumnGenerationInt64ColumnStats, bool) {
	if s == nil || part == nil || !part.HasIntStats {
		return ColumnGenerationInt64ColumnStats{}, false
	}
	idx, ok := s.columnIdx(colName)
	if !ok {
		return ColumnGenerationInt64ColumnStats{}, false
	}
	return part.int64ColumnByIdx(idx)
}

func (p *ColumnGenerationPartSummary) strColumnByIdx(colIdx uint32) (ColumnGenerationStringColumnStats, bool) {
	if p == nil || len(p.strColIndices) == 0 {
		return ColumnGenerationStringColumnStats{}, false
	}
	lo, hi := 0, len(p.strColIndices)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if p.strColIndices[mid] < colIdx {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(p.strColIndices) && p.strColIndices[lo] == colIdx {
		return p.strColStats[lo], true
	}
	return ColumnGenerationStringColumnStats{}, false
}

func (s *ColumnGenerationSummary) strColumn(part *ColumnGenerationPartSummary, colName string) (ColumnGenerationStringColumnStats, bool) {
	if s == nil || part == nil || !part.HasStrStats {
		return ColumnGenerationStringColumnStats{}, false
	}
	idx, ok := s.columnIdx(colName)
	if !ok {
		return ColumnGenerationStringColumnStats{}, false
	}
	return part.strColumnByIdx(idx)
}

// columnGenerationSummaryPartsDigest computes a deterministic xxHash64 over the
// exact ordered sequence of live typed_column_part refs so any part addition,
// removal, reorder, rewrite, or checksum change invalidates stale summaries.
func columnGenerationSummaryPartsDigest(refs []columnManifestAssetRefForScan) uint64 {
	var d xxhash.Digest
	d.Reset()
	writeHashUint64(&d, uint64(len(refs)))
	for i := range refs {
		r := refs[i].Ref
		writeHashUint64(&d, r.Generation)
		writeHashUint64(&d, r.PartID)
		writeHashUint64(&d, uint64(r.FileID))
		writeHashUint64(&d, uint64(r.Offset))
		writeHashUint64(&d, uint64(r.Length))
		writeHashUint64(&d, uint64(r.Checksum))
	}
	sum := d.Sum64()
	if sum == 0 {
		return 1
	}
	return sum
}

func columnGenerationSummaryPartsDigestFromSummary(parts []ColumnGenerationPartSummary) uint64 {
	var d xxhash.Digest
	d.Reset()
	writeHashUint64(&d, uint64(len(parts)))
	for i := range parts {
		r := parts[i].Ref
		writeHashUint64(&d, r.Generation)
		writeHashUint64(&d, r.PartID)
		writeHashUint64(&d, uint64(r.FileID))
		writeHashUint64(&d, uint64(r.Offset))
		writeHashUint64(&d, uint64(r.Length))
		writeHashUint64(&d, uint64(r.Checksum))
	}
	sum := d.Sum64()
	if sum == 0 {
		return 1
	}
	return sum
}

var (
	errColumnGenerationSummaryExceedsBudget        = errors.New("collections: column generation summary exceeds size/memory budget")
	columnGenerationSummaryMaxDecodedBytesOverride atomic.Int64
)

func columnGenerationSummaryMaxDecodedBytesLimit() int64 {
	if v := columnGenerationSummaryMaxDecodedBytesOverride.Load(); v > 0 {
		return v
	}
	return columnGenerationSummaryMaxDecodedBytes
}

// columnGenerationSummaryDecodedBytes computes the exact decoded-memory budget
// shared by the encoder/publisher, decoder, and LRU cache so a sidecar that
// would fail decoder memory checks is never published on disk.
func columnGenerationSummaryDecodedBytes(s *ColumnGenerationSummary) int64 {
	if s == nil {
		return 0
	}
	total := int64(unsafe.Sizeof(ColumnGenerationSummary{}))
	total += int64(len(s.ColNames)) * (int64(unsafe.Sizeof("")) + 48)
	for _, name := range s.ColNames {
		total += int64(len(name))
	}
	total += int64(len(s.Parts)) * (int64(unsafe.Sizeof(ColumnGenerationPartSummary{})) + 48)
	perStatBytes := int64(unsafe.Sizeof(uint32(0))) + int64(unsafe.Sizeof(ColumnGenerationInt64ColumnStats{}))
	perStrStatBytes := int64(unsafe.Sizeof(uint32(0))) + int64(unsafe.Sizeof(ColumnGenerationStringColumnStats{}))
	for i := range s.Parts {
		total += int64(len(s.Parts[i].intColStats)) * perStatBytes
		total += int64(len(s.Parts[i].strColStats)) * perStrStatBytes
		for j := range s.Parts[i].strColStats {
			total += int64(len(s.Parts[i].strColStats[j].Min)) + int64(len(s.Parts[i].strColStats[j].Max))
		}
	}
	return total
}

func encodeColumnGenerationSummary(s *ColumnGenerationSummary) ([]byte, error) {
	if s == nil {
		return nil, errors.New("collections: nil column generation summary")
	}
	if len(s.Parts) > columnGenerationSummaryMaxParts {
		return nil, fmt.Errorf("%w: part_count=%d exceeds max %d", errColumnGenerationSummaryExceedsBudget, len(s.Parts), columnGenerationSummaryMaxParts)
	}
	if len(s.ColNames) > columnGenerationSummaryMaxColumns {
		return nil, fmt.Errorf("%w: column_count=%d exceeds max %d", errColumnGenerationSummaryExceedsBudget, len(s.ColNames), columnGenerationSummaryMaxColumns)
	}
	if maxDecoded := columnGenerationSummaryMaxDecodedBytesLimit(); columnGenerationSummaryDecodedBytes(s) > maxDecoded {
		return nil, fmt.Errorf("%w: decoded_bytes=%d exceeds max %d", errColumnGenerationSummaryExceedsBudget, columnGenerationSummaryDecodedBytes(s), maxDecoded)
	}

	var payload bytes.Buffer
	var vbuf [binary.MaxVarintLen64]byte
	writeUvarint := func(v uint64) {
		n := binary.PutUvarint(vbuf[:], v)
		payload.Write(vbuf[:n])
	}
	writeVarint := func(v int64) {
		n := binary.PutVarint(vbuf[:], v)
		payload.Write(vbuf[:n])
	}

	for _, name := range s.ColNames {
		writeUvarint(uint64(len(name)))
		payload.WriteString(name)
	}
	var le4 [4]byte
	for i := range s.Parts {
		p := &s.Parts[i]
		if p.Rows < 0 || p.Granules < 0 || p.Ref.Offset < 0 || p.Ref.Length < 0 {
			return nil, fmt.Errorf("collections: invalid negative bounds in generation summary part[%d]", i)
		}
		if len(p.intColIndices) != len(p.intColStats) {
			return nil, fmt.Errorf("collections: mismatched int col indices/stats in generation summary part[%d]", i)
		}
		if len(p.strColIndices) != len(p.strColStats) {
			return nil, fmt.Errorf("collections: mismatched string col indices/stats in generation summary part[%d]", i)
		}
		if len(p.strColIndices) > 0 && !p.HasStrStats {
			return nil, fmt.Errorf("collections: generation summary part[%d] has string stats without HasStrStats flag", i)
		}
		writeUvarint(p.Ref.Generation)
		writeUvarint(p.Ref.PartID)
		writeUvarint(uint64(p.Ref.FileID))
		writeUvarint(uint64(p.Ref.Offset))
		writeUvarint(uint64(p.Ref.Length))
		binary.LittleEndian.PutUint32(le4[:], p.Ref.Checksum)
		payload.Write(le4[:])
		writeUvarint(uint64(p.Rows))
		writeUvarint(uint64(p.Granules))

		var pflags uint8
		if p.HasIntStats {
			pflags |= colGenPartFlagHasIntStats
		}
		if p.HasSortKeyBounds {
			pflags |= colGenPartFlagHasSortKeyBounds
		}
		if p.HasStrStats {
			pflags |= colGenPartFlagHasStrStats
		}
		payload.WriteByte(pflags)
		if p.HasSortKeyBounds {
			writeVarint(p.SortKeyMin)
			writeVarint(p.SortKeyMax)
		}
		writeUvarint(uint64(len(p.intColIndices)))
		for j, colIdx := range p.intColIndices {
			if int(colIdx) >= len(s.ColNames) {
				return nil, fmt.Errorf("collections: generation summary part[%d] col_idx=%d out of bounds", i, colIdx)
			}
			st := p.intColStats[j]
			if st.Count < 0 || st.NullCount < 0 || st.DefaultCount < 0 || st.ValueCount < 0 {
				return nil, fmt.Errorf("collections: generation summary part[%d] negative counts", i)
			}
			writeUvarint(uint64(colIdx))
			var cflags uint8
			if st.HasMinMax {
				cflags |= colGenColFlagHasMinMax
			}
			if st.SumValid {
				cflags |= colGenColFlagSumValid
			}
			if st.HasSum128 {
				cflags |= colGenColFlagHasSum128
			}
			if st.HasZeroCount {
				cflags |= colGenColFlagHasZeroCount
			}
			hasNullOrDefault := st.NullCount != 0 || st.DefaultCount != 0 || st.Count != st.ValueCount || st.Count != p.Rows
			if hasNullOrDefault {
				cflags |= colGenColFlagHasNullOrDefault
			}
			payload.WriteByte(cflags)
			writeUvarint(uint64(st.ValueCount))
			if hasNullOrDefault {
				writeUvarint(uint64(st.Count))
				writeUvarint(uint64(st.NullCount))
				writeUvarint(uint64(st.DefaultCount))
			}
			if st.HasMinMax {
				writeVarint(st.Min)
				writeVarint(st.Max)
			}
			if st.SumValid {
				writeVarint(st.Sum)
			}
			if st.HasSum128 {
				writeUvarint(st.Sum128Lo)
				writeVarint(st.Sum128Hi)
			}
			if st.HasZeroCount {
				writeUvarint(st.ZeroCount)
			}
		}
		writeUvarint(uint64(len(p.strColIndices)))
		var prevStrColIdx uint32
		for j, colIdx := range p.strColIndices {
			if int(colIdx) >= len(s.ColNames) {
				return nil, fmt.Errorf("collections: generation summary part[%d] str_col_idx=%d out of bounds", i, colIdx)
			}
			if j > 0 && colIdx <= prevStrColIdx {
				return nil, fmt.Errorf("collections: generation summary part[%d] unsorted or duplicate str_col_idx=%d", i, colIdx)
			}
			prevStrColIdx = colIdx
			st := p.strColStats[j]
			if st.HasMinMax == st.AllNull {
				return nil, fmt.Errorf("collections: generation summary part[%d] invalid string stat state has_min_max=%v all_null=%v", i, st.HasMinMax, st.AllNull)
			}
			if st.HasMinMax {
				if len(st.Min) > columnGenerationSummaryMaxStringBytes || len(st.Max) > columnGenerationSummaryMaxStringBytes {
					return nil, fmt.Errorf("collections: generation summary part[%d] string stat exceeds max %d bytes", i, columnGenerationSummaryMaxStringBytes)
				}
				if st.Min > st.Max {
					return nil, fmt.Errorf("collections: generation summary part[%d] string min > max", i)
				}
			}
			writeUvarint(uint64(colIdx))
			var sflags uint8
			if st.HasMinMax {
				sflags |= colGenStrFlagHasMinMax
			}
			if st.AllNull {
				sflags |= colGenStrFlagAllNull
			}
			if st.HasNull {
				sflags |= colGenStrFlagHasNull
			}
			payload.WriteByte(sflags)
			if st.HasMinMax {
				writeUvarint(uint64(len(st.Min)))
				payload.WriteString(st.Min)
				writeUvarint(uint64(len(st.Max)))
				payload.WriteString(st.Max)
			}
		}
	}

	rawPayload := payload.Bytes()
	if len(rawPayload) > columnGenerationSummaryMaxRawBytes {
		return nil, fmt.Errorf("%w: raw_bytes=%d exceeds max %d", errColumnGenerationSummaryExceedsBudget, len(rawPayload), columnGenerationSummaryMaxRawBytes)
	}

	storedPayload := rawPayload
	var flags uint16
	if len(rawPayload) >= 256 {
		enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
		if err == nil {
			compressed := enc.EncodeAll(rawPayload, make([]byte, 0, len(rawPayload)/2))
			_ = enc.Close()
			if len(compressed) < len(rawPayload) {
				storedPayload = compressed
				flags |= columnGenerationSummaryFlagZSTD
			}
		}
	}
	if len(storedPayload) > columnGenerationSummaryMaxStoredBytes {
		return nil, fmt.Errorf("%w: stored_bytes=%d exceeds max %d", errColumnGenerationSummaryExceedsBudget, len(storedPayload), columnGenerationSummaryMaxStoredBytes)
	}

	out := make([]byte, columnGenerationSummaryHeaderBytes+len(storedPayload))
	binary.LittleEndian.PutUint32(out[0:4], columnGenerationSummaryMagic)
	binary.LittleEndian.PutUint16(out[4:6], columnGenerationSummaryVersion)
	binary.LittleEndian.PutUint16(out[6:8], flags)
	binary.LittleEndian.PutUint64(out[8:16], s.ManifestGeneration)
	binary.LittleEndian.PutUint64(out[16:24], s.ActiveManifestChecksum)
	binary.LittleEndian.PutUint64(out[24:32], s.SchemaHash)
	partsDigest := s.PartsDigest
	if partsDigest == 0 {
		partsDigest = columnGenerationSummaryPartsDigestFromSummary(s.Parts)
	}
	binary.LittleEndian.PutUint64(out[32:40], partsDigest)
	binary.LittleEndian.PutUint32(out[40:44], uint32(len(s.Parts)))
	binary.LittleEndian.PutUint32(out[44:48], uint32(len(s.ColNames)))
	binary.LittleEndian.PutUint32(out[48:52], uint32(len(rawPayload)))
	binary.LittleEndian.PutUint32(out[52:56], uint32(len(storedPayload)))
	binary.LittleEndian.PutUint32(out[56:60], crc.Checksum(storedPayload))
	binary.LittleEndian.PutUint32(out[60:64], crc.Checksum(out[0:60]))
	copy(out[columnGenerationSummaryHeaderBytes:], storedPayload)
	return out, nil
}

func decodeColumnGenerationSummary(raw []byte) (*ColumnGenerationSummary, error) {
	if len(raw) < columnGenerationSummaryHeaderBytes {
		return nil, fmt.Errorf("collections: corrupt column generation summary: truncated header len=%d", len(raw))
	}
	magic := binary.LittleEndian.Uint32(raw[0:4])
	if magic != columnGenerationSummaryMagic {
		return nil, fmt.Errorf("collections: corrupt column generation summary: bad magic=0x%08x", magic)
	}
	version := binary.LittleEndian.Uint16(raw[4:6])
	if version != columnGenerationSummaryVersionV1 && version != columnGenerationSummaryVersion {
		return nil, fmt.Errorf("collections: corrupt column generation summary: unsupported version=%d", version)
	}
	flags := binary.LittleEndian.Uint16(raw[6:8])
	if flags&^columnGenerationSummaryFlagZSTD != 0 {
		return nil, fmt.Errorf("collections: corrupt column generation summary: unknown flags=0x%04x", flags)
	}
	wantHeaderCRC := binary.LittleEndian.Uint32(raw[60:64])
	if gotHeaderCRC := crc.Checksum(raw[0:60]); gotHeaderCRC != wantHeaderCRC {
		return nil, fmt.Errorf("collections: corrupt column generation summary: header checksum=%08x want %08x", gotHeaderCRC, wantHeaderCRC)
	}

	manifestGen := binary.LittleEndian.Uint64(raw[8:16])
	manifestChecksum := binary.LittleEndian.Uint64(raw[16:24])
	schemaHash := binary.LittleEndian.Uint64(raw[24:32])
	partsDigest := binary.LittleEndian.Uint64(raw[32:40])
	partCount := binary.LittleEndian.Uint32(raw[40:44])
	colCount := binary.LittleEndian.Uint32(raw[44:48])
	rawPayloadLen := binary.LittleEndian.Uint32(raw[48:52])
	storedPayloadLen := binary.LittleEndian.Uint32(raw[52:56])
	wantPayloadCRC := binary.LittleEndian.Uint32(raw[56:60])

	if partCount > columnGenerationSummaryMaxParts {
		return nil, fmt.Errorf("collections: corrupt column generation summary: part_count=%d exceeds max", partCount)
	}
	if colCount > columnGenerationSummaryMaxColumns {
		return nil, fmt.Errorf("collections: corrupt column generation summary: col_count=%d exceeds max", colCount)
	}
	if rawPayloadLen > columnGenerationSummaryMaxRawBytes || storedPayloadLen > columnGenerationSummaryMaxStoredBytes {
		return nil, fmt.Errorf("collections: corrupt column generation summary: payload bounds raw=%d stored=%d exceed max", rawPayloadLen, storedPayloadLen)
	}
	if uint64(len(raw)-columnGenerationSummaryHeaderBytes) != uint64(storedPayloadLen) {
		return nil, fmt.Errorf("collections: corrupt column generation summary: stored_len=%d actual=%d", storedPayloadLen, len(raw)-columnGenerationSummaryHeaderBytes)
	}
	storedPayload := raw[columnGenerationSummaryHeaderBytes:]
	if gotPayloadCRC := crc.Checksum(storedPayload); gotPayloadCRC != wantPayloadCRC {
		return nil, fmt.Errorf("collections: corrupt column generation summary: payload checksum=%08x want %08x", gotPayloadCRC, wantPayloadCRC)
	}

	var payload []byte
	if flags&columnGenerationSummaryFlagZSTD != 0 {
		dec, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderLowmem(true),
			zstd.WithDecodeAllCapLimit(true),
			zstd.WithDecoderMaxMemory(64<<20),
		)
		if err != nil {
			return nil, fmt.Errorf("collections: column generation summary zstd init: %w", err)
		}
		decoded, decErr := dec.DecodeAll(storedPayload, make([]byte, 0, rawPayloadLen))
		dec.Close()
		if decErr != nil {
			return nil, fmt.Errorf("collections: corrupt column generation summary: zstd decode: %w", decErr)
		}
		if uint64(len(decoded)) != uint64(rawPayloadLen) {
			return nil, fmt.Errorf("collections: corrupt column generation summary: decoded_len=%d want %d", len(decoded), rawPayloadLen)
		}
		payload = decoded
	} else {
		if storedPayloadLen != rawPayloadLen {
			return nil, fmt.Errorf("collections: corrupt column generation summary: uncompressed stored_len=%d != raw_len=%d", storedPayloadLen, rawPayloadLen)
		}
		payload = storedPayload
	}

	pos := 0
	readUvarint := func() (uint64, error) {
		if pos >= len(payload) {
			return 0, errors.New("collections: corrupt column generation summary: unexpected EOF reading uvarint")
		}
		v, n := binary.Uvarint(payload[pos:])
		if n <= 0 {
			return 0, errors.New("collections: corrupt column generation summary: invalid uvarint")
		}
		pos += n
		return v, nil
	}
	readVarint := func() (int64, error) {
		if pos >= len(payload) {
			return 0, errors.New("collections: corrupt column generation summary: unexpected EOF reading varint")
		}
		v, n := binary.Varint(payload[pos:])
		if n <= 0 {
			return 0, errors.New("collections: corrupt column generation summary: invalid varint")
		}
		pos += n
		return v, nil
	}
	readByte := func() (byte, error) {
		if pos >= len(payload) {
			return 0, errors.New("collections: corrupt column generation summary: unexpected EOF reading byte")
		}
		b := payload[pos]
		pos++
		return b, nil
	}
	readUint32LE := func() (uint32, error) {
		if pos+4 > len(payload) {
			return 0, errors.New("collections: corrupt column generation summary: unexpected EOF reading uint32")
		}
		v := binary.LittleEndian.Uint32(payload[pos : pos+4])
		pos += 4
		return v, nil
	}

	maxDecodedBytes := columnGenerationSummaryMaxDecodedBytesLimit()
	var decodedBytes int64 = int64(unsafe.Sizeof(ColumnGenerationSummary{}))
	if int64(colCount)*columnGenerationSummaryMinColNameBytes > int64(len(payload)-pos) {
		return nil, fmt.Errorf("collections: corrupt column generation summary: column_count=%d cannot fit in remaining %d bytes", colCount, len(payload)-pos)
	}
	colAllocBytes := int64(colCount) * (int64(unsafe.Sizeof("")) + 48)
	if decodedBytes+colAllocBytes > maxDecodedBytes {
		return nil, fmt.Errorf("collections: corrupt column generation summary: column_count=%d exceeds decoded memory budget", colCount)
	}
	decodedBytes += colAllocBytes

	colNames := make([]string, colCount)
	for i := uint32(0); i < colCount; i++ {
		nLen, err := readUvarint()
		if err != nil {
			return nil, err
		}
		if nLen > uint64(len(payload)-pos) {
			return nil, errors.New("collections: corrupt column generation summary: column name length out of bounds")
		}
		decodedBytes += int64(nLen)
		if decodedBytes > maxDecodedBytes {
			return nil, errors.New("collections: corrupt column generation summary: decoded column names exceed memory budget")
		}
		colNames[i] = string(payload[pos : pos+int(nLen)])
		pos += int(nLen)
	}

	minPartBytes := int64(columnGenerationSummaryMinPartBytes)
	allowedPartFlags := colGenPartFlagHasIntStats | colGenPartFlagHasSortKeyBounds | colGenPartFlagHasStrStats
	if version == columnGenerationSummaryVersionV1 {
		minPartBytes = columnGenerationSummaryMinPartBytesV1
		allowedPartFlags = colGenPartFlagHasIntStats | colGenPartFlagHasSortKeyBounds
	}
	if int64(partCount)*minPartBytes > int64(len(payload)-pos) {
		return nil, fmt.Errorf("collections: corrupt column generation summary: part_count=%d cannot fit in remaining %d bytes", partCount, len(payload)-pos)
	}
	partAllocBytes := int64(partCount) * (int64(unsafe.Sizeof(ColumnGenerationPartSummary{})) + 48)
	if decodedBytes+partAllocBytes > maxDecodedBytes {
		return nil, fmt.Errorf("collections: corrupt column generation summary: part_count=%d exceeds decoded memory budget", partCount)
	}
	decodedBytes += partAllocBytes

	parts := make([]ColumnGenerationPartSummary, partCount)
	for i := uint32(0); i < partCount; i++ {
		gen, err := readUvarint()
		if err != nil {
			return nil, err
		}
		partID, err := readUvarint()
		if err != nil {
			return nil, err
		}
		fileID64, err := readUvarint()
		if err != nil {
			return nil, err
		}
		if fileID64 > math.MaxUint32 {
			return nil, errors.New("collections: corrupt column generation summary: file_id overflow")
		}
		off64, err := readUvarint()
		if err != nil {
			return nil, err
		}
		len64, err := readUvarint()
		if err != nil {
			return nil, err
		}
		if off64 > math.MaxInt64 || len64 > math.MaxInt64 {
			return nil, errors.New("collections: corrupt column generation summary: offset/length overflow")
		}
		crc32Val, err := readUint32LE()
		if err != nil {
			return nil, err
		}
		rows64, err := readUvarint()
		if err != nil {
			return nil, err
		}
		granules64, err := readUvarint()
		if err != nil {
			return nil, err
		}
		if rows64 > uint64(maxCollectionInt) || granules64 > uint64(maxCollectionInt) {
			return nil, errors.New("collections: corrupt column generation summary: rows/granules overflow")
		}
		pflags, err := readByte()
		if err != nil {
			return nil, err
		}
		if pflags&^allowedPartFlags != 0 {
			return nil, fmt.Errorf("collections: corrupt column generation summary: unknown part flags=0x%02x", pflags)
		}
		part := ColumnGenerationPartSummary{
			Ref: ColumnAssetRef{
				Generation: gen,
				PartID:     partID,
				FileID:     uint32(fileID64),
				Offset:     int64(off64),
				Length:     int64(len64),
				Checksum:   crc32Val,
			},
			Rows:             int(rows64),
			Granules:         int(granules64),
			HasIntStats:      pflags&colGenPartFlagHasIntStats != 0,
			HasStrStats:      pflags&colGenPartFlagHasStrStats != 0,
			HasSortKeyBounds: pflags&colGenPartFlagHasSortKeyBounds != 0,
		}
		if part.HasSortKeyBounds {
			skMin, err := readVarint()
			if err != nil {
				return nil, err
			}
			skMax, err := readVarint()
			if err != nil {
				return nil, err
			}
			if skMin > skMax {
				return nil, errors.New("collections: corrupt column generation summary: sort key min > max")
			}
			part.SortKeyMin = skMin
			part.SortKeyMax = skMax
		}
		intColCount64, err := readUvarint()
		if err != nil {
			return nil, err
		}
		if intColCount64 > uint64(colCount) {
			return nil, errors.New("collections: corrupt column generation summary: int_col_count exceeds column_count")
		}
		if intColCount64 > 0 {
			if int64(intColCount64)*columnGenerationSummaryMinStatBytes > int64(len(payload)-pos) {
				return nil, fmt.Errorf("collections: corrupt column generation summary: int_col_count=%d cannot fit in remaining %d bytes", intColCount64, len(payload)-pos)
			}
			statAllocBytes := int64(intColCount64) * (int64(unsafe.Sizeof(uint32(0))) + int64(unsafe.Sizeof(ColumnGenerationInt64ColumnStats{})))
			if decodedBytes+statAllocBytes > maxDecodedBytes {
				return nil, errors.New("collections: corrupt column generation summary: decoded stats exceed memory budget")
			}
			decodedBytes += statAllocBytes
			part.intColIndices = make([]uint32, intColCount64)
			part.intColStats = make([]ColumnGenerationInt64ColumnStats, intColCount64)
			var prevIdx uint32
			for j := uint64(0); j < intColCount64; j++ {
				cIdx64, err := readUvarint()
				if err != nil {
					return nil, err
				}
				if cIdx64 >= uint64(colCount) {
					return nil, errors.New("collections: corrupt column generation summary: column index out of bounds")
				}
				cIdx := uint32(cIdx64)
				if j > 0 && cIdx <= prevIdx {
					return nil, errors.New("collections: corrupt column generation summary: unsorted or duplicate column index")
				}
				prevIdx = cIdx
				cflags, err := readByte()
				if err != nil {
					return nil, err
				}
				if cflags&^(colGenColFlagHasMinMax|colGenColFlagSumValid|colGenColFlagHasSum128|colGenColFlagHasZeroCount|colGenColFlagHasNullOrDefault) != 0 {
					return nil, fmt.Errorf("collections: corrupt column generation summary: unknown col flags=0x%02x", cflags)
				}
				valCount64, err := readUvarint()
				if err != nil {
					return nil, err
				}
				if valCount64 > uint64(maxCollectionInt) {
					return nil, errors.New("collections: corrupt column generation summary: value_count overflow")
				}
				st := ColumnGenerationInt64ColumnStats{
					Count:        part.Rows,
					ValueCount:   int(valCount64),
					HasMinMax:    cflags&colGenColFlagHasMinMax != 0,
					SumValid:     cflags&colGenColFlagSumValid != 0,
					HasSum128:    cflags&colGenColFlagHasSum128 != 0,
					HasZeroCount: cflags&colGenColFlagHasZeroCount != 0,
				}
				if cflags&colGenColFlagHasNullOrDefault != 0 {
					cnt64, err := readUvarint()
					if err != nil {
						return nil, err
					}
					null64, err := readUvarint()
					if err != nil {
						return nil, err
					}
					def64, err := readUvarint()
					if err != nil {
						return nil, err
					}
					if cnt64 > uint64(maxCollectionInt) || null64 > uint64(maxCollectionInt) || def64 > uint64(maxCollectionInt) {
						return nil, errors.New("collections: corrupt column generation summary: count overflow")
					}
					st.Count = int(cnt64)
					st.NullCount = int(null64)
					st.DefaultCount = int(def64)
				}
				if st.HasMinMax {
					minV, err := readVarint()
					if err != nil {
						return nil, err
					}
					maxV, err := readVarint()
					if err != nil {
						return nil, err
					}
					if st.ValueCount > 0 && minV > maxV {
						return nil, errors.New("collections: corrupt column generation summary: min > max")
					}
					st.Min = minV
					st.Max = maxV
				}
				if st.SumValid {
					sumV, err := readVarint()
					if err != nil {
						return nil, err
					}
					st.Sum = sumV
				}
				if st.HasSum128 {
					lo, err := readUvarint()
					if err != nil {
						return nil, err
					}
					hi, err := readVarint()
					if err != nil {
						return nil, err
					}
					st.Sum128Lo = lo
					st.Sum128Hi = hi
				}
				if st.HasZeroCount {
					zc, err := readUvarint()
					if err != nil {
						return nil, err
					}
					if zc > uint64(st.ValueCount) {
						return nil, errors.New("collections: corrupt column generation summary: zero_count > value_count")
					}
					st.ZeroCount = zc
				}
				part.intColIndices[j] = cIdx
				part.intColStats[j] = st
			}
		}
		if version >= columnGenerationSummaryVersion {
			strColCount64, err := readUvarint()
			if err != nil {
				return nil, err
			}
			if strColCount64 > uint64(colCount) {
				return nil, errors.New("collections: corrupt column generation summary: str_col_count exceeds column_count")
			}
			if strColCount64 > 0 {
				if !part.HasStrStats {
					return nil, errors.New("collections: corrupt column generation summary: str_col_count > 0 without HasStrStats flag")
				}
				if int64(strColCount64)*columnGenerationSummaryMinStrStatBytes > int64(len(payload)-pos) {
					return nil, fmt.Errorf("collections: corrupt column generation summary: str_col_count=%d cannot fit in remaining %d bytes", strColCount64, len(payload)-pos)
				}
				strStatAllocBytes := int64(strColCount64) * (int64(unsafe.Sizeof(uint32(0))) + int64(unsafe.Sizeof(ColumnGenerationStringColumnStats{})))
				if decodedBytes+strStatAllocBytes > maxDecodedBytes {
					return nil, errors.New("collections: corrupt column generation summary: decoded string stats exceed memory budget")
				}
				decodedBytes += strStatAllocBytes
				part.strColIndices = make([]uint32, strColCount64)
				part.strColStats = make([]ColumnGenerationStringColumnStats, strColCount64)
				var prevStrIdx uint32
				for j := uint64(0); j < strColCount64; j++ {
					cIdx64, err := readUvarint()
					if err != nil {
						return nil, err
					}
					if cIdx64 >= uint64(colCount) {
						return nil, errors.New("collections: corrupt column generation summary: string column index out of bounds")
					}
					cIdx := uint32(cIdx64)
					if j > 0 && cIdx <= prevStrIdx {
						return nil, errors.New("collections: corrupt column generation summary: unsorted or duplicate string column index")
					}
					prevStrIdx = cIdx
					sflags, err := readByte()
					if err != nil {
						return nil, err
					}
					if sflags&^(colGenStrFlagHasMinMax|colGenStrFlagAllNull|colGenStrFlagHasNull) != 0 {
						return nil, fmt.Errorf("collections: corrupt column generation summary: unknown string col flags=0x%02x", sflags)
					}
					hasMinMax := sflags&colGenStrFlagHasMinMax != 0
					allNull := sflags&colGenStrFlagAllNull != 0
					hasNull := sflags&colGenStrFlagHasNull != 0
					if hasMinMax == allNull {
						return nil, fmt.Errorf("collections: corrupt column generation summary: invalid string stat flags=0x%02x", sflags)
					}
					st := ColumnGenerationStringColumnStats{
						HasMinMax: hasMinMax,
						AllNull:   allNull,
						HasNull:   hasNull,
					}
					if hasMinMax {
						minLen, err := readUvarint()
						if err != nil {
							return nil, err
						}
						if minLen > columnGenerationSummaryMaxStringBytes || minLen > uint64(len(payload)-pos) {
							return nil, errors.New("collections: corrupt column generation summary: string min length out of bounds")
						}
						decodedBytes += int64(minLen)
						if decodedBytes > maxDecodedBytes {
							return nil, errors.New("collections: corrupt column generation summary: decoded string stats exceed memory budget")
						}
						st.Min = string(payload[pos : pos+int(minLen)])
						pos += int(minLen)

						maxLen, err := readUvarint()
						if err != nil {
							return nil, err
						}
						if maxLen > columnGenerationSummaryMaxStringBytes || maxLen > uint64(len(payload)-pos) {
							return nil, errors.New("collections: corrupt column generation summary: string max length out of bounds")
						}
						decodedBytes += int64(maxLen)
						if decodedBytes > maxDecodedBytes {
							return nil, errors.New("collections: corrupt column generation summary: decoded string stats exceed memory budget")
						}
						st.Max = string(payload[pos : pos+int(maxLen)])
						pos += int(maxLen)

						if st.Min > st.Max {
							return nil, errors.New("collections: corrupt column generation summary: string min > max")
						}
					}
					part.strColIndices[j] = cIdx
					part.strColStats[j] = st
				}
			}
		}
		parts[i] = part
	}
	if pos != len(payload) {
		return nil, fmt.Errorf("collections: corrupt column generation summary: trailing payload bytes=%d", len(payload)-pos)
	}
	gotDigest := columnGenerationSummaryPartsDigestFromSummary(parts)
	if partsDigest != gotDigest {
		return nil, fmt.Errorf("collections: corrupt column generation summary: parts_digest=%016x want %016x", gotDigest, partsDigest)
	}

	out := &ColumnGenerationSummary{
		Version:                version,
		ManifestGeneration:     manifestGen,
		ActiveManifestChecksum: manifestChecksum,
		SchemaHash:             schemaHash,
		PartsDigest:            partsDigest,
		ColNames:               colNames,
		Parts:                  parts,
	}
	out.buildIndexes()
	return out, nil
}

// ============================================================================
// Process-local LRU cache for verified ColumnGenerationSummary
// ============================================================================

type columnGenerationSummaryCacheKey struct {
	cleanRootDir string
	namespace    string
	cipher       *crypto.FrameCipher
}

var columnGenerationSummaryEncryptedMagic = [4]byte{'T', 'C', 'G', 'E'}

func hasColumnGenerationSummaryEncryptedMagic(raw []byte) bool {
	return len(raw) >= columnGenerationSummaryEncryptedHeaderLen &&
		raw[0] == columnGenerationSummaryEncryptedMagic[0] &&
		raw[1] == columnGenerationSummaryEncryptedMagic[1] &&
		raw[2] == columnGenerationSummaryEncryptedMagic[2] &&
		raw[3] == columnGenerationSummaryEncryptedMagic[3] &&
		raw[4] == columnGenerationSummaryEncryptedVersion
}

func columnGenerationSummaryAAD(namespace string) []byte {
	aad := make([]byte, 5+len(namespace))
	copy(aad[:5], "tcgs\x01")
	copy(aad[5:], namespace)
	return aad
}

func sealColumnGenerationSummary(fc *crypto.FrameCipher, namespace string, plain []byte) ([]byte, error) {
	if fc == nil {
		return plain, nil
	}
	aad := columnGenerationSummaryAAD(namespace)
	dst := make([]byte, columnGenerationSummaryEncryptedHeaderLen, columnGenerationSummaryEncryptedHeaderLen+len(plain)+fc.Overhead())
	copy(dst[:4], columnGenerationSummaryEncryptedMagic[:])
	dst[4] = columnGenerationSummaryEncryptedVersion
	return fc.SealFrame(dst, plain, aad)
}

func openColumnGenerationSummary(fc *crypto.FrameCipher, namespace string, raw []byte) ([]byte, bool, error) {
	if !hasColumnGenerationSummaryEncryptedMagic(raw) {
		return raw, false, nil
	}
	if fc == nil {
		return nil, true, crypto.ErrMissingKeyRing
	}
	if len(raw) < columnGenerationSummaryEncryptedHeaderLen+crypto.FrameOverhead {
		return nil, true, fmt.Errorf("collections: corrupt encrypted column generation summary: truncated len=%d", len(raw))
	}
	plain, err := fc.OpenFrame(nil, raw[columnGenerationSummaryEncryptedHeaderLen:], columnGenerationSummaryAAD(namespace))
	if err != nil {
		return nil, true, fmt.Errorf("collections: decrypt column generation summary: %w", err)
	}
	return plain, true, nil
}

type columnGenerationSummaryFileStamp struct {
	dev            uint64
	ino            uint64
	size           int64
	modTimeNano    int64
	changeTimeNano int64
	valid          bool
}

func estimateColumnGenerationSummaryBytes(s *ColumnGenerationSummary) int64 {
	total := columnGenerationSummaryDecodedBytes(s)
	if s != nil && total <= 0 {
		return 1
	}
	return total
}

type columnGenerationSummaryCacheEntry struct {
	key            columnGenerationSummaryCacheKey
	stamp          columnGenerationSummaryFileStamp
	summary        *ColumnGenerationSummary
	estimatedBytes int64
	lruElem        *list.Element
}

type columnGenerationSummaryCache struct {
	mu         sync.Mutex
	entries    map[columnGenerationSummaryCacheKey]*columnGenerationSummaryCacheEntry
	lru        list.List
	totalBytes int64
	maxEntries int
	maxBytes   int64
}

var globalColumnGenerationSummaryCache columnGenerationSummaryCache

func (c *columnGenerationSummaryCache) limitsLocked() (int, int64) {
	maxEntries := c.maxEntries
	if maxEntries <= 0 {
		maxEntries = columnGenerationSummaryCacheMaxEntries
	}
	maxBytes := c.maxBytes
	if maxBytes <= 0 {
		maxBytes = columnGenerationSummaryCacheMaxBytes
	}
	return maxEntries, maxBytes
}

func (c *columnGenerationSummaryCache) get(key columnGenerationSummaryCacheKey) (*ColumnGenerationSummary, columnGenerationSummaryFileStamp, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		return nil, columnGenerationSummaryFileStamp{}, false
	}
	entry := c.entries[key]
	if entry == nil || entry.summary == nil || !entry.stamp.valid {
		return nil, columnGenerationSummaryFileStamp{}, false
	}
	if entry.lruElem != nil && entry.lruElem != c.lru.Front() {
		c.lru.MoveToFront(entry.lruElem)
	}
	return entry.summary, entry.stamp, true
}

func (c *columnGenerationSummaryCache) put(key columnGenerationSummaryCacheKey, stamp columnGenerationSummaryFileStamp, summary *ColumnGenerationSummary) {
	if summary == nil || !stamp.valid {
		return
	}
	entryBytes := estimateColumnGenerationSummaryBytes(summary)
	c.mu.Lock()
	defer c.mu.Unlock()
	maxEntries, maxBytes := c.limitsLocked()
	if entryBytes > maxBytes {
		if existing := c.entries[key]; existing != nil {
			c.removeEntryLocked(existing)
		}
		return
	}
	if c.entries == nil {
		c.entries = make(map[columnGenerationSummaryCacheKey]*columnGenerationSummaryCacheEntry, 16)
	}
	if existing := c.entries[key]; existing != nil {
		c.totalBytes -= existing.estimatedBytes
		existing.stamp = stamp
		existing.summary = summary
		existing.estimatedBytes = entryBytes
		c.totalBytes += entryBytes
		if existing.lruElem != nil && existing.lruElem != c.lru.Front() {
			c.lru.MoveToFront(existing.lruElem)
		}
	} else {
		entry := &columnGenerationSummaryCacheEntry{
			key:            key,
			stamp:          stamp,
			summary:        summary,
			estimatedBytes: entryBytes,
		}
		entry.lruElem = c.lru.PushFront(entry)
		c.entries[key] = entry
		c.totalBytes += entryBytes
	}
	for len(c.entries) > maxEntries || c.totalBytes > maxBytes {
		back := c.lru.Back()
		if back == nil {
			break
		}
		victim, ok := back.Value.(*columnGenerationSummaryCacheEntry)
		if !ok {
			c.lru.Remove(back)
			continue
		}
		c.removeEntryLocked(victim)
	}
}

func (c *columnGenerationSummaryCache) removeEntryLocked(entry *columnGenerationSummaryCacheEntry) {
	if entry == nil {
		return
	}
	if entry.lruElem != nil {
		c.lru.Remove(entry.lruElem)
		entry.lruElem = nil
	}
	delete(c.entries, entry.key)
	c.totalBytes -= entry.estimatedBytes
	if c.totalBytes < 0 {
		c.totalBytes = 0
	}
}

func (c *columnGenerationSummaryCache) invalidateRoot(rootDir string) {
	cleanRoot := ""
	if rootDir != "" {
		cleanRoot = filepath.Clean(rootDir)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) == 0 {
		return
	}
	for k, entry := range c.entries {
		if cleanRoot == "" || k.cleanRootDir == cleanRoot {
			c.removeEntryLocked(entry)
		}
	}
}

func columnGenerationSummaryFilePath(rootDir, namespace string) (string, columnAssetManagerNamespace, error) {
	ns, err := columnAssetManagerNamespaceForRoot(rootDir, namespace)
	if err != nil {
		return "", columnAssetManagerNamespace{}, err
	}
	return filepath.Join(ns.IndexDir, columnGenerationSummaryFileName), ns, nil
}

// readColumnGenerationSummaryFileBoundedWithStamp opens path ONCE, derives its
// file identity stamp from the open descriptor (eliminating stat-then-open
// rename races), enforces columnGenerationSummaryMaxFileBytes before and during
// reading, and returns the exact raw bytes alongside that descriptor's stamp.
func readColumnGenerationSummaryFileBoundedWithStamp(path string) ([]byte, columnGenerationSummaryFileStamp, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, columnGenerationSummaryFileStamp{}, err
	}
	defer func() { _ = f.Close() }()
	stamp, err := columnGenerationSummaryFileStampFromFile(path, f)
	if err != nil {
		return nil, columnGenerationSummaryFileStamp{}, err
	}
	raw, err := io.ReadAll(io.LimitReader(f, columnGenerationSummaryMaxFileBytes+1))
	if err != nil {
		return nil, columnGenerationSummaryFileStamp{}, err
	}
	if int64(len(raw)) > columnGenerationSummaryMaxFileBytes {
		return nil, columnGenerationSummaryFileStamp{}, fmt.Errorf("collections: corrupt column generation summary %q: size exceeds max %d", path, columnGenerationSummaryMaxFileBytes)
	}
	return raw, stamp, nil
}

func readColumnGenerationSummaryFileBounded(path string) ([]byte, error) {
	raw, _, err := readColumnGenerationSummaryFileBoundedWithStamp(path)
	return raw, err
}

// columnGenerationViewHasRemoteSegment reports whether ANY distinct segment
// referenced by refs is backed by a registered remote column reader.
func columnGenerationViewHasRemoteSegment(ns columnAssetManagerNamespace, refs []columnManifestAssetRefForScan) bool {
	if len(refs) == 0 {
		return false
	}
	var seen map[uint32]struct{}
	firstFileID := refs[0].Ref.FileID
	for i := range refs {
		fid := refs[i].Ref.FileID
		if i > 0 {
			if fid == firstFileID {
				continue
			}
			if seen == nil {
				seen = make(map[uint32]struct{}, 8)
				seen[firstFileID] = struct{}{}
			}
			if _, dup := seen[fid]; dup {
				continue
			}
			seen[fid] = struct{}{}
		}
		segPath := filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(fid))
		if _, _, isRemote := remotecolumn.Lookup(segPath); isRemote {
			return true
		}
	}
	return false
}

func columnGenerationSummaryMatchesView(s *ColumnGenerationSummary, view columnPhysicalScanSnapshotView, expectedDigest uint64) bool {
	if s == nil {
		return false
	}
	if s.ManifestGeneration != view.Diagnostics.ManifestGeneration ||
		s.ActiveManifestChecksum != view.Diagnostics.ActiveManifestChecksum ||
		s.SchemaHash != view.FullConfig.SchemaHash ||
		s.PartsDigest != expectedDigest ||
		len(s.Parts) != len(view.TypedColumnPartRefs) {
		return false
	}
	for i := range view.TypedColumnPartRefs {
		want := view.TypedColumnPartRefs[i].Ref
		got := s.Parts[i].Ref
		if got.Generation != want.Generation ||
			got.PartID != want.PartID ||
			got.FileID != want.FileID ||
			got.Offset != want.Offset ||
			got.Length != want.Length ||
			got.Checksum != want.Checksum {
			return false
		}
	}
	return true
}

// loadColumnGenerationSummaryForView loads and verifies the generation-level
// summary sidecar for an insert-only typed column snapshot view.
//
// Return semantics (strictly fail-closed on corruption, clean fallback on absence/staleness):
//   - (summary, true, nil): verified summary matching view's exact manifest identity & parts.
//   - (nil, false, nil): sidecar absent, not applicable (mutations/remote/no parts), or
//     legitimately belongs to a different generation/checksum -> caller falls back to per-part reads.
//   - (nil, false, err): sidecar exists on disk and failed CRC/format/structural validation ->
//     caller MUST fail closed!
func loadColumnGenerationSummaryForView(view columnPhysicalScanSnapshotView) (*ColumnGenerationSummary, bool, error) {
	if view.ColumnAssetRootDir == "" ||
		view.AssetNamespace == "" ||
		view.MutationParts != 0 ||
		len(view.TypedColumnPartRefs) == 0 ||
		view.Diagnostics.ManifestGeneration == 0 ||
		view.Diagnostics.ActiveManifestChecksum == 0 {
		return nil, false, nil
	}
	path, ns, err := columnGenerationSummaryFilePath(view.ColumnAssetRootDir, view.AssetNamespace)
	if err != nil {
		return nil, false, nil
	}
	// Never bypass remote column asset readers with local sidecars; check EVERY
	// distinct segment referenced by the active generation.
	if columnGenerationViewHasRemoteSegment(ns, view.TypedColumnPartRefs) {
		return nil, false, nil
	}

	stamp, exists, err := statColumnGenerationSummaryFile(path)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return nil, false, nil
	}

	fc := columnAssetCipherForRoot(view.ColumnAssetRootDir)
	expectedDigest := columnGenerationSummaryPartsDigest(view.TypedColumnPartRefs)
	cacheKey := columnGenerationSummaryCacheKey{
		cleanRootDir: filepath.Clean(view.ColumnAssetRootDir),
		namespace:    view.AssetNamespace,
		cipher:       fc,
	}
	if stamp.valid {
		if cached, cachedStamp, ok := globalColumnGenerationSummaryCache.get(cacheKey); ok && cachedStamp.valid && cachedStamp == stamp {
			if columnGenerationSummaryMatchesView(cached, view, expectedDigest) {
				return cached, true, nil
			}
			// Valid cached summary for a different generation: fall back cleanly.
			return nil, false, nil
		}
	}

	raw, readStamp, err := readColumnGenerationSummaryFileBoundedWithStamp(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("collections: read column generation summary %q: %w", path, err)
	}
	plain, wasEncrypted, err := openColumnGenerationSummary(fc, view.AssetNamespace, raw)
	if err != nil {
		return nil, false, err
	}
	decoded, err := decodeColumnGenerationSummary(plain)
	if err != nil {
		return nil, false, err
	}
	// Never trust or consume an unencrypted plaintext sidecar under an encrypted
	// database root; fall back cleanly to encrypted .tca reads until refreshed.
	if fc != nil && !wasEncrypted {
		return nil, false, nil
	}
	globalColumnGenerationSummaryCache.put(cacheKey, readStamp, decoded)
	if !columnGenerationSummaryMatchesView(decoded, view, expectedDigest) {
		return nil, false, nil
	}
	return decoded, true, nil
}

// ============================================================================
// Generation Summary Construction & Atomic Persistence
// ============================================================================

type columnGenerationSummaryPathLockEntry struct {
	mu   sync.Mutex
	refs int
}

var (
	columnGenerationSummaryTmpSeq       atomic.Uint64
	columnGenSummaryBeforePublishHook   atomic.Pointer[func()]
	columnGenerationSummaryPathLocksMu  sync.Mutex
	columnGenerationSummaryPathLocksMap = make(map[string]*columnGenerationSummaryPathLockEntry)
)

// lockColumnGenerationSummaryPublishPath acquires a process-wide mutex keyed by
// the cleaned sidecar file path so competing builds across different Collection
// handles (or managers) on the same collection are strictly serialized.
func lockColumnGenerationSummaryPublishPath(summaryPath string) func() {
	key := filepath.Clean(summaryPath)
	columnGenerationSummaryPathLocksMu.Lock()
	entry := columnGenerationSummaryPathLocksMap[key]
	if entry == nil {
		entry = &columnGenerationSummaryPathLockEntry{}
		columnGenerationSummaryPathLocksMap[key] = entry
	}
	entry.refs++
	columnGenerationSummaryPathLocksMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		columnGenerationSummaryPathLocksMu.Lock()
		entry.refs--
		if entry.refs == 0 && columnGenerationSummaryPathLocksMap[key] == entry {
			delete(columnGenerationSummaryPathLocksMap, key)
		}
		columnGenerationSummaryPathLocksMu.Unlock()
	}
}

// BuildColumnGenerationSummary builds and atomically persists the compact
// generation-level zone & stats summary sidecar for the collection's current
// insert-only typed column generation. Returns (true, nil) if a summary is now
// persisted for the active generation, or (false, nil) when the collection is
// not eligible (disabled, empty, has mutations, uses remote column assets, or
// was superseded by a newer generation during construction). Returns
// backenddb.ErrReadOnly / backenddb.ErrClosed when the DB cannot accept writes.
func (c *Collection) BuildColumnGenerationSummary(ctx context.Context) (bool, error) {
	if c == nil {
		return false, errCollectionNil
	}
	if c.db == nil {
		return false, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := c.db.CheckStorageMaintenanceReady(); err != nil {
		return false, err
	}
	if err := c.flushBufferedWrites(); err != nil {
		return false, err
	}
	return c.buildAndPersistColumnGenerationSummary(ctx, true)
}

func (c *Collection) deferPendingColumnGenerationSummary(ctx context.Context) func() {
	if c == nil {
		return func() {}
	}
	c.pendingGenSummaryDeferDepth.Add(1)
	return func() {
		if c.pendingGenSummaryDeferDepth.Add(-1) != 0 {
			return
		}
		if c.writeDomain != nil && c.writeDomain.mutationHeld.Load() {
			c.writeDomain.pendingGenSummaryOwner.Store(c)
			if c.writeDomain.mutationHeld.Load() {
				return
			}
			c.writeDomain.pendingGenSummaryOwner.CompareAndSwap(c, nil)
		}
		if c.pendingGenSummaryReady.Load() {
			c.flushPendingColumnGenerationSummary(ctx)
		}
	}
}

func (c *Collection) scheduleOrRefreshPendingColumnGenerationSummary(catalog *collectionCatalog) {
	if c == nil || c.db == nil || catalog == nil {
		return
	}
	cs := catalog.meta.Options.ColumnStore
	if cs == nil || !cs.Enabled || cs.PhysicalMutationParts != 0 || cs.ActiveManifest == nil {
		return
	}
	if cs.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		return
	}
	gen := cs.ActiveManifest.Generation
	checksum := cs.ActiveManifest.Checksum
	if gen == 0 || checksum == 0 {
		return
	}
	if c.pendingGenSummaryGen.Load() != gen || c.pendingGenSummaryChecksum.Load() != checksum {
		return
	}
	// If mutationMu is currently held (compaction, rewrite, rollup) or an outer
	// multi-wave compaction scope is deferring refreshes, mark ready and defer
	// until the scope exits so intermediate waves do not rebuild/fsync repeatedly.
	c.pendingGenSummaryReady.Store(true)
	if c.pendingGenSummaryDeferDepth.Load() > 0 || (c.writeDomain != nil && c.writeDomain.mutationHeld.Load()) {
		return
	}
	c.flushPendingColumnGenerationSummary(context.Background())
}

func (c *Collection) flushPendingColumnGenerationSummary(ctx context.Context) {
	if c == nil || c.db == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return
	}
	c.pendingGenSummaryReady.Store(false)
	cs := c.currentMeta().Options.ColumnStore
	if cs == nil || !cs.Enabled || cs.PhysicalMutationParts != 0 || cs.ActiveManifest == nil {
		return
	}
	if cs.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		return
	}
	gen := cs.ActiveManifest.Generation
	checksum := cs.ActiveManifest.Checksum
	if gen == 0 || checksum == 0 {
		return
	}
	if c.pendingGenSummaryGen.Load() != gen || c.pendingGenSummaryChecksum.Load() != checksum {
		return
	}
	if !c.pendingGenSummaryChecksum.CompareAndSwap(checksum, 0) {
		return
	}
	if _, err := c.buildAndPersistColumnGenerationSummary(ctx, true); err != nil &&
		(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) &&
		c.pendingGenSummaryGen.Load() == gen {
		if c.pendingGenSummaryChecksum.CompareAndSwap(0, checksum) {
			c.pendingGenSummaryReady.Store(true)
		}
	}
}

func (c *Collection) buildAndPersistColumnGenerationSummary(ctx context.Context, syncFile bool) (bool, error) {
	if c == nil || c.db == nil {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := c.db.CheckStorageMaintenanceReady(); err != nil {
		return false, err
	}
	if c.db.ColumnAssetRootDir() == "" {
		return false, nil
	}
	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		return false, err
	}
	if !view.ColumnStoreEnabled ||
		view.MutationParts != 0 ||
		len(view.TypedColumnPartRefs) == 0 ||
		view.Diagnostics.ManifestGeneration == 0 ||
		view.Diagnostics.ActiveManifestChecksum == 0 ||
		view.ColumnAssetRootDir == "" ||
		view.AssetNamespace == "" {
		return false, nil
	}
	summaryPath, ns, err := columnGenerationSummaryFilePath(view.ColumnAssetRootDir, view.AssetNamespace)
	if err != nil {
		return false, err
	}
	if columnGenerationViewHasRemoteSegment(ns, view.TypedColumnPartRefs) {
		return false, nil
	}

	fc := columnAssetCipherForRoot(view.ColumnAssetRootDir)
	expectedDigest := columnGenerationSummaryPartsDigest(view.TypedColumnPartRefs)
	cacheKey := columnGenerationSummaryCacheKey{
		cleanRootDir: filepath.Clean(view.ColumnAssetRootDir),
		namespace:    view.AssetNamespace,
		cipher:       fc,
	}

	// Fast no-op if a matching verified current-version (and properly encrypted
	// when fc != nil) summary is already on disk. Older-version summaries (e.g.
	// v1 without compact string stats) are upgraded cleanly to v2.
	var prevSummary *ColumnGenerationSummary
	if existing, stamp, ok := globalColumnGenerationSummaryCache.get(cacheKey); ok {
		prevSummary = existing
		if existing.Version >= columnGenerationSummaryVersion {
			if curStamp, exists, statErr := statColumnGenerationSummaryFile(summaryPath); statErr == nil && exists && curStamp.valid && curStamp == stamp && columnGenerationSummaryMatchesView(existing, view, expectedDigest) {
				return true, nil
			}
		}
	} else if raw, readStamp, rErr := readColumnGenerationSummaryFileBoundedWithStamp(summaryPath); rErr == nil {
		if plain, wasEncrypted, oErr := openColumnGenerationSummary(fc, view.AssetNamespace, raw); oErr == nil {
			if decoded, dErr := decodeColumnGenerationSummary(plain); dErr == nil {
				if fc == nil || wasEncrypted {
					prevSummary = decoded
					globalColumnGenerationSummaryCache.put(cacheKey, readStamp, decoded)
					if decoded.Version >= columnGenerationSummaryVersion && columnGenerationSummaryMatchesView(decoded, view, expectedDigest) {
						return true, nil
					}
				}
			}
		}
	}

	// Determine optional lead sort-key int64 column name and eligible dictionary
	// string columns for compact bounded min/max stats.
	fields := columnStoreTypedColumnPartFields(view.FullConfig)
	sortKeyIntCol := ""
	if len(view.FullConfig.SortKey) > 0 {
		leadCol := view.FullConfig.SortKey[0].Column
		for _, f := range fields {
			if (f.Name == leadCol || f.Path == leadCol) && columnMetadataAggSupportsIntStats(f.ValueType) {
				sortKeyIntCol = f.Name
				if sortKeyIntCol == "" {
					sortKeyIntCol = f.Path
				}
				break
			}
		}
	}
	strFields := make([]columnGenStringFieldSpec, 0, len(fields))
	strColNames := make([]string, 0, len(fields))
	strWantIdx := make(map[string]int, len(fields))
	hasNullableStrField := false
	for _, f := range fields {
		if !columnMetadataAggSupportsStringStats(f) {
			continue
		}
		name := f.Name
		if name == "" {
			name = f.Path
		}
		if name == "" {
			continue
		}
		if _, seen := strWantIdx[name]; seen {
			continue
		}
		strWantIdx[name] = len(strFields)
		strFields = append(strFields, columnGenStringFieldSpec{name: name, nullable: f.Nullable})
		strColNames = append(strColNames, name)
		if f.Nullable {
			hasNullableStrField = true
		}
	}

	// Pre-charge the fixed summary header + per-part overhead before allocating
	// staging slices or opening any segment readers, then track integer stats
	// and optional string stats separately so optional string stats never crowd
	// out an integer-only generation summary.
	maxDecodedBytes := columnGenerationSummaryMaxDecodedBytesLimit()
	perPartOverhead := int64(unsafe.Sizeof(ColumnGenerationPartSummary{})) + 48
	perStatBytes := int64(unsafe.Sizeof(uint32(0))) + int64(unsafe.Sizeof(ColumnGenerationInt64ColumnStats{}))
	perStrStatBytes := int64(unsafe.Sizeof(uint32(0))) + int64(unsafe.Sizeof(ColumnGenerationStringColumnStats{}))
	baseBytes := int64(unsafe.Sizeof(ColumnGenerationSummary{}))
	partCount := int64(len(view.TypedColumnPartRefs))
	if maxDecodedBytes < baseBytes || partCount > (maxDecodedBytes-baseBytes)/perPartOverhead {
		return false, nil
	}
	var (
		budgetMu       sync.Mutex
		intBudgetBytes = baseBytes + partCount*perPartOverhead
		strBudgetBytes int64
		intColSeen     = make(map[string]struct{}, 64)
		strOnlyColSeen = make(map[string]struct{}, 64)
		budgetExceeded atomic.Bool
		dropStrStats   atomic.Bool
	)
	chargeExtractedPart := func(ep *extractedColumnGenPart) bool {
		budgetMu.Lock()
		defer budgetMu.Unlock()
		intBudgetBytes += int64(len(ep.intStats)) * perStatBytes
		for colName := range ep.intStats {
			if _, seen := intColSeen[colName]; !seen {
				intColSeen[colName] = struct{}{}
				colCost := int64(unsafe.Sizeof("")) + 48 + int64(len(colName))
				intBudgetBytes += colCost
				if _, wasStrOnly := strOnlyColSeen[colName]; wasStrOnly {
					delete(strOnlyColSeen, colName)
					strBudgetBytes -= colCost
				}
			}
		}
		if intBudgetBytes > maxDecodedBytes {
			budgetExceeded.Store(true)
			return false
		}
		if dropStrStats.Load() {
			ep.strStats = nil
			ep.hasStrStats = false
			return true
		}
		if len(ep.strStats) > 0 {
			addStrBytes := int64(len(ep.strStats)) * perStrStatBytes
			var newStrOnlyCols []string
			for colName, st := range ep.strStats {
				addStrBytes += int64(len(st.Min)) + int64(len(st.Max))
				if _, inInt := intColSeen[colName]; !inInt {
					if _, inStr := strOnlyColSeen[colName]; !inStr {
						addStrBytes += int64(unsafe.Sizeof("")) + 48 + int64(len(colName))
						newStrOnlyCols = append(newStrOnlyCols, colName)
					}
				}
			}
			if intBudgetBytes+strBudgetBytes+addStrBytes > maxDecodedBytes {
				dropStrStats.Store(true)
				strBudgetBytes = 0
				clear(strOnlyColSeen)
				ep.strStats = nil
				ep.hasStrStats = false
				return true
			}
			strBudgetBytes += addStrBytes
			for _, colName := range newStrOnlyCols {
				strOnlyColSeen[colName] = struct{}{}
			}
		}
		return true
	}

	extracted := make([]extractedColumnGenPart, len(view.TypedColumnPartRefs))
	missingIndices := make([]int, 0, len(view.TypedColumnPartRefs))

	canReusePrev := prevSummary != nil &&
		prevSummary.Version >= columnGenerationSummaryVersion &&
		prevSummary.SchemaHash == view.FullConfig.SchemaHash
	for i := range view.TypedColumnPartRefs {
		ref := view.TypedColumnPartRefs[i].Ref
		if canReusePrev {
			if reused, ok := prevSummary.partByRef(ref); ok && (len(strFields) == 0 || reused.HasStrStats) {
				m := make(map[string]ColumnGenerationInt64ColumnStats, len(reused.intColIndices))
				for j, cIdx := range reused.intColIndices {
					m[prevSummary.ColNames[cIdx]] = reused.intColStats[j]
				}
				var sm map[string]ColumnGenerationStringColumnStats
				if len(reused.strColIndices) > 0 {
					sm = make(map[string]ColumnGenerationStringColumnStats, len(reused.strColIndices))
					for j, cIdx := range reused.strColIndices {
						sm[prevSummary.ColNames[cIdx]] = reused.strColStats[j]
					}
				}
				ep := extractedColumnGenPart{
					ref:              ref,
					rows:             reused.Rows,
					granules:         reused.Granules,
					hasIntStats:      reused.HasIntStats,
					hasStrStats:      reused.HasStrStats,
					hasSortKeyBounds: reused.HasSortKeyBounds,
					sortKeyMin:       reused.SortKeyMin,
					sortKeyMax:       reused.SortKeyMax,
					intStats:         m,
					strStats:         sm,
				}
				if !chargeExtractedPart(&ep) {
					return false, nil
				}
				extracted[i] = ep
				continue
			}
		}
		missingIndices = append(missingIndices, i)
	}

	if len(missingIndices) > 0 {
		// Group missing parts by segment FileID so each worker opens a segment
		// reader once, extracts all its parts, and closes it immediately.
		sort.Slice(missingIndices, func(a, b int) bool {
			ra := view.TypedColumnPartRefs[missingIndices[a]].Ref
			rb := view.TypedColumnPartRefs[missingIndices[b]].Ref
			if ra.FileID != rb.FileID {
				return ra.FileID < rb.FileID
			}
			return ra.Offset < rb.Offset
		})
		type segmentGroup struct {
			start int
			end   int
		}
		maxWorkers := runtime.GOMAXPROCS(0)
		if maxWorkers > 16 {
			maxWorkers = 16
		}
		if maxWorkers < 1 {
			maxWorkers = 1
		}
		maxGroupParts := len(missingIndices)
		if len(missingIndices) >= 4 && maxWorkers > 1 {
			maxGroupParts = (len(missingIndices) + maxWorkers - 1) / maxWorkers
			if maxGroupParts < 1 {
				maxGroupParts = 1
			}
		}
		groups := make([]segmentGroup, 0, len(missingIndices))
		for i := 0; i < len(missingIndices); {
			fid := view.TypedColumnPartRefs[missingIndices[i]].Ref.FileID
			j := i + 1
			for j < len(missingIndices) && j-i < maxGroupParts && view.TypedColumnPartRefs[missingIndices[j]].Ref.FileID == fid {
				j++
			}
			groups = append(groups, segmentGroup{start: i, end: j})
			i = j
		}
		workers := 1
		if len(groups) >= 2 {
			workers = maxWorkers
			if workers > len(groups) {
				workers = len(groups)
			}
		}
		var (
			nextGroup  atomic.Int64
			firstErr   error
			errOnce    sync.Once
			cancelFlag atomic.Bool
		)
		setErr := func(e error) {
			if e != nil {
				errOnce.Do(func() {
					firstErr = e
					cancelFlag.Store(true)
				})
			}
		}
		extractSegmentGroup := func(grp segmentGroup) bool {
			rc, rcErr := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
			if rcErr != nil {
				setErr(rcErr)
				return false
			}
			rc.returnViews = true
			defer func() { _ = rc.close() }()

			// Keep rawScratch strictly scoped to this segment cache because
			// ReadAt fallbacks can alias rc.scratch, which rc.close returns to
			// the shared pool.
			var rawScratch []byte
			var metaWS columnMetaWorkerScratch
			defer metaWS.close()
			for mi := grp.start; mi < grp.end; mi++ {
				if cancelFlag.Load() || ctx.Err() != nil {
					if ctx.Err() != nil {
						setErr(ctx.Err())
					}
					return false
				}
				partIdx := missingIndices[mi]
				ref := view.TypedColumnPartRefs[partIdx].Ref
				var partStrFields []columnGenStringFieldSpec
				var partStrWantIdx map[string]int
				var partStrColNames []string
				var partHasNullableStr bool
				if !dropStrStats.Load() {
					partStrFields = strFields
					partStrWantIdx = strWantIdx
					partStrColNames = strColNames
					partHasNullableStr = hasNullableStrField
				}
				ep, nextScratch, extractErr := extractColumnGenerationPartSummary(
					&rc,
					view,
					ref,
					sortKeyIntCol,
					partStrFields,
					partStrWantIdx,
					partStrColNames,
					partHasNullableStr,
					&metaWS,
					rawScratch,
				)
				if extractErr != nil {
					setErr(extractErr)
					return false
				}
				rawScratch = nextScratch
				if !chargeExtractedPart(&ep) {
					cancelFlag.Store(true)
					return false
				}
				extracted[partIdx] = ep
			}
			return true
		}
		extractWorker := func() {
			for {
				if cancelFlag.Load() || ctx.Err() != nil {
					if ctx.Err() != nil {
						setErr(ctx.Err())
					}
					return
				}
				gi := int(nextGroup.Add(1) - 1)
				if gi >= len(groups) {
					return
				}
				if !extractSegmentGroup(groups[gi]) {
					return
				}
			}
		}
		if workers == 1 {
			extractWorker()
		} else {
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				go func() {
					defer wg.Done()
					extractWorker()
				}()
			}
			wg.Wait()
		}
		if firstErr != nil {
			return false, firstErr
		}
		if budgetExceeded.Load() {
			return false, nil
		}
	}

	buildSummary := func(includeStrStats bool) *ColumnGenerationSummary {
		colSet := make(map[string]struct{}, 64)
		for i := range extracted {
			for colName := range extracted[i].intStats {
				colSet[colName] = struct{}{}
			}
			if includeStrStats {
				for colName := range extracted[i].strStats {
					colSet[colName] = struct{}{}
				}
			}
		}
		colNames := make([]string, 0, len(colSet))
		for colName := range colSet {
			colNames = append(colNames, colName)
		}
		sort.Strings(colNames)
		colIdxMap := make(map[string]int, len(colNames))
		for i, name := range colNames {
			colIdxMap[name] = i
		}

		parts := make([]ColumnGenerationPartSummary, len(extracted))
		for i := range extracted {
			ep := &extracted[i]
			p := ColumnGenerationPartSummary{
				Ref:              ep.ref,
				Rows:             ep.rows,
				Granules:         ep.granules,
				HasIntStats:      ep.hasIntStats,
				HasStrStats:      includeStrStats && ep.hasStrStats,
				HasSortKeyBounds: ep.hasSortKeyBounds,
				SortKeyMin:       ep.sortKeyMin,
				SortKeyMax:       ep.sortKeyMax,
			}
			if len(ep.intStats) > 0 {
				type colEntry struct {
					idx uint32
					st  ColumnGenerationInt64ColumnStats
				}
				entries := make([]colEntry, 0, len(ep.intStats))
				for name, st := range ep.intStats {
					entries = append(entries, colEntry{idx: uint32(colIdxMap[name]), st: st})
				}
				sort.Slice(entries, func(a, b int) bool { return entries[a].idx < entries[b].idx })
				p.intColIndices = make([]uint32, len(entries))
				p.intColStats = make([]ColumnGenerationInt64ColumnStats, len(entries))
				for j, e := range entries {
					p.intColIndices[j] = e.idx
					p.intColStats[j] = e.st
				}
			}
			if includeStrStats && len(ep.strStats) > 0 {
				type strColEntry struct {
					idx uint32
					st  ColumnGenerationStringColumnStats
				}
				entries := make([]strColEntry, 0, len(ep.strStats))
				for name, st := range ep.strStats {
					entries = append(entries, strColEntry{idx: uint32(colIdxMap[name]), st: st})
				}
				sort.Slice(entries, func(a, b int) bool { return entries[a].idx < entries[b].idx })
				p.strColIndices = make([]uint32, len(entries))
				p.strColStats = make([]ColumnGenerationStringColumnStats, len(entries))
				for j, e := range entries {
					p.strColIndices[j] = e.idx
					p.strColStats[j] = e.st
				}
			}
			parts[i] = p
		}

		s := &ColumnGenerationSummary{
			Version:                columnGenerationSummaryVersion,
			ManifestGeneration:     view.Diagnostics.ManifestGeneration,
			ActiveManifestChecksum: view.Diagnostics.ActiveManifestChecksum,
			SchemaHash:             view.FullConfig.SchemaHash,
			PartsDigest:            expectedDigest,
			ColNames:               colNames,
			Parts:                  parts,
		}
		s.buildIndexes()
		return s
	}

	// Do not publish a summary that would exceed the reader's decoded-memory or
	// wire limits. If optional string stats push the combined summary over
	// budget, retry once with integer stats only so integer fast paths are
	// never crowded out.
	includeStrStats := !dropStrStats.Load()
	summary := buildSummary(includeStrStats)
	var encoded []byte
	if columnGenerationSummaryDecodedBytes(summary) > maxDecodedBytes {
		err = errColumnGenerationSummaryExceedsBudget
	} else {
		encoded, err = encodeColumnGenerationSummary(summary)
	}
	if errors.Is(err, errColumnGenerationSummaryExceedsBudget) && includeStrStats {
		summary = buildSummary(false)
		if columnGenerationSummaryDecodedBytes(summary) <= maxDecodedBytes {
			encoded, err = encodeColumnGenerationSummary(summary)
		}
	}
	if err != nil {
		if errors.Is(err, errColumnGenerationSummaryExceedsBudget) {
			return false, nil
		}
		return false, err
	}
	onDiskBytes, err := sealColumnGenerationSummary(fc, view.AssetNamespace, encoded)
	if err != nil {
		return false, err
	}

	if err := ctx.Err(); err != nil {
		return false, err
	}
	if hook := columnGenSummaryBeforePublishHook.Load(); hook != nil {
		(*hook)()
	}
	// Serialize sidecar publication across ALL Collection handles sharing this
	// sidecar path and re-verify against the authoritative backend manifest
	// snapshot so a paused/stale build on one handle can never overwrite a
	// newer generation's sidecar published through another handle.
	unlockPublish := lockColumnGenerationSummaryPublishPath(summaryPath)
	defer unlockPublish()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	curView, closeCurView, curErr := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeCurView != nil {
		closeCurView()
	}
	if curErr != nil {
		return false, curErr
	}
	if !curView.ColumnStoreEnabled ||
		curView.MutationParts != 0 ||
		curView.Diagnostics.ManifestGeneration != view.Diagnostics.ManifestGeneration ||
		curView.Diagnostics.ActiveManifestChecksum != view.Diagnostics.ActiveManifestChecksum {
		return false, nil
	}
	// Extra monotonic guard: never overwrite an already-published valid summary
	// for a strictly newer manifest generation.
	if rawCur, _, rErr := readColumnGenerationSummaryFileBoundedWithStamp(summaryPath); rErr == nil {
		if plainCur, wasEncCur, oErr := openColumnGenerationSummary(fc, view.AssetNamespace, rawCur); oErr == nil && (fc == nil || wasEncCur) {
			if decCur, dErr := decodeColumnGenerationSummary(plainCur); dErr == nil && decCur.ManifestGeneration > summary.ManifestGeneration {
				return false, nil
			}
		}
	}

	if err := os.MkdirAll(ns.IndexDir, 0o700); err != nil {
		return false, err
	}
	if err := os.MkdirAll(ns.TempDir, 0o700); err != nil {
		return false, err
	}
	tmpName := fmt.Sprintf("%s.tmp.%d.%d", columnGenerationSummaryFileName, os.Getpid(), columnGenerationSummaryTmpSeq.Add(1))
	tmpPath := filepath.Join(ns.TempDir, tmpName)
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return false, err
	}
	if _, err := f.Write(onDiskBytes); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return false, err
	}
	if syncFile {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return false, err
		}
	}
	// Capture the file identity stamp directly from the descriptor we wrote
	// before closing and renaming so the cache entry is bound to this exact file.
	writtenStamp, writtenStampErr := columnGenerationSummaryFileStampFromFile(tmpPath, f)
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return false, err
	}
	if err := os.Rename(tmpPath, summaryPath); err != nil {
		_ = os.Remove(tmpPath)
		return false, err
	}
	if writtenStampErr == nil && writtenStamp.valid {
		globalColumnGenerationSummaryCache.put(cacheKey, writtenStamp, summary)
	}
	return true, nil
}

type columnGenStringFieldSpec struct {
	name     string
	nullable bool
}

type extractedColumnGenPart struct {
	ref              ColumnAssetRef
	rows             int
	granules         int
	hasIntStats      bool
	hasStrStats      bool
	hasSortKeyBounds bool
	sortKeyMin       int64
	sortKeyMax       int64
	intStats         map[string]ColumnGenerationInt64ColumnStats
	strStats         map[string]ColumnGenerationStringColumnStats
}

// ============================================================================
// Reader Fast Paths: Metadata Aggregates + Pre-Open Int/String Zone Pruning
// ============================================================================

// columnGenerationPartSummaryMatchesZone evaluates both integer and dictionary
// string ZonePredicates against one part's verified generation-summary stats
// BEFORE opening, statting, or mmapping the part's .tca file. Conservatively
// returns true when stats are absent for any referenced column.
func columnGenerationPartSummaryMatchesZone(
	summary *ColumnGenerationSummary,
	part *ColumnGenerationPartSummary,
	fieldByName map[string]TypedStorageField,
	preds []ColumnZonePredicate,
) bool {
	if summary == nil || part == nil {
		return true
	}
	if len(preds) > 0 && part.Rows <= 0 {
		return false
	}
	for _, pred := range preds {
		if pred.IsString {
			if pred.CaseInsensitive || pred.Op == ColumnZoneOpLike || pred.Op == ColumnZoneOpContainsAny {
				continue
			}
			if !pred.Negated && pred.Op == ColumnZoneOpIn && len(pred.StrSet) == 0 {
				return false
			}
			f, ok := fieldByName[pred.Column]
			if !ok || !columnMetadataAggSupportsStringStats(f) {
				continue
			}
			physName := f.Name
			if physName == "" {
				physName = f.Path
			}
			st, ok := summary.strColumn(part, physName)
			if !ok {
				continue
			}
			if !evalStringZoneMatchesMinMax(pred, f.Nullable, st.AllNull, st.HasNull, st.HasMinMax, st.Min, st.Max) {
				return false
			}
			continue
		}
		if !pred.Negated && pred.Op == ColumnZoneOpIn && len(pred.IntSet) == 0 {
			return false
		}
		f, ok := fieldByName[pred.Column]
		if !ok || projectedColumnKindForValueType(f.ValueType) != ProjectedColumnInt64 {
			continue
		}
		physName := f.Name
		if physName == "" {
			physName = f.Path
		}
		st, ok := summary.int64Column(part, physName)
		if !ok {
			continue
		}
		rows := part.Rows
		if st.Count > 0 {
			rows = st.Count
		}
		nullOrDef := st.NullCount
		if rows > st.ValueCount && rows-st.ValueCount > nullOrDef {
			nullOrDef = rows - st.ValueCount
		}
		if !evalIntZoneBoundsMatchesPred(pred, f.Nullable, st.HasMinMax, st.ValueCount == 0, nullOrDef, st.Min, st.Max) {
			return false
		}
	}
	return true
}

// applyPartTaskZoneSummaryFromGenSummary populates integer or dictionary-string
// ORDER BY / Top-K zone bounds directly from the verified generation summary
// without opening the part's .tca file.
func applyPartTaskZoneSummaryFromGenSummary(
	task *projectedScanPartTask,
	summary *ColumnGenerationSummary,
	part *ColumnGenerationPartSummary,
	colName string,
	isString bool,
) bool {
	if task == nil || summary == nil || part == nil {
		return false
	}
	if isString {
		if !part.HasStrStats {
			return false
		}
		st, ok := summary.strColumn(part, colName)
		if !ok {
			return false
		}
		task.hasZoneStats = true
		task.zoneIsString = true
		task.zoneHasRange = st.HasMinMax
		task.zoneAllNull = st.AllNull
		task.zoneHasNull = st.HasNull
		task.zoneMinStr = st.Min
		task.zoneMaxStr = st.Max
		task.zoneGranules = part.Granules
		return true
	}
	if !part.HasIntStats {
		return false
	}
	st, ok := summary.int64Column(part, colName)
	if !ok {
		return false
	}
	rows := part.Rows
	if st.Count > 0 {
		rows = st.Count
	}
	task.hasZoneStats = true
	task.zoneIsString = false
	task.zoneHasRange = st.HasMinMax
	task.zoneAllNull = st.ValueCount == 0
	task.zoneHasNull = st.NullCount > 0 || st.ValueCount < rows
	task.zoneMin = st.Min
	task.zoneMax = st.Max
	task.zoneGranules = part.Granules
	return true
}

// evaluateMetadataAggregatesFromGenerationSummary answers global COUNT(*),
// int64-stats-backed, and compact dictionary-string MIN/MAX metadata aggregates
// directly from the single verified generation summary (0 .tca part opens or
// reads), preserving bit-for-bit parity (including exact overflow / missing-stats
// ErrColumnQueryPlanUnsupported semantics) with the per-part path in
// queryColumnMetadataAggregates. Returns (res, false, nil) when any live part
// lacks compact string stats for a requested string column (e.g. wide strings
// > 64B or a legacy v1 sidecar) so the caller falls back cleanly to per-part reads.
func evaluateMetadataAggregatesFromGenerationSummary(
	ctx context.Context,
	summary *ColumnGenerationSummary,
	refs []ColumnAssetRef,
	specs []ColumnMetadataAggSpec,
	resolvedCols []string,
	resolvedIsString []bool,
	resolvedNullable []bool,
) (ColumnMetadataAggResult, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ColumnMetadataAggResult{}, false, err
		}
	}
	type sumAcc struct {
		count  int64
		sumBig *big.Int
		hasMin bool
		minVal int64
		minStr string
		hasMax bool
		maxVal int64
		maxStr string
	}
	accs := make([]sumAcc, len(specs))
	specColIdx := make([]uint32, len(specs))
	specHasColIdx := make([]bool, len(specs))
	for i, sp := range specs {
		switch sp.Op {
		case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
			accs[i].sumBig = new(big.Int)
		}
		if sp.Op != ColumnMetadataAggCountStar {
			if idx, ok := summary.columnIdx(resolvedCols[i]); ok {
				specColIdx[i] = idx
				specHasColIdx[i] = true
			}
		}
	}

	var totalRows int64
	var partsScanned int64
	for _, ref := range refs {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return ColumnMetadataAggResult{}, false, err
			}
		}
		part, ok := summary.partByRef(ref)
		if !ok {
			return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: generation summary missing part gen=%d part_id=%d", ErrColumnQueryPlanUnsupported, ref.Generation, ref.PartID)
		}
		totalRows += int64(part.Rows)
		partsScanned++
		for i, sp := range specs {
			if sp.Op == ColumnMetadataAggCountStar {
				accs[i].count += int64(part.Rows)
				continue
			}
			isStr := i < len(resolvedIsString) && resolvedIsString[i]
			if isStr {
				if part.Rows == 0 {
					continue
				}
				if !part.HasStrStats || !specHasColIdx[i] {
					return ColumnMetadataAggResult{}, false, nil
				}
				st, ok := part.strColumnByIdx(specColIdx[i])
				if !ok {
					return ColumnMetadataAggResult{}, false, nil
				}
				if !st.HasMinMax {
					isNullable := i < len(resolvedNullable) && resolvedNullable[i]
					if !isNullable {
						return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: missing string dictionary values for non-null column %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					continue
				}
				if sp.Op == ColumnMetadataAggMin {
					if !accs[i].hasMin || st.Min < accs[i].minStr {
						accs[i].minStr = st.Min
						accs[i].hasMin = true
					}
				} else {
					if !accs[i].hasMax || st.Max > accs[i].maxStr {
						accs[i].maxStr = st.Max
						accs[i].hasMax = true
					}
				}
				continue
			}
			if !part.HasIntStats {
				return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: missing column stats section", ErrColumnQueryPlanUnsupported)
			}
			if !specHasColIdx[i] {
				return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: missing int64 column stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
			}
			st, ok := part.int64ColumnByIdx(specColIdx[i])
			if !ok {
				return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: missing int64 column stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
			}
			switch sp.Op {
			case ColumnMetadataAggCount:
				accs[i].count += int64(st.ValueCount)
			case ColumnMetadataAggCountNonZero:
				if !st.HasZeroCount {
					return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: missing zero_count stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
				}
				if st.ValueCount < 0 || st.ZeroCount > uint64(st.ValueCount) {
					return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: invalid zero_count=%d value_count=%d for %q", ErrColumnQueryPlanUnsupported, st.ZeroCount, st.ValueCount, resolvedCols[i])
				}
				accs[i].count += int64(uint64(st.ValueCount) - st.ZeroCount)
			case ColumnMetadataAggCountZero:
				if !st.HasZeroCount {
					return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: missing zero_count stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
				}
				if st.ValueCount < 0 || st.ZeroCount > uint64(st.ValueCount) {
					return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: invalid zero_count=%d value_count=%d for %q", ErrColumnQueryPlanUnsupported, st.ZeroCount, st.ValueCount, resolvedCols[i])
				}
				accs[i].count += int64(st.ZeroCount)
			case ColumnMetadataAggSum, ColumnMetadataAggSumAddConst, ColumnMetadataAggSumSubConst, ColumnMetadataAggSumMulConst, ColumnMetadataAggAvg:
				if !st.SumValid && !st.HasSum128 {
					return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: part int64 sum overflow for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
				}
				if st.ValueCount > 0 && (sp.Op == ColumnMetadataAggSumAddConst || sp.Op == ColumnMetadataAggSumSubConst || sp.Op == ColumnMetadataAggSumMulConst) {
					if !st.HasMinMax {
						return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: missing min/max stats for affine sum on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					var overflows bool
					switch sp.Op {
					case ColumnMetadataAggSumAddConst:
						overflows = addInt64Overflows(st.Min, sp.Const) || addInt64Overflows(st.Max, sp.Const)
					case ColumnMetadataAggSumSubConst:
						overflows = subInt64Overflows(st.Min, sp.Const) || subInt64Overflows(st.Max, sp.Const)
					case ColumnMetadataAggSumMulConst:
						overflows = mulInt64Overflows(st.Min, sp.Const) || mulInt64Overflows(st.Max, sp.Const)
					}
					if overflows {
						return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: per-row affine overflow possible on %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
				}
				accs[i].count += int64(st.ValueCount)
				if st.SumValid {
					accs[i].sumBig.Add(accs[i].sumBig, big.NewInt(st.Sum))
				} else {
					bigIntAddSignedInt128(accs[i].sumBig, st.Sum128Lo, st.Sum128Hi)
				}
			case ColumnMetadataAggMin:
				if st.ValueCount > 0 {
					if !st.HasMinMax {
						return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: missing min/max stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					if !accs[i].hasMin || st.Min < accs[i].minVal {
						accs[i].minVal = st.Min
						accs[i].hasMin = true
					}
				}
			case ColumnMetadataAggMax:
				if st.ValueCount > 0 {
					if !st.HasMinMax {
						return ColumnMetadataAggResult{}, false, fmt.Errorf("%w: missing min/max stats for %q", ErrColumnQueryPlanUnsupported, resolvedCols[i])
					}
					if !accs[i].hasMax || st.Max > accs[i].maxVal {
						accs[i].maxVal = st.Max
						accs[i].hasMax = true
					}
				}
			}
		}
	}

	out := make([]ColumnMetadataAggValue, len(specs))
	for i, sp := range specs {
		a := accs[i]
		isStr := i < len(resolvedIsString) && resolvedIsString[i]
		switch sp.Op {
		case ColumnMetadataAggCountStar, ColumnMetadataAggCount, ColumnMetadataAggCountNonZero, ColumnMetadataAggCountZero:
			out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.count}
		case ColumnMetadataAggSum:
			if a.count == 0 {
				continue
			}
			out[i] = bigIntToMetadataAggValue(a.sumBig)
		case ColumnMetadataAggSumAddConst:
			if a.count == 0 {
				continue
			}
			total := new(big.Int).Set(a.sumBig)
			delta := new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const))
			total.Add(total, delta)
			out[i] = bigIntToMetadataAggValue(total)
		case ColumnMetadataAggSumSubConst:
			if a.count == 0 {
				continue
			}
			total := new(big.Int).Set(a.sumBig)
			delta := new(big.Int).Mul(big.NewInt(a.count), big.NewInt(sp.Const))
			total.Sub(total, delta)
			out[i] = bigIntToMetadataAggValue(total)
		case ColumnMetadataAggSumMulConst:
			if a.count == 0 {
				continue
			}
			total := new(big.Int).Set(a.sumBig)
			total.Mul(total, big.NewInt(sp.Const))
			out[i] = bigIntToMetadataAggValue(total)
		case ColumnMetadataAggAvg:
			if a.count == 0 {
				continue
			}
			avg, _ := new(big.Rat).SetFrac(a.sumBig, big.NewInt(a.count)).Float64()
			out[i] = ColumnMetadataAggValue{HasValue: true, IsFloat: true, Float64: avg}
		case ColumnMetadataAggMin:
			if a.hasMin {
				if isStr {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.minStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.minVal}
				}
			}
		case ColumnMetadataAggMax:
			if a.hasMax {
				if isStr {
					out[i] = ColumnMetadataAggValue{HasValue: true, IsString: true, String: a.maxStr}
				} else {
					out[i] = ColumnMetadataAggValue{HasValue: true, Int64: a.maxVal}
				}
			}
		}
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ColumnMetadataAggResult{}, false, err
		}
	}
	return ColumnMetadataAggResult{
		Values:       out,
		RowsExamined: totalRows,
		PartsScanned: partsScanned,
	}, true, nil
}
