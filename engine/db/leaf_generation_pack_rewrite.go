package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/primaryarena"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/template"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
	"treedb.dev/internal/zipper"
)

const leafRefRewriteMapInitCap = 128    // initial map capacity for small leaf-ref rewrite batches
const leafRefRewriteInlineChildCap = 64 // stack-backed child-id scratch for common small internal nodes
const leafRefRewriteInlineRemapCap = 8  // inline remap cache before promoting to map

// Private leaf-pack index pages live in a separate pager and use a namespace
// that can never alias an ordinary committed page ID.
const leafGenerationPackPrivatePageIDBase = uint64(1) << 63

type leafGenerationPackStagingAllocator struct {
	pager *pager.Pager
	pages []uint64
}

func (a *leafGenerationPackStagingAllocator) Alloc(uint64) (uint64, error) {
	if a == nil || a.pager == nil {
		return 0, errors.New("leaf generation pack: missing staging pager")
	}
	id, err := a.pager.Alloc(1)
	if err != nil {
		return 0, err
	}
	if id < leafGenerationPackPrivatePageIDBase {
		return 0, errors.New("leaf generation pack: staging allocator returned committed-namespace id")
	}
	a.pages = append(a.pages, id)
	return id, nil
}

func (a *leafGenerationPackStagingAllocator) Pages() []uint64 {
	if a == nil {
		return nil
	}
	return append([]uint64(nil), a.pages...)
}

// leafGenerationPackPublishAllocator allocates pages through the generation-COW
// allocator (reusing certified free pages before appending above high-water)
// after exact revalidation while writeMu is held. Failed publication retires
// the unpublished pages rather than shrinking the pager behind the allocator's
// logical high-water.
type leafGenerationPackPublishAllocator struct {
	primary         *primaryarena.Arena
	zipper          *zipper.Zipper
	primaryRoots    []uint64
	pager           *pager.Pager
	allocator       *freelist.Allocator
	retireCommitSeq uint64
	pages           []uint64
}

func newLeafGenerationPackPublishAllocator(idx *indexGen, retireCommitSeq uint64) *leafGenerationPackPublishAllocator {
	if idx == nil {
		return &leafGenerationPackPublishAllocator{retireCommitSeq: retireCommitSeq}
	}
	return &leafGenerationPackPublishAllocator{
		pager: idx.pager, allocator: idx.allocator, retireCommitSeq: retireCommitSeq, primary: idx.primary, zipper: idx.zipper,
	}
}

func (a *leafGenerationPackPublishAllocator) Alloc(hint uint64) (uint64, error) {
	if a == nil || a.pager == nil || a.allocator == nil {
		return 0, errors.New("leaf generation pack: missing publish allocator")
	}
	id, err := a.allocator.Alloc(hint)
	if err != nil {
		return 0, err
	}
	if id >= leafGenerationPackPrivatePageIDBase {
		return 0, errors.New("leaf generation pack: committed page id namespace exhausted")
	}
	a.pages = append(a.pages, id)
	return id, nil
}

func (a *leafGenerationPackPublishAllocator) Pages() []uint64 {
	if a == nil {
		return nil
	}
	return append([]uint64(nil), a.pages...)
}

func (a *leafGenerationPackPublishAllocator) RetirePages(ids []uint64) error {
	if a == nil || len(ids) == 0 {
		return nil
	}
	if a.allocator == nil || a.retireCommitSeq == 0 {
		return errors.New("leaf generation pack: cannot retire unpublished pages")
	}
	if err := a.allocator.RetireCOWV1(ids, a.retireCommitSeq); err != nil {
		return fmt.Errorf("leaf generation pack: retire unpublished pages: %w", err)
	}
	for _, id := range ids {
		for i := len(a.pages) - 1; i >= 0; i-- {
			if a.pages[i] == id {
				last := len(a.pages) - 1
				a.pages[i] = a.pages[last]
				a.pages = a.pages[:last]
				break
			}
		}
	}
	return nil
}

func (a *leafGenerationPackPublishAllocator) Rollback() error {
	if a == nil {
		return nil
	}
	var bankErr error
	for _, id := range a.primaryRoots {
		bankErr = errors.Join(bankErr, a.primary.ReleaseUntakenOrdinaryBundle(id))
	}
	a.primaryRoots = nil
	if bankErr != nil {
		return bankErr
	}
	if len(a.pages) == 0 {
		return nil
	}
	if a.allocator == nil || a.retireCommitSeq == 0 {
		return errors.New("leaf generation pack: cannot retire unpublished pages")
	}
	if err := a.allocator.RetireCOWV1(a.pages, a.retireCommitSeq); err != nil {
		return fmt.Errorf("leaf generation pack: retire unpublished pages: %w", err)
	}
	a.pages = nil
	return nil
}

func (db *DB) cleanupRewriteCreatedSegments(createdSegments []rewriteCreatedSegment) error {
	if len(createdSegments) == 0 {
		return nil
	}
	var errs []error
	for _, seg := range createdSegments {
		if seg.fileID == 0 || seg.path == "" {
			continue
		}
		if seg.identity != (rootpublication.StableIdentity{}) {
			file, err := os.Open(seg.path)
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				errs = append(errs, err)
				continue
			}
			identity, identityErr := rootpublication.StableIdentityFromFile(file)
			closeErr := file.Close()
			if identityErr != nil || closeErr != nil {
				errs = append(errs, errors.Join(identityErr, closeErr))
				continue
			}
			if !rootpublication.SamePhysicalIdentity(identity, seg.identity) {
				errs = append(errs, errors.Join(
					fmt.Errorf("%w: rewrite-created segment %d path was rebound", rootpublication.ErrResourceConflict, seg.fileID),
					ErrRecoveryRequired,
				))
				continue
			}
		}
		if db != nil && db.valueLogManager != nil {
			if err := db.valueLogManager.RegisterSegment(seg.path, seg.fileID); err != nil {
				errs = append(errs, fmt.Errorf("register rewrite-created segment %d for removal: %w", seg.fileID, err))
				continue
			}
			var removeErr error
			if seg.identity != (rootpublication.StableIdentity{}) {
				removeErr = db.valueLogManager.RemoveSegmentExpectedIdentity(seg.fileID, seg.identity)
			} else {
				removeErr = db.valueLogManager.RemoveSegmentForce(seg.fileID)
			}
			if removeErr != nil {
				errs = append(errs, fmt.Errorf("remove rewrite-created segment %d: %w", seg.fileID, errors.Join(removeErr, ErrRecoveryRequired)))
			} else {
				db.ForgetRecycledLeafLogFileID(seg.fileID)
			}
			continue
		}
		if _, err := removePersistentFile(filepath.Dir(seg.path), seg.path, valueLogResourceForPath(seg.path)); err != nil {
			errs = append(errs, fmt.Errorf("remove rewrite-created segment %d: %w", seg.fileID, err))
		} else {
			db.ForgetRecycledLeafLogFileID(seg.fileID)
		}
	}
	return errors.Join(errs...)
}

type leafCoalesceWorkerScratch struct {
	records      []valuelog.Record
	compactArena []byte
}

type leafRefRewriteCtx struct {
	ctx context.Context
	db  *DB

	pager                    *pager.Pager
	leafReader               tree.ValueLogReader
	leafToer                 unsafeToReader
	privateLeafReader        *valuelog.Manager
	leafScratch              []byte
	leafBatchValuePtrs       []page.ValuePtr
	leafBatchArena           []byte
	leafBatchPages           [][]byte
	leafFramePreparers       []*valuelog.FramePreparer
	leafCoalesceScratches    []leafCoalesceWorkerScratch
	coalesceFrames           []coalesceEncodedFrame
	coalesceFrameRanges      []leafPackFrameRange
	coalescePagesBuf         [][]byte
	coalesceWaveArena        []byte
	coalesceOrigEntries      []internalRewriteEntry
	coalesceH1Pool           []*prepackedHeight1Node
	coalesceKeySlabPool      [][]byte
	coalesceEntriesPool      [][]internalRewriteEntry
	coalesceRunIsCrossGen    []bool
	coalesceRunPtrs          []page.LeafLogPtr
	coalescePrimaryIndices   []int
	coalesceRawPages         [][]byte
	coalesceFreeSpaces       []int
	coalesceEntryCounts      []uint16
	coalesceSparse           []bool
	coalesceLoaded           []bool
	coalesceLoadPtrs         []page.LeafLogPtr
	coalesceAllIdx           []int
	coalesceFrontier         []int
	coalesceQueued           []bool
	coalesceLeftMergeStreak  []int
	coalesceRightMergeStreak []int
	coalesceInMergeGroup     []bool
	coalesceWave             []int
	coalesceRays             []coalesceProbeRay
	alloc                    interface {
		Alloc(hint uint64) (uint64, error)
	}

	writer   *rewriteWriter
	ridAlloc *rewriteRIDAllocator
	zipper   *zipper.Zipper

	sourceIDs               map[uint32]struct{}
	sourceChunks            map[valueLogChunkKey]ValueLogRewritePlanChunk
	sourceChunkBytes        int64
	singleSourceID          uint32
	hasSingleID             bool
	sourceGenerationIDs     map[uint64]struct{}
	useSubtreeStatsPrune    bool
	absorbableGenByFile     map[uint32]uint64 // value-log file ID -> sealed sibling generation ID eligible for sparse cross-gen coalescing
	absorbedCrossGenIDs     map[uint64]struct{}
	absorbedCrossGenFileIDs map[uint32]struct{}
	absorbedCrossGen        bool

	leafPtrMap          map[page.LeafLogPtr]page.ChildRef
	emittedMaxPtrByFile map[uint32]page.LeafLogPtr
	emittedInvalidPtrs  []page.LeafLogPtr
	movedSourceByFile   map[uint32]map[uint32]uint64 // fileID -> offset (<= MaxUint32) -> bitmask of SubIndex (0..63)
	movedSourceOverflow map[page.LeafLogPtr]struct{} // fallback for Offset > MaxUint32 or SubIndex >= 64
	leafMap             map[uint64]uint64            // legacy inline cache kept until the typed rewrite code is fully simplified.
	leafRemapInline     [leafRefRewriteInlineRemapCap]leafRefRewriteRemap
	leafRemapInlineLen  int

	coalescedSourceLeaves int
	coalescedOutputLeaves int

	internalMap                map[uint64]uint64 // old internal page id -> new page id
	retiredCommittedAuxPages   map[uint64]struct{}
	internalSplitRemap         map[uint64]internalSplitRewriteResult
	internalRemapInline        [leafRefRewriteInlineRemapCap]leafRefRewriteRemap
	internalRemapInlineLen     int
	rewrittenCommittedChildren map[uint64][]uint64 // committed oldID -> immediate committed child oldIDs rewritten

	fencedRebase                   bool
	fencedRebaseByteGuardCapped    bool
	fencedLeafAppender             LeafPageLog
	fencedRebaseLeavesRemaining    int
	fencedLeafAppended             bool
	fencedLeafFileIDs              map[uint32]struct{}
	fencedLeafEvidenceIncomplete   bool
	systemAppendLeafLog            *recordingLeafPageLog
	systemOldPointerRefs           zipper.PointerRefCounts
	systemOldPointerRefsCollected  bool
	systemOldPointerRefsIncomplete bool

	retired           []uint64
	copied            int
	copiedBytes       int64
	internalVisited   int
	subtreesPruned    int
	maxCopiedBytes    int64
	leafFrameK        int
	autoRawSinglePage bool
	leafFrames        int
	maxLeafFrameK     int

	sourceScan                  *leafGenerationScanContext
	sourceGenerationByFile      map[uint32]uint64
	sourceLiveMovedByGeneration map[uint64]leafGenerationLiveTotals

	sourceLeafProfileByFile map[uint32]leafPackEncodingProfile
	defaultLeafProfile      leafPackEncodingProfile

	readRefreshRetried        bool
	snapshotBackedLeafReader  bool
	enableLeafReadAheadWindow bool
	leafReadWindow            valuelog.ReadAheadWindow
	leafReadWindowInit        bool
}

type leafPackFrameRange struct {
	start   int
	end     int
	profile leafPackEncodingProfile
}

func (c *leafRefRewriteCtx) hasPerSourceLeafProfiles() bool {
	return c != nil && len(c.sourceLeafProfileByFile) > 0
}

// Locks held: none; sourceLeafProfileByFile is immutable for the lifetime of
// one leaf-generation pack copy attempt.
func (c *leafRefRewriteCtx) leafProfileForFile(fileID uint32) leafPackEncodingProfile {
	if c == nil {
		return leafPackEncodingProfile{}
	}
	if fileID != 0 {
		fileID = page.ValueLogFileID(fileID)
	}
	if prof, ok := c.sourceLeafProfileByFile[fileID]; ok {
		return prof
	}
	return c.defaultLeafProfile
}

type leafProfileCount struct {
	profile leafPackEncodingProfile
	count   int
}

func leafPackMinSplitRun(k int) int {
	if k <= 1 {
		return 1
	}
	minRun := k / 4
	if minRun < 2 {
		minRun = 2
	}
	if minRun > k {
		minRun = k
	}
	return minRun
}

func addLeafProfileCount(counts []leafProfileCount, prof leafPackEncodingProfile, delta int) []leafProfileCount {
	if delta <= 0 {
		return counts
	}
	for i := range counts {
		if counts[i].profile == prof {
			counts[i].count += delta
			return counts
		}
	}
	return append(counts, leafProfileCount{profile: prof, count: delta})
}

func selectMajorityLeafProfile(counts []leafProfileCount, defaultProf leafPackEncodingProfile) leafPackEncodingProfile {
	if len(counts) == 0 {
		return defaultProf
	}
	best := counts[0]
	for i := 1; i < len(counts); i++ {
		cur := counts[i]
		if cur.count > best.count ||
			(cur.count == best.count && cur.profile == defaultProf && best.profile != defaultProf) {
			best = cur
		}
	}
	return best.profile
}

func (c *leafRefRewriteCtx) contiguousProfileRunEnd(ptrs []page.LeafLogPtr, start int, prof leafPackEncodingProfile, limit int) int {
	if limit > len(ptrs) {
		limit = len(ptrs)
	}
	end := start + 1
	for end < limit && c.leafProfileForFile(ptrs[end].ValueLogFileID()) == prof {
		end++
	}
	return end
}

func (c *leafRefRewriteCtx) buildLeafPackFrameRanges(ptrs []page.LeafLogPtr, k int) []leafPackFrameRange {
	if len(ptrs) == 0 {
		return nil
	}
	if k <= 0 {
		k = 1
	}
	if !c.hasPerSourceLeafProfiles() {
		if c.autoRawSinglePage && !c.defaultLeafProfile.blockCompression {
			k = 1
		}
		numFrames := (len(ptrs) + k - 1) / k
		ranges := make([]leafPackFrameRange, 0, numFrames)
		for start := 0; start < len(ptrs); start += k {
			end := start + k
			if end > len(ptrs) {
				end = len(ptrs)
			}
			ranges = append(ranges, leafPackFrameRange{
				start:   start,
				end:     end,
				profile: c.defaultLeafProfile,
			})
		}
		return ranges
	}
	minRun := leafPackMinSplitRun(k)
	ranges := make([]leafPackFrameRange, 0, (len(ptrs)+k-1)/k+len(c.sourceLeafProfileByFile))
	var countBuf [8]leafProfileCount
	for start := 0; start < len(ptrs); {
		windowEnd := start + k
		if windowEnd > len(ptrs) {
			windowEnd = len(ptrs)
		}
		firstProf := c.leafProfileForFile(ptrs[start].ValueLogFileID())
		if c.autoRawSinglePage && !firstProf.blockCompression {
			ranges = append(ranges, leafPackFrameRange{
				start:   start,
				end:     start + 1,
				profile: firstProf,
			})
			start++
			continue
		}
		if c.autoRawSinglePage {
			for i := start + 1; i < windowEnd; i++ {
				if !c.leafProfileForFile(ptrs[i].ValueLogFileID()).blockCompression {
					windowEnd = i
					break
				}
			}
		}
		runEnd := c.contiguousProfileRunEnd(ptrs, start, firstProf, windowEnd)
		if runEnd == windowEnd {
			ranges = append(ranges, leafPackFrameRange{
				start:   start,
				end:     windowEnd,
				profile: firstProf,
			})
			start = windowEnd
			continue
		}
		// Split cleanly at a genuine contiguous heterogeneous boundary when the
		// prefix run is at least minRun and the next contiguous run is also at
		// least minRun (looking past windowEnd) or reaches the end of ptrs.
		if runEnd-start >= minRun {
			nextProf := c.leafProfileForFile(ptrs[runEnd].ValueLogFileID())
			nextEnd := c.contiguousProfileRunEnd(ptrs, runEnd, nextProf, runEnd+minRun)
			if nextEnd-runEnd >= minRun || nextEnd == len(ptrs) {
				ranges = append(ranges, leafPackFrameRange{
					start:   start,
					end:     runEnd,
					profile: firstProf,
				})
				start = runEnd
				continue
			}
		}
		// Otherwise coalesce interleaved micro-runs into a full k-page window
		// encoded with the window's majority profile, splitting early only if a
		// distinct contiguous run of length >= minRun begins at least minRun
		// pages into the window.
		counts := addLeafProfileCount(countBuf[:0], firstProf, runEnd-start)
		frameEnd := windowEnd
		for pos := runEnd; pos < windowEnd; {
			prof := c.leafProfileForFile(ptrs[pos].ValueLogFileID())
			inWinEnd := c.contiguousProfileRunEnd(ptrs, pos, prof, windowEnd)
			longRun := inWinEnd-pos >= minRun
			if !longRun && inWinEnd == windowEnd && windowEnd < len(ptrs) {
				beyondEnd := c.contiguousProfileRunEnd(ptrs, inWinEnd-1, prof, pos+minRun)
				longRun = beyondEnd-pos >= minRun
			}
			if pos-start >= minRun && longRun {
				prefixMaj := selectMajorityLeafProfile(counts, c.defaultLeafProfile)
				if prof != prefixMaj {
					frameEnd = pos
					break
				}
			}
			counts = addLeafProfileCount(counts, prof, inWinEnd-pos)
			pos = inWinEnd
		}
		ranges = append(ranges, leafPackFrameRange{
			start:   start,
			end:     frameEnd,
			profile: selectMajorityLeafProfile(counts, c.defaultLeafProfile),
		})
		start = frameEnd
	}
	return ranges
}

type leafRefRewritePageAppender struct {
	ctx *leafRefRewriteCtx
}

func (a *leafRefRewritePageAppender) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	if a == nil || a.ctx == nil {
		return page.LeafLogPtr{}, errors.New("vlog-rewrite: missing leaf-ref rewrite appender state")
	}
	return a.ctx.appendLeafPage(leafPage)
}

func (a *leafRefRewritePageAppender) AppendLeafPageNoDict(leafPage []byte) (page.LeafLogPtr, error) {
	if a == nil || a.ctx == nil {
		return page.LeafLogPtr{}, errors.New("vlog-rewrite: missing leaf-ref rewrite appender state")
	}
	return a.ctx.appendLeafPageWithDictControl(leafPage, true)
}

func (a *leafRefRewritePageAppender) AppendLeafPagesNoDict(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	if a == nil || a.ctx == nil {
		return nil, errors.New("vlog-rewrite: missing leaf-ref rewrite appender state")
	}
	return a.ctx.appendLeafPagesWithDictControl(leafPages, true)
}

type leafRefRewriteRunStats struct {
	privateCOWOwner                        *transactionowner.Owner
	handoffTransition                      leafGenerationPackHandoffTransition
	transition                             LeafGenerationPackTransition
	maintenanceLimits                      LeafGenerationMaintenanceLimits
	InternalPagesVisited                   int
	SubtreesPruned                         int
	LeafFramesWritten                      int
	MaxLeafFrameK                          int
	CopyTimeNanos                          int64
	PublishWaitNanos                       int64
	PublishHoldNanos                       int64
	PrivatePages                           int
	PublishConflict                        bool
	ApplyStages                            LeafGenerationPackApplyStageStats
	trackCarry                             bool
	trackSourceLiveMoved                   bool
	protectedRootIDs                       []uint64
	protectedSystemRootIDs                 []uint64
	sourceStateKey                         treeReachabilityCacheKey
	publishedState                         *DBState
	protectedRootsOverlapSourceMaintenance bool
	sourceLiveMovedByGeneration            map[uint64]leafGenerationLiveTotals
	absorbedCrossGen                       bool
	sourceLeafProfileByFile                map[uint32]leafPackEncodingProfile
	defaultLeafProfile                     leafPackEncodingProfile
	autoRawSinglePage                      bool
	maxPublishedPhysicalBytes              int64
	abortedNonReclaiming                   bool
}

type leafGenerationPackCopyPhase uint8

const leafGenerationPackCopyComplete leafGenerationPackCopyPhase = 1

type leafGenerationPackCopyEvent struct {
	Phase          leafGenerationPackCopyPhase
	Attempt        int
	CreatedFileIDs []uint32
	PrivatePageIDs []uint64
}

var leafGenerationPackCopyHook struct {
	mu sync.Mutex
	fn func(leafGenerationPackCopyEvent)
}

func registerLeafGenerationPackCopyHook(hook func(leafGenerationPackCopyEvent)) func() {
	leafGenerationPackCopyHook.mu.Lock()
	previous := leafGenerationPackCopyHook.fn
	leafGenerationPackCopyHook.fn = hook
	leafGenerationPackCopyHook.mu.Unlock()
	return func() {
		leafGenerationPackCopyHook.mu.Lock()
		leafGenerationPackCopyHook.fn = previous
		leafGenerationPackCopyHook.mu.Unlock()
	}
}

func runLeafGenerationPackCopyHook(event leafGenerationPackCopyEvent) {
	leafGenerationPackCopyHook.mu.Lock()
	hook := leafGenerationPackCopyHook.fn
	leafGenerationPackCopyHook.mu.Unlock()
	if hook != nil {
		hook(event)
	}
}

type leafGenerationPackPublishPhase uint8

const (
	leafGenerationPackBeforePromotion leafGenerationPackPublishPhase = iota + 1
	leafGenerationPackAfterPromotion
	leafGenerationPackAfterDirectorySync
	leafGenerationPackBeforeRegistration
	leafGenerationPackAfterRegistration
	leafGenerationPackBeforeMetaWrite
	// Keep this value appended so existing failpoint ordinals remain stable.
	// The event itself runs before publication locks are acquired.
	leafGenerationPackAfterManifestPreparation
)

type leafGenerationPackPublishEvent struct {
	Phase   leafGenerationPackPublishPhase
	Attempt int
	FileIDs []uint32
}

var leafGenerationPackPublishHook struct {
	mu sync.Mutex
	fn func(leafGenerationPackPublishEvent) error
}

var closeLeafGenerationPackStagingReaderFn = func(reader *valuelog.Manager) error {
	return reader.Close()
}

func registerLeafGenerationPackPublishHook(hook func(leafGenerationPackPublishEvent) error) func() {
	leafGenerationPackPublishHook.mu.Lock()
	previous := leafGenerationPackPublishHook.fn
	leafGenerationPackPublishHook.fn = hook
	leafGenerationPackPublishHook.mu.Unlock()
	return func() {
		leafGenerationPackPublishHook.mu.Lock()
		leafGenerationPackPublishHook.fn = previous
		leafGenerationPackPublishHook.mu.Unlock()
	}
}

func runLeafGenerationPackPublishHook(event leafGenerationPackPublishEvent) error {
	leafGenerationPackPublishHook.mu.Lock()
	hook := leafGenerationPackPublishHook.fn
	leafGenerationPackPublishHook.mu.Unlock()
	if hook == nil {
		return nil
	}
	return hook(event)
}

var errLeafGenerationPackPublishConflict = errors.New("leaf generation pack: copy basis changed before publish")
var errLeafGenerationPackByteGuardExceeded = errors.New("leaf generation pack: publish-time appends exceed byte guard")

const (
	leafGenerationPackMaxUnfencedCatchupPasses = 4
	leafGenerationPackMaxFencedRebaseLeaves    = 2048
	// leafPackLateAppendPageUpperBound conservatively upper-bounds the physical
	// bytes written to db.leafPageLog by a single publish-time outer-leaf append
	// (uncompressed 4 KiB page + record header + grouped frame header + RID/
	// offsets/cipher overhead).
	leafPackLateAppendPageUpperBound int64 = page.PageSize + valuelog.HeaderSize + valuelog.FrameHeaderSize + 64
)

var leafGenerationPackDisableRebaseForTest atomic.Bool

type leafGenerationPackSourceGeneration struct {
	state   string
	fileIDs []uint32
}

type leafGenerationPackCopyBasis struct {
	idx                        *indexGen
	commitSeq                  uint64
	rootPageID                 uint64
	systemRootPageID           uint64
	leafGenerationStateVersion uint64
	sourceGenerations          map[uint64]leafGenerationPackSourceGeneration
}

type leafRefRewriteRemap struct {
	oldID uint64
	newID uint64
}

func (c *leafRefRewriteCtx) syncPrivateLeafReader() error {
	if c == nil || c.privateLeafReader == nil {
		return nil
	}
	if c.writer != nil && c.writer.leafDirectDest {
		created, err := c.writer.createdSegmentsSnapshot()
		if err != nil {
			return err
		}
		for _, seg := range created {
			if err := c.privateLeafReader.RegisterSegment(seg.path, seg.fileID); err != nil {
				return err
			}
		}
		return nil
	}
	return c.privateLeafReader.Refresh()
}

func (c *leafRefRewriteCtx) readLeafPage(ptr page.ValuePtr) ([]byte, error) {
	if c == nil {
		return nil, fmt.Errorf("vlog-rewrite: value-log snapshot reader unavailable")
	}
	if c.leafReader == nil && c.leafToer == nil && (c.db == nil || c.db.valueLogManager == nil) {
		return nil, fmt.Errorf("vlog-rewrite: value-log snapshot reader unavailable")
	}
	if c.privateLeafReader != nil && c.writer != nil && !c.privateLeafReader.HasSegment(ptr.FileID) {
		for _, fileID := range c.writer.createdIDs {
			if fileID != ptr.FileID {
				continue
			}
			if err := c.writer.Flush(); err != nil {
				return nil, err
			}
			if err := c.syncPrivateLeafReader(); err != nil {
				return nil, err
			}
			break
		}
	}
	if c.privateLeafReader != nil && c.privateLeafReader.HasSegment(ptr.FileID) {
		if cap(c.leafScratch) < page.PageSize {
			c.leafScratch = make([]byte, 0, page.PageSize)
		} else {
			c.leafScratch = c.leafScratch[:0]
		}
		leafPage, usedScratch, err := c.privateLeafReader.ReadUnsafeTo(ptr, c.leafScratch[:0])
		if err != nil {
			return nil, err
		}
		if usedScratch {
			c.leafScratch = leafPage[:0]
		}
		return leafPage, nil
	}
	if c.leafToer != nil {
		if cap(c.leafScratch) < page.PageSize {
			c.leafScratch = make([]byte, 0, page.PageSize)
		} else {
			c.leafScratch = c.leafScratch[:0]
		}
		var (
			leafPage    []byte
			usedScratch bool
			err         error
		)
		if winToer, ok := c.leafToer.(unsafeToWindowReader); ok {
			c.ensureLeafReadWindowInit()
			leafPage, usedScratch, err = winToer.ReadUnsafeToWithWindow(ptr, c.leafScratch[:0], &c.leafReadWindow)
		} else {
			leafPage, usedScratch, err = c.leafToer.ReadUnsafeTo(ptr, c.leafScratch[:0])
		}
		if err != nil {
			return nil, err
		}
		if usedScratch {
			// Keep the caller-provided decode buffer hot across leafref rewrites.
			c.leafScratch = leafPage[:0]
		}
		return leafPage, nil
	}
	if c.leafReader != nil {
		return c.leafReader.ReadUnsafe(ptr)
	}
	if c.db != nil && c.db.valueLogManager != nil {
		if cap(c.leafScratch) < page.PageSize {
			c.leafScratch = make([]byte, 0, page.PageSize)
		} else {
			c.leafScratch = c.leafScratch[:0]
		}
		leafPage, usedScratch, err := c.db.valueLogManager.ReadUnsafeTo(ptr, c.leafScratch[:0])
		if err != nil && errors.Is(err, valuelog.ErrFileNotFound) && !c.readRefreshRetried {
			if refreshErr := c.db.RefreshValueLogSet(); refreshErr != nil {
				return nil, refreshErr
			}
			c.readRefreshRetried = true
			leafPage, usedScratch, err = c.db.valueLogManager.ReadUnsafeTo(ptr, c.leafScratch[:0])
		}
		if err != nil {
			return nil, err
		}
		if usedScratch {
			c.leafScratch = leafPage[:0]
		}
		return leafPage, nil
	}
	return nil, fmt.Errorf("vlog-rewrite: value-log snapshot reader unavailable")
}

func (c *leafRefRewriteCtx) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	return c.readLeafPage(ptr)
}

func (c *leafRefRewriteCtx) lookupLeafRemap(id uint64) (uint64, bool) {
	if c.leafMap != nil {
		mapped, ok := c.leafMap[id]
		return mapped, ok
	}
	for i := 0; i < c.leafRemapInlineLen; i++ {
		pair := c.leafRemapInline[i]
		if pair.oldID == id {
			return pair.newID, true
		}
	}
	return 0, false
}

func (c *leafRefRewriteCtx) storeLeafRemap(oldID, newID uint64) {
	if c.leafMap != nil {
		c.leafMap[oldID] = newID
		return
	}
	if c.leafRemapInlineLen < len(c.leafRemapInline) {
		c.leafRemapInline[c.leafRemapInlineLen] = leafRefRewriteRemap{oldID: oldID, newID: newID}
		c.leafRemapInlineLen++
		return
	}
	c.leafMap = make(map[uint64]uint64, leafRefRewriteMapInitCap)
	for i := 0; i < c.leafRemapInlineLen; i++ {
		pair := c.leafRemapInline[i]
		c.leafMap[pair.oldID] = pair.newID
	}
	c.leafMap[oldID] = newID
}

func (c *leafRefRewriteCtx) lookupInternalRemap(id uint64) (uint64, bool) {
	if c.internalMap != nil {
		mapped, ok := c.internalMap[id]
		return mapped, ok
	}
	for i := 0; i < c.internalRemapInlineLen; i++ {
		pair := c.internalRemapInline[i]
		if pair.oldID == id {
			return pair.newID, true
		}
	}
	return 0, false
}

func (c *leafRefRewriteCtx) storeInternalRemap(oldID, newID uint64) {
	if c.internalMap != nil {
		c.internalMap[oldID] = newID
		return
	}
	if c.internalRemapInlineLen < len(c.internalRemapInline) {
		c.internalRemapInline[c.internalRemapInlineLen] = leafRefRewriteRemap{oldID: oldID, newID: newID}
		c.internalRemapInlineLen++
		return
	}
	c.internalMap = make(map[uint64]uint64, leafRefRewriteMapInitCap)
	for i := 0; i < c.internalRemapInlineLen; i++ {
		pair := c.internalRemapInline[i]
		c.internalMap[pair.oldID] = pair.newID
	}
	c.internalMap[oldID] = newID
}

func (c *leafRefRewriteCtx) lookupLeafPtrRemap(ptr page.LeafLogPtr) (page.ChildRef, bool) {
	if c == nil || c.leafPtrMap == nil {
		return page.ChildRef{}, false
	}
	ref, ok := c.leafPtrMap[ptr]
	return ref, ok
}

func (c *leafRefRewriteCtx) storeLeafPtrRemap(old page.LeafLogPtr, next page.ChildRef) {
	if c == nil {
		return
	}
	if c.leafPtrMap == nil {
		c.leafPtrMap = make(map[page.LeafLogPtr]page.ChildRef, leafRefRewriteMapInitCap)
	}
	c.leafPtrMap[old] = next
}

func (c *leafRefRewriteCtx) canAbsorbCrossGenLeafRef(ptr page.LeafLogPtr) bool {
	if c == nil || len(c.absorbableGenByFile) == 0 {
		return false
	}
	_, ok := c.absorbableGenByFile[ptr.ValueLogFileID()]
	return ok
}

func (c *leafRefRewriteCtx) noteCrossGenSourceAbsorbed(ptr page.LeafLogPtr) {
	if c == nil || len(c.absorbableGenByFile) == 0 {
		return
	}
	fileID := ptr.ValueLogFileID()
	genID := c.absorbableGenByFile[fileID]
	if genID == 0 {
		return
	}
	c.absorbedCrossGen = true
	if c.absorbedCrossGenIDs == nil {
		c.absorbedCrossGenIDs = make(map[uint64]struct{}, 4)
	}
	c.absorbedCrossGenIDs[genID] = struct{}{}
	if c.absorbedCrossGenFileIDs == nil {
		c.absorbedCrossGenFileIDs = make(map[uint32]struct{}, 4)
	}
	c.absorbedCrossGenFileIDs[fileID] = struct{}{}
}

// leafGenerationPackSiblingEvacuationScanMaxPages bounds internal-page visits
// while holding valueLogPublicationMu during pack publish. If a database has
// more reachable internal pages than this cap, absorbed cross-gen siblings
// conservatively remain pinned until the next exact dependency rebuild.
const leafGenerationPackSiblingEvacuationScanMaxPages = 4096

// findUnreferencedOuterLeafFileIDs inspects only internal and primary-directory
// pages reachable from rootIDs (without reading or decompressing any outer leaf
// pages) and returns the exact subset of candidates that have zero remaining
// outer-leaf references. When maxPages > 0 and the walk would exceed maxPages
// visited pages, it stops immediately and reports complete=false so callers
// conservatively keep unproven siblings pinned.
func findUnreferencedOuterLeafFileIDs(p *pager.Pager, rootIDs []uint64, candidates map[uint32]struct{}, maxPages int) (map[uint32]struct{}, bool, error) {
	if len(candidates) == 0 {
		return nil, true, nil
	}
	if p == nil {
		return nil, false, errors.New("vlog-rewrite: nil pager during outer-leaf evacuation check")
	}
	remaining := make(map[uint32]struct{}, len(candidates))
	for id := range candidates {
		remaining[id] = struct{}{}
	}
	visited := make(map[uint64]struct{}, 128)
	budgetExceeded := false
	var walk func(pageID uint64) error
	walk = func(pageID uint64) error {
		if pageID == 0 || len(remaining) == 0 || budgetExceeded {
			return nil
		}
		if _, seen := visited[pageID]; seen {
			return nil
		}
		if maxPages > 0 && len(visited) >= maxPages {
			budgetExceeded = true
			return nil
		}
		visited[pageID] = struct{}{}
		data, err := p.Get(pageID)
		if err != nil {
			return err
		}
		n := node.NewNodeView(data)
		if p.VerifyOnRead() || !p.IsVerified(pageID) {
			if !n.VerifyChecksum() {
				return fmt.Errorf("checksum mismatch on page %d", pageID)
			}
			if !p.VerifyOnRead() {
				p.MarkVerified(pageID)
			}
		}
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			directory, err := node.DecodePrimaryDirectory(data)
			if err != nil {
				return err
			}
			base, _ := directory.Base()
			if err := walk(base.Ref.Page); err != nil {
				return err
			}
			for i := 0; i < directory.Count() && len(remaining) > 0 && !budgetExceeded; i++ {
				component, _ := directory.Entry(i)
				if component.InlineAbsence() {
					continue
				}
				if component.Operand.Ref.Kind != page.ChildRefPage {
					return node.ErrPrimaryDirectory
				}
				if err := walk(component.Operand.Ref.Page); err != nil {
					return err
				}
			}
		case page.PageTypeInternal:
			if n.IsTwigMetaPage() {
				kind, kErr := node.TwigMetaPageKind(data)
				if kErr != nil {
					return kErr
				}
				if kind == node.TwigMetaKindBloom {
					return nil
				}
				v, vErr := node.ParseTwigMetaView(data)
				if vErr != nil {
					return vErr
				}
				for r := 0; r < node.TwigMetaRunCount && len(remaining) > 0; r++ {
					rPages := v.RunPages(r)
					for i := 0; i < rPages && len(remaining) > 0; i++ {
						delete(remaining, v.Desc(r, i).Ptr.ValueLogFileID())
					}
				}
				return nil
			}
			count := n.Count()
			for i := uint16(0); i < count && len(remaining) > 0 && !budgetExceeded; i++ {
				_, childRef, err := n.GetInternalEntryRefView(i)
				if err != nil {
					return err
				}
				if childRef.Kind == page.ChildRefLeafLog {
					delete(remaining, childRef.Log.ValueLogFileID())
					continue
				}
				if err := walk(childRef.Page); err != nil {
					return err
				}
			}
			if n.HasInternalTwigMeta() && len(remaining) > 0 && !budgetExceeded {
				if err := walk(n.InternalTwigMetaPageID()); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for _, rootID := range rootIDs {
		if len(remaining) == 0 || budgetExceeded {
			break
		}
		if err := walk(rootID); err != nil {
			return nil, false, err
		}
	}
	if budgetExceeded {
		return nil, false, nil
	}
	return remaining, true, nil
}

func (c *leafRefRewriteCtx) mergeAbsorbedCrossGenIntoBasis(state *DBState, basis *leafGenerationPackCopyBasis) {
	if c == nil || len(c.absorbedCrossGenIDs) == 0 || state == nil || state.LeafGenerations == nil || basis == nil {
		return
	}
	if basis.sourceGenerations == nil {
		basis.sourceGenerations = make(map[uint64]leafGenerationPackSourceGeneration, len(c.absorbedCrossGenIDs))
	}
	for genID := range c.absorbedCrossGenIDs {
		if _, exists := basis.sourceGenerations[genID]; exists {
			continue
		}
		gen, ok := state.LeafGenerations.Generations[genID]
		if !ok {
			continue
		}
		basis.sourceGenerations[genID] = leafGenerationPackSourceGeneration{
			state:   gen.State,
			fileIDs: append([]uint32(nil), gen.FileIDs...),
		}
	}
}

func (c *leafRefRewriteCtx) shouldRewriteLeafRef(ptr page.LeafLogPtr) (bool, error) {
	if c == nil {
		return false, errors.New("vlog-rewrite: nil leaf-ref rewrite ctx")
	}
	if c.hasSingleID {
		if ptr.ValueLogFileID() != c.singleSourceID {
			return false, nil
		}
	} else if c.sourceIDs != nil {
		if _, ok := c.sourceIDs[ptr.ValueLogFileID()]; !ok {
			return false, nil
		}
	}
	if c.sourceChunks != nil {
		ok, err := rewriteSourceChunkSelected(ptr.ValuePtr(), c.sourceChunks, c.sourceChunkBytes)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

func (c *leafRefRewriteCtx) subtreeMayContainRewriteSource(pageID uint64) bool {
	if c == nil || !c.useSubtreeStatsPrune || c.db == nil || len(c.sourceGenerationIDs) == 0 {
		return true
	}
	stats, ok := c.db.loadLeafGenerationSubtreeStats(pageID)
	if !ok {
		return true
	}
	if len(c.sourceGenerationIDs) <= len(stats) {
		for generationID := range c.sourceGenerationIDs {
			totals := stats[generationID]
			if totals.LivePages > 0 || totals.LiveBytes > 0 {
				return true
			}
		}
		return false
	}
	for generationID, totals := range stats {
		if _, selected := c.sourceGenerationIDs[generationID]; selected && (totals.LivePages > 0 || totals.LiveBytes > 0) {
			return true
		}
	}
	return false
}

func (c *leafRefRewriteCtx) appendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	return c.appendLeafPageWithDictControl(leafPage, false)
}

func (c *leafRefRewriteCtx) appendLeafPageWithDictControl(leafPage []byte, disableLeafDict bool) (page.LeafLogPtr, error) {
	if c == nil || c.writer == nil || c.ridAlloc == nil {
		return page.LeafLogPtr{}, errors.New("vlog-rewrite: missing leaf-ref rewrite appender state")
	}
	if len(leafPage) != page.PageSize {
		return page.LeafLogPtr{}, fmt.Errorf("vlog-rewrite: leaf page has invalid size: got=%dB want=%dB", len(leafPage), page.PageSize)
	}
	if c.ctx != nil {
		if err := c.ctx.Err(); err != nil {
			return page.LeafLogPtr{}, err
		}
	}
	if c.maxCopiedBytes > 0 && c.copiedBytes >= c.maxCopiedBytes && c.copied > 0 {
		return page.LeafLogPtr{}, fmt.Errorf("vlog-rewrite: leaf-ref copy budget exhausted: copied=%dB max=%dB", c.copiedBytes, c.maxCopiedBytes)
	}
	rid, err := c.ridAlloc.Next()
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	ptr, err := c.writer.appendLeafPageWithRIDCapture(rid, leafPage, nil, disableLeafDict)
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	c.copied++
	c.copiedBytes += int64(len(leafPage))
	c.leafFrames++
	if c.maxLeafFrameK < 1 {
		c.maxLeafFrameK = 1
	}
	return ptr, nil
}

func (c *leafRefRewriteCtx) appendLeafPages(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	return c.appendLeafPagesWithDictControl(leafPages, false)
}

// Locks held: maintenanceMu held by caller; db.writeMu is NOT held during the
// copy stage. Guards against attaching a dictionary encoder when block
// compression is disabled and raw-page dictionary mode is inactive.
func (c *leafRefRewriteCtx) appendLeafPagesWithDictControl(leafPages [][]byte, disableLeafDict bool) ([]page.LeafLogPtr, error) {
	if c == nil || c.writer == nil || c.ridAlloc == nil {
		return nil, errors.New("vlog-rewrite: missing leaf-ref rewrite appender state")
	}
	if len(leafPages) == 0 {
		return nil, nil
	}
	if !disableLeafDict && c.writer.leafDictID != 0 && !c.writer.leafBlockCompression && !c.writer.leafDictUseRawPages {
		disableLeafDict = true
	}
	if c.ctx != nil {
		if err := c.ctx.Err(); err != nil {
			return nil, err
		}
	}
	if c.maxCopiedBytes > 0 && c.copiedBytes >= c.maxCopiedBytes && c.copied > 0 {
		return nil, fmt.Errorf("vlog-rewrite: leaf-ref copy budget exhausted: copied=%dB max=%dB", c.copiedBytes, c.maxCopiedBytes)
	}
	for i, leafPage := range leafPages {
		if len(leafPage) != page.PageSize {
			return nil, fmt.Errorf("vlog-rewrite: leaf page %d has invalid size: got=%dB want=%dB", i, len(leafPage), page.PageSize)
		}
	}
	startRID, err := c.ridAlloc.Reserve(len(leafPages))
	if err != nil {
		return nil, err
	}
	ptrs, err := c.writer.appendLeafPagesWithRIDStartCapture(startRID, leafPages, nil, disableLeafDict)
	if err != nil {
		return nil, err
	}
	if len(ptrs) != len(leafPages) {
		return nil, fmt.Errorf("vlog-rewrite: leaf batch pointer count mismatch got=%d want=%d", len(ptrs), len(leafPages))
	}
	c.copied += len(leafPages)
	c.copiedBytes += int64(len(leafPages) * page.PageSize)
	framesWritten := c.writer.lastLeafAppendFrames
	if framesWritten <= 0 {
		framesWritten = 1
	}
	maxFrameK := c.writer.lastLeafAppendMaxK
	if maxFrameK <= 0 {
		maxFrameK = len(leafPages)
	}
	c.leafFrames += framesWritten
	if maxFrameK > c.maxLeafFrameK {
		c.maxLeafFrameK = maxFrameK
	}
	return ptrs, nil
}

func (c *leafRefRewriteCtx) rewriteLeafRef(ptr page.LeafLogPtr) (page.ChildRef, bool, error) {
	if mapped, ok := c.lookupLeafPtrRemap(ptr); ok {
		return mapped, true, nil
	}
	shouldRewrite, err := c.shouldRewriteLeafRef(ptr)
	if err != nil {
		return page.ChildRef{}, false, err
	}
	if !shouldRewrite {
		return page.LeafLogChildRef(ptr), false, nil
	}
	if c.writer == nil || c.ridAlloc == nil {
		return page.ChildRef{}, false, fmt.Errorf("vlog-rewrite: rewrite writer unavailable")
	}
	leafPage, err := c.readLeafPage(ptr.ValuePtr())
	if err != nil {
		return page.ChildRef{}, false, err
	}
	var leafLogPtr page.LeafLogPtr
	if c.hasPerSourceLeafProfiles() {
		prof := c.leafProfileForFile(ptr.ValueLogFileID())
		c.writer.setRuntimeLeafEncodingProfile(prof)
		leafLogPtr, err = c.appendLeafPageWithDictControl(leafPage, !prof.allowDict)
		c.writer.setRuntimeLeafEncodingProfile(c.defaultLeafProfile)
	} else {
		leafLogPtr, err = c.appendLeafPage(leafPage)
	}
	if err != nil {
		return page.ChildRef{}, false, err
	}
	if err := c.noteSourceLeafMoved(ptr); err != nil {
		return page.ChildRef{}, false, err
	}
	next := page.LeafLogChildRef(leafLogPtr)
	c.storeLeafPtrRemap(ptr, next)
	return next, true, nil
}

func (c *leafRefRewriteCtx) ensureLeafReadWindowInit() {
	if c.leafReadWindowInit {
		return
	}
	if c.snapshotBackedLeafReader {
		c.leafReadWindow.EnableSnapshotFrameReuse()
	} else {
		switch r := c.leafReader.(type) {
		case snapshotLogs:
			c.leafReadWindow.EnableSnapshotFrameReuse()
		case valueReader:
			if _, ok := r.vlogs.(snapshotLogs); ok {
				c.leafReadWindow.EnableSnapshotFrameReuse()
			}
		case *valueReader:
			if r != nil {
				if _, ok := r.vlogs.(snapshotLogs); ok {
					c.leafReadWindow.EnableSnapshotFrameReuse()
				}
			}
		}
	}
	c.leafReadWindowInit = true
}

func (c *leafRefRewriteCtx) readLeafPagesBatch(ptrs []page.LeafLogPtr) ([][]byte, error) {
	if len(ptrs) == 0 {
		return nil, nil
	}
	bytesNeeded := len(ptrs) * page.PageSize
	if cap(c.leafBatchArena) < bytesNeeded {
		c.leafBatchArena = make([]byte, bytesNeeded)
	} else {
		c.leafBatchArena = c.leafBatchArena[:bytesNeeded]
	}
	if cap(c.leafBatchPages) < len(ptrs) {
		c.leafBatchPages = make([][]byte, len(ptrs))
	} else {
		c.leafBatchPages = c.leafBatchPages[:len(ptrs)]
	}
	if cap(c.leafBatchValuePtrs) < len(ptrs) {
		c.leafBatchValuePtrs = make([]page.ValuePtr, len(ptrs))
	} else {
		c.leafBatchValuePtrs = c.leafBatchValuePtrs[:len(ptrs)]
	}
	for i, ptr := range ptrs {
		c.leafBatchValuePtrs[i] = ptr.ValuePtr()
		start := i * page.PageSize
		c.leafBatchPages[i] = c.leafBatchArena[start : start : start+page.PageSize]
	}

	allPrivate := false
	nonePrivate := true
	if c.privateLeafReader != nil {
		allPrivate = true
		for _, vp := range c.leafBatchValuePtrs {
			if c.privateLeafReader.HasSegment(vp.FileID) {
				nonePrivate = false
			} else {
				allPrivate = false
			}
			if !allPrivate && !nonePrivate {
				break
			}
		}
		if allPrivate {
			return c.privateLeafReader.ReadUnsafeAppendBatch(c.leafBatchValuePtrs, c.leafBatchPages)
		}
	}
	if nonePrivate {
		if c.enableLeafReadAheadWindow {
			if batcher, ok := c.leafReader.(unsafeAppendBatchWindowReader); ok {
				c.ensureLeafReadWindowInit()
				return batcher.ReadUnsafeAppendBatchWithWindow(c.leafBatchValuePtrs, c.leafBatchPages, &c.leafReadWindow)
			}
		}
		if batcher, ok := c.leafReader.(unsafeAppendBatchReader); ok {
			return batcher.ReadUnsafeAppendBatch(c.leafBatchValuePtrs, c.leafBatchPages)
		}
	}

	for i, vp := range c.leafBatchValuePtrs {
		leafPage, err := c.readLeafPage(vp)
		if err != nil {
			return nil, err
		}
		c.leafBatchPages[i] = append(c.leafBatchPages[i][:0], leafPage...)
	}
	return c.leafBatchPages, nil
}

const (
	// leafPackMaxZSTDBetterWorkers caps concurrent SpeedBetterCompression ZSTD
	// leaf-pack workers. Each betterFastEncoderDict retains ~8.5 MiB of hash
	// tables and history; bounding concurrency prevents 16-core hosts from
	// pinning >135 MiB of live ZSTD encoder state per pack pass while keeping
	// multi-core throughput high.
	leafPackMaxZSTDBetterWorkers = 4
	// leafPackMaxZSTDWorkers caps concurrent ZSTD leaf-pack workers for
	// SpeedDefault / SpeedFastest (~1-3 MiB per encoder).
	leafPackMaxZSTDWorkers = 6
	// leafPackMaxRetainedWaveArenaBytes bounds per-context wave copy scratch.
	leafPackMaxRetainedWaveArenaBytes = 4 << 20
)

func (c *leafRefRewriteCtx) leafPackZSTDConfig() (usesZSTD bool, maxLevel zstd.EncoderLevel) {
	if c == nil || c.writer == nil {
		return false, 0
	}
	hasDict := c.writer.leafDictID != 0 && len(c.writer.leafDict) > 0
	checkProfile := func(enabled, allowDict bool, codec valuelog.BlockCodec, level zstd.EncoderLevel) {
		if !enabled {
			return
		}
		if allowDict && hasDict {
			usesZSTD = true
			if dl := rewriteLeafDictEncoderLevelForZSTD(level); dl > maxLevel {
				maxLevel = dl
			}
			return
		}
		if codec == valuelog.BlockCodecZSTD || codec == valuelog.BlockCodecZSTDByteSplit4 {
			usesZSTD = true
			if level > maxLevel {
				maxLevel = level
			}
		}
	}
	if c.hasPerSourceLeafProfiles() {
		checkProfile(c.defaultLeafProfile.blockCompression, c.defaultLeafProfile.allowDict, c.defaultLeafProfile.codec, zstdEncoderLevelFromPolicy(c.defaultLeafProfile.zstdLevel))
		for _, prof := range c.sourceLeafProfileByFile {
			checkProfile(prof.blockCompression, prof.allowDict, prof.codec, zstdEncoderLevelFromPolicy(prof.zstdLevel))
		}
		return usesZSTD, maxLevel
	}
	leafCodec := c.writer.leafBlockCodec
	if leafCodec == 0 {
		leafCodec = c.writer.blockCodec
	}
	checkProfile(c.writer.effectiveLeafBlockCompression(), true, leafCodec, c.writer.effectiveLeafBlockZSTDLevel())
	return usesZSTD, maxLevel
}

func (c *leafRefRewriteCtx) leafPackParallelMaxWorkers(defaultMax int) int {
	if defaultMax <= 1 {
		return defaultMax
	}
	usesZSTD, maxLevel := c.leafPackZSTDConfig()
	if !usesZSTD {
		return defaultMax
	}
	zstdCap := leafPackMaxZSTDWorkers
	if maxLevel >= zstd.SpeedBetterCompression {
		zstdCap = leafPackMaxZSTDBetterWorkers
	}
	if defaultMax > zstdCap {
		return zstdCap
	}
	return defaultMax
}

func (c *leafRefRewriteCtx) releaseLeafFramePreparers() {
	if c == nil {
		return
	}
	for i, fp := range c.leafFramePreparers {
		if fp != nil {
			fp.ResetForReuse()
			c.leafFramePreparers[i] = nil
		}
	}
	c.leafFramePreparers = nil
}

func (c *leafRefRewriteCtx) releaseLeafPackScratch() {
	if c == nil {
		return
	}
	c.releaseLeafFramePreparers()
	for i := range c.leafCoalesceScratches {
		clear(c.leafCoalesceScratches[i].records)
		c.leafCoalesceScratches[i] = leafCoalesceWorkerScratch{}
	}
	c.leafCoalesceScratches = nil
	c.coalesceFrames = nil
	c.coalesceFrameRanges = nil
	c.coalescePagesBuf = nil
	c.coalesceWaveArena = nil
	clear(c.coalesceOrigEntries)
	c.coalesceOrigEntries = nil
	clear(c.coalesceH1Pool)
	c.coalesceH1Pool = nil
	clear(c.coalesceKeySlabPool)
	c.coalesceKeySlabPool = nil
	for i := range c.coalesceEntriesPool {
		clear(c.coalesceEntriesPool[i])
	}
	clear(c.coalesceEntriesPool)
	c.coalesceEntriesPool = nil
	c.coalesceRunIsCrossGen = nil
	c.coalesceRunPtrs = nil
	c.coalescePrimaryIndices = nil
	clear(c.coalesceRawPages)
	c.coalesceRawPages = nil
	c.coalesceFreeSpaces = nil
	c.coalesceEntryCounts = nil
	c.coalesceSparse = nil
	c.coalesceLoaded = nil
	c.coalesceLoadPtrs = nil
	c.coalesceAllIdx = nil
	c.coalesceFrontier = nil
	c.coalesceQueued = nil
	c.coalesceLeftMergeStreak = nil
	c.coalesceRightMergeStreak = nil
	c.coalesceInMergeGroup = nil
	c.coalesceWave = nil
	c.coalesceRays = nil
	c.leafBatchArena = nil
	c.leafBatchPages = nil
	c.leafBatchValuePtrs = nil
	c.leafScratch = nil
	c.leafReadWindow.Reset()
	c.leafReadWindowInit = false
}

func (c *leafRefRewriteCtx) ensureLeafFramePreparers(n int) []*valuelog.FramePreparer {
	for len(c.leafFramePreparers) < n {
		fp := c.writer.newLeafFramePreparer()
		fp.SetDictCompactEncoder(true)
		c.leafFramePreparers = append(c.leafFramePreparers, fp)
	}
	return c.leafFramePreparers[:n]
}

func (c *leafRefRewriteCtx) ensureLeafCoalesceWorkers(workers, k int, useCompact bool) ([]*valuelog.FramePreparer, []leafCoalesceWorkerScratch) {
	preparers := c.ensureLeafFramePreparers(workers)
	if cap(c.leafCoalesceScratches) < workers {
		grown := make([]leafCoalesceWorkerScratch, workers)
		copy(grown, c.leafCoalesceScratches)
		c.leafCoalesceScratches = grown
	} else if len(c.leafCoalesceScratches) < workers {
		c.leafCoalesceScratches = c.leafCoalesceScratches[:workers]
	}
	arenaCap := k * page.PageSize
	scratches := c.leafCoalesceScratches[:workers]
	for i := range scratches {
		if cap(scratches[i].records) < k {
			scratches[i].records = make([]valuelog.Record, k)
		} else {
			scratches[i].records = scratches[i].records[:k]
		}
		if useCompact && cap(scratches[i].compactArena) < arenaCap {
			scratches[i].compactArena = make([]byte, 0, arenaCap)
		} else if scratches[i].compactArena != nil {
			scratches[i].compactArena = scratches[i].compactArena[:0]
		}
	}
	return preparers, scratches
}

// collectLeafRefsToRewrite walks the B+Tree rooted at id and collects all unique
// leaf-log pointers eligible for rewriting in deterministic tree order so they
// can be compressed and written in a single tree-wide pipelined parallel pass
// without per-internal-page barriers or partial boundary frames.
func (c *leafRefRewriteCtx) collectLeafRefsToRewrite(id uint64, out *[]page.LeafLogPtr, seen map[page.LeafLogPtr]struct{}, visitedInternal map[uint64]struct{}) error {
	if c == nil || id == 0 {
		return nil
	}
	if c.ctx != nil {
		if err := c.ctx.Err(); err != nil {
			return err
		}
	}
	if _, ok := visitedInternal[id]; ok {
		return nil
	}
	if c.pager == nil {
		return errors.New("vlog-rewrite: missing pager")
	}
	if !c.subtreeMayContainRewriteSource(id) {
		return nil
	}
	visitedInternal[id] = struct{}{}
	data, err := c.pager.Get(id)
	if err != nil {
		return err
	}
	n := node.NewNodeView(data)
	if c.pager.VerifyOnRead() || !c.pager.IsVerified(id) {
		if !n.VerifyChecksum() {
			return fmt.Errorf("checksum mismatch on page %d", id)
		}
		if !c.pager.VerifyOnRead() {
			c.pager.MarkVerified(id)
		}
	}
	switch n.Type() {
	case page.PageTypePrimaryDirectory:
		directory, err := node.DecodePrimaryDirectory(data)
		if err != nil {
			return err
		}
		base, _ := directory.Base()
		return c.collectLeafRefsToRewrite(base.Ref.Page, out, seen, visitedInternal)
	case page.PageTypeInternal:
		if n.IsTwigMetaPage() {
			kind, kErr := node.TwigMetaPageKind(data)
			if kErr != nil {
				return kErr
			}
			if kind == node.TwigMetaKindBloom {
				return nil
			}
			v, vErr := node.ParseTwigMetaView(data)
			if vErr != nil {
				return vErr
			}
			for r := 0; r < node.TwigMetaRunCount; r++ {
				rPages := v.RunPages(r)
				for i := 0; i < rPages; i++ {
					ptr := v.Desc(r, i).Ptr
					if _, ok := c.lookupLeafPtrRemap(ptr); ok {
						continue
					}
					if _, ok := seen[ptr]; ok {
						continue
					}
					shouldRewrite, rErr := c.shouldRewriteLeafRef(ptr)
					if rErr != nil {
						return rErr
					}
					if !shouldRewrite {
						continue
					}
					seen[ptr] = struct{}{}
					*out = append(*out, ptr)
				}
			}
			return nil
		}
		count := n.Count()
		for i := uint16(0); i < count; i++ {
			_, childRef, err := n.GetInternalEntryRefView(i)
			if err != nil {
				return err
			}
			if childRef.Kind == page.ChildRefLeafLog {
				ptr := childRef.Log
				if _, ok := c.lookupLeafPtrRemap(ptr); ok {
					continue
				}
				if _, ok := seen[ptr]; ok {
					continue
				}
				shouldRewrite, err := c.shouldRewriteLeafRef(ptr)
				if err != nil {
					return err
				}
				if !shouldRewrite {
					continue
				}
				seen[ptr] = struct{}{}
				*out = append(*out, ptr)
			} else {
				if err := c.collectLeafRefsToRewrite(childRef.Page, out, seen, visitedInternal); err != nil {
					return err
				}
			}
		}
		if n.HasInternalTwigMeta() {
			if err := c.collectLeafRefsToRewrite(n.InternalTwigMetaPageID(), out, seen, visitedInternal); err != nil {
				return err
			}
		}
		return nil
	case page.PageTypeLeaf:
		return nil
	default:
		return fmt.Errorf("vlog-rewrite: unexpected page type %d at page %d", n.Type(), id)
	}
}

type prepackEncodedLeafSubFrame struct {
	body  []byte
	start int
	count int
}

type prepackEncodedLeafFrame struct {
	frameIdx  int
	body      []byte
	start     int
	count     int
	subFrames []prepackEncodedLeafSubFrame
	err       error
}

// prepackLeafRefsParallel reads, compresses, and streams ptrs into full k-page
// leaf frames using a persistent worker pool with a bounded sliding reorder
// window. Workers reuse per-worker arenas/preparers and compressed frame
// buffers are recycled back from the ordered writer, keeping memory bounded
// while overlapping multi-core ZSTD encoding with sequential log writes.
func (c *leafRefRewriteCtx) prepackLeafRefsParallel(ptrs []page.LeafLogPtr, k int) error {
	if len(ptrs) == 0 {
		return nil
	}
	if k <= 0 {
		k = 1
	}
	if k > valuelog.MaxFrameK {
		k = valuelog.MaxFrameK
	}
	if c.writer != nil && c.writer.blockBatchMaxKLimit > 0 && k > c.writer.blockBatchMaxKLimit {
		k = c.writer.blockBatchMaxKLimit
	}
	rawCap := 0
	if c.writer != nil {
		rawCap = c.writer.blockBatchMaxRawCap
	}
	frameRanges := c.buildLeafPackFrameRanges(ptrs, k)
	numFrames := len(frameRanges)
	workers := runtime.GOMAXPROCS(0)
	maxWorkers := c.leafPackParallelMaxWorkers(16)
	if workers > maxWorkers {
		workers = maxWorkers
	}
	if workers > numFrames {
		workers = numFrames
	}
	if workers <= 1 {
		return nil
	}
	baseCtx := c.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if err := baseCtx.Err(); err != nil {
		return err
	}
	startRID, err := c.ridAlloc.Reserve(len(ptrs))
	if err != nil {
		return err
	}
	useCompact := c.writer.leafPagesUseCompactPayload()
	hasPerSource := c.hasPerSourceLeafProfiles()
	baseUseDict := c.writer.effectiveLeafBlockCompression() && c.writer.leafDictID != 0 && len(c.writer.leafDict) > 0
	leafDictID := c.writer.leafDictID
	leafDict := c.writer.leafDict
	preparers := c.ensureLeafFramePreparers(workers)

	windowSize := workers * 2
	if windowSize > numFrames {
		windowSize = numFrames
	}
	if windowSize < workers {
		windowSize = workers
	}

	workCtx, cancel := context.WithCancel(baseCtx)
	defer cancel()

	jobs := make(chan int, windowSize)
	results := make(chan prepackEncodedLeafFrame, windowSize)
	var bodyPool sync.Pool

	var wg sync.WaitGroup
	wg.Add(workers)
	for wi := 0; wi < workers; wi++ {
		go func(workerIdx int) {
			defer wg.Done()
			fp := preparers[workerIdx]
			records := make([]valuelog.Record, k)
			pageArena := make([]byte, k*page.PageSize)
			var compactArena []byte
			for fi := range jobs {
				if workCtx.Err() != nil {
					return
				}
				frRange := frameRanges[fi]
				pStart := frRange.start
				pEnd := frRange.end
				frameLen := pEnd - pStart
				compactArena = compactArena[:0]
				dictID := uint64(0)
				var dict []byte
				useDict := baseUseDict
				if hasPerSource {
					applyLeafEncodingProfileToPreparer(fp, frRange.profile)
					useDict = frRange.profile.allowDict && frRange.profile.blockCompression && leafDictID != 0 && len(leafDict) > 0
				}
				if useDict {
					dictID = leafDictID
					dict = leafDict
				}
				var prepErr error
				for j := 0; j < frameLen; j++ {
					slot := pageArena[j*page.PageSize : j*page.PageSize : (j+1)*page.PageSize]
					var encodedLeafPage []byte
					encodedLeafPage, _, prepErr = c.leafToer.ReadUnsafeTo(ptrs[pStart+j].ValuePtr(), slot)
					if prepErr != nil {
						break
					}
					if len(encodedLeafPage) != page.PageSize {
						prepErr = fmt.Errorf("vlog-rewrite: leaf page %d has invalid size: got=%dB want=%dB", pStart+j, len(encodedLeafPage), page.PageSize)
						break
					}
					if useCompact {
						compactArena, encodedLeafPage, _, prepErr = valuelog.MaybeAppendCompactLeafLogPayloadTo(compactArena, encodedLeafPage)
						if prepErr != nil {
							break
						}
					}
					if useDict && !rewriteAllowDictForSmallPayload(encodedLeafPage) {
						useDict = false
						dictID = 0
						dict = nil
					}
					records[j] = valuelog.Record{
						RID:   startRID + uint64(pStart+j),
						Value: encodedLeafPage,
					}
				}
				if prepErr != nil {
					select {
					case results <- prepackEncodedLeafFrame{frameIdx: fi, err: prepErr}:
					case <-workCtx.Done():
					}
					return
				}
				if rawCap > 0 && frameLen > 1 {
					firstEnd, _ := nextLeafSubBatchEnd(records[:frameLen], 0, k, rawCap)
					if firstEnd < frameLen {
						var subFrames []prepackEncodedLeafSubFrame
						var encErr error
						for subStart := 0; subStart < frameLen; {
							subEnd, _ := nextLeafSubBatchEnd(records[:frameLen], subStart, k, rawCap)
							body, _, err := fp.PrepareFrameInto(nil, dictID, dict, records[subStart:subEnd])
							if err != nil {
								encErr = err
								break
							}
							subFrames = append(subFrames, prepackEncodedLeafSubFrame{
								body:  body,
								start: pStart + subStart,
								count: subEnd - subStart,
							})
							subStart = subEnd
						}
						if encErr != nil {
							select {
							case results <- prepackEncodedLeafFrame{frameIdx: fi, err: encErr}:
							case <-workCtx.Done():
							}
							return
						}
						select {
						case results <- prepackEncodedLeafFrame{
							frameIdx:  fi,
							subFrames: subFrames,
						}:
						case <-workCtx.Done():
							return
						}
						continue
					}
				}
				var dst []byte
				if pooled, ok := bodyPool.Get().([]byte); ok {
					dst = pooled[:0]
				}
				body, _, encErr := fp.PrepareFrameInto(dst, dictID, dict, records[:frameLen])
				if encErr != nil {
					select {
					case results <- prepackEncodedLeafFrame{frameIdx: fi, err: encErr}:
					case <-workCtx.Done():
					}
					return
				}
				select {
				case results <- prepackEncodedLeafFrame{
					frameIdx: fi,
					body:     body,
					start:    pStart,
					count:    frameLen,
				}:
				case <-workCtx.Done():
					return
				}
			}
		}(wi)
	}

	nextSubmit := 0
	for nextSubmit < windowSize {
		jobs <- nextSubmit
		nextSubmit++
	}
	jobsClosed := false
	if nextSubmit == numFrames {
		close(jobs)
		jobsClosed = true
	}
	closeJobs := func() {
		if !jobsClosed {
			close(jobs)
			jobsClosed = true
		}
	}

	pending := make([]prepackEncodedLeafFrame, windowSize)
	ready := make([]bool, windowSize)
	nextWrite := 0
	maxPoolCap := 2 * k * page.PageSize

	for nextWrite < numFrames {
		var res prepackEncodedLeafFrame
		select {
		case res = <-results:
		case <-workCtx.Done():
			cancel()
			closeJobs()
			wg.Wait()
			return workCtx.Err()
		}
		if res.err != nil {
			cancel()
			closeJobs()
			wg.Wait()
			return res.err
		}
		slot := res.frameIdx % windowSize
		pending[slot] = res
		ready[slot] = true

		for nextWrite < numFrames && ready[nextWrite%windowSize] {
			wSlot := nextWrite % windowSize
			fr := pending[wSlot]
			ready[wSlot] = false
			pending[wSlot] = prepackEncodedLeafFrame{}

			writeSubFrame := func(body []byte, start, count int, recycle bool) error {
				newPtrs, writeErr := c.writer.appendEncodedLeafFrame(body, count)
				if recycle && cap(body) <= maxPoolCap {
					bodyPool.Put(body[:0])
				}
				if writeErr != nil {
					return writeErr
				}
				c.copied += count
				c.copiedBytes += int64(count * page.PageSize)
				c.leafFrames++
				if count > c.maxLeafFrameK {
					c.maxLeafFrameK = count
				}
				for i, newPtr := range newPtrs {
					ref := page.LeafLogChildRef(newPtr)
					oldPtr := ptrs[start+i]
					if err := c.noteSourceLeafMoved(oldPtr); err != nil {
						return err
					}
					c.storeLeafPtrRemap(oldPtr, ref)
				}
				return nil
			}
			var writeErr error
			if len(fr.subFrames) > 0 {
				for _, sub := range fr.subFrames {
					if writeErr = writeSubFrame(sub.body, sub.start, sub.count, false); writeErr != nil {
						break
					}
				}
			} else {
				writeErr = writeSubFrame(fr.body, fr.start, fr.count, true)
			}
			if writeErr != nil {
				cancel()
				closeJobs()
				wg.Wait()
				return writeErr
			}
			nextWrite++
			if nextSubmit < numFrames {
				jobs <- nextSubmit
				nextSubmit++
				if nextSubmit == numFrames {
					closeJobs()
				}
			}
		}
	}
	closeJobs()
	wg.Wait()
	return nil
}

func (c *leafRefRewriteCtx) rewriteLeafRefBatch(ptrs []page.LeafLogPtr) ([]page.ChildRef, error) {
	if len(ptrs) == 0 {
		return nil, nil
	}
	if c.fencedRebase {
		if c.fencedLeafAppender == nil {
			return nil, errLeafGenerationPackPublishConflict
		}
		if c.fencedRebaseLeavesRemaining < len(ptrs) {
			if c.fencedRebaseByteGuardCapped {
				return nil, errLeafGenerationPackByteGuardExceeded
			}
			return nil, errLeafGenerationPackPublishConflict
		}
		pages, err := c.readLeafPagesBatch(ptrs)
		if err != nil {
			return nil, err
		}
		refs := make([]page.ChildRef, len(ptrs))
		for i, ptr := range ptrs {
			newPtr, err := c.fencedLeafAppender.AppendLeafPage(pages[i])
			if err != nil {
				return nil, err
			}
			// Guard against an unrotated leaf page log appending back into one
			// of the packed source generations.
			if shouldRewrite, checkErr := c.shouldRewriteLeafRef(newPtr); checkErr != nil {
				return nil, checkErr
			} else if shouldRewrite {
				return nil, errLeafGenerationPackPublishConflict
			}
			newRef := page.LeafLogChildRef(newPtr)
			c.storeLeafPtrRemap(ptr, newRef)
			refs[i] = newRef
			c.copied++
			c.copiedBytes += int64(len(pages[i]))
			c.fencedRebaseLeavesRemaining--
			c.fencedLeafAppended = true
			if fid := newPtr.ValueLogFileID(); fid != 0 {
				if c.fencedLeafFileIDs == nil {
					c.fencedLeafFileIDs = make(map[uint32]struct{}, 4)
				}
				c.fencedLeafFileIDs[fid] = struct{}{}
			} else {
				c.fencedLeafEvidenceIncomplete = true
			}
		}
		return refs, nil
	}
	k := c.leafFrameK
	if k <= 0 {
		k = 1
	}
	if k > valuelog.MaxFrameK {
		k = valuelog.MaxFrameK
	}
	if c.writer != nil && c.writer.blockBatchMaxKLimit > 0 && k > c.writer.blockBatchMaxKLimit {
		k = c.writer.blockBatchMaxKLimit
	}
	rawCap := 0
	if c.writer != nil {
		rawCap = c.writer.blockBatchMaxRawCap
	}
	frameRanges := c.buildLeafPackFrameRanges(ptrs, k)
	numFrames := len(frameRanges)
	workers := runtime.GOMAXPROCS(0)
	maxWorkers := c.leafPackParallelMaxWorkers(8)
	if workers > maxWorkers {
		workers = maxWorkers
	}
	if workers > numFrames {
		workers = numFrames
	}
	canParallelEncode := workers > 1 &&
		c.writer != nil &&
		c.ridAlloc != nil &&
		c.writer.leafDir != "" &&
		(c.writer.templateStore == nil || c.writer.templateMode == template.TemplateOff) &&
		k <= rewriteLeafLogBatchMaxK &&
		(c.maxCopiedBytes == 0 || c.copiedBytes+int64(len(ptrs)*page.PageSize) <= c.maxCopiedBytes)

	if canParallelEncode {
		if c.ctx != nil {
			if err := c.ctx.Err(); err != nil {
				return nil, err
			}
		}
		canParallelRead := c.leafToer != nil && (c.privateLeafReader == nil || func() bool {
			for _, ptr := range ptrs {
				if c.privateLeafReader.HasSegment(ptr.FileID) {
					return false
				}
			}
			return true
		}())
		var allPages [][]byte
		if !canParallelRead {
			var err error
			allPages, err = c.readLeafPagesBatch(ptrs)
			if err != nil {
				return nil, err
			}
		}
		startRID, err := c.ridAlloc.Reserve(len(ptrs))
		if err != nil {
			return nil, err
		}
		useCompact := c.writer.leafPagesUseCompactPayload()
		hasPerSource := c.hasPerSourceLeafProfiles()
		baseUseDict := c.writer.effectiveLeafBlockCompression() && c.writer.leafDictID != 0 && len(c.writer.leafDict) > 0
		leafDictID := c.writer.leafDictID
		leafDict := c.writer.leafDict
		preparers := c.ensureLeafFramePreparers(workers)

		type encodedFrame struct {
			body      []byte
			start     int
			count     int
			subFrames []prepackEncodedLeafSubFrame
			err       error
		}
		frames := make([]encodedFrame, numFrames)
		var wg sync.WaitGroup
		for wi := 0; wi < workers; wi++ {
			fStart := numFrames * wi / workers
			fEnd := numFrames * (wi + 1) / workers
			if fStart >= fEnd {
				continue
			}
			wg.Add(1)
			go func(workerIdx, fromFrame, toFrame int) {
				defer wg.Done()
				fp := preparers[workerIdx]
				records := make([]valuelog.Record, k)
				var compactArena []byte
				var pageArena []byte
				if canParallelRead {
					pageArena = make([]byte, k*page.PageSize)
				}
				for fi := fromFrame; fi < toFrame; fi++ {
					frRange := frameRanges[fi]
					pStart := frRange.start
					pEnd := frRange.end
					frameLen := pEnd - pStart
					compactArena = compactArena[:0]
					dictID := uint64(0)
					var dict []byte
					useDict := baseUseDict
					if hasPerSource {
						applyLeafEncodingProfileToPreparer(fp, frRange.profile)
						useDict = frRange.profile.allowDict && frRange.profile.blockCompression && leafDictID != 0 && len(leafDict) > 0
					}
					if useDict {
						dictID = leafDictID
						dict = leafDict
					}
					var prepErr error
					for j := 0; j < frameLen; j++ {
						var encodedLeafPage []byte
						if canParallelRead {
							slot := pageArena[j*page.PageSize : j*page.PageSize : (j+1)*page.PageSize]
							encodedLeafPage, _, prepErr = c.leafToer.ReadUnsafeTo(ptrs[pStart+j].ValuePtr(), slot)
							if prepErr != nil {
								break
							}
						} else {
							encodedLeafPage = allPages[pStart+j]
						}
						if len(encodedLeafPage) != page.PageSize {
							prepErr = fmt.Errorf("vlog-rewrite: leaf page %d has invalid size: got=%dB want=%dB", pStart+j, len(encodedLeafPage), page.PageSize)
							break
						}
						if useCompact {
							compactArena, encodedLeafPage, _, prepErr = valuelog.MaybeAppendCompactLeafLogPayloadTo(compactArena, encodedLeafPage)
							if prepErr != nil {
								break
							}
						}
						if useDict && !rewriteAllowDictForSmallPayload(encodedLeafPage) {
							useDict = false
							dictID = 0
							dict = nil
						}
						records[j] = valuelog.Record{
							RID:   startRID + uint64(pStart+j),
							Value: encodedLeafPage,
						}
					}
					if prepErr != nil {
						frames[fi].err = prepErr
						return
					}
					if rawCap > 0 && frameLen > 1 {
						firstEnd, _ := nextLeafSubBatchEnd(records[:frameLen], 0, k, rawCap)
						if firstEnd < frameLen {
							var subFrames []prepackEncodedLeafSubFrame
							for subStart := 0; subStart < frameLen; {
								subEnd, _ := nextLeafSubBatchEnd(records[:frameLen], subStart, k, rawCap)
								body, _, encErr := fp.PrepareFrameInto(nil, dictID, dict, records[subStart:subEnd])
								if encErr != nil {
									frames[fi].err = encErr
									return
								}
								subFrames = append(subFrames, prepackEncodedLeafSubFrame{
									body:  body,
									start: pStart + subStart,
									count: subEnd - subStart,
								})
								subStart = subEnd
							}
							frames[fi] = encodedFrame{subFrames: subFrames}
							continue
						}
					}
					body, _, encErr := fp.PrepareFrameInto(nil, dictID, dict, records[:frameLen])
					if encErr != nil {
						frames[fi].err = encErr
						return
					}
					frames[fi] = encodedFrame{
						body:  body,
						start: pStart,
						count: frameLen,
					}
				}
			}(wi, fStart, fEnd)
		}
		wg.Wait()
		for fi := range frames {
			if frames[fi].err != nil {
				return nil, frames[fi].err
			}
		}
		out := make([]page.ChildRef, len(ptrs))
		writeBatchSubFrame := func(body []byte, start, count int) error {
			newPtrs, err := c.writer.appendEncodedLeafFrame(body, count)
			if err != nil {
				return err
			}
			c.copied += count
			c.copiedBytes += int64(count * page.PageSize)
			c.leafFrames++
			if count > c.maxLeafFrameK {
				c.maxLeafFrameK = count
			}
			for i, newPtr := range newPtrs {
				ref := page.LeafLogChildRef(newPtr)
				oldPtr := ptrs[start+i]
				if err := c.noteSourceLeafMoved(oldPtr); err != nil {
					return err
				}
				c.storeLeafPtrRemap(oldPtr, ref)
				out[start+i] = ref
			}
			return nil
		}
		for fi := range frames {
			fr := &frames[fi]
			if len(fr.subFrames) > 0 {
				for _, sub := range fr.subFrames {
					if err := writeBatchSubFrame(sub.body, sub.start, sub.count); err != nil {
						return nil, err
					}
				}
				continue
			}
			if err := writeBatchSubFrame(fr.body, fr.start, fr.count); err != nil {
				return nil, err
			}
		}
		return out, nil
	}

	allPages, err := c.readLeafPagesBatch(ptrs)
	if err != nil {
		return nil, err
	}
	out := make([]page.ChildRef, len(ptrs))
	hasPerSource := c.hasPerSourceLeafProfiles()
	if hasPerSource {
		defer c.writer.setRuntimeLeafEncodingProfile(c.defaultLeafProfile)
	}
	for _, frRange := range frameRanges {
		var newPtrs []page.LeafLogPtr
		if hasPerSource {
			c.writer.setRuntimeLeafEncodingProfile(frRange.profile)
			newPtrs, err = c.appendLeafPagesWithDictControl(allPages[frRange.start:frRange.end], !frRange.profile.allowDict)
		} else {
			newPtrs, err = c.appendLeafPages(allPages[frRange.start:frRange.end])
		}
		if err != nil {
			return nil, err
		}
		for i, newPtr := range newPtrs {
			ref := page.LeafLogChildRef(newPtr)
			oldPtr := ptrs[frRange.start+i]
			if err := c.noteSourceLeafMoved(oldPtr); err != nil {
				return nil, err
			}
			c.storeLeafPtrRemap(oldPtr, ref)
			out[frRange.start+i] = ref
		}
	}
	return out, nil
}

func (c *leafRefRewriteCtx) recordEmittedLeafPtr(ptr page.LeafLogPtr) {
	if c == nil {
		return
	}
	if ptr.FileID == 0 || ptr.RecordLength() == 0 {
		c.emittedInvalidPtrs = append(c.emittedInvalidPtrs, ptr)
		return
	}
	length := uint64(ptr.RecordLength())
	if ptr.Offset > ^uint64(0)-length {
		c.emittedInvalidPtrs = append(c.emittedInvalidPtrs, ptr)
		return
	}
	fileID := page.ValueLogFileID(ptr.FileID)
	if c.emittedMaxPtrByFile == nil {
		c.emittedMaxPtrByFile = make(map[uint32]page.LeafLogPtr, 4)
	}
	if cur, ok := c.emittedMaxPtrByFile[fileID]; ok {
		if cur.Offset+uint64(cur.RecordLength()) >= ptr.Offset+length {
			return
		}
	}
	c.emittedMaxPtrByFile[fileID] = ptr
}

func (c *leafRefRewriteCtx) markSourceLeafMoved(ptr page.LeafLogPtr) bool {
	sub := ptr.GroupedSubIndex()
	if ptr.Offset <= uint64(^uint32(0)) && sub < 64 {
		if c.movedSourceByFile == nil {
			c.movedSourceByFile = make(map[uint32]map[uint32]uint64, 4)
		}
		byOffset := c.movedSourceByFile[ptr.FileID]
		if byOffset == nil {
			byOffset = make(map[uint32]uint64, leafRefRewriteMapInitCap)
			c.movedSourceByFile[ptr.FileID] = byOffset
		}
		off := uint32(ptr.Offset)
		bit := uint64(1) << sub
		mask := byOffset[off]
		if mask&bit != 0 {
			return false
		}
		byOffset[off] = mask | bit
		return true
	}
	ptr = ptr.WithKnownNoValuePtrs(false)
	if c.movedSourceOverflow == nil {
		c.movedSourceOverflow = make(map[page.LeafLogPtr]struct{})
	}
	if _, seen := c.movedSourceOverflow[ptr]; seen {
		return false
	}
	c.movedSourceOverflow[ptr] = struct{}{}
	return true
}

func (c *leafRefRewriteCtx) noteSourceLeafMoved(ptr page.LeafLogPtr) error {
	if c == nil || c.db == nil || c.sourceScan == nil || c.sourceScan.snap == nil || c.sourceScan.snap.state == nil {
		return nil
	}
	if !c.markSourceLeafMoved(ptr) {
		return nil
	}
	generationID := c.sourceGenerationByFile[ptr.FileID]
	if generationID == 0 {
		return nil
	}
	var liveBytes uint32
	resolvedFromFrameIndex := false
	recordLen := ptr.RecordLength()
	if set := c.sourceScan.snap.state.ValueLogSet; set != nil && ptr.Offset >= 4 {
		vptr := ptr.ValuePtr()
		if f := set.Files[vptr.FileID]; f != nil {
			fidx := f.LeafFrameIndex()
			if fidx == nil && f.File != nil && !f.IsRemote() {
				fidx, _ = c.db.ensureLeafGenerationFrameIndexForFile(c.ctx, f)
			}
			if fidx != nil {
				if meta, found := fidx.Lookup(ptr.Offset, recordLen); found {
					if ptr.IsGrouped() {
						subIdx := ptr.GroupedSubIndex()
						if meta.Grouped && subIdx < meta.K {
							if share, shareOK := meta.ByteShare(subIdx); shareOK {
								liveBytes = share
								resolvedFromFrameIndex = true
							}
						}
					} else if !meta.Grouped && meta.ExpectedLen != 0 {
						liveBytes = meta.ExpectedLen
						if liveBytes <= ^uint32(0)-4 {
							liveBytes += 4
						}
						resolvedFromFrameIndex = true
					}
				}
			}
		}
	}
	if !resolvedFromFrameIndex {
		if recordLen == 0 {
			var err error
			recordLen, err = c.db.valueLogRecordLengthForRewriteInSet(ptr.ValuePtr(), c.sourceScan.snap.state.ValueLogSet)
			if err != nil {
				return err
			}
		}
		liveBytes = recordLen
		if liveBytes <= ^uint32(0)-4 {
			liveBytes += 4
		}
		if ptr.IsGrouped() {
			info, grouped, err := c.db.leafGenerationGroupedFrameInfo(c.sourceScan, ptr, recordLen)
			if err != nil {
				return err
			}
			if grouped {
				if contribution, ok := info.liveByteContribution(uint16(ptr.GroupedSubIndex())); ok {
					liveBytes = contribution
				}
			}
		}
	}
	if c.sourceLiveMovedByGeneration == nil {
		c.sourceLiveMovedByGeneration = make(map[uint64]leafGenerationLiveTotals)
	}
	totals := c.sourceLiveMovedByGeneration[generationID]
	totals.LivePages++
	totals.LiveBytes += int64(liveBytes)
	c.sourceLiveMovedByGeneration[generationID] = totals
	return nil
}

// diffOuterLeafPtrsForPackRoots computes the exact net added and retired
// page.LeafLogPtr slices across all deduplicated (oldRoot -> newRoot) pack
// transitions by walking only newly allocated internal/primary-directory pages
// in allocatedPages/allocatedPrimaryRoots and their replaced counterparts in
// oldRoot. It performs zero outer-leaf reads/decompressions and fails closed
// (exact=false) if the net pointer count exceeds maxNetPtrs.
const (
	diffOuterLeafPtrCountsMinPrealloc      = 64
	diffOuterLeafPtrCountsMaxPooledLen     = 65536
	diffOuterLeafPtrCountsMaxMaps          = 16
	diffOuterLeafPtrCountsMaxTotalEntries  = 131072
	diffOuterLeafPtrPageSetMinPrealloc     = 32
	diffOuterLeafPtrPageSetMaxPooledLen    = 16384
	diffOuterLeafPtrPageSetMaxMaps         = 64
	diffOuterLeafPtrPageSetMaxTotalEntries = 131072
	diffOuterLeafPtrUnderuseMinHighWater   = 1024
	diffOuterLeafPtrUnderuseStreak         = 4
)

type diffOuterLeafPtrCountsPoolEntry struct {
	m            map[page.LeafLogPtr]int
	highWater    int
	underuseRuns int
}

type diffOuterLeafPtrCountsFreelist struct {
	mu           sync.Mutex
	items        []diffOuterLeafPtrCountsPoolEntry
	totalEntries int
}

func (p *diffOuterLeafPtrCountsFreelist) acquire(hint int) (map[page.LeafLogPtr]int, int, int) {
	if hint > diffOuterLeafPtrCountsMaxPooledLen {
		return make(map[page.LeafLogPtr]int, hint), hint, 0
	}
	p.mu.Lock()
	if n := len(p.items); n > 0 {
		idx := n - 1
		item := p.items[idx]
		p.items[idx] = diffOuterLeafPtrCountsPoolEntry{}
		p.items = p.items[:idx]
		p.totalEntries -= item.highWater
		if p.totalEntries < 0 {
			p.totalEntries = 0
		}
		p.mu.Unlock()
		return item.m, item.highWater, item.underuseRuns
	}
	p.mu.Unlock()
	if hint < diffOuterLeafPtrCountsMinPrealloc {
		hint = diffOuterLeafPtrCountsMinPrealloc
	}
	return make(map[page.LeafLogPtr]int, hint), hint, 0
}

func (p *diffOuterLeafPtrCountsFreelist) release(m map[page.LeafLogPtr]int, highWater, usedPeak, underuseRuns int) bool {
	peak := max(usedPeak, len(m))
	hw := max(highWater, peak)
	if m == nil || hw <= 0 || hw > diffOuterLeafPtrCountsMaxPooledLen {
		return false
	}
	if hw >= diffOuterLeafPtrUnderuseMinHighWater && peak*4 < hw {
		underuseRuns++
		if underuseRuns >= diffOuterLeafPtrUnderuseStreak {
			return false
		}
	} else {
		underuseRuns = 0
	}
	clear(m)
	p.mu.Lock()
	evict := 0
	for evict < len(p.items) && (len(p.items)-evict >= diffOuterLeafPtrCountsMaxMaps || p.totalEntries+hw > diffOuterLeafPtrCountsMaxTotalEntries) {
		p.totalEntries -= p.items[evict].highWater
		evict++
	}
	if p.totalEntries < 0 {
		p.totalEntries = 0
	}
	if evict > 0 {
		n := copy(p.items, p.items[evict:])
		clear(p.items[n:])
		p.items = p.items[:n]
	}
	p.items = append(p.items, diffOuterLeafPtrCountsPoolEntry{
		m:            m,
		highWater:    hw,
		underuseRuns: underuseRuns,
	})
	p.totalEntries += hw
	p.mu.Unlock()
	return true
}

func (p *diffOuterLeafPtrCountsFreelist) drain() {
	p.mu.Lock()
	clear(p.items)
	p.items = p.items[:0]
	p.totalEntries = 0
	p.mu.Unlock()
}

func (p *diffOuterLeafPtrCountsFreelist) stats() (count, totalEntries int) {
	p.mu.Lock()
	count = len(p.items)
	totalEntries = p.totalEntries
	p.mu.Unlock()
	return count, totalEntries
}

type diffOuterLeafPtrPageSetPoolEntry struct {
	m            map[uint64]struct{}
	highWater    int
	underuseRuns int
}

type diffOuterLeafPtrPageSetFreelist struct {
	mu           sync.Mutex
	items        []diffOuterLeafPtrPageSetPoolEntry
	totalEntries int
}

func (p *diffOuterLeafPtrPageSetFreelist) acquire(hint int) (map[uint64]struct{}, int, int) {
	if hint > diffOuterLeafPtrPageSetMaxPooledLen {
		return make(map[uint64]struct{}, hint), hint, 0
	}
	p.mu.Lock()
	if n := len(p.items); n > 0 {
		idx := n - 1
		item := p.items[idx]
		p.items[idx] = diffOuterLeafPtrPageSetPoolEntry{}
		p.items = p.items[:idx]
		p.totalEntries -= item.highWater
		if p.totalEntries < 0 {
			p.totalEntries = 0
		}
		p.mu.Unlock()
		return item.m, item.highWater, item.underuseRuns
	}
	p.mu.Unlock()
	if hint < diffOuterLeafPtrPageSetMinPrealloc {
		hint = diffOuterLeafPtrPageSetMinPrealloc
	}
	return make(map[uint64]struct{}, hint), hint, 0
}

func (p *diffOuterLeafPtrPageSetFreelist) release(m map[uint64]struct{}, highWater, usedPeak, underuseRuns int) bool {
	peak := max(usedPeak, len(m))
	hw := max(highWater, peak)
	if m == nil || hw <= 0 || hw > diffOuterLeafPtrPageSetMaxPooledLen {
		return false
	}
	if hw >= diffOuterLeafPtrUnderuseMinHighWater && peak*4 < hw {
		underuseRuns++
		if underuseRuns >= diffOuterLeafPtrUnderuseStreak {
			return false
		}
	} else {
		underuseRuns = 0
	}
	clear(m)
	p.mu.Lock()
	evict := 0
	for evict < len(p.items) && (len(p.items)-evict >= diffOuterLeafPtrPageSetMaxMaps || p.totalEntries+hw > diffOuterLeafPtrPageSetMaxTotalEntries) {
		p.totalEntries -= p.items[evict].highWater
		evict++
	}
	if p.totalEntries < 0 {
		p.totalEntries = 0
	}
	if evict > 0 {
		n := copy(p.items, p.items[evict:])
		clear(p.items[n:])
		p.items = p.items[:n]
	}
	p.items = append(p.items, diffOuterLeafPtrPageSetPoolEntry{
		m:            m,
		highWater:    hw,
		underuseRuns: underuseRuns,
	})
	p.totalEntries += hw
	p.mu.Unlock()
	return true
}

func (p *diffOuterLeafPtrPageSetFreelist) drain() {
	p.mu.Lock()
	clear(p.items)
	p.items = p.items[:0]
	p.totalEntries = 0
	p.mu.Unlock()
}

func (p *diffOuterLeafPtrPageSetFreelist) stats() (count, totalEntries int) {
	p.mu.Lock()
	count = len(p.items)
	totalEntries = p.totalEntries
	p.mu.Unlock()
	return count, totalEntries
}

var (
	diffOuterLeafPtrCountsPool  diffOuterLeafPtrCountsFreelist
	diffOuterLeafPtrPageSetPool diffOuterLeafPtrPageSetFreelist
)

func diffOuterLeafPtrsForPackRoots(
	p *pager.Pager,
	pairs [][2]uint64,
	allocatedPages []uint64,
	allocatedPrimaryRoots []uint64,
	maxNetPtrs int,
) (added, retired []page.LeafLogPtr, exact bool, err error) {
	if p == nil {
		return nil, nil, false, errors.New("vlog-rewrite: nil pager during pack leaf-ptr diff")
	}
	allocSet, allocSetHW, allocSetUnderuse := diffOuterLeafPtrPageSetPool.acquire(len(allocatedPages) + len(allocatedPrimaryRoots))
	defer func() {
		diffOuterLeafPtrPageSetPool.release(allocSet, allocSetHW, len(allocSet), allocSetUnderuse)
	}()
	for _, pid := range allocatedPages {
		if pid != 0 {
			allocSet[pid] = struct{}{}
		}
	}
	for _, pid := range allocatedPrimaryRoots {
		if pid != 0 {
			allocSet[pid] = struct{}{}
		}
	}
	countsHint := len(allocatedPages) * 64
	if countsHint < diffOuterLeafPtrCountsMinPrealloc {
		countsHint = diffOuterLeafPtrCountsMinPrealloc
	}
	if countsHint > diffOuterLeafPtrCountsMaxPooledLen {
		countsHint = diffOuterLeafPtrCountsMaxPooledLen
	}
	counts, countsHW, countsUnderuse := diffOuterLeafPtrCountsPool.acquire(countsHint)
	defer func() {
		diffOuterLeafPtrCountsPool.release(counts, countsHW, len(counts), countsUnderuse)
	}()

	type trackedPageSet struct {
		m        map[uint64]struct{}
		hw       int
		usedPeak int
		underuse int
	}
	var keptBoundaries trackedPageSet
	var visitedNew trackedPageSet
	var visitedOld trackedPageSet
	defer func() {
		diffOuterLeafPtrPageSetPool.release(keptBoundaries.m, keptBoundaries.hw, max(keptBoundaries.usedPeak, len(keptBoundaries.m)), keptBoundaries.underuse)
		diffOuterLeafPtrPageSetPool.release(visitedNew.m, visitedNew.hw, max(visitedNew.usedPeak, len(visitedNew.m)), visitedNew.underuse)
		diffOuterLeafPtrPageSetPool.release(visitedOld.m, visitedOld.hw, max(visitedOld.usedPeak, len(visitedOld.m)), visitedOld.underuse)
	}()
	resetPageSet := func(ps *trackedPageSet, hint int) {
		if ps.m != nil {
			n := len(ps.m)
			if n > ps.usedPeak {
				ps.usedPeak = n
			}
			if n > diffOuterLeafPtrPageSetMaxPooledLen || ps.hw > diffOuterLeafPtrPageSetMaxPooledLen {
				*ps = trackedPageSet{}
			} else {
				clear(ps.m)
				return
			}
		}
		ps.m, ps.hw, ps.underuse = diffOuterLeafPtrPageSetPool.acquire(hint)
		ps.usedPeak = 0
	}

	var walkNew func(pageID uint64) error
	walkNew = func(pageID uint64) error {
		if pageID == 0 {
			return nil
		}
		if _, isNew := allocSet[pageID]; !isNew {
			keptBoundaries.m[pageID] = struct{}{}
			return nil
		}
		if _, seen := visitedNew.m[pageID]; seen {
			return nil
		}
		visitedNew.m[pageID] = struct{}{}
		data, getErr := p.Get(pageID)
		if getErr != nil {
			return getErr
		}
		n := node.NewNodeView(data)
		if p.VerifyOnRead() || !p.IsVerified(pageID) {
			if !n.VerifyChecksum() {
				return fmt.Errorf("checksum mismatch on page %d", pageID)
			}
			if !p.VerifyOnRead() {
				p.MarkVerified(pageID)
			}
		}
		switch n.Type() {
		case page.PageTypeLeaf:
			return nil
		case page.PageTypePrimaryDirectory:
			directory, decErr := node.DecodePrimaryDirectory(data)
			if decErr != nil {
				return decErr
			}
			base, _ := directory.Base()
			if err := walkNew(base.Ref.Page); err != nil {
				return err
			}
			for i := 0; i < directory.Count(); i++ {
				component, _ := directory.Entry(i)
				if component.InlineAbsence() {
					continue
				}
				if component.Operand.Ref.Kind != page.ChildRefPage {
					return node.ErrPrimaryDirectory
				}
				keptBoundaries.m[component.Operand.Ref.Page] = struct{}{}
			}
			return nil
		case page.PageTypeInternal:
			if n.IsTwigMetaPage() {
				kind, kErr := node.TwigMetaPageKind(data)
				if kErr != nil {
					return kErr
				}
				if kind == node.TwigMetaKindBloom {
					return nil
				}
				v, vErr := node.ParseTwigMetaView(data)
				if vErr != nil {
					return vErr
				}
				for r := 0; r < node.TwigMetaRunCount; r++ {
					rPages := v.RunPages(r)
					for i := 0; i < rPages; i++ {
						ptr := v.Desc(r, i).Ptr
						if ptr.FileID == 0 {
							return fmt.Errorf("vlog-rewrite: zero file id in new twig delta ptr on page %d", pageID)
						}
						norm := ptr.WithKnownNoValuePtrs(false)
						counts[norm]++
					}
				}
				return nil
			}
			count := n.Count()
			for i := uint16(0); i < count; i++ {
				_, childRef, entryErr := n.GetInternalEntryRefView(i)
				if entryErr != nil {
					return entryErr
				}
				if childRef.Kind == page.ChildRefLeafLog {
					if childRef.Log.FileID == 0 {
						return fmt.Errorf("vlog-rewrite: zero file id in new leaf ptr on page %d", pageID)
					}
					norm := childRef.Log.WithKnownNoValuePtrs(false)
					counts[norm]++
					continue
				}
				if err := walkNew(childRef.Page); err != nil {
					return err
				}
			}
			if n.HasInternalTwigMeta() {
				if err := walkNew(n.InternalTwigMetaPageID()); err != nil {
					return err
				}
			}
			return nil
		default:
			return fmt.Errorf("vlog-rewrite: unexpected page type %d at page %d", n.Type(), pageID)
		}
	}

	var walkOld func(pageID uint64) error
	walkOld = func(pageID uint64) error {
		if pageID == 0 {
			return nil
		}
		if _, kept := keptBoundaries.m[pageID]; kept {
			return nil
		}
		if _, seen := visitedOld.m[pageID]; seen {
			return nil
		}
		visitedOld.m[pageID] = struct{}{}
		data, getErr := p.Get(pageID)
		if getErr != nil {
			return getErr
		}
		n := node.NewNodeView(data)
		if p.VerifyOnRead() || !p.IsVerified(pageID) {
			if !n.VerifyChecksum() {
				return fmt.Errorf("checksum mismatch on page %d", pageID)
			}
			if !p.VerifyOnRead() {
				p.MarkVerified(pageID)
			}
		}
		switch n.Type() {
		case page.PageTypeLeaf:
			return nil
		case page.PageTypePrimaryDirectory:
			directory, decErr := node.DecodePrimaryDirectory(data)
			if decErr != nil {
				return decErr
			}
			base, _ := directory.Base()
			return walkOld(base.Ref.Page)
		case page.PageTypeInternal:
			if n.IsTwigMetaPage() {
				kind, kErr := node.TwigMetaPageKind(data)
				if kErr != nil {
					return kErr
				}
				if kind == node.TwigMetaKindBloom {
					return nil
				}
				v, vErr := node.ParseTwigMetaView(data)
				if vErr != nil {
					return vErr
				}
				for r := 0; r < node.TwigMetaRunCount; r++ {
					rPages := v.RunPages(r)
					for i := 0; i < rPages; i++ {
						ptr := v.Desc(r, i).Ptr
						if ptr.FileID == 0 {
							return fmt.Errorf("vlog-rewrite: zero file id in old twig delta ptr on page %d", pageID)
						}
						norm := ptr.WithKnownNoValuePtrs(false)
						counts[norm]--
					}
				}
				return nil
			}
			count := n.Count()
			for i := uint16(0); i < count; i++ {
				_, childRef, entryErr := n.GetInternalEntryRefView(i)
				if entryErr != nil {
					return entryErr
				}
				if childRef.Kind == page.ChildRefLeafLog {
					if childRef.Log.FileID == 0 {
						return fmt.Errorf("vlog-rewrite: zero file id in old leaf ptr on page %d", pageID)
					}
					norm := childRef.Log.WithKnownNoValuePtrs(false)
					counts[norm]--
					continue
				}
				if err := walkOld(childRef.Page); err != nil {
					return err
				}
			}
			if n.HasInternalTwigMeta() {
				if err := walkOld(n.InternalTwigMetaPageID()); err != nil {
					return err
				}
			}
			return nil
		default:
			return fmt.Errorf("vlog-rewrite: unexpected page type %d at page %d", n.Type(), pageID)
		}
	}

	seenOldRoots, seenOldRootsHW, seenOldRootsUnderuse := diffOuterLeafPtrPageSetPool.acquire(len(pairs))
	defer func() {
		diffOuterLeafPtrPageSetPool.release(seenOldRoots, seenOldRootsHW, len(seenOldRoots), seenOldRootsUnderuse)
	}()
	for _, pair := range pairs {
		oldRoot, newRoot := pair[0], pair[1]
		if oldRoot == newRoot {
			if oldRoot != 0 {
				seenOldRoots[oldRoot] = struct{}{}
			}
			continue
		}
		if oldRoot != 0 {
			if _, dup := seenOldRoots[oldRoot]; dup {
				continue
			}
			seenOldRoots[oldRoot] = struct{}{}
		}
		resetPageSet(&keptBoundaries, 32)
		resetPageSet(&visitedNew, 32)
		if err := walkNew(newRoot); err != nil {
			return nil, nil, false, err
		}

		resetPageSet(&visitedOld, len(visitedNew.m)+8)
		if err := walkOld(oldRoot); err != nil {
			return nil, nil, false, err
		}
	}

	var nAdd, nRet int
	for _, c := range counts {
		if c > 0 {
			nAdd += c
		} else if c < 0 {
			nRet += -c
		}
	}
	if maxNetPtrs > 0 && nAdd+nRet > maxNetPtrs {
		return nil, nil, false, nil
	}
	if nAdd > 0 {
		added = make([]page.LeafLogPtr, 0, nAdd)
	}
	if nRet > 0 {
		retired = make([]page.LeafLogPtr, 0, nRet)
	}
	for ptr, c := range counts {
		for ; c > 0; c-- {
			added = append(added, ptr)
		}
		for ; c < 0; c++ {
			retired = append(retired, ptr)
		}
	}
	return added, retired, true, nil
}

type internalRewriteEntry struct {
	key []byte
	ref page.ChildRef
}

type internalSplitRewriteResult struct {
	pages []internalRewriteEntry
	opts  node.BuilderOptions
}

// buildSplitInternalPages packs entries into one or more internal pages using opts.
// If reusableID != 0 and reusableBuf != nil, that page/buffer is used for the first
// emitted page so a failed single-page fast path does not leak an allocated page ID.
func buildSplitInternalPages(
	entries []internalRewriteEntry,
	opts node.BuilderOptions,
	allocHint uint64,
	allocPage func(hint uint64) (uint64, []byte, error),
	writePage func(id uint64, data []byte) error,
	reusableID uint64,
	reusableBuf []byte,
) ([]internalRewriteEntry, error) {
	if len(entries) == 0 {
		return nil, errors.New("internal rewrite: empty entries")
	}
	var out []internalRewriteEntry
	var (
		curID  uint64
		curBuf []byte
		b      *node.Builder
		firstK []byte
	)
	startPage := func() error {
		var err error
		if len(out) == 0 && reusableID != 0 && reusableBuf != nil {
			curID = reusableID
			curBuf = reusableBuf
			clear(curBuf)
			reusableID = 0
			reusableBuf = nil
		} else {
			curID, curBuf, err = allocPage(allocHint)
			if err != nil {
				return err
			}
		}
		b = node.NewBuilderWithOptions(curBuf, page.PageTypeInternal, opts)
		b.SetPageID(curID)
		firstK = nil
		return nil
	}
	finishPage := func() error {
		b.FinishNoNode()
		if writePage != nil {
			if err := writePage(curID, curBuf); err != nil {
				return err
			}
		}
		out = append(out, internalRewriteEntry{
			key: firstK,
			ref: page.PageChildRef(curID),
		})
		return nil
	}

	if err := startPage(); err != nil {
		return nil, err
	}
	for _, e := range entries {
		if b.Count() == 0 {
			firstK = e.key
		}
		err := b.AddInternalChildRef(e.key, e.ref)
		if errors.Is(err, node.ErrNodeFull) {
			if b.Count() == 0 {
				return nil, err
			}
			if err := finishPage(); err != nil {
				return nil, err
			}
			if err := startPage(); err != nil {
				return nil, err
			}
			firstK = e.key
			if err := b.AddInternalChildRef(e.key, e.ref); err != nil {
				return nil, err
			}
			continue
		}
		if err != nil {
			return nil, err
		}
	}
	if err := finishPage(); err != nil {
		return nil, err
	}
	return out, nil
}

var errSplitInternalRootNonConverging = errors.New("internal rewrite: split root failed to converge")

type splitInternalLevelBuildFunc func(
	entries []internalRewriteEntry,
	opts node.BuilderOptions,
	allocHint uint64,
	allocPage func(hint uint64) (uint64, []byte, error),
	writePage func(id uint64, data []byte) error,
) ([]internalRewriteEntry, error)

func buildSplitInternalLevel(
	entries []internalRewriteEntry,
	opts node.BuilderOptions,
	allocHint uint64,
	allocPage func(hint uint64) (uint64, []byte, error),
	writePage func(id uint64, data []byte) error,
) ([]internalRewriteEntry, error) {
	levelEntries := make([]internalRewriteEntry, len(entries))
	copy(levelEntries, entries)
	levelEntries[0].key = nil
	return buildSplitInternalPages(levelEntries, opts, allocHint, allocPage, writePage, 0, nil)
}

func internalUvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func internalCompactPageRefBytes(entries []internalRewriteEntry) (int, bool) {
	if len(entries) == 0 {
		return 0, false
	}
	var baseID uint64
	for i, e := range entries {
		if e.ref.Kind != page.ChildRefPage {
			return 0, false
		}
		if i == 0 || e.ref.Page < baseID {
			baseID = e.ref.Page
		}
	}
	// Matches internalPrefixRestartInterval and child-ref delta encoding in
	// internal/node/internal_prefix.go.
	const restartInterval = 16
	total := 0
	var prevID uint64
	for i, e := range entries {
		if i%restartInterval == 0 {
			total += internalUvarintLen(e.ref.Page - baseID)
		} else {
			diff := int64(e.ref.Page) - int64(prevID)
			zz := uint64((diff << 1) ^ (diff >> 63))
			total += internalUvarintLen(zz)
		}
		prevID = e.ref.Page
	}
	return total, true
}

func freeOptionalAllocatedPages(alloc interface{ Alloc(uint64) (uint64, error) }, ids []uint64) error {
	if len(ids) == 0 {
		return nil
	}
	if retirer, ok := alloc.(interface{ RetirePages([]uint64) error }); ok {
		return retirer.RetirePages(ids)
	}
	freer, ok := alloc.(interface{ Free(uint64) error })
	if !ok {
		return nil
	}
	var errs []error
	for _, id := range ids {
		if id == 0 {
			continue
		}
		if err := freer.Free(id); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func wrapSplitInternalLevels(
	buildLevel splitInternalLevelBuildFunc,
	pages []internalRewriteEntry,
	opts node.BuilderOptions,
	allocHint uint64,
	allocPage func(hint uint64) (uint64, []byte, error),
	writePage func(id uint64, data []byte) error,
) (uint64, error) {
	return wrapSplitInternalLevelsWithBridge(buildLevel, pages, opts, allocHint, allocPage, writePage, false)
}

func wrapSplitInternalLevelsWithBridge(
	buildLevel splitInternalLevelBuildFunc,
	pages []internalRewriteEntry,
	opts node.BuilderOptions,
	allocHint uint64,
	allocPage func(hint uint64) (uint64, []byte, error),
	writePage func(id uint64, data []byte) error,
	allowOneCompactBridge bool,
) (uint64, error) {
	if len(pages) == 0 {
		return 0, errors.New("internal rewrite: empty split root")
	}
	bridgeAvailable := allowOneCompactBridge
	current := pages
	for len(current) > 1 {
		next, err := buildLevel(current, opts, allocHint, allocPage, writePage)
		if err != nil {
			return 0, err
		}
		if len(next) >= len(current) {
			if bridgeAvailable && len(next) == len(current) {
				beforeBytes, okBefore := internalCompactPageRefBytes(current)
				afterBytes, okAfter := internalCompactPageRefBytes(next)
				if okBefore && okAfter && afterBytes < beforeBytes {
					bridgeAvailable = false
					current = next
					continue
				}
			}
			return 0, errSplitInternalRootNonConverging
		}
		current = next
	}
	return current[0].ref.Page, nil
}

// wrapSplitInternalLevelWithRetry reduces split root pages to a single root
// using buildLevel while keeping wrapSplitInternalLevels' convergence guard.
// On errSplitInternalRootNonConverging or node.ErrNodeFull for prefix or
// base-delta encodings, it resets the failed attempt and retries with plain
// BuilderOptions{}. If plain fallback also fails for a prefix+compact root
// (e.g. a 4,059-byte separator with descending child IDs spaced >= 128 apart),
// it retries compact wrapping while allowing at most one equal-page-count
// bridge level at whichever level stalls, continuing only when that bridge
// strictly shrinks the compact child-ref encoding width.
func wrapSplitInternalLevelWithRetry(
	buildLevel splitInternalLevelBuildFunc,
	pages []internalRewriteEntry,
	opts node.BuilderOptions,
	allocHint uint64,
	allocPage func(hint uint64) (uint64, []byte, error),
	writePage func(id uint64, data []byte) error,
	resetAttempt func() error,
) (uint64, error) {
	newRoot, wrapErr := wrapSplitInternalLevels(buildLevel, pages, opts, allocHint, allocPage, writePage)
	if wrapErr == nil || (!errors.Is(wrapErr, errSplitInternalRootNonConverging) && !errors.Is(wrapErr, node.ErrNodeFull)) || (!opts.InternalPrefixCompression && !opts.InternalBaseDelta) {
		return newRoot, wrapErr
	}
	if resetAttempt != nil {
		if resetErr := resetAttempt(); resetErr != nil {
			return 0, errors.Join(wrapErr, resetErr)
		}
	}
	newRoot, wrapErr = wrapSplitInternalLevels(buildLevel, pages, node.BuilderOptions{}, allocHint, allocPage, writePage)
	if wrapErr == nil || (!errors.Is(wrapErr, errSplitInternalRootNonConverging) && !errors.Is(wrapErr, node.ErrNodeFull)) || !opts.InternalPrefixCompression || !opts.InternalCompactChildRefs {
		return newRoot, wrapErr
	}
	if resetAttempt != nil {
		if resetErr := resetAttempt(); resetErr != nil {
			return 0, errors.Join(wrapErr, resetErr)
		}
	}
	return wrapSplitInternalLevelsWithBridge(buildLevel, pages, opts, allocHint, allocPage, writePage, true)
}

// wrapSplitInternalRoot reduces multiple split root pages into a single root page
// by building parent internal levels until only one page remains.
func wrapSplitInternalRoot(
	pages []internalRewriteEntry,
	opts node.BuilderOptions,
	allocHint uint64,
	allocPage func(hint uint64) (uint64, []byte, error),
	writePage func(id uint64, data []byte) error,
) (uint64, error) {
	return wrapSplitInternalLevels(buildSplitInternalLevel, pages, opts, allocHint, allocPage, writePage)
}

func (c *leafRefRewriteCtx) rewriteNode(id uint64) (uint64, bool, error) {
	pages, rootOpts, changed, err := c.rewriteNodeSplit(id)
	if err != nil || !changed {
		return id, false, err
	}
	if len(pages) == 1 {
		return pages[0].ref.Page, true, nil
	}
	if c.alloc == nil {
		return id, false, errors.New("vlog-rewrite: missing allocator")
	}
	subtreeDirty := false
	for _, sp := range pages {
		if sp.ref.Kind == page.ChildRefPage && sp.ref.Page != 0 {
			if pData, gErr := c.pager.Get(sp.ref.Page); gErr == nil {
				pn := node.NewNodeView(pData)
				if pn.HasInternalTwigMeta() || pn.HasTwigSubtreeDirty() {
					subtreeDirty = true
					break
				}
			}
		}
	}
	var writePage func(pid uint64, data []byte) error
	if subtreeDirty {
		writePage = func(_ uint64, data []byte) error {
			node.SetTwigSubtreeDirtyFlag(data)
			return nil
		}
	}
	var allocIDs []uint64
	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, err := c.alloc.Alloc(hint)
		if err != nil {
			return 0, nil, err
		}
		buf, err := c.pager.GetForWrite(pid)
		if err != nil {
			return 0, nil, errors.Join(err, freeOptionalAllocatedPages(c.alloc, []uint64{pid}))
		}
		allocIDs = append(allocIDs, pid)
		return pid, buf, nil
	}
	resetAttempt := func() error {
		err := freeOptionalAllocatedPages(c.alloc, allocIDs)
		allocIDs = nil
		return err
	}
	newRoot, err := wrapSplitInternalLevelWithRetry(buildSplitInternalLevel, pages, rootOpts, id, allocPage, writePage, resetAttempt)
	if err != nil {
		return id, false, errors.Join(err, resetAttempt())
	}
	return newRoot, true, nil
}

func (c *leafRefRewriteCtx) rewriteNodeSplit(id uint64) ([]internalRewriteEntry, node.BuilderOptions, bool, error) {

	if c == nil {
		return nil, node.BuilderOptions{}, false, errors.New("vlog-rewrite: nil leaf-ref rewrite ctx")
	}
	if c.ctx != nil {
		if err := c.ctx.Err(); err != nil {
			return nil, node.BuilderOptions{}, false, err
		}
	}
	if c.maxCopiedBytes > 0 && c.copiedBytes >= c.maxCopiedBytes && c.copied > 0 {
		return []internalRewriteEntry{{ref: page.PageChildRef(id)}}, node.BuilderOptions{}, false, nil
	}
	if id == 0 {
		return []internalRewriteEntry{{ref: page.PageChildRef(0)}}, node.BuilderOptions{}, false, nil
	}

	if c.internalSplitRemap != nil {
		if split, ok := c.internalSplitRemap[id]; ok {
			return split.pages, split.opts, true, nil
		}
	}
	if mapped, ok := c.lookupInternalRemap(id); ok {
		return []internalRewriteEntry{{ref: page.PageChildRef(mapped)}}, node.BuilderOptions{}, mapped != id, nil
	}

	if c.pager == nil {
		return nil, node.BuilderOptions{}, false, errors.New("vlog-rewrite: missing pager")
	}
	if !c.subtreeMayContainRewriteSource(id) {
		c.subtreesPruned++
		return []internalRewriteEntry{{ref: page.PageChildRef(id)}}, node.BuilderOptions{}, false, nil
	}
	data, err := c.pager.Get(id)
	if err != nil {
		return nil, node.BuilderOptions{}, false, err
	}
	n := node.NewNodeView(data)
	if c.pager.VerifyOnRead() || !c.pager.IsVerified(id) {
		if !n.VerifyChecksum() {
			return nil, node.BuilderOptions{}, false, fmt.Errorf("checksum mismatch on page %d", id)
		}
		if !c.pager.VerifyOnRead() {
			c.pager.MarkVerified(id)
		}
	}
	switch n.Type() {
	case page.PageTypePrimaryDirectory:
		directory, err := node.DecodePrimaryDirectory(data)
		if err != nil {
			return nil, node.BuilderOptions{}, false, err
		}
		base, seq := directory.Base()
		baseImage, err := c.pager.Get(base.Ref.Page)
		if err != nil {
			return nil, node.BuilderOptions{}, false, err
		}
		if !node.VerifyPrimaryOperand(base, baseImage) {
			return nil, node.BuilderOptions{}, false, node.ErrPrimaryDirectory
		}
		entries := make([]node.PrimaryDirectoryEntry, directory.Count())
		for i := range entries {
			entries[i], _ = directory.Entry(i)
			if entries[i].InlineAbsence() {
				continue
			}
			if entries[i].Operand.Ref.Kind != page.ChildRefPage {
				return nil, node.BuilderOptions{}, false, node.ErrPrimaryDirectory
			}
			image, err := c.pager.Get(entries[i].Operand.Ref.Page)
			if err != nil {
				return nil, node.BuilderOptions{}, false, err
			}
			if err = node.ValidatePrimaryComponent(entries[i], image); err != nil {
				return nil, node.BuilderOptions{}, false, err
			}
		}
		newBase, changed, err := c.rewriteNode(base.Ref.Page)
		if err != nil || !changed {
			return []internalRewriteEntry{{ref: page.PageChildRef(id)}}, node.BuilderOptions{}, false, err
		}
		baseImage, err = c.pager.Get(newBase)
		if err != nil {
			return nil, node.BuilderOptions{}, false, err
		}
		base = node.PrimaryOperand{Ref: page.PageChildRef(newBase), Digest: sha256.Sum256(baseImage)}
		newID, err := c.alloc.Alloc(id)
		if err != nil {
			return nil, node.BuilderOptions{}, false, err
		}
		image, err := c.pager.GetForWrite(newID)
		if err != nil {
			return nil, node.BuilderOptions{}, false, err
		}
		if err = node.EncodePrimaryDirectory(image, newID, seq+1, base, entries); err != nil {
			return nil, node.BuilderOptions{}, false, err
		}
		if !primaryarena.IsPage(id) {
			c.retired = append(c.retired, id)
		}
		c.recordRewrittenCommittedChildren(id, []uint64{base.Ref.Page})
		c.storeInternalRemap(id, newID)
		return []internalRewriteEntry{{ref: page.PageChildRef(newID)}}, node.BuilderOptions{}, true, nil
	case page.PageTypeInternal:
		if n.IsTwigMetaPage() {
			return []internalRewriteEntry{{ref: page.PageChildRef(id)}}, node.BuilderOptions{}, false, nil
		}
		c.internalVisited++
		count := n.Count()
		if count == 0 {
			return []internalRewriteEntry{{ref: page.PageChildRef(id)}}, node.BuilderOptions{}, false, nil
		}
		if !c.fencedRebase && !leafGenerationPackCoalesceDisabled.Load() && !n.HasInternalTwigMeta() {
			outPages, outOpts, outChanged, handled, err := c.rewriteHeight1InternalCoalescing(&n, id)
			if err != nil {
				return nil, node.BuilderOptions{}, false, err
			}
			if handled {
				return outPages, outOpts, outChanged, nil
			}
		}
		var childRefs []page.ChildRef
		var childRefsInline [leafRefRewriteInlineChildCap]page.ChildRef
		if int(count) <= len(childRefsInline) {
			childRefs = childRefsInline[:int(count)]
		} else {
			childRefs = make([]page.ChildRef, int(count))
		}
		var expandedChildren map[int][]internalRewriteEntry
		var rewrittenChildIDs []uint64
		changed := false
		type pendingLeafRewrite struct {
			index int
			ptr   page.LeafLogPtr
		}
		var pending []pendingLeafRewrite
		var pendingInline [leafRefRewriteInlineChildCap]pendingLeafRewrite
		pending = pendingInline[:0]
		flushPending := func() error {
			if len(pending) == 0 {
				return nil
			}
			ptrs := make([]page.LeafLogPtr, len(pending))
			for i := range pending {
				ptrs[i] = pending[i].ptr
			}
			refs, err := c.rewriteLeafRefBatch(ptrs)
			if err != nil {
				return err
			}
			for i, ref := range refs {
				childRefs[pending[i].index] = ref
			}
			changed = true
			pending = pending[:0]
			return nil
		}
		for i := uint16(0); i < count; i++ {
			_, childRef, err := n.GetInternalEntryRefView(i)
			if err != nil {
				return nil, node.BuilderOptions{}, false, err
			}
			childRefs[int(i)] = childRef
			if childRef.Kind == page.ChildRefLeafLog {
				if mapped, ok := c.lookupLeafPtrRemap(childRef.Log); ok {
					if err := flushPending(); err != nil {
						return nil, node.BuilderOptions{}, false, err
					}
					childRefs[int(i)] = mapped
					changed = true
					continue
				}
				shouldRewrite, err := c.shouldRewriteLeafRef(childRef.Log)
				if err != nil {
					return nil, node.BuilderOptions{}, false, err
				}
				if !shouldRewrite {
					if err := flushPending(); err != nil {
						return nil, node.BuilderOptions{}, false, err
					}
					continue
				}
				pending = append(pending, pendingLeafRewrite{index: int(i), ptr: childRef.Log})
				k := c.leafFrameK
				if k <= 0 {
					k = 1
				}
				if k > valuelog.MaxFrameK {
					k = valuelog.MaxFrameK
				}
				batchCap := k
				if runtime.GOMAXPROCS(0) > 1 && (c.maxCopiedBytes == 0 || c.copiedBytes+int64(k*8*page.PageSize) <= c.maxCopiedBytes) {
					batchCap = k * 8
				}
				if len(pending) >= batchCap {
					if err := flushPending(); err != nil {
						return nil, node.BuilderOptions{}, false, err
					}
				}
			} else {
				if err := flushPending(); err != nil {
					return nil, node.BuilderOptions{}, false, err
				}
				subPages, _, childChanged, err := c.rewriteNodeSplit(childRef.Page)
				if err != nil {
					return nil, node.BuilderOptions{}, false, err
				}
				if childChanged {
					if childRef.Page != 0 && childRef.Page < leafGenerationPackPrivatePageIDBase {
						rewrittenChildIDs = append(rewrittenChildIDs, childRef.Page)
					}
					if len(subPages) == 1 {
						childRefs[int(i)] = subPages[0].ref
					} else {
						if expandedChildren == nil {
							expandedChildren = make(map[int][]internalRewriteEntry)
						}
						expandedChildren[int(i)] = subPages
					}
					changed = true
				}
			}
		}
		if err := flushPending(); err != nil {
			return nil, node.BuilderOptions{}, false, err
		}

		type metaPendingPtr struct {
			run  int
			idx  int
			desc node.TwigDeltaPageDesc
		}
		type metaMappedPtr struct {
			run    int
			idx    int
			newPtr page.LeafLogPtr
		}
		var (
			hasTwigMeta      = n.HasInternalTwigMeta()
			oldMetaID        uint64
			oldBloomID       uint64
			oldMetaView      node.TwigMetaView
			metaNeedsRewrite bool
			metaMapped       []metaMappedPtr
			metaPend         []metaPendingPtr
			metaNeedList     []page.LeafLogPtr
			hasDirtySubtree  = n.HasTwigSubtreeDirty()
		)
		if hasTwigMeta {
			oldMetaID = n.InternalTwigMetaPageID()
			if oldMetaID == 0 {
				return nil, node.BuilderOptions{}, false, node.ErrCorruptedNode
			}
			oldMetaData, mErr := c.pager.Get(oldMetaID)
			if mErr != nil {
				return nil, node.BuilderOptions{}, false, mErr
			}
			var vErr error
			oldMetaView, vErr = node.ParseTwigMetaView(oldMetaData)
			if vErr != nil {
				return nil, node.BuilderOptions{}, false, vErr
			}
			oldBloomID = oldMetaView.BloomPageID()
			if oldBloomID == 0 {
				return nil, node.BuilderOptions{}, false, node.ErrCorruptedNode
			}
			oldBloomData, bErr := c.pager.Get(oldBloomID)
			if bErr != nil {
				return nil, node.BuilderOptions{}, false, bErr
			}
			if aErr := oldMetaView.AttachBloom(oldBloomData); aErr != nil {
				return nil, node.BuilderOptions{}, false, aErr
			}

			// Inspect delta-run pointers without calling rewriteLeafRefBatch yet:
			// if the rebuilt height-1 twig overflows 4096 B, splitRewrittenDirtyTwig
			// must read from the original committed oldMetaView rather than unflushed
			// newly appended pointers.
			for r := 0; r < node.TwigMetaRunCount; r++ {
				rPages := oldMetaView.RunPages(r)
				for i := 0; i < rPages; i++ {
					desc := oldMetaView.Desc(r, i)
					if mapped, ok := c.lookupLeafPtrRemap(desc.Ptr); ok {
						metaMapped = append(metaMapped, metaMappedPtr{
							run:    r,
							idx:    i,
							newPtr: mapped.Log.WithKnownNoValuePtrs(desc.Ptr.HasKnownNoValuePtrs()),
						})
						metaNeedsRewrite = true
						continue
					}
					shouldRewrite, rErr := c.shouldRewriteLeafRef(desc.Ptr)
					if rErr != nil {
						return nil, node.BuilderOptions{}, false, rErr
					}
					if shouldRewrite {
						metaPend = append(metaPend, metaPendingPtr{run: r, idx: i, desc: desc})
						metaNeedList = append(metaNeedList, desc.Ptr)
						metaNeedsRewrite = true
					}
				}
			}
			if metaNeedsRewrite {
				changed = true
			}
		}

		if !changed {
			if c.maxCopiedBytes == 0 && id != 0 && id < leafGenerationPackPrivatePageIDBase {
				c.storeInternalRemap(id, id)
			}
			return []internalRewriteEntry{{ref: page.PageChildRef(id)}}, node.BuilderOptions{}, false, nil
		}
		if c.alloc == nil {
			return nil, node.BuilderOptions{}, false, errors.New("vlog-rewrite: missing allocator")
		}
		builderOpts := node.BuilderOptions{
			InternalPrefixCompression: n.InternalPrefixCompressedEnabled(),
			InternalCompactChildRefs:  n.InternalCompactChildRefsEnabled(),
		}
		var reusableID uint64
		var reusableBuf []byte
		if len(expandedChildren) == 0 {
			newID, err := c.alloc.Alloc(id)
			if err != nil {
				return nil, node.BuilderOptions{}, false, err
			}
			buf, err := c.pager.GetForWrite(newID)
			if err != nil {
				return nil, node.BuilderOptions{}, false, errors.Join(err, freeOptionalAllocatedPages(c.alloc, []uint64{newID}))
			}
			// Staging mixes virtual private IDs and ordinary source IDs. Prefix-compressed
			// internal pages use 64-bit zigzag uvarint deltas (no uint32 span limit).
			b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, builderOpts)
			b.SetPageID(newID)
			if hasTwigMeta {
				// Reserve the exact 8-byte TwigMeta footer slack with oldMetaID; if
				// metaNeedsRewrite is true and the page fits, we swap in newMetaID
				// before FinishNoNode.
				b.SetInternalTwigMetaPageID(oldMetaID)
			}
			if low, high, ok, err := n.InternalFenceBounds(); err != nil {
				b.ReleaseScratch()
				return nil, node.BuilderOptions{}, false, errors.Join(err, freeOptionalAllocatedPages(c.alloc, []uint64{newID}))
			} else if ok {
				b.SetInternalFenceBounds(low, high)
			}
			overflowed := false
			for i := uint16(0); i < count; i++ {
				keyView, _, err := n.GetInternalEntryRefView(i)
				if err != nil {
					b.ReleaseScratch()
					return nil, node.BuilderOptions{}, false, errors.Join(err, freeOptionalAllocatedPages(c.alloc, []uint64{newID}))
				}
				if err := b.AddInternalChildRef(keyView, childRefs[int(i)]); err != nil {
					if errors.Is(err, node.ErrNodeFull) {
						overflowed = true
						reusableID = newID
						reusableBuf = buf
						b.ReleaseScratch()
						break
					}
					b.ReleaseScratch()
					return nil, node.BuilderOptions{}, false, errors.Join(err, freeOptionalAllocatedPages(c.alloc, []uint64{newID}))
				}
			}
			if !overflowed {
				if hasTwigMeta && metaNeedsRewrite {
					var metaNext node.TwigMetaData
					if lErr := metaNext.LoadFromView(oldMetaView); lErr != nil {
						b.ReleaseScratch()
						return nil, node.BuilderOptions{}, false, errors.Join(lErr, freeOptionalAllocatedPages(c.alloc, []uint64{newID}))
					}
					for _, mm := range metaMapped {
						slot := metaNext.RunDescSlice(mm.run)
						slot[mm.idx].Ptr = mm.newPtr
					}
					if len(metaNeedList) > 0 {
						refs, rErr := c.rewriteLeafRefBatch(metaNeedList)
						if rErr != nil {
							b.ReleaseScratch()
							return nil, node.BuilderOptions{}, false, errors.Join(rErr, freeOptionalAllocatedPages(c.alloc, []uint64{newID}))
						}
						for i, mp := range metaPend {
							slot := metaNext.RunDescSlice(mp.run)
							slot[mp.idx].Ptr = refs[i].Log.WithKnownNoValuePtrs(mp.desc.Ptr.HasKnownNoValuePtrs())
						}
					}
					newMetaID, aErr := c.alloc.Alloc(oldMetaID)
					if aErr != nil {
						b.ReleaseScratch()
						return nil, node.BuilderOptions{}, false, errors.Join(aErr, freeOptionalAllocatedPages(c.alloc, []uint64{newID}))
					}
					newBloomID, aErr := c.alloc.Alloc(newMetaID)
					if aErr != nil {
						b.ReleaseScratch()
						return nil, node.BuilderOptions{}, false, errors.Join(aErr, freeOptionalAllocatedPages(c.alloc, []uint64{newID, newMetaID}))
					}
					metaBuf, gErr := c.pager.GetForWrite(newMetaID)
					if gErr != nil {
						b.ReleaseScratch()
						return nil, node.BuilderOptions{}, false, errors.Join(gErr, freeOptionalAllocatedPages(c.alloc, []uint64{newID, newMetaID, newBloomID}))
					}
					bloomBuf, gErr := c.pager.GetForWrite(newBloomID)
					if gErr != nil {
						b.ReleaseScratch()
						return nil, node.BuilderOptions{}, false, errors.Join(gErr, freeOptionalAllocatedPages(c.alloc, []uint64{newID, newMetaID, newBloomID}))
					}
					if eErr := metaNext.EncodeInto(metaBuf, newMetaID, bloomBuf, newBloomID); eErr != nil {
						b.ReleaseScratch()
						return nil, node.BuilderOptions{}, false, errors.Join(eErr, freeOptionalAllocatedPages(c.alloc, []uint64{newID, newMetaID, newBloomID}))
					}
					if c.fencedRebase && c.db != nil && newMetaID < leafGenerationPackPrivatePageIDBase {
						if curIdx := c.db.idx.Load(); curIdx != nil && curIdx.twigMetaCache != nil {
							curIdx.twigMetaCache.Put(newMetaID, newBloomID, metaBuf, bloomBuf)
						}
					}
					if oldMetaID != 0 {
						c.retired = append(c.retired, oldMetaID)
						if oldMetaID < leafGenerationPackPrivatePageIDBase {
							rewrittenChildIDs = append(rewrittenChildIDs, oldMetaID)
							c.markRetiredCommittedAuxPage(oldMetaID)
						}
					}
					if oldBloomID != 0 {
						c.retired = append(c.retired, oldBloomID)
						if oldBloomID < leafGenerationPackPrivatePageIDBase {
							rewrittenChildIDs = append(rewrittenChildIDs, oldBloomID)
							c.markRetiredCommittedAuxPage(oldBloomID)
						}
					}
					b.SetInternalTwigMetaPageID(newMetaID)
				}
				b.FinishNoNode()
				if !hasTwigMeta && hasDirtySubtree {
					node.SetTwigSubtreeDirtyFlag(buf)
				}
				if id != 0 {
					c.retired = append(c.retired, id)
				}
				c.recordRewrittenCommittedChildren(id, rewrittenChildIDs)
				c.storeInternalRemap(id, newID)
				return []internalRewriteEntry{{ref: page.PageChildRef(newID)}}, builderOpts, true, nil
			}
		}

		if hasTwigMeta {
			outPages, sErr := c.splitRewrittenDirtyTwig(&n, id, childRefs, builderOpts, oldMetaID, oldBloomID, oldMetaView, &rewrittenChildIDs, reusableID, reusableBuf)
			if sErr != nil {
				return nil, node.BuilderOptions{}, false, sErr
			}
			if id != 0 {
				c.retired = append(c.retired, id)
			}
			c.recordRewrittenCommittedChildren(id, rewrittenChildIDs)
			if len(outPages) == 1 {
				c.storeInternalRemap(id, outPages[0].ref.Page)
			} else {
				if c.internalSplitRemap == nil {
					c.internalSplitRemap = make(map[uint64]internalSplitRewriteResult)
				}
				c.internalSplitRemap[id] = internalSplitRewriteResult{pages: outPages, opts: builderOpts}
			}
			return outPages, builderOpts, true, nil
		}

		// Remapped child references grew beyond one page or a child split:
		// materialize all entries (copying keys since GetInternalEntryRefView reuses scratch)
		// and split into valid internal pages.
		flatEntries := make([]internalRewriteEntry, 0, int(count)+len(expandedChildren))
		for i := uint16(0); i < count; i++ {
			keyView, _, err := n.GetInternalEntryRefView(i)
			if err != nil {
				return nil, node.BuilderOptions{}, false, err
			}
			keyCopy := append([]byte(nil), keyView...)
			if subPages, ok := expandedChildren[int(i)]; ok {
				for j, sp := range subPages {
					entryKey := keyCopy
					if j > 0 {
						entryKey = sp.key
					}
					flatEntries = append(flatEntries, internalRewriteEntry{key: entryKey, ref: sp.ref})
				}
			} else {
				flatEntries = append(flatEntries, internalRewriteEntry{key: keyCopy, ref: childRefs[int(i)]})
			}
		}
		allocPage := func(hint uint64) (uint64, []byte, error) {
			pid, err := c.alloc.Alloc(hint)
			if err != nil {
				return 0, nil, err
			}
			buf, err := c.pager.GetForWrite(pid)
			if err != nil {
				return 0, nil, err
			}
			return pid, buf, nil
		}
		var writePage func(pid uint64, pageData []byte) error
		if hasDirtySubtree {
			writePage = func(_ uint64, pageData []byte) error {
				node.SetTwigSubtreeDirtyFlag(pageData)
				return nil
			}
		}
		outPages, err := buildSplitInternalPages(flatEntries, builderOpts, id, allocPage, writePage, reusableID, reusableBuf)
		if err != nil {
			return nil, node.BuilderOptions{}, false, err
		}
		if id != 0 {
			c.retired = append(c.retired, id)
		}
		c.recordRewrittenCommittedChildren(id, rewrittenChildIDs)
		if len(outPages) == 1 {
			c.storeInternalRemap(id, outPages[0].ref.Page)
		} else {
			if c.internalSplitRemap == nil {
				c.internalSplitRemap = make(map[uint64]internalSplitRewriteResult)
			}
			c.internalSplitRemap[id] = internalSplitRewriteResult{pages: outPages, opts: builderOpts}
		}
		return outPages, builderOpts, true, nil

	case page.PageTypeLeaf:
		// Pager-backed leaf pages are not expected in outer-leaves-in-vlog mode.
		// Keep them intact.
		return []internalRewriteEntry{{ref: page.PageChildRef(id)}}, node.BuilderOptions{}, false, nil

	default:
		return nil, node.BuilderOptions{}, false, fmt.Errorf("vlog-rewrite: unexpected page type %d at page %d", n.Type(), id)
	}
}

func (c *leafRefRewriteCtx) appendSplitDirtyTwigLeafPage(leafPage []byte, hasValuePtr bool) (page.LeafLogPtr, error) {
	if c.fencedRebase {
		if c.fencedLeafAppender == nil {
			return page.LeafLogPtr{}, errLeafGenerationPackPublishConflict
		}
		if c.fencedRebaseLeavesRemaining < 1 {
			if c.fencedRebaseByteGuardCapped {
				return page.LeafLogPtr{}, errLeafGenerationPackByteGuardExceeded
			}
			return page.LeafLogPtr{}, errLeafGenerationPackPublishConflict
		}
		newPtr, err := c.fencedLeafAppender.AppendLeafPage(leafPage)
		if err != nil {
			return page.LeafLogPtr{}, err
		}
		// Guard against an unrotated leaf page log appending back into one of
		// the packed source generations.
		if shouldRewrite, checkErr := c.shouldRewriteLeafRef(newPtr); checkErr != nil {
			return page.LeafLogPtr{}, checkErr
		} else if shouldRewrite {
			return page.LeafLogPtr{}, errLeafGenerationPackPublishConflict
		}
		c.copied++
		c.copiedBytes += int64(len(leafPage))
		c.fencedRebaseLeavesRemaining--
		c.fencedLeafAppended = true
		if fid := newPtr.ValueLogFileID(); fid != 0 {
			if c.fencedLeafFileIDs == nil {
				c.fencedLeafFileIDs = make(map[uint32]struct{}, 4)
			}
			c.fencedLeafFileIDs[fid] = struct{}{}
		} else {
			c.fencedLeafEvidenceIncomplete = true
		}
		return newPtr.WithKnownNoValuePtrs(!hasValuePtr), nil
	}
	newPtr, err := c.appendLeafPage(leafPage)
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	return newPtr.WithKnownNoValuePtrs(!hasValuePtr), nil
}

// splitRewrittenDirtyTwig handles the rare case where rewriting leaf pointers
// on a dirty height-1 twig expands the internal page past 4096 B. It splits the
// base child refs across 2+ height-1 twigs (each reserving 8 B TwigMeta footer
// slack), reads delta entries directly from the committed readable oldMetaView,
// partitions each delta run's entries across the resulting child spans with
// rebased [FirstChild, LastChild] indices, writes fresh [TwigMeta, TwigBloom]
// pairs for non-empty halves, and retires [oldMetaID, oldBloomID].
func (c *leafRefRewriteCtx) splitRewrittenDirtyTwig(
	n *node.Node,
	origID uint64,
	childRefs []page.ChildRef,
	builderOpts node.BuilderOptions,
	oldMetaID uint64,
	oldBloomID uint64,
	oldMetaView node.TwigMetaView,
	rewrittenChildIDs *[]uint64,
	reusableID uint64,
	reusableBuf []byte,
) ([]internalRewriteEntry, error) {
	var allocIDs []uint64
	if reusableID != 0 {
		allocIDs = append(allocIDs, reusableID)
	}
	rollback := func(opErr error) ([]internalRewriteEntry, error) {
		return nil, errors.Join(opErr, freeOptionalAllocatedPages(c.alloc, allocIDs))
	}

	count := int(n.Count())
	if count == 0 || len(childRefs) != count {
		return rollback(node.ErrCorruptedNode)
	}

	// Copy base separator keys so SearchInternal / GetInternalEntryRefView
	// scratch reuse cannot alias across pages.
	keys := make([][]byte, count)
	for i := 0; i < count; i++ {
		kv, _, err := n.GetInternalEntryRefView(uint16(i))
		if err != nil {
			return rollback(err)
		}
		keys[i] = append([]byte(nil), kv...)
	}

	// 1. Compute exact [start, end) child partitions that fit in 4096 B with an
	//    8 B TwigMeta footer reserved.
	type childPartition struct {
		start int
		end   int
	}
	var parts []childPartition
	probeBuf := make([]byte, page.PageSize)
	for start := 0; start < count; {
		clear(probeBuf)
		pb := node.NewBuilderWithOptions(probeBuf, page.PageTypeInternal, builderOpts)
		pb.SetPageID(1)
		pb.SetInternalTwigMetaPageID(1)
		end := start
		for end < count {
			if err := pb.AddInternalChildRef(keys[end], childRefs[end]); err != nil {
				if errors.Is(err, node.ErrNodeFull) && end > start {
					break
				}
				pb.ReleaseScratch()
				return rollback(err)
			}
			end++
		}
		pb.ReleaseScratch()
		parts = append(parts, childPartition{start: start, end: end})
		start = end
	}

	// 2. Partition all delta entries from the original readable oldMetaView
	//    across (partIdx, run).
	type partDeltaEntry struct {
		key        []byte
		val        []byte
		valPtr     page.ValuePtr
		flags      byte
		rev        page.EntryRevision
		localChild uint16
	}
	partRuns := make([][node.TwigMetaRunCount][]partDeltaEntry, len(parts))
	var runHasRev [node.TwigMetaRunCount]bool
	findPart := func(origChild int) (int, uint16) {
		for pi, p := range parts {
			if origChild >= p.start && origChild < p.end {
				return pi, uint16(origChild - p.start)
			}
		}
		last := len(parts) - 1
		return last, uint16(parts[last].end - parts[last].start - 1)
	}
	for r := 0; r < node.TwigMetaRunCount; r++ {
		rPages := oldMetaView.RunPages(r)
		if rPages == 0 {
			continue
		}
		runPtrs := make([]page.LeafLogPtr, rPages)
		for i := 0; i < rPages; i++ {
			ptr := oldMetaView.Desc(r, i).Ptr
			runPtrs[i] = ptr
			if !c.fencedRebase {
				shouldRewrite, rErr := c.shouldRewriteLeafRef(ptr)
				if rErr != nil {
					return rollback(rErr)
				}
				if shouldRewrite {
					if mErr := c.noteSourceLeafMoved(ptr); mErr != nil {
						return rollback(mErr)
					}
				}
			}
		}
		rawPages, err := c.readLeafPagesBatch(runPtrs)
		if err != nil {
			return rollback(err)
		}
		for _, raw := range rawPages {
			ln := node.NewNodeView(raw)
			if ln.Type() != page.PageTypeLeaf {
				return rollback(node.ErrCorruptedNode)
			}
			lcnt := ln.Count()
			if ln.LeafEntryRevisionsEnabled() {
				runHasRev[r] = true
			}
			for i := uint16(0); i < lcnt; i++ {
				k, v, vp, fl, rev, gErr := ln.GetLeafEntryViewWithRevision(i)
				if gErr != nil {
					return rollback(gErr)
				}
				origChild, _ := n.SearchInternal(k)
				pi, localChild := findPart(int(origChild))
				partRuns[pi][r] = append(partRuns[pi][r], partDeltaEntry{
					key:        append([]byte(nil), k...),
					val:        append([]byte(nil), v...),
					valPtr:     vp,
					flags:      fl,
					rev:        rev,
					localChild: localChild,
				})
			}
		}
	}

	// 3. Emit each split height-1 twig page plus its paired [TwigMeta, TwigBloom]
	//    (if any delta entries landed in that partition).
	usedReusable := false
	leafBuf := make([]byte, page.PageSize)
	out := make([]internalRewriteEntry, 0, len(parts))

	for pi, part := range parts {
		var subMeta node.TwigMetaData
		hasDelta := false
		for r := 0; r < node.TwigMetaRunCount; r++ {
			entries := partRuns[pi][r]
			if len(entries) == 0 {
				continue
			}
			hasDelta = true
			subMeta.RunKeys[r] = uint32(len(entries))
			i := 0
			for i < len(entries) {
				clear(leafBuf)
				lb := node.NewBuilderWithOptions(leafBuf, page.PageTypeLeaf, node.BuilderOptions{
					LeafPrefixCompression: true,
					LeafColumnar:          true,
					EntryRevisions:        runHasRev[r],
				})
				firstChild := entries[i].localChild
				lastChild := firstChild
				hasValuePtr := false
				added := 0
				for i < len(entries) {
					e := entries[i]
					var addErr error
					if runHasRev[r] {
						addErr = lb.AddLeafEntryWithRevision(e.key, e.val, e.flags, e.valPtr, e.rev)
					} else {
						addErr = lb.AddLeafEntry(e.key, e.val, e.flags, e.valPtr)
					}
					if addErr != nil {
						if errors.Is(addErr, node.ErrNodeFull) && added > 0 {
							break
						}
						lb.ReleaseScratch()
						return rollback(addErr)
					}
					if e.flags&node.FlagPointer != 0 {
						hasValuePtr = true
					}
					if e.localChild < firstChild {
						firstChild = e.localChild
					}
					if e.localChild > lastChild {
						lastChild = e.localChild
					}
					subMeta.AddBloomHash(r, node.TwigBloomHash(e.key))
					added++
					i++
				}
				lb.FinishNoNode()
				ptr, aErr := c.appendSplitDirtyTwigLeafPage(leafBuf, hasValuePtr)
				if aErr != nil {
					return rollback(aErr)
				}
				if err := subMeta.AddRunDesc(r, node.TwigDeltaPageDesc{
					Ptr:        ptr,
					FirstChild: firstChild,
					LastChild:  lastChild,
				}); err != nil {
					return rollback(err)
				}
			}
		}

		subMetaID := uint64(0)
		if hasDelta {
			mid, aErr := c.alloc.Alloc(origID)
			if aErr != nil {
				return rollback(aErr)
			}
			allocIDs = append(allocIDs, mid)
			bid, aErr := c.alloc.Alloc(mid)
			if aErr != nil {
				return rollback(aErr)
			}
			allocIDs = append(allocIDs, bid)
			mBuf, gErr := c.pager.GetForWrite(mid)
			if gErr != nil {
				return rollback(gErr)
			}
			bBuf, gErr := c.pager.GetForWrite(bid)
			if gErr != nil {
				return rollback(gErr)
			}
			if eErr := subMeta.EncodeInto(mBuf, mid, bBuf, bid); eErr != nil {
				return rollback(eErr)
			}
			if c.fencedRebase && c.db != nil && mid < leafGenerationPackPrivatePageIDBase {
				if curIdx := c.db.idx.Load(); curIdx != nil && curIdx.twigMetaCache != nil {
					curIdx.twigMetaCache.Put(mid, bid, mBuf, bBuf)
				}
			}
			subMetaID = mid
		}

		var twigID uint64
		var twigBuf []byte
		if !usedReusable && reusableID != 0 && reusableBuf != nil {
			twigID = reusableID
			twigBuf = reusableBuf
			usedReusable = true
			clear(twigBuf)
		} else {
			var aErr error
			twigID, aErr = c.alloc.Alloc(origID)
			if aErr != nil {
				return rollback(aErr)
			}
			allocIDs = append(allocIDs, twigID)
			twigBuf, aErr = c.pager.GetForWrite(twigID)
			if aErr != nil {
				return rollback(aErr)
			}
		}
		tb := node.NewBuilderWithOptions(twigBuf, page.PageTypeInternal, builderOpts)
		tb.SetPageID(twigID)
		if subMetaID != 0 {
			tb.SetInternalTwigMetaPageID(subMetaID)
		}
		for ci := part.start; ci < part.end; ci++ {
			if err := tb.AddInternalChildRef(keys[ci], childRefs[ci]); err != nil {
				tb.ReleaseScratch()
				return rollback(err)
			}
		}
		tb.FinishNoNode()
		out = append(out, internalRewriteEntry{
			key: keys[part.start],
			ref: page.PageChildRef(twigID),
		})
	}

	// 4. Retire superseded metadata pair via both c.retired and
	//    retiredCommittedAuxPages so collectRewrittenCommittedRetired always
	//    retires them on live publication.
	if oldMetaID != 0 {
		c.retired = append(c.retired, oldMetaID)
		if oldMetaID < leafGenerationPackPrivatePageIDBase {
			*rewrittenChildIDs = append(*rewrittenChildIDs, oldMetaID)
			c.markRetiredCommittedAuxPage(oldMetaID)
		}
	}
	if oldBloomID != 0 {
		c.retired = append(c.retired, oldBloomID)
		if oldBloomID < leafGenerationPackPrivatePageIDBase {
			*rewrittenChildIDs = append(*rewrittenChildIDs, oldBloomID)
			c.markRetiredCommittedAuxPage(oldBloomID)
		}
	}
	return out, nil
}

type recordingLeafPageLog struct {
	base       zipper.LeafPageLog
	fileIDs    map[uint32]struct{}
	incomplete bool
}

func (l *recordingLeafPageLog) record(ptr page.LeafLogPtr) {
	if fid := ptr.ValueLogFileID(); fid != 0 {
		if l.fileIDs == nil {
			l.fileIDs = make(map[uint32]struct{}, 4)
		}
		l.fileIDs[fid] = struct{}{}
	} else {
		l.incomplete = true
	}
}

func (l *recordingLeafPageLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	if l == nil || l.base == nil {
		return page.LeafLogPtr{}, errors.New("leaf page log unavailable")
	}
	ptr, err := l.base.AppendLeafPage(leafPage)
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	l.record(ptr)
	return ptr, nil
}

func (l *recordingLeafPageLog) AppendLeafPages(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	if l == nil || l.base == nil {
		return nil, errors.New("leaf page log unavailable")
	}
	if batch, ok := l.base.(zipper.LeafPageBatchLog); ok {
		ptrs, err := batch.AppendLeafPages(leafPages)
		if err != nil {
			return nil, err
		}
		for _, ptr := range ptrs {
			l.record(ptr)
		}
		return ptrs, nil
	}
	ptrs := make([]page.LeafLogPtr, len(leafPages))
	for i, lp := range leafPages {
		ptr, err := l.base.AppendLeafPage(lp)
		if err != nil {
			return nil, err
		}
		l.record(ptr)
		ptrs[i] = ptr
	}
	return ptrs, nil
}

// Both pack phases rewrite collection descriptors in SYSTEM. The collection
// leaves being relocated can use a different placement policy.
func (c *leafRefRewriteCtx) initSystemZipper(base *zipper.Zipper, reader zipper.LeafPageReader, log zipper.LeafPageLog) {
	z := base.CloneWithPagerAllocator(c.pager, c.alloc)
	outer := c.db.systemRootUsesOuterLeaves()
	z.SetPrimaryDirectory(false)
	z.SetOuterLeavesInValueLog(outer)
	z.SetIndexInternalBaseDelta(c.db.indexInternalBaseDelta && !outer)
	z.SetIndexInternalPrefixCompression(c.db.indexInternalPrefixCompression, c.db.indexInternalCompactChildRefs)
	z.SetIndexShortestSeparators(c.db.indexShortestSeparators)
	if !outer {
		log = nil
	} else {
		// SystemRootPageID outer leaves written through a maintenance/compact
		// rewriteWriter must stay non-dictionary-encoded (dictID=0) even when
		// publishCtx.writer is nil and db.leafPageLog is a compact rewriteWriter.
		log = wrapNoDictLeafPageLog(log)
		if c.writer == nil {
			recorder := &recordingLeafPageLog{base: log}
			c.systemAppendLeafLog = recorder
			log = recorder
		}
	}
	z.SetLeafPageLog(log)
	z.SetLeafPageReader(reader)
	c.zipper = z
}

func (c *leafRefRewriteCtx) applySystemRootCollectionRootReplacements(rootID uint64, replacements []vacuumCollectionRootReplacement) (uint64, bool, error) {
	if c == nil {
		return rootID, false, errors.New("vlog-rewrite: nil leafref rewrite ctx")
	}
	if len(replacements) == 0 {
		return rootID, false, nil
	}
	if c.db == nil {
		return rootID, false, errors.New("vlog-rewrite: missing db")
	}
	if c.zipper == nil {
		return rootID, false, errors.New("vlog-rewrite: missing system root zipper")
	}
	if rootID == 0 {
		return 0, false, nil
	}
	if c.ctx != nil {
		if err := c.ctx.Err(); err != nil {
			return rootID, false, err
		}
	}

	inlineThreshold := c.db.InlineThreshold()
	for _, replacement := range replacements {
		if len(replacement.value) > inlineThreshold {
			inlineThreshold = len(replacement.value)
		}
	}
	delta := batch.Acquire(c.db.valueLogManager, inlineThreshold)
	defer batch.Release(delta)
	delta.Reserve(len(replacements))
	for _, replacement := range replacements {
		if c.ctx != nil {
			if err := c.ctx.Err(); err != nil {
				return rootID, false, err
			}
		}
		if err := delta.Set(replacement.key, replacement.value); err != nil {
			return rootID, false, err
		}
	}
	if c.ctx != nil {
		if err := c.ctx.Err(); err != nil {
			return rootID, false, err
		}
	}
	// For this collections-only maintenance path, cancellation during Apply is
	// observed by the leaf page appender before each rewritten outer leaf is
	// persisted. Collect OldPointerRefs so any value-log-backed collection
	// descriptor rewritten inline is accurately decremented in packDelta.
	applyRes, err := c.zipper.ApplyWithOptions(rootID, delta, zipper.ApplyOptions{
		CollectOldPointerRefs: true,
	})
	if err != nil {
		return rootID, false, err
	}
	if applyRes.OldPointerRefsCollected {
		c.systemOldPointerRefs = applyRes.OldPointerRefs
		c.systemOldPointerRefsCollected = true
	} else {
		c.systemOldPointerRefsIncomplete = true
	}
	c.retired = append(c.retired, applyRes.PendingRetiredPages...)
	return applyRes.RootID, applyRes.RootID != rootID || len(applyRes.PendingRetiredPages) > 0, nil
}

// leafPackSingleSystemOuterLeaf recognizes when any collection descriptor
// change must replace the system root's only outer leaf.
func leafPackSingleSystemOuterLeaf(p *pager.Pager, rootID uint64) (page.LeafLogPtr, bool) {
	if rootID == 0 {
		return page.LeafLogPtr{}, false
	}
	data, err := p.Get(rootID)
	if err != nil {
		return page.LeafLogPtr{}, false
	}
	n := node.NewNodeView(data)
	if n.Type() != page.PageTypeInternal || n.Count() != 1 {
		return page.LeafLogPtr{}, false
	}
	var children []uint64
	var leaf page.LeafLogPtr
	err = n.WalkInternalChildren(&children, func(ptr page.LeafLogPtr) error {
		leaf = ptr
		return nil
	})
	return leaf, err == nil && len(children) == 0 && leaf.FileID != 0
}

func leafPackWriterUsesCompactOuterLeaves(w LeafPageLog) bool {
	var cur any = w
	for depth := 0; depth < 8 && cur != nil; depth++ {
		switch v := cur.(type) {
		case *rewriteWriter:
			return v.leafPagesUseCompactPayload()
		case *leafPageLogWithRecordLengthHints:
			if v == nil {
				return false
			}
			cur = v.inner
			continue
		case *noDictRewriteLeafPageLog:
			if v == nil {
				return false
			}
			cur = v.base
			continue
		case *recordingLeafPageLog:
			if v == nil {
				return false
			}
			cur = v.base
			continue
		case *leafPageLogLaneHandle:
			if v == nil || v.group == nil {
				return false
			}
			cur = v.group.defaultLane()
			continue
		case *leafPageLogLaneGroup:
			if v == nil {
				return false
			}
			cur = v.defaultLane()
			continue
		}
		if cap, ok := cur.(interface{ CompactOuterLeafLog() bool }); ok {
			return cap.CompactOuterLeafLog()
		}
		return false
	}
	return false
}

// estimateDeferredSystemLeafLatePublishUpperBound returns a conservative
// physical byte upper bound for late publish-time appending of the system tree
// outer leaf(s) when collection root descriptors are updated via db.leafPageLog.
func estimateDeferredSystemLeafLatePublishUpperBound(snap *Snapshot, replacements []vacuumCollectionRootReplacement, compactWriter bool) int64 {
	if len(replacements) == 0 {
		return 0
	}
	fallbackPages := int64(max(1, len(replacements)))
	if !compactWriter || snap == nil || snap.idx == nil || snap.idx.pager == nil || snap.state == nil {
		return fallbackPages * leafPackLateAppendPageUpperBound
	}
	ptr, ok := leafPackSingleSystemOuterLeaf(snap.idx.pager, snap.state.SystemRootPageID)
	if !ok {
		return fallbackPages * leafPackLateAppendPageUpperBound
	}
	var scratch [page.PageSize]byte
	leafBytes, _, err := snap.reader.ReadUnsafeTo(ptr.ValuePtr(), scratch[:])
	if err != nil || len(leafBytes) != page.PageSize {
		return leafPackLateAppendPageUpperBound
	}
	baseCompactLen, compacted := valuelog.MaybeCompactLeafLogPayloadLength(leafBytes)
	if !compacted || baseCompactLen <= 0 {
		return leafPackLateAppendPageUpperBound
	}
	var growth int64
	for _, r := range replacements {
		growth += int64(len(r.key)) + int64(len(r.value)) + 32
	}
	maxCompactPayload := int64(baseCompactLen) + growth
	if maxCompactPayload >= page.PageSize-64 {
		return 2 * leafPackLateAppendPageUpperBound
	}
	upper := maxCompactPayload + int64(valuelog.HeaderSize+valuelog.FrameHeaderSize+64)
	if upper > leafPackLateAppendPageUpperBound {
		return leafPackLateAppendPageUpperBound
	}
	return upper
}

func captureLeafGenerationPackCopyBasis(snap *Snapshot, sourceIDs map[uint32]struct{}, singleSourceID uint32, hasSingleSourceID bool) leafGenerationPackCopyBasis {
	basis := leafGenerationPackCopyBasis{sourceGenerations: make(map[uint64]leafGenerationPackSourceGeneration)}
	if snap == nil || snap.state == nil {
		return basis
	}
	basis.idx = snap.idx
	basis.commitSeq = snap.state.CommitSeq
	basis.rootPageID = snap.state.RootPageID
	basis.systemRootPageID = snap.state.SystemRootPageID
	basis.leafGenerationStateVersion = snap.state.LeafGenerationStateVersion
	view := snap.state.LeafGenerations
	if view == nil {
		return basis
	}
	for rawFileID, generationID := range view.FileToGeneration {
		valueFileID := page.ValueLogFileID(rawFileID)
		if hasSingleSourceID {
			if valueFileID != singleSourceID {
				continue
			}
		} else if sourceIDs != nil {
			if _, ok := sourceIDs[valueFileID]; !ok {
				continue
			}
		}
		generation, ok := view.Generations[generationID]
		if !ok {
			continue
		}
		basis.sourceGenerations[generationID] = leafGenerationPackSourceGeneration{
			state:   generation.State,
			fileIDs: append([]uint32(nil), generation.FileIDs...),
		}
	}
	return basis
}

func equalLeafGenerationPackFileIDs(left, right []uint32) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func (c *leafRefRewriteCtx) recordRewrittenCommittedChildren(id uint64, children []uint64) {
	if c == nil || id == 0 || id >= leafGenerationPackPrivatePageIDBase || len(children) == 0 {
		return
	}
	if c.rewrittenCommittedChildren == nil {
		c.rewrittenCommittedChildren = make(map[uint64][]uint64)
	}
	c.rewrittenCommittedChildren[id] = append([]uint64(nil), children...)
}

func (c *leafRefRewriteCtx) hasInternalRewrite(id uint64) bool {
	if c == nil || id == 0 {
		return false
	}
	if c.internalSplitRemap != nil {
		if _, ok := c.internalSplitRemap[id]; ok {
			return true
		}
	}
	if mapped, ok := c.lookupInternalRemap(id); ok && mapped != id {
		return true
	}
	return false
}

func (c *leafRefRewriteCtx) markRetiredCommittedAuxPage(id uint64) {
	if c == nil || id == 0 || id >= leafGenerationPackPrivatePageIDBase {
		return
	}
	if c.retiredCommittedAuxPages == nil {
		c.retiredCommittedAuxPages = make(map[uint64]struct{}, 8)
	}
	c.retiredCommittedAuxPages[id] = struct{}{}
}

func (c *leafRefRewriteCtx) collectRewrittenCommittedRetired(rootIDs []uint64) []uint64 {
	if c == nil || len(rootIDs) == 0 {
		return nil
	}
	visited := make(map[uint64]struct{})
	var retired []uint64
	var walk func(id uint64)
	walk = func(id uint64) {
		if id == 0 || id >= leafGenerationPackPrivatePageIDBase {
			return
		}
		if _, seen := visited[id]; seen {
			return
		}
		_, isAux := c.retiredCommittedAuxPages[id]
		if !c.hasInternalRewrite(id) && !isAux {
			return
		}
		visited[id] = struct{}{}
		if !primaryarena.IsPage(id) {
			retired = append(retired, id)
		}
		for _, childID := range c.rewrittenCommittedChildren[id] {
			walk(childID)
		}
	}
	for _, rootID := range rootIDs {
		walk(rootID)
	}
	return retired
}

func leafGenerationPackSourceGenerationsMatch(state *DBState, basis leafGenerationPackCopyBasis) bool {
	if state == nil {
		return false
	}
	if len(basis.sourceGenerations) == 0 {
		return true
	}
	if state.LeafGenerations == nil {
		return false
	}
	for generationID, expected := range basis.sourceGenerations {
		current, ok := state.LeafGenerations.Generations[generationID]
		if !ok || current.State != expected.state || !equalLeafGenerationPackFileIDs(current.FileIDs, expected.fileIDs) {
			return false
		}
		for _, rawFileID := range expected.fileIDs {
			if state.LeafGenerations.FileToGeneration[rawFileID] != generationID {
				return false
			}
		}
	}
	return true
}

func (db *DB) leafGenerationPackCopyBasisMatches(basis leafGenerationPackCopyBasis) bool {
	if db == nil || db.idx.Load() != basis.idx {
		return false
	}
	state := db.State()
	if state == nil ||
		state.CommitSeq != basis.commitSeq ||
		state.RootPageID != basis.rootPageID ||
		state.SystemRootPageID != basis.systemRootPageID ||
		state.LeafGenerationStateVersion != basis.leafGenerationStateVersion {
		return false
	}
	return leafGenerationPackSourceGenerationsMatch(state, basis)
}

func (db *DB) leafGenerationPackCanRebase(basis leafGenerationPackCopyBasis) bool {
	if db == nil || db.idx.Load() != basis.idx {
		return false
	}
	state := db.State()
	if state == nil || state.CommitSeq < basis.commitSeq {
		return false
	}
	if state.LeafGenerations == nil || state.LeafGenerations.sourceManifest == nil {
		return false
	}
	return leafGenerationPackSourceGenerationsMatch(state, basis)
}

func cloneLeafGenerationPackStagedNode(staged *pager.Pager, id uint64, alloc *leafGenerationPackPublishAllocator, remap map[uint64]uint64) (uint64, error) {
	splitRemap := make(map[uint64][]internalRewriteEntry)
	pages, rootOpts, err := cloneLeafGenerationPackStagedNodeSplit(staged, id, alloc, remap, splitRemap)
	if err != nil {
		return 0, err
	}
	if len(pages) == 1 {
		return pages[0].ref.Page, nil
	}
	subtreeDirty := false
	for _, sp := range pages {
		if sp.ref.Kind == page.ChildRefPage && sp.ref.Page != 0 {
			if pData, gErr := alloc.pager.Get(sp.ref.Page); gErr == nil {
				pn := node.NewNodeView(pData)
				if pn.HasInternalTwigMeta() || pn.HasTwigSubtreeDirty() {
					subtreeDirty = true
					break
				}
			}
		}
	}
	var writePage func(pid uint64, data []byte) error
	if subtreeDirty {
		writePage = func(_ uint64, data []byte) error {
			node.SetTwigSubtreeDirtyFlag(data)
			return nil
		}
	}
	var allocIDs []uint64
	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, err := alloc.Alloc(hint)
		if err != nil {
			return 0, nil, err
		}
		buf, err := alloc.pager.GetForWrite(pid)
		if err != nil {
			return 0, nil, errors.Join(err, freeOptionalAllocatedPages(alloc, []uint64{pid}))
		}
		allocIDs = append(allocIDs, pid)
		return pid, buf, nil
	}
	resetAttempt := func() error {
		err := alloc.RetirePages(allocIDs)
		allocIDs = nil
		return err
	}
	newRoot, err := wrapSplitInternalLevelWithRetry(buildSplitInternalLevel, pages, rootOpts, id, allocPage, writePage, resetAttempt)
	if err != nil {
		return 0, errors.Join(err, resetAttempt())
	}
	remap[id] = newRoot
	return newRoot, nil
}

type stagedNodeSplitScratch struct {
	entries []internalRewriteEntry
	keySlab []byte
}

const (
	stagedNodeSplitMaxPooledEntriesCap = 4096
	stagedNodeSplitMaxPooledKeySlabCap = 256 << 10
)

var stagedNodeSplitScratchPool = sync.Pool{
	New: func() any {
		return &stagedNodeSplitScratch{
			entries: make([]internalRewriteEntry, 0, 256),
			keySlab: make([]byte, 0, page.PageSize),
		}
	},
}

func acquireStagedNodeSplitScratch(count int) *stagedNodeSplitScratch {
	s := stagedNodeSplitScratchPool.Get().(*stagedNodeSplitScratch)
	if cap(s.entries) < count {
		s.entries = make([]internalRewriteEntry, 0, count)
	} else {
		s.entries = s.entries[:0]
	}
	if cap(s.keySlab) == 0 {
		wantKeyCap := count * 64
		if wantKeyCap < page.PageSize {
			wantKeyCap = page.PageSize
		}
		s.keySlab = make([]byte, 0, wantKeyCap)
	} else {
		s.keySlab = s.keySlab[:0]
	}
	return s
}

func releaseStagedNodeSplitScratch(s *stagedNodeSplitScratch) {
	if s == nil {
		return
	}
	clear(s.entries)
	if cap(s.entries) > stagedNodeSplitMaxPooledEntriesCap {
		s.entries = nil
	} else {
		s.entries = s.entries[:0]
	}
	if cap(s.keySlab) > stagedNodeSplitMaxPooledKeySlabCap {
		s.keySlab = nil
	} else {
		s.keySlab = s.keySlab[:0]
	}
	stagedNodeSplitScratchPool.Put(s)
}

func cloneLeafGenerationPackStagedNodeSplit(staged *pager.Pager, id uint64, alloc *leafGenerationPackPublishAllocator, remap map[uint64]uint64, splitRemap map[uint64][]internalRewriteEntry) ([]internalRewriteEntry, node.BuilderOptions, error) {
	if id == 0 || id < leafGenerationPackPrivatePageIDBase {
		return []internalRewriteEntry{{ref: page.PageChildRef(id)}}, node.BuilderOptions{}, nil
	}
	if splitPages, ok := splitRemap[id]; ok {
		return splitPages, node.BuilderOptions{}, nil
	}
	if mapped, ok := remap[id]; ok {
		return []internalRewriteEntry{{ref: page.PageChildRef(mapped)}}, node.BuilderOptions{}, nil
	}
	if staged == nil || alloc == nil {
		return nil, node.BuilderOptions{}, errors.New("leaf generation pack: missing staged publish state")
	}
	data, err := staged.Get(id)
	if err != nil {
		return nil, node.BuilderOptions{}, err
	}
	n := node.NewNodeView(data)
	if !n.VerifyChecksum() {
		return nil, node.BuilderOptions{}, fmt.Errorf("leaf generation pack: staged page %d checksum mismatch", id)
	}
	if n.Type() == page.PageTypePrimaryDirectory {
		if alloc.primary == nil || alloc.zipper == nil {
			return nil, node.BuilderOptions{}, errors.New("leaf generation pack: primary directory lacks bank owner")
		}
		directory, err := node.DecodePrimaryDirectory(data)
		if err != nil {
			return nil, node.BuilderOptions{}, err
		}
		base, sequence := directory.Base()
		baseID, err := cloneLeafGenerationPackStagedNode(staged, base.Ref.Page, alloc, remap)
		if err != nil {
			return nil, node.BuilderOptions{}, err
		}
		entries := make([]node.PrimaryDirectoryEntry, directory.Count())
		for i := range entries {
			entries[i], err = directory.Entry(i)
			if err != nil {
				return nil, node.BuilderOptions{}, err
			}
			if !entries[i].InlineAbsence() && !primaryarena.IsPage(entries[i].Operand.Ref.Page) {
				return nil, node.BuilderOptions{}, errors.Join(err, node.ErrPrimaryDirectory)
			}
		}
		root, err := alloc.zipper.RebasePrimaryRoot(baseID, sequence, entries)
		if err != nil {
			return nil, node.BuilderOptions{}, err
		}
		alloc.primaryRoots = append(alloc.primaryRoots, root)
		remap[id] = root
		return []internalRewriteEntry{{ref: page.PageChildRef(root)}}, node.BuilderOptions{}, nil
	}
	if n.Type() != page.PageTypeInternal {
		return nil, node.BuilderOptions{}, fmt.Errorf("leaf generation pack: staged page %d has unexpected type %d", id, n.Type())
	}

	if n.IsTwigMetaPage() {
		kind, kErr := node.TwigMetaPageKind(data)
		if kErr != nil {
			return nil, node.BuilderOptions{}, kErr
		}
		if kind == node.TwigMetaKindBloom {
			realID, aErr := alloc.Alloc(id)
			if aErr != nil {
				return nil, node.BuilderOptions{}, aErr
			}
			buf, gErr := alloc.pager.GetForWrite(realID)
			if gErr != nil {
				return nil, node.BuilderOptions{}, gErr
			}
			copy(buf, data)
			out := node.NewNode(buf)
			out.SetPageID(realID)
			out.UpdateChecksum()
			remap[id] = realID
			return []internalRewriteEntry{{ref: page.PageChildRef(realID)}}, node.BuilderOptions{}, nil
		}
		v, vErr := node.ParseTwigMetaView(data)
		if vErr != nil {
			return nil, node.BuilderOptions{}, vErr
		}
		bloomPages, _, bErr := cloneLeafGenerationPackStagedNodeSplit(staged, v.BloomPageID(), alloc, remap, splitRemap)
		if bErr != nil {
			return nil, node.BuilderOptions{}, bErr
		}
		realBloomID := bloomPages[0].ref.Page
		realID, aErr := alloc.Alloc(id)
		if aErr != nil {
			return nil, node.BuilderOptions{}, aErr
		}
		buf, gErr := alloc.pager.GetForWrite(realID)
		if gErr != nil {
			return nil, node.BuilderOptions{}, gErr
		}
		copy(buf, data)
		if rErr := node.RewriteTwigMetaPageIDs(buf, realID, realBloomID); rErr != nil {
			return nil, node.BuilderOptions{}, rErr
		}
		if alloc.zipper != nil {
			alloc.zipper.InvalidateTwigMetaCache(realID)
		}
		remap[id] = realID
		return []internalRewriteEntry{{ref: page.PageChildRef(realID)}}, node.BuilderOptions{}, nil
	}

	builderOpts := node.BuilderOptions{
		InternalPrefixCompression: n.InternalPrefixCompressedEnabled(),
		InternalCompactChildRefs:  n.InternalCompactChildRefsEnabled(),
	}
	if n.HasInternalTwigMeta() {
		stagedMetaID := n.InternalTwigMetaPageID()
		if stagedMetaID == 0 {
			return nil, node.BuilderOptions{}, node.ErrCorruptedNode
		}
		metaPages, _, mErr := cloneLeafGenerationPackStagedNodeSplit(staged, stagedMetaID, alloc, remap, splitRemap)
		if mErr != nil {
			return nil, node.BuilderOptions{}, mErr
		}
		realMetaID := metaPages[0].ref.Page
		newID, aErr := alloc.Alloc(id)
		if aErr != nil {
			return nil, node.BuilderOptions{}, aErr
		}
		buf, gErr := alloc.pager.GetForWrite(newID)
		if gErr != nil {
			return nil, node.BuilderOptions{}, gErr
		}
		ok, cErr := node.CopyInternalWithTwigMeta(buf, &n, newID, realMetaID)
		if cErr != nil {
			return nil, node.BuilderOptions{}, cErr
		}
		if !ok {
			return nil, node.BuilderOptions{}, node.ErrCorruptedNode
		}
		remap[id] = newID
		return []internalRewriteEntry{{ref: page.PageChildRef(newID)}}, builderOpts, nil
	}

	hasDirtySubtree := n.HasTwigSubtreeDirty()
	count := n.Count()
	scratch := acquireStagedNodeSplitScratch(int(count))
	entries := scratch.entries
	keySlab := scratch.keySlab
	defer func() {
		scratch.entries = entries
		scratch.keySlab = keySlab
		releaseStagedNodeSplitScratch(scratch)
	}()
	for i := uint16(0); i < count; i++ {
		keyView, ref, err := n.GetInternalEntryRefView(i)
		if err != nil {
			return nil, node.BuilderOptions{}, err
		}
		var keyCopy []byte
		if len(keyView) > 0 {
			start := len(keySlab)
			keySlab = append(keySlab, keyView...)
			end := len(keySlab)
			keyCopy = keySlab[start:end:end]
		}
		if ref.Kind == page.ChildRefPage {
			subPages, _, err := cloneLeafGenerationPackStagedNodeSplit(staged, ref.Page, alloc, remap, splitRemap)
			if err != nil {
				return nil, node.BuilderOptions{}, err
			}
			for j, sp := range subPages {
				entryKey := keyCopy
				if j > 0 {
					entryKey = sp.key
				}
				entries = append(entries, internalRewriteEntry{key: entryKey, ref: sp.ref})
				if !hasDirtySubtree && sp.ref.Kind == page.ChildRefPage && sp.ref.Page != 0 {
					if cData, gErr := alloc.pager.Get(sp.ref.Page); gErr == nil {
						cn := node.NewNodeView(cData)
						if cn.HasInternalTwigMeta() || cn.HasTwigSubtreeDirty() {
							hasDirtySubtree = true
						}
					}
				}
			}
		} else {
			entries = append(entries, internalRewriteEntry{key: keyCopy, ref: ref})
		}
	}

	var reusableID uint64
	var reusableBuf []byte
	if len(entries) == int(count) {
		newID, err := alloc.Alloc(id)
		if err != nil {
			return nil, node.BuilderOptions{}, err
		}
		buf, err := alloc.pager.GetForWrite(newID)
		if err != nil {
			return nil, node.BuilderOptions{}, err
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, builderOpts)
		b.SetPageID(newID)
		if low, high, ok, err := n.InternalFenceBounds(); err != nil {
			return nil, node.BuilderOptions{}, err
		} else if ok {
			b.SetInternalFenceBounds(low, high)
		}
		overflowed := false
		for _, e := range entries {
			if err := b.AddInternalChildRef(e.key, e.ref); err != nil {
				if errors.Is(err, node.ErrNodeFull) {
					overflowed = true
					reusableID = newID
					reusableBuf = buf
					break
				}
				return nil, node.BuilderOptions{}, err
			}
		}
		if !overflowed {
			b.FinishNoNode()
			if hasDirtySubtree {
				node.SetTwigSubtreeDirtyFlag(buf)
			}
			remap[id] = newID
			return []internalRewriteEntry{{ref: page.PageChildRef(newID)}}, builderOpts, nil
		}
	}

	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, err := alloc.Alloc(hint)
		if err != nil {
			return 0, nil, err
		}
		buf, err := alloc.pager.GetForWrite(pid)
		if err != nil {
			return 0, nil, err
		}
		return pid, buf, nil
	}
	var writePage func(pid uint64, pageData []byte) error
	if hasDirtySubtree {
		writePage = func(_ uint64, pageData []byte) error {
			node.SetTwigSubtreeDirtyFlag(pageData)
			return nil
		}
	}
	outPages, err := buildSplitInternalPages(entries, builderOpts, id, allocPage, writePage, reusableID, reusableBuf)
	if err != nil {
		return nil, node.BuilderOptions{}, err
	}
	if len(outPages) == 1 {
		outPages[0].key = nil
		remap[id] = outPages[0].ref.Page
	} else {
		for i := range outPages {
			if len(outPages[i].key) > 0 {
				outPages[i].key = append([]byte(nil), outPages[i].key...)
			} else {
				outPages[i].key = nil
			}
		}
		splitRemap[id] = outPages
	}
	return outPages, builderOpts, nil
}

func rebaseLeafGenerationPackCollectionReplacements(staged *pager.Pager, replacements []vacuumCollectionRootReplacement, alloc *leafGenerationPackPublishAllocator, remap map[uint64]uint64) ([]vacuumCollectionRootReplacement, error) {
	if len(replacements) == 0 {
		return nil, nil
	}
	out := make([]vacuumCollectionRootReplacement, 0, len(replacements))
	for _, replacement := range replacements {
		allowList := bytes.HasPrefix(replacement.key, vacuumCollectionRootOverlayDescriptorPrefixBytes)
		rootIDs, err := decodeCollectionRootDescriptorRootIDs(replacement.key, replacement.value, allowList)
		if err != nil {
			return nil, err
		}
		for i, rootID := range rootIDs {
			rootIDs[i], err = cloneLeafGenerationPackStagedNode(staged, rootID, alloc, remap)
			if err != nil {
				return nil, fmt.Errorf("leaf generation pack: publish collection root %d: %w", rootID, err)
			}
		}
		out = append(out, vacuumCollectionRootReplacement{
			key:   append([]byte(nil), replacement.key...),
			value: encodeCollectionRootDescriptorRootIDs(rootIDs),
		})
	}
	return out, nil
}

func leafGenerationPackCommittedRetired(ids []uint64) []uint64 {
	out := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if id != 0 && id < leafGenerationPackPrivatePageIDBase && !primaryarena.IsPage(id) {
			out = append(out, id)
		}
	}
	return out
}

func (db *DB) rewriteLeafRefsOnline(ctx context.Context, writer *rewriteWriter, ridAlloc *rewriteRIDAllocator, sourceIDs map[uint32]struct{}, sourceChunks map[valueLogChunkKey]ValueLogRewritePlanChunk, sourceChunkBytes int64, singleSourceID uint32, hasSingleSourceID bool, maxCopiedBytes int64, _ bool, leafFrameK int, attempt int, runStats *leafRefRewriteRunStats) (copied int, copiedBytes int64, err error) {
	applyStarted := time.Now()
	if db == nil {
		return 0, 0, fmt.Errorf("missing db")
	}
	if !db.indexOuterLeavesInValueLog {
		return 0, 0, nil
	}
	if db.readOnly {
		return 0, 0, ErrReadOnly
	}
	if db.valueLogManager == nil {
		return 0, 0, fmt.Errorf("value log manager unavailable")
	}
	if writer == nil || ridAlloc == nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: missing writer/rid state")
	}
	// Treat nil sourceIDs (with no single-source constraint) as "all sources"
	// and an empty, non-nil map as "no sources".
	if !hasSingleSourceID && sourceIDs != nil && len(sourceIDs) == 0 {
		return 0, 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	var authority *leafGenerationPackPromotionAuthority
	if writer.leafDirectDest {
		authority, err = newLeafGenerationPackDirectDestinationAuthority(db, resolveStorageLayout(db.dir).leafVLogDir)
		if err == nil {
			writer.setLeafDirectDestinationCreator(authority.createDirectDestinationSegment)
		}
	} else {
		authority, err = newLeafGenerationPackPromotionAuthority(db, writer.leafStagingRoot, writer.leafDir, resolveStorageLayout(db.dir).leafVLogDir)
	}
	if err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: prepare packed promotion authority: %w", err)
	}
	if err := authority.captureDictionary(ctx, writer.leafDictID, writer.leafDict); err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: capture packed dictionary authority: %w", errors.Join(err, authority.release()))
	}
	defer func() {
		if !authority.retainedForRecovery {
			if authority.directDestination && !authority.ownershipTransferred && authority.hasInstalledSegments() {
				installed := authority.installedSegmentsSnapshot()
				if rollbackErr := authority.rollbackPromoted(); rollbackErr != nil {
					authority.retainPromotedCleanupForRecovery(installed, "")
					db.publicationPoisoned.Store(true)
					err = errors.Join(err, rollbackErr, ErrRecoveryRequired)
					return
				}
				for _, seg := range installed {
					db.ForgetRecycledLeafLogFileID(seg.fileID)
				}
			}
			err = errors.Join(err, authority.release())
		}
	}()

	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	if db.closing.Load() {
		return 0, 0, ErrClosed
	}

	snap := db.AcquireSnapshot()
	if snap == nil || snap.idx == nil || snap.state == nil {
		closeRewriteSnapshot(&err, snap)
		return 0, 0, fmt.Errorf("missing snapshot state")
	}
	defer closeRewriteSnapshot(&err, snap)
	curSnap := snap
	var catchupSnaps []*Snapshot
	defer func() {
		for i := len(catchupSnaps) - 1; i >= 0; i-- {
			closeRewriteSnapshot(&err, catchupSnaps[i])
		}
	}()
	if runStats != nil {
		if err := runStats.maintenanceLimits.admitSnapshot(ctx, snap); err != nil {
			return 0, 0, err
		}
	}

	idx := snap.idx
	transitionBefore, _ := stateTokenFromState(snap.state)
	if runStats != nil && runStats.privateCOWOwner != nil {
		transitionBefore, err = runStats.handoffTransition.sourceForCopy(db, runStats.privateCOWOwner, snap)
		if err != nil {
			return 0, 0, err
		}
	}
	rootID := snap.state.RootPageID
	sysRoot := snap.state.SystemRootPageID
	basis := captureLeafGenerationPackCopyBasis(snap, sourceIDs, singleSourceID, hasSingleSourceID)
	if runStats != nil && runStats.trackCarry {
		runStats.sourceStateKey, _ = leafGenerationLiveStatsKeyForState(snap.state)
		if runStats.trackSourceLiveMoved {
			runStats.protectedRootsOverlapSourceMaintenance, err = leafGenerationProtectedRootsOverlapMaintenance(
				ctx,
				snap,
				runStats.protectedRootIDs,
				runStats.protectedSystemRootIDs,
			)
			if err != nil {
				return 0, 0, fmt.Errorf("leaf generation pack: compare protected roots with source maintenance roots: %w", err)
			}
		}
	}

	stagingPager, err := pager.NewOverlay(db.chunkSize, leafGenerationPackPrivatePageIDBase, idx.pager)
	if err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: create private index staging pager: %w", err)
	}
	defer func() {
		if closeErr := stagingPager.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	tracker := &leafGenerationPackStagingAllocator{pager: stagingPager}

	var sourceGenerationIDs map[uint64]struct{}
	if snap.state.LeafGenerations != nil && sourceChunks == nil {
		for rawFileID, generationID := range snap.state.LeafGenerations.FileToGeneration {
			valueFileID := page.ValueLogFileID(rawFileID)
			if hasSingleSourceID {
				if valueFileID != singleSourceID {
					continue
				}
			} else if sourceIDs != nil {
				if _, ok := sourceIDs[valueFileID]; !ok {
					continue
				}
			}
			if sourceGenerationIDs == nil {
				sourceGenerationIDs = make(map[uint64]struct{})
			}
			sourceGenerationIDs[generationID] = struct{}{}
		}
	}

	var absorbableGenByFile map[uint32]uint64
	if !leafGenerationPackCoalesceDisabled.Load() &&
		sourceChunks == nil &&
		maxCopiedBytes == 0 &&
		(runStats == nil || (runStats.privateCOWOwner == nil && runStats.maxPublishedPhysicalBytes == 0)) &&
		snap.state.LeafGenerations != nil {
		db.writeMu.RLock()
		activeLeafLogRawIDs, activeErr := db.currentLeafPageLogRawFileIDSet()
		db.writeMu.RUnlock()
		if activeErr == nil {
			for genID, gen := range snap.state.LeafGenerations.Generations {
				if gen.State != leafGenerationStateSealed || len(gen.FileIDs) == 0 {
					continue
				}
				rec := leafGenerationRecord{GenerationID: genID, State: gen.State, FileIDs: gen.FileIDs}
				if leafGenerationRecordIntersectsFileIDSet(rec, activeLeafLogRawIDs) {
					continue
				}
				if db.leafGenerationHasRemoteSegment(snap.state.ValueLogSet, rec) {
					continue
				}
				for _, rawID := range gen.FileIDs {
					if rawID == 0 {
						continue
					}
					valueID := page.ValueLogFileID(rawID)
					if hasSingleSourceID {
						if valueID == singleSourceID {
							continue
						}
					} else if sourceIDs != nil {
						if _, ok := sourceIDs[valueID]; ok {
							continue
						}
					}
					if absorbableGenByFile == nil {
						absorbableGenByFile = make(map[uint32]uint64)
					}
					absorbableGenByFile[valueID] = genID
				}
			}
		}
	}

	if runStats != nil {
		runStats.ApplyStages.SetupTimeNanos += time.Since(applyStarted).Nanoseconds()
	}
	copyStarted := time.Now()
	leafCtx := &leafRefRewriteCtx{
		ctx:                       ctx,
		db:                        db,
		pager:                     stagingPager,
		leafReader:                &snap.reader,
		snapshotBackedLeafReader:  true,
		enableLeafReadAheadWindow: true,
		alloc:                     tracker,
		writer:                    writer,
		ridAlloc:                  ridAlloc,
		sourceIDs:                 sourceIDs,
		sourceChunks:              sourceChunks,
		sourceChunkBytes:          normalizeValueLogRewriteChunkBytes(sourceChunkBytes),
		singleSourceID:            singleSourceID,
		hasSingleID:               hasSingleSourceID,
		sourceGenerationIDs:       sourceGenerationIDs,
		useSubtreeStatsPrune:      len(sourceGenerationIDs) > 0,
		absorbableGenByFile:       absorbableGenByFile,
		maxCopiedBytes:            maxCopiedBytes,
		leafFrameK:                leafFrameK,
	}
	defer leafCtx.releaseLeafPackScratch()
	if runStats != nil {
		if len(runStats.sourceLeafProfileByFile) > 0 {
			leafCtx.sourceLeafProfileByFile = runStats.sourceLeafProfileByFile
			leafCtx.defaultLeafProfile = runStats.defaultLeafProfile
		} else if runStats.autoRawSinglePage {
			leafCtx.defaultLeafProfile = runStats.defaultLeafProfile
		}
		leafCtx.autoRawSinglePage = runStats.autoRawSinglePage
	}
	if runStats != nil && runStats.trackSourceLiveMoved {
		leafCtx.sourceScan = &leafGenerationScanContext{
			snap:          snap,
			groupedFrames: newLeafGenerationGroupedFrameScanCache(leafGenerationGroupedFrameScanCacheEntries),
		}
		if snap.state.LeafGenerations != nil {
			leafCtx.sourceGenerationByFile = snap.state.LeafGenerations.FileToGeneration
		}
	}
	var privateLeafReader *valuelog.Manager
	if writer.leafDirectDest {
		privateLeafReader, err = valuelog.NewEmptyManager(writer.leafDir)
	} else {
		privateLeafReader, err = valuelog.NewManager(writer.leafDir)
	}
	if err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: open private leaf reader: %w", err)
	}
	privateLeafReader.SetDictLookup(db.valueLogDictLookup)
	privateLeafReader.SetCipher(db.frameCipher)
	leafCtx.privateLeafReader = privateLeafReader
	defer func() {
		if privateLeafReader == nil {
			return
		}
		if closeErr := closeLeafGenerationPackStagingReaderFn(privateLeafReader); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	leafCtx.initSystemZipper(idx.zipper, leafCtx, &leafRefRewritePageAppender{ctx: leafCtx})
	if runStats != nil {
		defer func() {
			runStats.InternalPagesVisited = leafCtx.internalVisited
			runStats.SubtreesPruned = leafCtx.subtreesPruned
			runStats.LeafFramesWritten = leafCtx.leafFrames
			runStats.MaxLeafFrameK = leafCtx.maxLeafFrameK
			if tracker != nil {
				runStats.PrivatePages = len(tracker.Pages())
			}
		}()
	}
	if toer, ok := leafCtx.leafReader.(unsafeToReader); ok {
		leafCtx.leafToer = toer
		leafCtx.leafScratch = make([]byte, 0, page.PageSize)
	}

	descriptors, err := vacuumCollectCollectionRootDescriptorsWithContext(ctx, idx.pager, &snap.reader, sysRoot)
	if err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: collect collection root descriptors: %w", err)
	}
	if !leafGenerationPackCoalesceDisabled.Load() &&
		leafCtx.writer != nil &&
		leafCtx.ridAlloc != nil &&
		leafCtx.writer.leafDir != "" &&
		leafCtx.maxCopiedBytes == 0 &&
		(leafCtx.writer.templateStore == nil || leafCtx.writer.templateMode == template.TemplateOff) &&
		leafFrameK <= rewriteLeafLogBatchMaxK {
		rootIDs := make([]uint64, 0, len(descriptors)+1)
		for _, descriptor := range descriptors {
			rootIDs = append(rootIDs, descriptor.rootID)
		}
		rootIDs = append(rootIDs, rootID)
		if err := leafCtx.prepackCoalesceRootsStream(rootIDs); err != nil {
			return 0, 0, fmt.Errorf("vlog-rewrite: prepack coalesce leaf refs: %w", err)
		}
	} else if leafGenerationPackCoalesceDisabled.Load() &&
		runtime.GOMAXPROCS(0) > 1 &&
		leafCtx.leafToer != nil &&
		leafCtx.writer != nil &&
		leafCtx.ridAlloc != nil &&
		leafCtx.writer.leafDir != "" &&
		leafCtx.maxCopiedBytes == 0 &&
		(leafCtx.writer.templateStore == nil || leafCtx.writer.templateMode == template.TemplateOff) &&
		leafFrameK <= rewriteLeafLogBatchMaxK {
		var prepackPtrs []page.LeafLogPtr
		prepackSeen := make(map[page.LeafLogPtr]struct{})
		visitedInternal := make(map[uint64]struct{})
		for _, descriptor := range descriptors {
			if err := leafCtx.collectLeafRefsToRewrite(descriptor.rootID, &prepackPtrs, prepackSeen, visitedInternal); err != nil {
				return 0, 0, fmt.Errorf("vlog-rewrite: collect collection leaf refs: %w", err)
			}
		}
		if err := leafCtx.collectLeafRefsToRewrite(rootID, &prepackPtrs, prepackSeen, visitedInternal); err != nil {
			return 0, 0, fmt.Errorf("vlog-rewrite: collect user leaf refs: %w", err)
		}
		k := leafFrameK
		if k <= 0 {
			k = 1
		}
		if k > valuelog.MaxFrameK {
			k = valuelog.MaxFrameK
		}
		if len(prepackPtrs) > k {
			if err := leafCtx.prepackLeafRefsParallel(prepackPtrs, k); err != nil {
				return 0, 0, fmt.Errorf("vlog-rewrite: parallel prepack leaf refs: %w", err)
			}
		}
	}
	// When writer.leafDictID lives inside this DB's own SystemRootPageID (the
	// standard in-maindb dict layout), keep SystemRootPageID outer leaves
	// non-dictionary-encoded (dictID=0) so reading dict/bytes/<leafDictID> from
	// SystemRootPageID stays strictly acyclic even when FreshSystemPagerLeaves
	// is false.
	disableSystemLeafDict := false
	if writer.leafDictID != 0 {
		if _, inSelfSystemRoot, _ := db.GetSystemEntry(SystemDictBytesKey(writer.leafDictID)); inSelfSystemRoot {
			disableSystemLeafDict = true
		}
	}
	deferredSystemLeaf := false
	rewriteRootsForSnapshot := func(targetSnap *Snapshot, targetDescriptors []vacuumCollectionRootDescriptor) (
		replacements []vacuumCollectionRootReplacement,
		stagedColRoots map[uint64]uint64,
		outUserRoot uint64,
		outUserChanged bool,
		outPreColSysRoot uint64,
		outSysChanged bool,
		rewriteErr error,
	) {
		leafCtx.leafReader = &targetSnap.reader
		leafCtx.snapshotBackedLeafReader = true
		leafCtx.leafReadWindow.Reset()
		leafCtx.leafReadWindowInit = false
		if toer, ok := leafCtx.leafReader.(unsafeToReader); ok {
			leafCtx.leafToer = toer
			if leafCtx.leafScratch == nil {
				leafCtx.leafScratch = make([]byte, 0, page.PageSize)
			}
		} else {
			leafCtx.leafToer = nil
		}
		if len(targetDescriptors) > 0 {
			stagedColRoots = make(map[uint64]uint64, len(targetDescriptors))
		}
		replacements, rewriteErr = vacuumRewriteCollectionRootDescriptors(targetDescriptors, func(descriptor vacuumCollectionRootDescriptor) (uint64, error) {
			rewrittenRoot, _, rErr := leafCtx.rewriteNode(descriptor.rootID)
			if rErr != nil {
				return 0, rErr
			}
			stagedColRoots[descriptor.rootID] = rewrittenRoot
			return rewrittenRoot, nil
		}, "vlog-rewrite: rewrite collection leaf root")
		if rewriteErr != nil {
			return nil, nil, 0, false, 0, false, rewriteErr
		}
		outUserRoot, outUserChanged, rewriteErr = leafCtx.rewriteNode(targetSnap.state.RootPageID)
		if rewriteErr != nil {
			return nil, nil, 0, false, 0, false, fmt.Errorf("vlog-rewrite: rewrite user leaf root: %w", rewriteErr)
		}
		deferredSystemLeaf = false
		if len(replacements) > 0 && leafCtx.maxCopiedBytes == 0 {
			if ptr, ok := leafPackSingleSystemOuterLeaf(targetSnap.idx.pager, targetSnap.state.SystemRootPageID); ok {
				// The descriptor updates are reapplied with real root IDs at
				// publish. Let that single append also relocate this leaf.
				deferredSystemLeaf = true
				shouldRewrite, err := leafCtx.shouldRewriteLeafRef(ptr)
				if err == nil && shouldRewrite {
					err = leafCtx.noteSourceLeafMoved(ptr)
				}
				return replacements, stagedColRoots, outUserRoot, outUserChanged, targetSnap.state.SystemRootPageID, false, err
			}
		}
		savedLeafDictID, savedLeafDict := writer.leafDictID, writer.leafDict
		if disableSystemLeafDict && !leafCtx.fencedRebase {
			writer.leafDictID, writer.leafDict = 0, nil
		}
		outPreColSysRoot, outSysChanged, rewriteErr = leafCtx.rewriteNode(targetSnap.state.SystemRootPageID)
		if disableSystemLeafDict && !leafCtx.fencedRebase {
			writer.leafDictID, writer.leafDict = savedLeafDictID, savedLeafDict
		}
		if rewriteErr != nil {
			return nil, nil, 0, false, 0, false, fmt.Errorf("vlog-rewrite: rewrite system leaf root: %w", rewriteErr)
		}
		return replacements, stagedColRoots, outUserRoot, outUserChanged, outPreColSysRoot, outSysChanged, nil
	}

	collectionRootReplacements, stagedCollectionRoots, newRoot, userChanged, preCollectionSysRoot, sysChanged, err := rewriteRootsForSnapshot(snap, descriptors)
	if err != nil {
		return 0, 0, err
	}
	curBasis := basis
	leafCtx.mergeAbsorbedCrossGenIntoBasis(snap.state, &basis)
	leafCtx.mergeAbsorbedCrossGenIntoBasis(snap.state, &curBasis)
	rebaseAllowed := (runStats == nil || runStats.privateCOWOwner == nil) && !leafGenerationPackDisableRebaseForTest.Load()
	rebased := false
	if rebaseAllowed && (sysChanged || userChanged || len(collectionRootReplacements) > 0) {
		for pass := 0; pass < leafGenerationPackMaxUnfencedCatchupPasses; pass++ {
			if db.leafGenerationPackCopyBasisMatches(curBasis) {
				break
			}
			if !db.leafGenerationPackCanRebase(curBasis) {
				break
			}
			if err := ctx.Err(); err != nil {
				return 0, 0, err
			}
			nextSnap := db.AcquireSnapshot()
			if nextSnap == nil || nextSnap.idx == nil || nextSnap.state == nil {
				closeRewriteSnapshot(&err, nextSnap)
				break
			}
			catchupSnaps = append(catchupSnaps, nextSnap)
			if runStats != nil {
				if err := runStats.maintenanceLimits.admitSnapshot(ctx, nextSnap); err != nil {
					return 0, 0, err
				}
			}
			if nextSnap.idx != idx || !leafGenerationPackSourceGenerationsMatch(nextSnap.state, basis) {
				break
			}
			nextBasis := captureLeafGenerationPackCopyBasis(nextSnap, sourceIDs, singleSourceID, hasSingleSourceID)
			if nextSnap.state.RootPageID == curSnap.state.RootPageID &&
				nextSnap.state.SystemRootPageID == curSnap.state.SystemRootPageID {
				leafCtx.mergeAbsorbedCrossGenIntoBasis(snap.state, &nextBasis)
				curSnap = nextSnap
				curBasis = nextBasis
				rebased = true
				continue
			}
			nextDescriptors, err := vacuumCollectCollectionRootDescriptorsWithContext(ctx, idx.pager, &nextSnap.reader, nextSnap.state.SystemRootPageID)
			if err != nil {
				return 0, 0, fmt.Errorf("vlog-rewrite: collect catchup collection root descriptors: %w", err)
			}
			nextReplacements, nextStagedColRoots, nextUserRoot, nextUserChanged, nextPreColSysRoot, nextSysChanged, err := rewriteRootsForSnapshot(nextSnap, nextDescriptors)
			if err != nil {
				return 0, 0, err
			}
			leafCtx.mergeAbsorbedCrossGenIntoBasis(snap.state, &basis)
			leafCtx.mergeAbsorbedCrossGenIntoBasis(snap.state, &nextBasis)
			curSnap = nextSnap
			curBasis = nextBasis
			descriptors = nextDescriptors
			collectionRootReplacements = nextReplacements
			stagedCollectionRoots = nextStagedColRoots
			newRoot = nextUserRoot
			userChanged = nextUserChanged
			preCollectionSysRoot = nextPreColSysRoot
			sysChanged = nextSysChanged
			rebased = true
		}
	}

	newSysRoot := preCollectionSysRoot
	savedLeafDictID, savedLeafDict := writer.leafDictID, writer.leafDict
	if disableSystemLeafDict {
		writer.leafDictID, writer.leafDict = 0, nil
	}
	restoreSystemLeafDict := func() {
		if disableSystemLeafDict {
			writer.leafDictID, writer.leafDict = savedLeafDictID, savedLeafDict
		}
	}
	stagedSystemDescriptorPages := 0
	if len(collectionRootReplacements) > 0 && !deferredSystemLeaf {
		if sysChanged {
			if err := writer.Flush(); err != nil {
				restoreSystemLeafDict()
				return 0, 0, fmt.Errorf("vlog-rewrite: flush rewritten system leaf root: %w", err)
			}
			if err := leafCtx.syncPrivateLeafReader(); err != nil {
				restoreSystemLeafDict()
				return 0, 0, fmt.Errorf("vlog-rewrite: refresh private leaf reader: %w", err)
			}
		}
		retiredBeforeCollectionDelta := len(leafCtx.retired)
		copiedBeforeCollectionDelta := leafCtx.copied
		replacedSysRoot, replacementChanged, err := leafCtx.applySystemRootCollectionRootReplacements(newSysRoot, collectionRootReplacements)
		if err != nil {
			restoreSystemLeafDict()
			return 0, 0, fmt.Errorf("vlog-rewrite: rewrite system collection descriptors: %w", err)
		}
		// The staged descriptor delta proves and accounts for the copy-time work,
		// but its virtual root IDs must be rebased during publish. Its retired list
		// therefore has no ownership in the committed pager.
		leafCtx.retired = leafCtx.retired[:retiredBeforeCollectionDelta]
		stagedSystemDescriptorPages = leafCtx.copied - copiedBeforeCollectionDelta
		newSysRoot = replacedSysRoot
		sysChanged = sysChanged || replacementChanged
	} else if len(collectionRootReplacements) > 0 && deferredSystemLeaf && db.systemRootUsesOuterLeaves() {
		stagedSystemDescriptorPages = 1
	}
	restoreSystemLeafDict()
	if !sysChanged && !userChanged && !deferredSystemLeaf {
		if runStats != nil {
			runStats.ApplyStages.TreeRewriteTimeNanos += time.Since(copyStarted).Nanoseconds()
			runStats.CopyTimeNanos = time.Since(copyStarted).Nanoseconds()
		}
		return 0, 0, nil
	}

	createdIDs, err := writer.createdFileIDs()
	if err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: list created leaf ref files: %w", err)
	}
	privatePages := tracker.Pages()
	if runStats != nil {
		runStats.PrivatePages = len(privatePages)
	}
	runLeafGenerationPackCopyHook(leafGenerationPackCopyEvent{
		Phase:          leafGenerationPackCopyComplete,
		Attempt:        attempt,
		CreatedFileIDs: append([]uint32(nil), createdIDs...),
		PrivatePageIDs: append([]uint64(nil), privatePages...),
	})
	if runStats != nil {
		runStats.ApplyStages.TreeRewriteTimeNanos += time.Since(copyStarted).Nanoseconds()
	}

	var (
		byteGuardActive          bool
		byteGuardHeadroom        int64
		reservedLatePublishBytes int64
		compactLateLeafWriter    = leafPackWriterUsesCompactOuterLeaves(db.leafPageLog)
	)
	if runStats != nil && runStats.maxPublishedPhysicalBytes > 0 {
		if err := writer.Flush(); err != nil {
			return 0, 0, fmt.Errorf("vlog-rewrite: flush rewritten leaf refs: %w", err)
		}
		physicalPackedBytes, err := writer.flushedLeafPhysicalBytes()
		if err != nil {
			return 0, 0, fmt.Errorf("vlog-rewrite: measure rewritten leaf refs: %w", err)
		}
		// Reserve a conservative physical upper bound for any outer-leaf system
		// descriptor pages that publication will append to db.leafPageLog.
		// Unselected cross-gen absorption is disabled when maxPublishedPhysicalBytes
		// is active, so physicalPackedBytes and maxPublishedPhysicalBytes cover
		// the exact same reclaimable source generation set.
		if deferredSystemLeaf && stagedSystemDescriptorPages == 1 && len(collectionRootReplacements) > 0 {
			reservedLatePublishBytes = estimateDeferredSystemLeafLatePublishUpperBound(curSnap, collectionRootReplacements, compactLateLeafWriter)
		} else {
			reservedLatePublishBytes = int64(stagedSystemDescriptorPages) * leafPackLateAppendPageUpperBound
		}
		maxAllowedPhysicalBytes := runStats.maxPublishedPhysicalBytes
		if physicalPackedBytes+reservedLatePublishBytes >= maxAllowedPhysicalBytes {
			runStats.abortedNonReclaiming = true
			if closeErr := closeLeafGenerationPackStagingReaderFn(privateLeafReader); closeErr != nil {
				return 0, 0, fmt.Errorf("vlog-rewrite: close copied leaf ref reader: %w", closeErr)
			}
			privateLeafReader = nil
			leafCtx.privateLeafReader = nil
			if closeErr := writer.Close(); closeErr != nil {
				return 0, 0, fmt.Errorf("vlog-rewrite: close copied leaf refs: %w", closeErr)
			}
			runStats.CopyTimeNanos = time.Since(copyStarted).Nanoseconds()
			return 0, 0, nil
		}
		byteGuardActive = true
		byteGuardHeadroom = maxAllowedPhysicalBytes - 1 - (physicalPackedBytes + reservedLatePublishBytes)
	}

	leafCtx.releaseLeafFramePreparers()
	// Pack publication is always durable. Copy fsync remains outside writeMu;
	// Sync=false is retained only for source compatibility with the pre-alpha
	// API and no longer weakens the root/segment publication contract.
	leafSyncStarted := time.Now()
	if err := writer.Sync(); err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: sync rewritten leaf refs: %w", err)
	}
	if runStats != nil {
		runStats.ApplyStages.LeafSyncTimeNanos += time.Since(leafSyncStarted).Nanoseconds()
	}
	copyCloseStarted := time.Now()
	// The private index pages live only in memory and are never a publication
	// candidate. Their reconstructed live-pager pages are synchronized before the
	// alternate meta page.
	createdSegments, err := writer.createdSegmentsSnapshot()
	if err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: snapshot created leaf ref segments: %w", err)
	}
	if err := authority.capture(createdSegments, leafGenerationPackPointers(leafCtx)); err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: capture packed segment authority: %w", err)
	}
	// The staging manager may mmap copied segments while applying collection
	// deltas. Windows forbids renaming those files while the mappings are open,
	// so release every staging read handle before entering publish.
	if err := closeLeafGenerationPackStagingReaderFn(privateLeafReader); err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: close copied leaf ref reader: %w", err)
	}
	privateLeafReader = nil
	leafCtx.privateLeafReader = nil
	if err := writer.Close(); err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: close copied leaf refs: %w", err)
	}
	if runStats != nil {
		runStats.ApplyStages.CopyCloseTimeNanos += time.Since(copyCloseStarted).Nanoseconds()
		runStats.CopyTimeNanos = time.Since(copyStarted).Nanoseconds()
	}

	publishEvent := leafGenerationPackPublishEvent{
		Attempt: attempt,
		FileIDs: append([]uint32(nil), createdIDs...),
	}
	publishEvent.Phase = leafGenerationPackBeforePromotion
	if err := runLeafGenerationPackPublishHook(publishEvent); err != nil {
		return 0, 0, fmt.Errorf("vlog-rewrite: promotion failpoint: %w", err)
	}
	var (
		publishAlloc       *leafGenerationPackPublishAllocator
		durableResources   *rootpublication.StableResourceSet
		segmentsRegistered bool
	)
	cleanupCreatedSegments := func(baseErr error) (int, int64, error) {
		if publishAlloc != nil {
			baseErr = errors.Join(baseErr, publishAlloc.Rollback())
		}
		if durableResources != nil {
			if releaseErr := durableResources.ReleaseWithError(); releaseErr != nil {
				// Keep the exact refused Set/descendants in original error custody.
				// Destructive segment cleanup cannot follow failed pin disposal.
				db.retainOriginalCleanupError(releaseErr)
				return 0, 0, errors.Join(baseErr, releaseErr)
			}
			durableResources = nil
		}
		// In direct-destination mode, when segments have not yet been registered
		// in valueLogManager, unlink via exact retained handles and destinationParent
		// FD before releasing pins so zero pathname re-resolution occurs.
		if authority.directDestination && !segmentsRegistered && authority.hasInstalledSegments() {
			installed := authority.installedSegmentsSnapshot()
			if rollbackErr := authority.rollbackPromoted(); rollbackErr != nil {
				authority.retainPromotedCleanupForRecovery(installed, "")
				db.publicationPoisoned.Store(true)
				return 0, 0, errors.Join(baseErr, rollbackErr, ErrRecoveryRequired)
			}
			for _, seg := range installed {
				db.ForgetRecycledLeafLogFileID(seg.fileID)
			}
			return 0, 0, errors.Join(baseErr, authority.release())
		}
		// Release the candidate set and capture pins before asking the manager's
		// deletion owner to acquire an exact-identity delete lease.
		if releaseErr := authority.releaseCaptured(); releaseErr != nil {
			return 0, 0, errors.Join(baseErr, authority.retainCleanupFailure(releaseErr))
		}
		// createdSegments borrows authority.promoted. Keep that original backing
		// intact until the manager has consumed every actual deletion request.
		cleanupErr := db.cleanupRewriteCreatedSegments(createdSegments)
		if cleanupErr != nil {
			baseErr = errors.Join(baseErr, cleanupErr)
		}
		if len(createdSegments) > 0 {
			leafVLogDir := resolveStorageLayout(db.dir).leafVLogDir
			if syncErr := syncDeletionNamespaceDirectory(leafVLogDir, durabilitycut.ResourceOuterLeaf); syncErr != nil {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("vlog-rewrite: sync cleaned leaf directory: %w", syncErr))
				baseErr = errors.Join(baseErr, cleanupErr)
			}
		}
		if cleanupErr != nil {
			return 0, 0, errors.Join(baseErr, authority.retainCleanupFailure(cleanupErr))
		}
		return 0, 0, errors.Join(baseErr, authority.release())
	}
	// The finalizer binds the one immutable manifest after capture, when the
	// promoted pack files and any late SYSTEM leaf appends are both known.
	if snap.state.LeafGenerations == nil || snap.state.LeafGenerations.sourceManifest == nil {
		return cleanupCreatedSegments(fmt.Errorf("%w: packed publication has no source leaf-generation manifest", rootpublication.ErrUnresolvedResource))
	}
	leafManifest := snap.state.LeafGenerations.sourceManifest
	leafManifestRawFileIDs := filterLeafGenerationRawFileIDs(createdIDs)
	afterManifestPreparation := func() error {
		event := publishEvent
		event.Phase = leafGenerationPackAfterManifestPreparation
		if err := runLeafGenerationPackPublishHook(event); err != nil {
			return fmt.Errorf("vlog-rewrite: manifest preparation failpoint: %w", err)
		}
		return nil
	}

	// Promotion registers files in the live value-log set. Acquire durable
	// ordering before the visibility gate so a preceding publisher can finish
	// capturing its set without seeing tentative files or waiting on us.
	publishWaitStarted := time.Now()
	db.writeMu.Lock()
	publishWait := time.Since(publishWaitStarted)
	publishStarted := time.Now()
	if runStats != nil {
		runStats.PublishWaitNanos = publishWait.Nanoseconds()
	}
	// Acquire the builder token before publishPrepareMu.RLock so we never
	// hold publishPrepareMu across Coordinator.AcquireBuilder waits.
	var rootBuilder *rootpublication.BuilderToken
	if runtime := db.rootPublication; runtime != nil {
		var err error
		rootBuilder, err = runtime.coordinator.AcquireBuilder(ctx)
		if err != nil {
			db.writeMu.Unlock()
			_, _, cleanupErr := cleanupCreatedSegments(publicRootPublicationErrorV1(err))
			return 0, 0, cleanupErr
		}
		defer rootBuilder.Release()
	}
	// writeMu is already held; use nested read admission so a waiting GC writer
	// cannot deadlock with an optimistic reader waiting for writeMu.RLock.
	db.publishPrepareMu.RLockNested()
	buildLocked := true
	unlockBuild := func() {
		if !buildLocked {
			return
		}
		buildLocked = false
		db.publishPrepareMu.RUnlock()
		if runStats != nil {
			runStats.PublishHoldNanos = time.Since(publishStarted).Nanoseconds()
		}
		db.writeMu.Unlock()
	}
	db.durablePublishMu.Lock()
	durableLocked := true
	unlockDurable := func() {
		if durableLocked {
			durableLocked = false
			db.durablePublishMu.Unlock()
		}
	}
	defer unlockDurable()
	db.valueLogPublicationMu.Lock()
	visibilityLocked := true
	unlockVisibility := func() {
		if visibilityLocked {
			visibilityLocked = false
			db.valueLogPublicationMu.Unlock()
		}
	}
	unlockPublish := func() {
		unlockVisibility()
		unlockDurable()
		unlockBuild()
	}
	cleanupAndUnlock := func(baseErr error) (int, int64, error) {
		copied, copiedBytes, cleanupErr := cleanupCreatedSegments(baseErr)
		unlockPublish()
		return copied, copiedBytes, cleanupErr
	}
	unlockAndCleanupBeforeVisibility := func(baseErr error) (int, int64, error) {
		unlockPublish()
		copied, copiedBytes, cleanupErr := cleanupCreatedSegments(baseErr)
		return copied, copiedBytes, cleanupErr
	}
	if db.closing.Load() {
		return unlockAndCleanupBeforeVisibility(ErrClosed)
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return unlockAndCleanupBeforeVisibility(err)
	}
	// Refresh can publish a new state without writeMu. Revalidate only after the
	// visibility gate is held so every basis field stays stable through promote
	// and publication. If concurrent normal writes advanced the basis while
	// preserving the packed source generations and index generation, rebase only
	// the dirty COW paths onto the live snapshot under the publish fence.
	leafCtx.mergeAbsorbedCrossGenIntoBasis(snap.state, &basis)
	leafCtx.mergeAbsorbedCrossGenIntoBasis(snap.state, &curBasis)
	if !db.leafGenerationPackCopyBasisMatches(curBasis) {
		if !rebaseAllowed || !db.leafGenerationPackCanRebase(curBasis) {
			if runStats != nil {
				runStats.PublishConflict = true
				runStats.ApplyStages.RevalidateTimeNanos += time.Since(publishStarted).Nanoseconds()
			}
			return unlockAndCleanupBeforeVisibility(errLeafGenerationPackPublishConflict)
		}
		finalSnap := db.acquireSnapshotWithValueLogPublicationLockHeld()
		if finalSnap == nil || finalSnap.idx != idx || finalSnap.state == nil ||
			finalSnap.state.LeafGenerations == nil || finalSnap.state.LeafGenerations.sourceManifest == nil ||
			!leafGenerationPackSourceGenerationsMatch(finalSnap.state, basis) {
			if finalSnap != nil {
				catchupSnaps = append(catchupSnaps, finalSnap)
			}
			if runStats != nil {
				runStats.PublishConflict = true
				runStats.ApplyStages.RevalidateTimeNanos += time.Since(publishStarted).Nanoseconds()
			}
			return unlockAndCleanupBeforeVisibility(errLeafGenerationPackPublishConflict)
		}
		catchupSnaps = append(catchupSnaps, finalSnap)
		for _, rawID := range leafManifestRawFileIDs {
			if finalSnap.state.LeafGenerations.FileToGeneration[rawID] != 0 {
				if runStats != nil {
					runStats.PublishConflict = true
					runStats.ApplyStages.RevalidateTimeNanos += time.Since(publishStarted).Nanoseconds()
				}
				return unlockAndCleanupBeforeVisibility(errLeafGenerationPackPublishConflict)
			}
		}
		finalBasis := captureLeafGenerationPackCopyBasis(finalSnap, sourceIDs, singleSourceID, hasSingleSourceID)
		if finalSnap.state.RootPageID != curSnap.state.RootPageID ||
			finalSnap.state.SystemRootPageID != curSnap.state.SystemRootPageID {
			finalDescriptors, err := vacuumCollectCollectionRootDescriptorsWithContext(ctx, idx.pager, &finalSnap.reader, finalSnap.state.SystemRootPageID)
			if err != nil {
				return unlockAndCleanupBeforeVisibility(fmt.Errorf("vlog-rewrite: collect fenced collection root descriptors: %w", err))
			}
			fencedRebaseBudget := leafGenerationPackMaxFencedRebaseLeaves
			fencedRebaseByteGuardCapped := false
			if byteGuardActive {
				// Bound late publish-time leaf appends through db.leafPageLog
				// within the remaining byte-guard headroom BEFORE appending any
				// leaf so a fenced rebase never publishes past the cap.
				if allowed := int(byteGuardHeadroom / leafPackLateAppendPageUpperBound); allowed < fencedRebaseBudget {
					fencedRebaseBudget = allowed
					fencedRebaseByteGuardCapped = true
				}
			}
			wasDeferredSystemLeaf := deferredSystemLeaf
			leafCtx.fencedRebase = true
			leafCtx.fencedRebaseByteGuardCapped = fencedRebaseByteGuardCapped
			leafCtx.fencedLeafAppender = db.leafPageLog
			leafCtx.fencedRebaseLeavesRemaining = fencedRebaseBudget
			nextReplacements, nextStagedColRoots, nextUserRoot, nextUserChanged, nextPreColSysRoot, nextSysChanged, err := rewriteRootsForSnapshot(finalSnap, finalDescriptors)
			leafCtx.fencedRebase = false
			leafCtx.fencedRebaseByteGuardCapped = false
			leafCtx.fencedLeafAppender = nil
			if err != nil {
				if errors.Is(err, errLeafGenerationPackByteGuardExceeded) {
					if runStats != nil {
						runStats.abortedNonReclaiming = true
						runStats.ApplyStages.RevalidateTimeNanos += time.Since(publishStarted).Nanoseconds()
					}
					return unlockAndCleanupBeforeVisibility(nil)
				}
				if errors.Is(err, errLeafGenerationPackPublishConflict) {
					if runStats != nil {
						runStats.PublishConflict = true
						runStats.ApplyStages.RevalidateTimeNanos += time.Since(publishStarted).Nanoseconds()
					}
					return unlockAndCleanupBeforeVisibility(errLeafGenerationPackPublishConflict)
				}
				return unlockAndCleanupBeforeVisibility(err)
			}
			if byteGuardActive {
				fencedRebaseLeavesUsed := fencedRebaseBudget - leafCtx.fencedRebaseLeavesRemaining
				remainingHeadroom := byteGuardHeadroom - int64(fencedRebaseLeavesUsed)*leafPackLateAppendPageUpperBound
				var requiredLatePublishBytes int64
				if db.systemRootUsesOuterLeaves() && len(nextReplacements) > 0 {
					if deferredSystemLeaf {
						requiredLatePublishBytes = estimateDeferredSystemLeafLatePublishUpperBound(finalSnap, nextReplacements, compactLateLeafWriter)
					} else if wasDeferredSystemLeaf || stagedSystemDescriptorPages == 0 {
						requiredLatePublishBytes = int64(len(nextReplacements)) * leafPackLateAppendPageUpperBound
					} else {
						extraDescPages := 0
						if len(nextReplacements) > len(collectionRootReplacements) {
							extraDescPages = len(nextReplacements) - len(collectionRootReplacements)
						}
						requiredLatePublishBytes = int64(stagedSystemDescriptorPages+extraDescPages) * leafPackLateAppendPageUpperBound
					}
				}
				if remainingHeadroom < 0 || requiredLatePublishBytes > reservedLatePublishBytes+remainingHeadroom {
					if runStats != nil {
						runStats.abortedNonReclaiming = true
						runStats.ApplyStages.RevalidateTimeNanos += time.Since(publishStarted).Nanoseconds()
					}
					return unlockAndCleanupBeforeVisibility(nil)
				}
			}
			descriptors = finalDescriptors
			collectionRootReplacements = nextReplacements
			stagedCollectionRoots = nextStagedColRoots
			newRoot = nextUserRoot
			userChanged = nextUserChanged
			preCollectionSysRoot = nextPreColSysRoot
			sysChanged = nextSysChanged
		}
		curSnap = finalSnap
		curBasis = finalBasis
		rebased = true
		if !userChanged && !sysChanged && len(collectionRootReplacements) == 0 {
			if runStats != nil {
				runStats.ApplyStages.RevalidateTimeNanos += time.Since(publishStarted).Nanoseconds()
			}
			return unlockAndCleanupBeforeVisibility(nil)
		}
	}
	if curSnap.state.LeafGenerations == nil || curSnap.state.LeafGenerations.sourceManifest == nil {
		return unlockAndCleanupBeforeVisibility(fmt.Errorf("%w: packed publication has no source leaf-generation manifest", rootpublication.ErrUnresolvedResource))
	}
	leafManifest = curSnap.state.LeafGenerations.sourceManifest
	if runStats != nil {
		runStats.ApplyStages.RevalidateTimeNanos += time.Since(publishStarted).Nanoseconds()
	}

	promotionStarted := time.Now()
	promotedSegments, _, promoteErr := authority.promote()
	if runStats != nil {
		runStats.ApplyStages.PromotionTimeNanos += time.Since(promotionStarted).Nanoseconds()
		runStats.ApplyStages.DirectorySyncTimeNanos += authority.namespaceSyncNanos
	}
	createdSegments = promotedSegments
	if promoteErr != nil {
		promoteErr = fmt.Errorf("vlog-rewrite: promote copied leaf refs: %w", promoteErr)
		if authority.retainedForRecovery {
			promoteErr = errors.Join(promoteErr, ErrRecoveryRequired)
			db.publicationPoisoned.Store(true)
			unlockPublish()
			return 0, 0, promoteErr
		}
		return cleanupAndUnlock(promoteErr)
	}
	publishEvent.Phase = leafGenerationPackAfterPromotion
	if err := runLeafGenerationPackPublishHook(publishEvent); err != nil {
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: promoted leaf directory failpoint: %w", err))
	}
	// Exact packed promotion already synchronized both the staging and
	// destination parents once as one namespace batch. Do not issue the former
	// path-based destination-directory sync here.

	packedResources, resourceErr := authority.takeStableResources()
	if resourceErr != nil {
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: transfer exact packed resources: %w", resourceErr))
	}
	// Preserve the packed producer's physical authority while admitting its
	// retained descriptor into the DB's metadata owner.
	metadata := db.valueLogIdentityPins.MetadataOwner()
	durableResources, resourceErr = rootpublication.ImportStableResourceSetMetadata(metadata, packedResources)
	if resourceErr = errors.Join(resourceErr, packedResources.ReleaseWithError()); resourceErr != nil {
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: admit exact packed resources: %w", resourceErr))
	}

	// Allocate committed IDs only after exact revalidation. The allocator owns
	// this append range through publication or retirement on refusal.
	relocateStarted := time.Now()
	publishAlloc = newLeafGenerationPackPublishAllocator(idx, curBasis.commitSeq)
	remap := make(map[uint64]uint64, len(privatePages))
	publishCollectionReplacements, err := rebaseLeafGenerationPackCollectionReplacements(stagingPager, collectionRootReplacements, publishAlloc, remap)
	if err != nil {
		return cleanupAndUnlock(err)
	}
	publishedRoot, err := cloneLeafGenerationPackStagedNode(stagingPager, newRoot, publishAlloc, remap)
	if err != nil {
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: publish user root: %w", err))
	}
	publishedSysRoot, err := cloneLeafGenerationPackStagedNode(stagingPager, preCollectionSysRoot, publishAlloc, remap)
	if err != nil {
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: publish system root: %w", err))
	}
	relocateDuration := time.Since(relocateStarted)
	if runStats != nil {
		runStats.ApplyStages.RelocationTimeNanos += relocateDuration.Nanoseconds()
	}
	finalRootIDs := make([]uint64, 0, len(descriptors)+2)
	finalRootIDs = append(finalRootIDs, curSnap.state.RootPageID, curSnap.state.SystemRootPageID)
	for _, descriptor := range descriptors {
		finalRootIDs = append(finalRootIDs, descriptor.rootID)
	}
	publishRetired := leafCtx.collectRewrittenCommittedRetired(finalRootIDs)
	// The durable-root candidate synchronizes its exact index identity only
	// after root serialization is released. Syncing these pages here would put
	// index I/O back under write/root-build locks.
	pageSyncDuration := time.Duration(0)
	publishEvent.Phase = leafGenerationPackAfterDirectorySync
	if err := runLeafGenerationPackPublishHook(publishEvent); err != nil {
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: directory sync failpoint: %w", err))
	}

	publishEvent.Phase = leafGenerationPackBeforeRegistration
	if err := runLeafGenerationPackPublishHook(publishEvent); err != nil {
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: registration failpoint: %w", err))
	}
	registerStarted := time.Now()
	if len(createdSegments) > 0 {
		// Registration belongs to publish: staged/direct-dest files stay hidden
		// from Refresh until exact revalidation has succeeded under writeMu.
		authority.unhideDirectDestinationSegments()
		for _, seg := range createdSegments {
			if err := db.valueLogManager.RegisterSegment(seg.path, seg.fileID); err != nil {
				return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: register rewritten leaf segment %d: %w", seg.fileID, err))
			}
			segmentsRegistered = true
		}
		if err := authority.verifyManagerRegistration(); err != nil {
			return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: verify registered packed segment identity: %w", err))
		}
	}
	publishEvent.Phase = leafGenerationPackAfterRegistration
	if err := runLeafGenerationPackPublishHook(publishEvent); err != nil {
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: post-registration failpoint: %w", err))
	}
	registerDuration := time.Since(registerStarted)
	if runStats != nil {
		runStats.ApplyStages.RegistrationTimeNanos += registerDuration.Nanoseconds()
	}

	collectionPublishStarted := time.Now()
	var collectionPublishLeafLog *recordingLeafPageLog
	var collectionPublishCtx *leafRefRewriteCtx
	if len(publishCollectionReplacements) > 0 {
		if db.leafPageLog == nil {
			return cleanupAndUnlock(errors.New("vlog-rewrite: collection root publication requires leaf page log"))
		}
		publishCtx := &leafRefRewriteCtx{
			ctx:        ctx,
			db:         db,
			pager:      idx.pager,
			leafReader: db.valueLogManager,
			alloc:      publishAlloc,
		}
		publishCtx.initSystemZipper(idx.zipper, db.valueLogManager, db.leafPageLog)
		collectionPublishLeafLog = publishCtx.systemAppendLeafLog
		collectionPublishCtx = publishCtx
		var changed bool
		publishedSysRoot, changed, err = publishCtx.applySystemRootCollectionRootReplacements(publishedSysRoot, publishCollectionReplacements)
		if err != nil {
			return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: publish collection descriptors: %w", err))
		}
		if deferredSystemLeaf && !changed {
			return cleanupAndUnlock(errors.New("vlog-rewrite: collection publication did not replace deferred system leaf"))
		}
		publishRetired = append(publishRetired, publishCtx.retired...)
		// Expose the append frontier to exact resource capture without performing
		// physical dependency I/O while publication locks are held. The candidate
		// resource set owns the subsequent stable-file sync.
		if err := db.leafPageLog.Flush(); err != nil {
			return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: flush published collection descriptors: %w", err))
		}
	} else if leafCtx.fencedLeafAppended {
		if db.leafPageLog == nil {
			return cleanupAndUnlock(errors.New("vlog-rewrite: fenced leaf rebase requires leaf page log"))
		}
		if err := db.leafPageLog.Flush(); err != nil {
			return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: flush fenced rebased leaf pages: %w", err))
		}
	}
	if runStats != nil {
		runStats.ApplyStages.CollectionPublishTimeNanos += time.Since(collectionPublishStarted).Nanoseconds()
	}
	relocationFinish := func(bool) {}
	var rootRelocations map[uint64]uint64
	if len(descriptors) > 0 {
		rootRelocations = make(map[uint64]uint64, len(descriptors))
		for _, descriptor := range descriptors {
			next := descriptor.rootID
			if staged, ok := stagedCollectionRoots[next]; ok {
				next = staged
			} else if staged, ok := leafCtx.lookupInternalRemap(next); ok {
				next = staged
			}
			if next >= leafGenerationPackPrivatePageIDBase {
				var ok bool
				next, ok = remap[next]
				if !ok {
					return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: missing published collection root remap for %d", descriptor.rootID))
				}
			}
			rootRelocations[descriptor.rootID] = next
		}
		relocationFinish, err = db.prepareCollectionRelocation(curSnap, idx.pager, rootRelocations)
		if err != nil {
			if err == rootpublication.ErrResourcePinned {
				err = leafGenerationPackRelocationPinnedError{err: err}
			}
			return cleanupAndUnlock(err)
		}
	}
	relocationCommitted := false
	defer func() {
		if !relocationCommitted {
			relocationFinish(false)
		}
	}()
	publishEvent.Phase = leafGenerationPackBeforeMetaWrite
	if err := runLeafGenerationPackPublishHook(publishEvent); err != nil {
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: meta write failpoint: %w", err))
	}

	var equivalentOwner *transactionowner.Owner
	if runStats != nil {
		equivalentOwner = runStats.privateCOWOwner
	}
	var acceptedStateToken StateToken
	packPublication := &packedRootPublication{
		afterActivation:          unlockVisibility,
		afterManifestPreparation: afterManifestPreparation,
	}
	// Invalidate any cached subtree statistics for pages allocated/reused by
	// this pack BEFORE exposing the replacement roots through the finalizer,
	// so concurrent maintenance snapshots cannot read stale totals for reused
	// page IDs even if the finalizer later returns an accepted error.
	db.invalidateLeafGenerationSubtreeStats(publishAlloc.Pages())
	var packDelta *valueLogRefDelta
	lateAppendIncomplete := leafCtx.fencedLeafEvidenceIncomplete ||
		(collectionPublishLeafLog != nil && collectionPublishLeafLog.incomplete) ||
		(collectionPublishCtx != nil && collectionPublishCtx.systemOldPointerRefsIncomplete)
	if db.indexOuterLeavesInValueLog && !lateAppendIncomplete {
		packDelta = newValueLogRefDelta()
		if err := db.prepareRewriteOuterLeafDependencyReuse(packDelta, true); err != nil {
			releaseValueLogRefDelta(packDelta)
			return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: prepare outer-leaf dependency reuse: %w", err))
		}
		if collectionPublishCtx != nil && collectionPublishCtx.systemOldPointerRefsCollected {
			if err := packDelta.addRetiredPointerRefs(&collectionPublishCtx.systemOldPointerRefs, "vlog-rewrite: collection descriptor"); err != nil {
				releaseValueLogRefDelta(packDelta)
				return cleanupAndUnlock(err)
			}
		}
		lateAppended := make(map[uint32]struct{}, len(leafCtx.fencedLeafFileIDs))
		for id := range leafCtx.fencedLeafFileIDs {
			packDelta.addPositive(id, 1)
			lateAppended[id] = struct{}{}
		}
		if collectionPublishLeafLog != nil {
			for id := range collectionPublishLeafLog.fileIDs {
				packDelta.addPositive(id, 1)
				lateAppended[id] = struct{}{}
			}
		}
		// When the pack ran without a copy-byte budget or chunk filter, every
		// live outer-leaf pointer to the source generations across user,
		// system, and collection roots has been relocated. Drop those evacuated
		// raw source file IDs from the candidate durable-root slot so
		// LeafGenerationGC can reclaim them immediately without a full scan.
		if leafCtx.maxCopiedBytes == 0 && len(sourceChunks) == 0 {
			if hasSingleSourceID {
				if _, appended := lateAppended[singleSourceID]; !appended {
					packDelta.addEvacuatedOuterLeaf(singleSourceID)
				}
			} else {
				for id := range sourceIDs {
					if _, appended := lateAppended[id]; !appended {
						packDelta.addEvacuatedOuterLeaf(id)
					}
				}
			}
			if len(leafCtx.absorbedCrossGenFileIDs) > 0 {
				siblingCandidates := make(map[uint32]struct{}, len(leafCtx.absorbedCrossGenFileIDs))
				for id := range leafCtx.absorbedCrossGenFileIDs {
					if _, appended := lateAppended[id]; appended {
						continue
					}
					if hasSingleSourceID {
						if id == singleSourceID {
							continue
						}
					} else if _, selected := sourceIDs[id]; selected {
						continue
					}
					siblingCandidates[id] = struct{}{}
				}
				if len(siblingCandidates) > 0 {
					finalRoots := make([]uint64, 0, len(rootRelocations)+2)
					finalRoots = append(finalRoots, publishedRoot, publishedSysRoot)
					for _, nextRoot := range rootRelocations {
						finalRoots = append(finalRoots, nextRoot)
					}
					evacuatedSiblings, complete, sibErr := findUnreferencedOuterLeafFileIDs(idx.pager, finalRoots, siblingCandidates, leafGenerationPackSiblingEvacuationScanMaxPages)
					if sibErr != nil {
						releaseValueLogRefDelta(packDelta)
						return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: verify evacuated cross-gen sibling files: %w", sibErr))
					}
					if complete {
						for id := range evacuatedSiblings {
							packDelta.addEvacuatedOuterLeaf(id)
						}
					}
				}
			}
		}
		// When an ordinary DATA raw-leaf census is active on the predecessor
		// roots, compute the exact O(rewritten-pages) COW subtree diff so the
		// census stays valid across pack publication regardless of tree size.
		if db.valueLogRefTracker != nil && len(descriptors) == 0 && idx.primary == nil {
			db.valueLogRefTracker.mu.RLock()
			needRawDelta := db.valueLogRefTracker.valid && db.valueLogRefTracker.rawValid &&
				db.valueLogRefTracker.rawUserRoot == curSnap.state.RootPageID &&
				db.valueLogRefTracker.rawSystemRoot == curSnap.state.SystemRootPageID
			db.valueLogRefTracker.mu.RUnlock()
			if needRawDelta {
				oldElig, oldSysPtr, oldHasSys := db.ordinaryRawRootEligibleWithReader(idx, curSnap.state.RootPageID, curSnap.state.SystemRootPageID, &curSnap.reader)
				newElig, newSysPtr, newHasSys := db.ordinaryRawRootEligibleWithReader(idx, publishedRoot, publishedSysRoot, nil)
				if oldElig && newElig {
					rawDelta, rawErr := diffOuterLeafFileIDCounts(idx.pager, curSnap.state.RootPageID, publishedRoot, publishAlloc.Pages())
					if rawErr == nil {
						if oldHasSys {
							rawErr = rawDelta.addRawChangeChecked(oldSysPtr.ValueLogFileID(), -1)
						}
						if rawErr == nil && newHasSys {
							rawErr = rawDelta.addRawChangeChecked(newSysPtr.ValueLogFileID(), 1)
						}
						if rawErr == nil {
							packDelta.rawChanges = rawDelta
							packDelta.rawExact = true
							packDelta.rawIndexID = idx.id
							packDelta.rawInput = curSnap.state.RootPageID
							packDelta.rawOutput = publishedRoot
						} else {
							releaseValueLogRefDelta(rawDelta)
						}
					}
				}
			}
		}
		// Compute exact net added/retired outer-leaf pointers across user,
		// system, and relocated collection roots so leafGenerationLedger
		// advances cleanly across dual-root pack commits without forcing a
		// follow-up full B+Tree reachability scan. Fails closed when the net
		// pointer count exceeds leafGenerationLedgerMaxPendingPtrs or any page
		// cannot be verified.
		rootPairs := make([][2]uint64, 0, len(rootRelocations)+2)
		rootPairs = append(rootPairs,
			[2]uint64{curSnap.state.RootPageID, publishedRoot},
			[2]uint64{curSnap.state.SystemRootPageID, publishedSysRoot},
		)
		for oldColRoot, newColRoot := range rootRelocations {
			rootPairs = append(rootPairs, [2]uint64{oldColRoot, newColRoot})
		}
		if addedPtrs, retiredPtrs, ptrsExact, diffErr := diffOuterLeafPtrsForPackRoots(
			idx.pager,
			rootPairs,
			publishAlloc.pages,
			publishAlloc.primaryRoots,
			leafGenerationLedgerMaxPendingPtrs,
		); diffErr == nil && ptrsExact {
			packDelta.leafPtrsExact = true
			packDelta.leafPtrsMultiRoot = len(rootRelocations) > 0 || publishedSysRoot != curSnap.state.SystemRootPageID
			packDelta.leafPtrsPackVerified = true
			packDelta.leafRawIndexID = idx.id
			packDelta.leafRawInput = curSnap.state.RootPageID
			packDelta.leafRawOutput = publishedRoot
			packDelta.leafAddedPtrs = append(packDelta.leafAddedPtrs[:0], addedPtrs...)
			packDelta.leafRetiredPtrs = append(packDelta.leafRetiredPtrs[:0], retiredPtrs...)
		}
	}
	defer func() {
		if packDelta != nil {
			releaseValueLogRefDelta(packDelta)
		}
	}()
	finalizeStarted := time.Now()
	post, finalizeErr := db.finalizeCommitLockedWithOptions(publishedRoot, publishedSysRoot, publishRetired, true, adaptive.Metrics{}, createdIDs, len(publishCollectionReplacements) > 0 || leafCtx.fencedLeafAppended, packDelta, leafManifest, leafManifestRawFileIDs, finalizeCommitOptions{
		maintenanceCommit:         true,
		privateCOWRewrite:         newPrivateCOWRewriteFinalization(equivalentOwner, &acceptedStateToken),
		physicalRootRewrites:      rootRelocations,
		skipPrePublishFlush:       true,
		syncMetaPageOnly:          true,
		durableIndex:              idx,
		expectedBaseCommitSeq:     curBasis.commitSeq,
		hasExpectedBaseCommitSeq:  true,
		durablePublishLocked:      true,
		durablePublishRelease:     unlockDurable,
		rootPublicationBuilder:    rootBuilder,
		releaseRootSerialization:  unlockBuild,
		durableResources:          durableResources,
		packedRootPublication:     packPublication,
		valueLogPublicationLocked: true,
	})
	if finalizeErr == nil || CommitPublicationAccepted(finalizeErr) {
		packDelta = nil
	}
	// The finalizer consumes producer closures on every path. A prepared retry
	// candidate, when present, now owns their exact handles independently of the
	// construction authority below.
	durableResources = nil
	// Acceptance means the replacement roots are already visible even if a
	// subsequent admission/durability wait fails. Catalog relocation follows
	// that visibility boundary, not the successful return of the finalizer.
	if finalizeErr == nil || CommitPublicationAccepted(finalizeErr) {
		if runStats != nil && equivalentOwner != nil {
			// The copy basis was revalidated under the visibility gate above.
			// rewriteLeafRef/Batch preserve decoded entries and asset references;
			// descriptor publication substitutes only their physical root IDs.
			// The finalizer fills this caller's exact installed scalar endpoint, including
			// after accepted-error cleanup; sampling db.state here would race a
			// newer publication after root serialization was released.
			before, ok := stateTokenFromState(snap.state)
			// The queued finalizer may CopyPrimaryRoot/BuildPrimaryRoot to normalize
			// the physical USER directory while preserving its decoded contents.
			// Retain that actual accepted RootPageID, not pre-finalizer publishedRoot.
			after := acceptedStateToken
			if ok && after.CommitSeq > before.CommitSeq && after.CommitSeq == before.CommitSeq+1 &&
				after.LeafGenerationStateVersion > before.LeafGenerationStateVersion &&
				after.LeafGenerationStateVersion == before.LeafGenerationStateVersion+1 &&
				after.SystemRootPageID == publishedSysRoot &&
				after.AppliedCommandLSN == before.AppliedCommandLSN && after.MaxEntryRevision == before.MaxEntryRevision {
				runStats.transition = LeafGenerationPackTransition{
					db: db, owner: equivalentOwner, idx: idx,
					before: transitionBefore, copyBasis: before, after: after,
				}
			}
		}
		relocationFinish(true)
		relocationCommitted = true
	}
	finalizeDuration := time.Since(finalizeStarted)
	if runStats != nil {
		runStats.ApplyStages.FinalizeTimeNanos += finalizeDuration.Nanoseconds()
	}
	if finalizeErr != nil {
		if durableLocked && db.durableRoot.pending != nil {
			// Before target-meta mutation the exact COW/resource candidate remains
			// retryable and owns its allocator reservations. Rolling back pages or
			// unlinking packed children here would corrupt that retained candidate.
			authority.ownershipTransferred = true
			if releaseErr := authority.release(); releaseErr != nil {
				finalizeErr = errors.Join(finalizeErr, releaseErr)
			}
			unlockPublish()
			return 0, 0, fmt.Errorf("vlog-rewrite: finalize rewritten leaf refs: %w", finalizeErr)
		}
		if !finalizeCommitErrorAllowsCreatedSegmentCleanup(finalizeErr) || errors.Is(finalizeErr, ErrRecoveryRequired) {
			// A meta outcome or rollback of the deferred stable manifest can be
			// ambiguous. Retain the exact candidate files until reopen.
			db.publicationPoisoned.Store(true)
			retentionErr := authority.retainForRecovery()
			unlockPublish()
			return 0, 0, errors.Join(
				fmt.Errorf("vlog-rewrite: finalize rewritten leaf refs: %w", finalizeErr),
				db.commandWALPoisonedError(), retentionErr,
			)
		}
		return cleanupAndUnlock(fmt.Errorf("vlog-rewrite: finalize rewritten leaf refs: %w", finalizeErr))
	}
	// Metadata now makes the manager-owned exact identities reachable. Its
	// observers take over deletion fencing, so the local packed candidate set
	// can be released only at this point.
	authority.ownershipTransferred = true
	if err := authority.release(); err != nil {
		db.publicationPoisoned.Store(true)
		unlockPublish()
		return 0, 0, errors.Join(fmt.Errorf("vlog-rewrite: release packed promotion authority: %w", err), ErrRecoveryRequired)
	}
	if runStats != nil && runStats.trackCarry && !rebased {
		runStats.publishedState = db.state.Load()
		runStats.absorbedCrossGen = leafCtx.absorbedCrossGen
		if runStats.trackSourceLiveMoved {
			runStats.sourceLiveMovedByGeneration = cloneLeafGenerationLiveTotalsMap(leafCtx.sourceLiveMovedByGeneration)
		}
	}
	commitTimingPrintf("treedb: leaf_pack_publish relocate=%s page_sync=%s namespace_sync=%s register=%s finalize=%s total=%s\n", relocateDuration, pageSyncDuration, time.Duration(authority.namespaceSyncNanos), registerDuration, finalizeDuration, time.Since(publishStarted))
	unlockPublish()
	postWorkStarted := time.Now()
	db.finalizeCommitPostWork(post)
	if runStats != nil {
		runStats.ApplyStages.PostWorkTimeNanos += time.Since(postWorkStarted).Nanoseconds()
	}
	return leafCtx.copied, leafCtx.copiedBytes, nil
}
